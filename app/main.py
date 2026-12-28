import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import re
import threading
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse

from app import db

logger = logging.getLogger(__name__)
MAX_WEBHOOK_BODY_BYTES = int(os.getenv("MAX_WEBHOOK_BODY_BYTES", str(1024 * 1024)))
if MAX_WEBHOOK_BODY_BYTES < 1:
    raise ValueError("MAX_WEBHOOK_BODY_BYTES must be at least 1")
SOURCE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")


@asynccontextmanager
async def lifespan(_: FastAPI):
    if not os.getenv("API_KEY"):
        raise RuntimeError("API_KEY must be configured")
    db.initialize()
    stop_event = threading.Event()
    worker = asyncio.create_task(
        asyncio.to_thread(
            db.worker_loop,
            stop_event,
            float(os.getenv("WORKER_POLL_SECONDS", "1")),
        )
    )
    try:
        yield
    finally:
        stop_event.set()
        await worker


app = FastAPI(title="Source-Agnostic PAXAFE Integration API", lifespan=lifespan)


def authenticate(supplied: str | None) -> None:
    expected = os.environ["API_KEY"]
    if supplied is None or not hmac.compare_digest(supplied, expected):
        raise HTTPException(status_code=401, detail="Invalid API key")


def _reject_nonstandard_json_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")


def _parse_finite_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("JSON number is outside the supported finite range")
    return number


def _reject_duplicate_object_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON object key: {key}")
        result[key] = value
    return result


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


async def _receive_webhook(
    request: Request,
    source: str,
    x_api_key: str | None,
) -> JSONResponse:
    authenticate(x_api_key)
    normalized_source = source.strip().lower()
    if not SOURCE_PATTERN.fullmatch(normalized_source):
        raise HTTPException(
            status_code=400,
            detail="Invalid source identifier",
        )
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared_size = int(content_length)
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid Content-Length")
        if declared_size < 0:
            raise HTTPException(status_code=400, detail="Invalid Content-Length")
        if declared_size > MAX_WEBHOOK_BODY_BYTES:
            raise HTTPException(status_code=413, detail="Webhook payload is too large")

    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_WEBHOOK_BODY_BYTES:
            raise HTTPException(status_code=413, detail="Webhook payload is too large")
        body.extend(chunk)
    try:
        payload: Any = json.loads(
            bytes(body),
            parse_constant=_reject_nonstandard_json_constant,
            parse_float=_parse_finite_float,
            object_pairs_hook=_reject_duplicate_object_keys,
        )
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError, RecursionError):
        raise HTTPException(status_code=400, detail="Request body must be valid JSON")
    try:
        canonical_payload = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
    except (TypeError, ValueError, RecursionError):
        raise HTTPException(status_code=400, detail="Request body must be valid JSON")
    digest = hashlib.sha256(canonical_payload).hexdigest()
    try:
        event_id, duplicate = await asyncio.to_thread(
            db.persist,
            normalized_source,
            digest,
            payload,
        )
    except Exception:
        logger.exception("Could not persist incoming webhook")
        raise HTTPException(status_code=503, detail="Webhook could not be durably persisted")
    return JSONResponse(
        status_code=200,
        content={
            "event_id": event_id,
            "source": normalized_source,
            "status": "duplicate" if duplicate else "accepted",
            "duplicate": duplicate,
        },
    )


@app.post("/api/webhook/tive")
async def receive_tive_webhook(
    request: Request,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> JSONResponse:
    return await _receive_webhook(request, "tive", x_api_key)


@app.get("/api/events")
def get_events(
    status: str | None = Query(default=None),
    source: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> list[dict[str, Any]]:
    authenticate(x_api_key)
    allowed = {"pending", "processing", "processed", "dead_letter"}
    if status is not None and status not in allowed:
        raise HTTPException(status_code=400, detail="Unsupported status")
    normalized_source = source.strip().lower() if source is not None else None
    if normalized_source is not None and not SOURCE_PATTERN.fullmatch(normalized_source):
        raise HTTPException(status_code=400, detail="Unsupported source name")
    return db.list_events(status, normalized_source, limit)


@app.get("/api/events/{event_id}")
def get_event(
    event_id: int = Path(ge=1),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> dict[str, Any]:
    authenticate(x_api_key)
    event = db.get_event(event_id)
    if event is None:
        raise HTTPException(status_code=404, detail="Event not found")
    return event


@app.post("/api/events/{event_id}/retry", status_code=202)
def retry_dead_letter_event(
    event_id: int = Path(ge=1),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> dict[str, Any]:
    authenticate(x_api_key)
    requeued, current_status, redrive_count = db.redrive_dead_letter(event_id)
    if current_status is None:
        raise HTTPException(status_code=404, detail="Event not found")
    if not requeued:
        raise HTTPException(
            status_code=409,
            detail=f"Only dead-lettered events can be retried (current status: {current_status})",
        )
    return {
        "event_id": event_id,
        "status": "pending",
        "attempts": 0,
        "redrive_count": redrive_count,
    }
