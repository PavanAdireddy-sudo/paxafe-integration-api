import logging
import os
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS webhook_events (
    id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    request_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'processed', 'dead_letter')),
    attempts INTEGER NOT NULL DEFAULT 0,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_at TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,
    last_error TEXT,
    redrive_count INTEGER NOT NULL DEFAULT 0,
    sensor_output JSONB,
    location_output JSONB
);
ALTER TABLE webhook_events
    ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'tive';
ALTER TABLE webhook_events
    ADD COLUMN IF NOT EXISTS redrive_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE webhook_events
    DROP CONSTRAINT IF EXISTS webhook_events_request_hash_key;
CREATE UNIQUE INDEX IF NOT EXISTS webhook_events_source_request_hash_idx
    ON webhook_events (source, request_hash);
CREATE INDEX IF NOT EXISTS webhook_events_queue_idx
    ON webhook_events (available_at, received_at)
    WHERE status IN ('pending', 'processing');
CREATE INDEX IF NOT EXISTS webhook_events_status_idx
    ON webhook_events (status, received_at DESC);
"""


def _database_url() -> str:
    url = os.environ["DATABASE_URL"]
    if url.startswith("postgres://"):
        return url.replace("postgres://", "postgresql://", 1)
    return url


def connect() -> psycopg.Connection[Any]:
    return psycopg.connect(_database_url(), row_factory=dict_row, connect_timeout=5)


def initialize() -> None:
    with connect() as conn:
        conn.execute(SCHEMA)


def _max_attempts() -> int:
    attempts = int(os.getenv("MAX_ATTEMPTS", "5"))
    if attempts < 1:
        raise ValueError("MAX_ATTEMPTS must be at least 1")
    return attempts


def persist(source: str, request_hash: str, payload: Any) -> tuple[int, bool]:
    with connect() as conn:
        row = conn.execute(
            """
            INSERT INTO webhook_events (source, request_hash, raw_payload)
            VALUES (%s, %s, %s)
            ON CONFLICT (source, request_hash) DO NOTHING
            RETURNING id
            """,
            (source, request_hash, Jsonb(payload)),
        ).fetchone()
        if row is not None:
            return row["id"], False
        duplicate = conn.execute(
            "SELECT id FROM webhook_events WHERE source = %s AND request_hash = %s",
            (source, request_hash),
        ).fetchone()
        if duplicate is None:
            raise RuntimeError("Duplicate webhook row disappeared during lookup")
        return duplicate["id"], True


def claim_one() -> dict[str, Any] | None:
    max_attempts = _max_attempts()
    with connect() as conn:
        conn.execute(
            """
            UPDATE webhook_events
            SET status = 'dead_letter', locked_at = NULL,
                last_error = COALESCE(last_error, 'Processing lease expired after maximum attempts')
            WHERE attempts >= %s
              AND (
                  (status = 'pending' AND available_at <= now())
                  OR (status = 'processing' AND locked_at < now() - interval '2 minutes')
              )
            """,
            (max_attempts,),
        )
        return conn.execute(
            """
            WITH candidate AS (
                SELECT id
                FROM webhook_events
                WHERE attempts < %s
                  AND (
                      (status = 'pending' AND available_at <= now())
                      OR (status = 'processing' AND locked_at < now() - interval '2 minutes')
                  )
                ORDER BY received_at
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            UPDATE webhook_events AS event
            SET status = 'processing', attempts = attempts + 1, locked_at = now()
            FROM candidate
            WHERE event.id = candidate.id
            RETURNING event.id, event.source, event.raw_payload, event.attempts
            """,
            (max_attempts,),
        ).fetchone()


def mark_processed(event_id: int, output: dict[str, Any]) -> None:
    with connect() as conn:
        conn.execute(
            """
            UPDATE webhook_events
            SET status = 'processed', processed_at = now(), locked_at = NULL,
                last_error = NULL, sensor_output = %s, location_output = %s
            WHERE id = %s
            """,
            (Jsonb(output["sensor"]), Jsonb(output["location"]), event_id),
        )


def mark_failed(event_id: int, attempts: int, error: str, retryable: bool) -> None:
    max_attempts = _max_attempts()
    dead_letter = not retryable or attempts >= max_attempts
    delay_seconds = min(2 ** max(attempts - 1, 0), 300)
    with connect() as conn:
        conn.execute(
            """
            UPDATE webhook_events
            SET status = %s, last_error = %s, locked_at = NULL,
                available_at = now() + (%s * interval '1 second')
            WHERE id = %s
            """,
            (
                "dead_letter" if dead_letter else "pending",
                error[:2000],
                delay_seconds,
                event_id,
            ),
        )


def list_events(
    status: str | None,
    source: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    with connect() as conn:
        conditions = []
        params = []
        if status is not None:
            conditions.append("status = %s")
            params.append(status)
        if source is not None:
            conditions.append("source = %s")
            params.append(source)
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(limit)
        return conn.execute(
            f"""
            SELECT id, source, status, attempts, redrive_count, received_at,
                   processed_at, last_error, sensor_output, location_output
            FROM webhook_events {where}
            ORDER BY received_at DESC LIMIT %s
            """,
            params,
        ).fetchall()


def get_event(event_id: int) -> dict[str, Any] | None:
    with connect() as conn:
        return conn.execute(
            """
            SELECT id, source, request_hash, raw_payload, status, attempts, redrive_count,
                   received_at, processed_at, last_error, sensor_output, location_output
            FROM webhook_events WHERE id = %s
            """,
            (event_id,),
        ).fetchone()


def redrive_dead_letter(event_id: int) -> tuple[bool, str | None, int | None]:
    with connect() as conn:
        row = conn.execute(
            """
            UPDATE webhook_events
            SET status = 'pending', attempts = 0, redrive_count = redrive_count + 1,
                available_at = now(), locked_at = NULL, processed_at = NULL,
                sensor_output = NULL, location_output = NULL
            WHERE id = %s AND status = 'dead_letter'
            RETURNING redrive_count
            """,
            (event_id,),
        ).fetchone()
        if row is not None:
            return True, "pending", row["redrive_count"]
        event = conn.execute(
            "SELECT status, redrive_count FROM webhook_events WHERE id = %s",
            (event_id,),
        ).fetchone()
        if event is None:
            return False, None, None
        return False, event["status"], event["redrive_count"]


def process_one() -> bool:
    event = claim_one()
    if event is None:
        return False

    from jsonschema import ValidationError

    from app.adapters import get_source_adapter

    try:
        adapter = get_source_adapter(event["source"])
        if adapter is None:
            mark_failed(
                event["id"],
                event["attempts"],
                f"Unsupported webhook source: {event['source']}",
                retryable=False,
            )
            return True
        adapter.validate(event["raw_payload"])
        output = adapter.transform(event["raw_payload"])
    except ValidationError as exc:
        mark_failed(event["id"], event["attempts"], str(exc.message), retryable=False)
    except (KeyError, TypeError, ValueError) as exc:
        mark_failed(event["id"], event["attempts"], str(exc), retryable=False)
    except Exception as exc:
        logger.exception("Failed to process webhook event %s", event["id"])
        mark_failed(event["id"], event["attempts"], str(exc), retryable=True)
    else:
        try:
            mark_processed(event["id"], output)
        except Exception as exc:
            logger.exception("Could not persist outputs for webhook event %s", event["id"])
            mark_failed(event["id"], event["attempts"], str(exc), retryable=True)
    return True


def worker_loop(stop_event: Any, poll_seconds: float) -> None:
    while not stop_event.is_set():
        try:
            worked = process_one()
        except Exception:
            logger.exception("Webhook worker iteration failed")
            worked = False
        if not worked:
            stop_event.wait(poll_seconds)
