import json
from pathlib import Path

from fastapi.testclient import TestClient

from app import db, main


def _prepare_app(monkeypatch):
    monkeypatch.setenv("API_KEY", "test-key")
    monkeypatch.setattr(db, "initialize", lambda: None)
    monkeypatch.setattr(db, "worker_loop", lambda *_args: None)


def test_webhook_persists_before_acknowledging_and_reports_duplicate(monkeypatch):
    payload = json.loads(
        (Path(__file__).resolve().parents[1] / "sample-tive-payloads.json").read_text()
    )["payloads"][0]["payload"]
    persisted = []
    records = {}
    _prepare_app(monkeypatch)

    def persist(source, request_hash, request_payload):
        persisted.append((source, request_hash, request_payload))
        key = (source, request_hash)
        if key in records:
            return records[key], True
        event_id = len(records) + 42
        records[key] = event_id
        return event_id, False

    monkeypatch.setattr(db, "persist", persist)
    with TestClient(main.app) as client:
        first = client.post(
            "/api/webhook/tive",
            json=payload,
            headers={"X-API-Key": "test-key"},
        )
        second = client.post(
            "/api/webhook/tive",
            json=payload,
            headers={"X-API-Key": "test-key"},
        )
        malformed = client.post(
            "/api/webhook/tive",
            json=["not", "an", "object"],
            headers={"X-API-Key": "test-key"},
        )
        other_source = client.post(
            "/api/webhook/other",
            json=payload,
            headers={"X-API-Key": "test-key"},
        )
        generic_endpoint = client.post(
            "/api/webhook",
            json=payload,
            headers={"X-API-Key": "test-key"},
        )

    assert first.status_code == 200
    assert first.json() == {
        "event_id": 42,
        "source": "tive",
        "status": "accepted",
        "duplicate": False,
    }
    assert second.status_code == 200
    assert second.json() == {
        "event_id": 42,
        "source": "tive",
        "status": "duplicate",
        "duplicate": True,
    }
    assert malformed.status_code == 200
    assert other_source.status_code == 404
    assert generic_endpoint.status_code == 404
    assert len(persisted) == 3
    assert persisted[0][0] == persisted[1][0] == "tive"
    assert persisted[0][2] == payload
    assert persisted[1][2] == payload
    assert persisted[2][2] == ["not", "an", "object"]
    assert persisted[0][1] == persisted[1][1]


def test_webhook_rejects_payloads_over_configured_limit(monkeypatch):
    _prepare_app(monkeypatch)
    monkeypatch.setattr(main, "MAX_WEBHOOK_BODY_BYTES", 5)
    monkeypatch.setattr(
        db,
        "persist",
        lambda *_args: (_ for _ in ()).throw(AssertionError("oversize body was persisted")),
    )

    with TestClient(main.app) as client:
        response = client.post(
            "/api/webhook/tive",
            content=b'{"too":"large"}',
            headers={
                "X-API-Key": "test-key",
                "Content-Type": "application/json",
            },
        )

    assert response.status_code == 413


def test_webhook_rejects_invalid_numbers_and_duplicate_keys(monkeypatch):
    _prepare_app(monkeypatch)
    monkeypatch.setattr(
        db,
        "persist",
        lambda *_args: (_ for _ in ()).throw(AssertionError("invalid JSON was persisted")),
    )

    with TestClient(main.app) as client:
        responses = [
            client.post(
                "/api/webhook/tive",
                content=body,
                headers={
                    "X-API-Key": "test-key",
                    "Content-Type": "application/json",
                },
            )
            for body in (
                b'{"value": NaN}',
                b'{"value": 1e9999}',
                b'{"value": 1, "value": 2}',
            )
        ]

    assert all(response.status_code == 400 for response in responses)


def test_dead_letter_event_can_be_inspected_and_redriven(monkeypatch):
    _prepare_app(monkeypatch)
    monkeypatch.setattr(
        db,
        "get_event",
        lambda event_id: {
            "id": event_id,
            "raw_payload": {"original": True},
            "status": "dead_letter",
            "attempts": 5,
        },
    )
    monkeypatch.setattr(db, "redrive_dead_letter", lambda _event_id: (True, "pending", 1))

    with TestClient(main.app) as client:
        detail = client.get("/api/events/42", headers={"X-API-Key": "test-key"})
        retry = client.post("/api/events/42/retry", headers={"X-API-Key": "test-key"})

    assert detail.status_code == 200
    assert detail.json()["raw_payload"] == {"original": True}
    assert retry.status_code == 202
    assert retry.json() == {
        "event_id": 42,
        "status": "pending",
        "attempts": 0,
        "redrive_count": 1,
    }
