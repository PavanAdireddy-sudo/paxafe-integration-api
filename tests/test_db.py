import json
from pathlib import Path

from app import db, transform


def test_output_persistence_failure_is_scheduled_for_retry(monkeypatch):
    payload = json.loads(
        (Path(__file__).resolve().parents[1] / "sample-tive-payloads.json").read_text()
    )["payloads"][0]["payload"]
    monkeypatch.setattr(
        db,
        "claim_one",
        lambda: {"id": 73, "source": "tive", "raw_payload": payload, "attempts": 2},
    )

    def fail_to_persist(_event_id, _output):
        raise RuntimeError("temporary output write failure")

    failures = []
    monkeypatch.setattr(db, "mark_processed", fail_to_persist)
    monkeypatch.setattr(db, "mark_failed", lambda *args, **kwargs: failures.append((args, kwargs)))
    monkeypatch.setattr(transform, "transform_tive", lambda _payload: {"sensor": {}, "location": {}})

    assert db.process_one()
    assert failures == [
        ((73, 2, "temporary output write failure"), {"retryable": True})
    ]


def test_unknown_source_is_dead_lettered_without_retry(monkeypatch):
    monkeypatch.setattr(
        db,
        "claim_one",
        lambda: {
            "id": 81,
            "source": "unknown-device-cloud",
            "raw_payload": {},
            "attempts": 1,
        },
    )
    failures = []
    monkeypatch.setattr(db, "mark_failed", lambda *args, **kwargs: failures.append((args, kwargs)))

    assert db.process_one()
    assert failures == [
        (
            (81, 1, "Unsupported webhook source: unknown-device-cloud"),
            {"retryable": False},
        )
    ]
