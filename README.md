# PAXAFE Integration API

A Python/FastAPI webhook service that durably accepts provider payloads in PostgreSQL, acknowledges them, and processes them in the background into PAXAFE sensor and location documents.

**Current provider support:** Tive only. Each provider has its own public webhook path; persistence, queueing, retries, and event inspection are shared. The normalized outputs are stored in PostgreSQL—they are not currently forwarded to a PAXAFE API.

## Demonstration at a glance

```text
Tive sender
    |
    | POST /api/webhook/tive + X-API-Key
    v
Validate JSON syntax / enforce body limit
    |
    v
Persist source + raw JSON + deduplication key in PostgreSQL
    |
    +---- HTTP 200 with event_id (only after commit)
    |
    v
Background worker claims row (FOR UPDATE SKIP LOCKED)
    |
    +---- Tive adapter validates and transforms -> processed + PAXAFE outputs
    |
    +---- Invalid payload -> dead_letter + validation error
    |
    +---- Retryable failure -> backoff and retry -> dead_letter at attempt limit
```

The webhook response is an intake acknowledgment, not a processing result. Poll the event API to see the final status and transformed output.

## Run locally

Requires Docker and Docker Compose. From the project directory:

```sh
docker-compose up --build -d
docker-compose ps
curl -i http://localhost:8000/health
```

The API listens on port 8000. PostgreSQL data is kept in the `postgres_data` volume. The local development API key is `local-dev-key`; it is set in `docker-compose.yml` and must not be used in production.

To stop the containers while retaining database data:

```sh
docker-compose down
```

`docker-compose down -v` also deletes the database volume and its data.

## Run the supplied sample set

[`sample-tive-payloads.json`](./sample-tive-payloads.json) is a test-fixture wrapper: each request body is inside `payloads[].payload`. Do **not** POST the entire file as one webhook. The following standard-library Python script sends each sample separately, then polls until each event is processed or dead-lettered:

```sh
python3 - <<'PY'
import json
import time
import urllib.request
from pathlib import Path

base_url = "http://localhost:8000"
api_key = "local-dev-key"
headers = {"X-API-Key": api_key, "Content-Type": "application/json"}
samples = json.loads(Path("sample-tive-payloads.json").read_text())["payloads"]
submitted = []

def get_json(path):
    request = urllib.request.Request(
        base_url + path,
        headers={"X-API-Key": api_key},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())

for sample in samples:
    request = urllib.request.Request(
        base_url + "/api/webhook/tive",
        data=json.dumps(sample["payload"]).encode(),
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        acknowledgement = json.loads(response.read())
    submitted.append((sample["name"], acknowledgement["event_id"]))
    print(
        f"HTTP 200 | {sample['name']} | event={acknowledgement['event_id']} "
        f"| {acknowledgement['status']}"
    )

deadline = time.monotonic() + 30
events = {}
while time.monotonic() < deadline:
    events = {
        event_id: get_json(f"/api/events/{event_id}")
        for _, event_id in submitted
    }
    if all(event["status"] in {"processed", "dead_letter"} for event in events.values()):
        break
    time.sleep(0.25)
else:
    raise SystemExit("Timed out waiting for background processing; inspect API logs.")

print("\nFinal processing results:")
for name, event_id in submitted:
    event = events[event_id]
    print(f"{event['status']:12} | event={event_id} | {name}")
    if event["status"] == "dead_letter":
        print(f"             | reason: {event['last_error']}")
PY
```

Expected behavior:

- Valid readings become `processed` and have `sensor_output` and `location_output`.
- The fixtures with out-of-range coordinates, missing required `DeviceId`, or numeric strings where the schema requires numbers are accepted at intake, then become `dead_letter`.
- Running the script more than once may report `duplicate` and reuse an existing event ID. Exact payloads are intentionally not processed twice.

## Send a single webhook

```sh
curl -i http://localhost:8000/api/webhook/tive \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: local-dev-key' \
  --data-binary @/path/to/tive-payload.json
```

Successful durable intake returns HTTP 200, for example:

```json
{
  "event_id": 42,
  "source": "tive",
  "status": "accepted",
  "duplicate": false
}
```

The event ID is database-assigned and will differ. An identical repeat returns HTTP 200 with `"status": "duplicate"` and the original ID.

## Inspect events and outputs

List the most recent Tive events:

```sh
curl 'http://localhost:8000/api/events?source=tive&limit=100' \
  -H 'X-API-Key: local-dev-key'
```

Filter to the dead-letter queue:

```sh
curl 'http://localhost:8000/api/events?source=tive&status=dead_letter' \
  -H 'X-API-Key: local-dev-key'
```

Get one complete event, including the raw input, outputs, attempts, and latest error:

```sh
curl 'http://localhost:8000/api/events/42' \
  -H 'X-API-Key: local-dev-key'
```

List responses include status, source, attempts, errors, and any outputs. The event-detail response also includes `raw_payload`. Event details may contain sensitive shipment/device information; keep the API key private.

For a processed reading, the detail response contains PAXAFE documents resembling:

```json
{
  "source": "tive",
  "status": "processed",
  "sensor_output": {
    "device_id": "A571992",
    "device_imei": "863257063350583",
    "timestamp": 1739215646000,
    "provider": "Tive",
    "type": "Active",
    "temperature": 10.08,
    "humidity": 38.7,
    "light_level": 0.0
  },
  "location_output": {
    "device_id": "A571992",
    "device_imei": "863257063350583",
    "timestamp": 1739215646000,
    "provider": "Tive",
    "type": "Active",
    "latitude": 40.810562,
    "longitude": -73.879285,
    "location_accuracy": 23,
    "location_accuracy_category": "High",
    "location_source": "WiFi"
  }
}
```

The actual response also includes the event ID, raw input, timestamps, attempts, and other optional output fields.

## Retry and DLQ behavior

Workers claim rows using PostgreSQL `FOR UPDATE SKIP LOCKED`, which permits multiple service instances to share work. Claims have a two-minute lease so another worker can recover work after a process crash.

- Schema-invalid payloads are permanent failures and enter `dead_letter` after one attempt.
- Unexpected processing/output-persistence failures retry with exponential delays of 1, 2, 4, 8 seconds, capped at 300 seconds.
- `MAX_ATTEMPTS` defaults to 5 total attempts. Exhausted events enter `dead_letter`; exhausted stale leases are also moved there.

Manually redrive a dead-lettered event:

```sh
curl -i -X POST 'http://localhost:8000/api/events/42/retry' \
  -H 'X-API-Key: local-dev-key'
```

This returns HTTP 202, resets the current attempt count, clears previous outputs, and increments `redrive_count`. It retries the stored payload unchanged. A permanently invalid payload will therefore return to the DLQ; correct the source data and submit the corrected payload as a new event. Redrive requests for non-DLQ events return 409, and unknown IDs return 404.

## Routes and response codes

| Route | Purpose |
|---|---|
| `GET /health` | Liveness check; does not verify Postgres connectivity |
| `POST /api/webhook/tive` | Durable Tive intake |
| `GET /api/events` | List/filter events (`source`, `status`, `limit`) |
| `GET /api/events/{event_id}` | Event detail including original payload |
| `POST /api/events/{event_id}/retry` | Redrive a dead-lettered event |

Webhook responses: `200` after durable persistence (including duplicates), `400` for invalid JSON, `401` for an invalid API key, `413` when the body exceeds the configured limit, and `503` if durable persistence fails. An unknown provider path returns `404`.

## Source-specific route design

There is no generic webhook URL or caller-selected `X-Source` header. The URL determines the source, and source is included in the idempotency key `(source, SHA-256(canonical JSON))`. Thus identical JSON from different providers cannot collide.

Only `/api/webhook/tive` is currently registered. To add another provider:

1. Define a provider adapter with `validate()` and `transform()` in `app/adapters.py`, and register it in `SOURCE_ADAPTERS`.
2. Add an explicit provider route in `app/main.py` that invokes the shared persistence handler with that route's fixed source name.
3. Add that provider's required authentication/signature verification in its route wrapper.
4. Add schema, transformation, route, and end-to-end tests.

The current deployment uses one `API_KEY` for the Tive webhook and event-management endpoints. A provider with a different signature or credential scheme needs route-specific verification before production use.

## Tive-to-PAXAFE mapping

The Tive adapter validates against `tive-incoming-schema.json`. It produces objects conforming to `px-sensor-schema.json` and `px-location-schema.json`:

- `DeviceName` -> `device_id`; `DeviceId` -> `device_imei`.
- Temperature, humidity, light, acceleration, and cellular values are rounded to the PAXAFE schema precision. Probe temperature is not emitted because the provided sensor schema has no probe-temperature field.
- GPS/WiFi/cell map to GPS/WiFi/Cellular. Accuracy categories are High at <=50m, Medium at <=500m, and Low above 500m.
- `FormattedAddress` is retained as `full_address`; parsed address components are best-effort.
- `EntryTimeEpoch` is emitted in milliseconds. Values from 1 through 99,999,999,999 are treated as Unix seconds and multiplied by 1,000; zero and larger values are left unchanged. This accommodates the seconds-based Biologics fixture. Very early millisecond timestamps are ambiguous under this heuristic.

## Configuration and deployment

| Environment variable | Default | Purpose |
|---|---:|---|
| `DATABASE_URL` | required | PostgreSQL connection URL |
| `API_KEY` | required | Shared API key |
| `MAX_WEBHOOK_BODY_BYTES` | `1048576` | Maximum request body size |
| `MAX_ATTEMPTS` | `5` | Maximum total processing attempts |
| `WORKER_POLL_SECONDS` | `1` | Worker idle polling interval |
| `PORT` | `8000` | HTTP listener port; Render provides this |

For Render, create a Docker Web Service and a Render PostgreSQL database. Configure `DATABASE_URL` with the database's Internal URL and set a strong `API_KEY`; do not use the local development key. Keep the service and database in the same region and use persistent Postgres storage. Database tables/indexes are initialized at service startup, and existing rows are migrated with source `tive`.

## Tests

```sh
python3 -m pip install -r requirements.txt
python3 -m pytest -q
```
