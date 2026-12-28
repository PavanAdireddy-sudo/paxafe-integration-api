import re
from typing import Any

EPOCH_SECONDS_THRESHOLD = 100_000_000_000


def _rounded(value: Any, digits: int) -> float | None:
    if value is None:
        return None
    return round(float(value), digits)


def _timestamp_milliseconds(value: int) -> int:
    if 0 < value < EPOCH_SECONDS_THRESHOLD:
        return value * 1000
    return value


def _address(formatted: str | None) -> dict[str, str | None] | None:
    if not formatted:
        return None

    parts = [part.strip() for part in formatted.split(",")]
    address: dict[str, str | None] = {
        "street": None,
        "locality": None,
        "state": None,
        "country": None,
        "postal_code": None,
        "full_address": formatted,
    }
    if len(parts) == 1:
        return address

    if len(parts) >= 4:
        address["street"] = parts[0] or None
        address["locality"] = parts[1] or None
        region = parts[-2]
        address["country"] = parts[-1] or None
    elif len(parts) == 3:
        address["locality"] = parts[0] or None
        region = parts[1]
        address["country"] = parts[2] or None
    else:
        address["locality"] = parts[0] or None
        region = ""
        address["country"] = parts[1] or None

    postal = re.search(r"\b(\d{5}(?:-\d{4})?)\b", region)
    if postal:
        address["postal_code"] = postal.group(1)
        address["state"] = region[: postal.start()].strip() or None
    else:
        address["state"] = region or None
    return address


def transform_tive(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    device_id = payload["DeviceName"]
    imei = payload["DeviceId"]
    timestamp = _timestamp_milliseconds(payload["EntryTimeEpoch"])
    temperature = payload["Temperature"]
    location = payload["Location"]
    accuracy = location.get("Accuracy") or {}
    accuracy_meters = accuracy.get("Meters")
    method = location.get("LocationMethod")
    source = {"gps": "GPS", "wifi": "WiFi", "cell": "Cellular"}.get(method)

    sensor = {
        "device_id": device_id,
        "device_imei": imei,
        "timestamp": timestamp,
        "provider": "Tive",
        "type": "Active",
        "temperature": _rounded(temperature.get("Celsius"), 2),
        "humidity": _rounded((payload.get("Humidity") or {}).get("Percentage"), 1),
        "light_level": _rounded((payload.get("Light") or {}).get("Lux"), 1),
        "accelerometer": None,
        "tilt": None,
        "box_open": None,
    }
    accelerometer = payload.get("Accelerometer")
    if accelerometer is not None:
        sensor["accelerometer"] = {
            "x": _rounded(accelerometer.get("X"), 3),
            "y": _rounded(accelerometer.get("Y"), 3),
            "z": _rounded(accelerometer.get("Z"), 3),
            "magnitude": _rounded(accelerometer.get("G"), 3),
        }

    formatted_address = location.get("FormattedAddress")
    normalized_location = {
        "device_id": device_id,
        "device_imei": imei,
        "timestamp": timestamp,
        "provider": "Tive",
        "type": "Active",
        "latitude": location["Latitude"],
        "longitude": location["Longitude"],
        "altitude": None,
        "location_accuracy": round(accuracy_meters) if accuracy_meters is not None else None,
        "location_accuracy_category": (
            "High" if accuracy_meters <= 50
            else "Medium" if accuracy_meters <= 500
            else "Low"
        ) if accuracy_meters is not None else None,
        "location_source": source,
        "address": _address(formatted_address),
        "battery_level": (payload.get("Battery") or {}).get("Percentage"),
        "cellular_dbm": _rounded((payload.get("Cellular") or {}).get("Dbm"), 2),
        "cellular_network_type": None,
        "cellular_operator": None,
        "wifi_access_points": location.get("WifiAccessPointUsedCount"),
    }

    return {"sensor": sensor, "location": normalized_location}
