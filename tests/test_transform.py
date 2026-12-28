import json
from pathlib import Path

from jsonschema import Draft7Validator, FormatChecker

from app.transform import transform_tive

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = json.loads((ROOT / "sample-tive-payloads.json").read_text())["payloads"]
SCHEMA = json.loads((ROOT / "tive-incoming-schema.json").read_text())


def test_transforms_sample_to_paxafe_shapes():
    payload = SAMPLES[0]["payload"]
    output = transform_tive(payload)

    assert set(output) == {"sensor", "location"}
    assert output["sensor"]["temperature"] == 10.08
    assert output["sensor"]["accelerometer"] == {
        "x": -0.562,
        "y": -0.438,
        "z": 0.688,
        "magnitude": 0.99,
    }
    assert output["location"]["location_accuracy_category"] == "High"
    assert output["location"]["location_source"] == "WiFi"
    assert output["location"]["address"]["locality"] == "Bronx"
    assert output["location"]["address"]["postal_code"] == "10474"
    for name, schema_file in (
        ("sensor", "px-sensor-schema.json"),
        ("location", "px-location-schema.json"),
    ):
        schema = json.loads((ROOT / schema_file).read_text())
        Draft7Validator(schema, format_checker=FormatChecker()).validate(output[name])


def test_all_schema_valid_samples_produce_schema_valid_outputs():
    input_validator = Draft7Validator(SCHEMA, format_checker=FormatChecker())
    output_validators = {
        name: Draft7Validator(
            json.loads((ROOT / schema_file).read_text()),
            format_checker=FormatChecker(),
        )
        for name, schema_file in (
            ("sensor", "px-sensor-schema.json"),
            ("location", "px-location-schema.json"),
        )
    }

    for item in SAMPLES:
        payload = item["payload"]
        if not input_validator.is_valid(payload):
            continue
        output = transform_tive(payload)
        for name, validator in output_validators.items():
            validator.validate(output[name])


def test_transform_preserves_null_sensor_values_and_location_fields():
    payload = SAMPLES[10]["payload"]
    output = transform_tive(payload)

    assert output["sensor"]["humidity"] is None
    assert output["sensor"]["accelerometer"] is None
    assert output["location"]["location_accuracy"] is None
    assert output["location"]["location_source"] is None


def test_seconds_epoch_is_normalized_to_milliseconds():
    payload = SAMPLES[5]["payload"]

    output = transform_tive(payload)

    assert output["sensor"]["timestamp"] == 1739561246000
    assert output["location"]["timestamp"] == 1739561246000


def test_invalid_sample_coordinates_fail_input_schema_validation():
    invalid_payload = SAMPLES[1]["payload"]

    errors = list(Draft7Validator(SCHEMA, format_checker=FormatChecker()).iter_errors(invalid_payload))

    assert any(error.json_path.endswith("Latitude") for error in errors)
