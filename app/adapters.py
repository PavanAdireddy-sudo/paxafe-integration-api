import json
from pathlib import Path
from typing import Any, Protocol

from jsonschema import Draft7Validator, FormatChecker

from app.transform import transform_tive


class SourceAdapter(Protocol):
    def validate(self, payload: Any) -> None: ...

    def transform(self, payload: dict[str, Any]) -> dict[str, dict[str, Any]]: ...


class TiveAdapter:
    def __init__(self) -> None:
        schema_path = Path(__file__).resolve().parent.parent / "tive-incoming-schema.json"
        schema = json.loads(schema_path.read_text())
        Draft7Validator.check_schema(schema)
        self._validator = Draft7Validator(schema, format_checker=FormatChecker())

    def validate(self, payload: Any) -> None:
        self._validator.validate(payload)

    def transform(self, payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
        return transform_tive(payload)


SOURCE_ADAPTERS: dict[str, SourceAdapter] = {
    "tive": TiveAdapter(),
}


def get_source_adapter(source: str) -> SourceAdapter | None:
    return SOURCE_ADAPTERS.get(source)
