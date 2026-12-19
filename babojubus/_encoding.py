import json
from typing import Any


MAX_TASK_BYTES = 2 * 1024 * 1024
MAX_WORK_REQUEST_BYTES = 12 * MAX_TASK_BYTES + 512 * 1024
MAX_WORK_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_WORK_ERROR_BYTES = 16 * 1024


class DuplicateJsonKeyError(ValueError):
    """Raised when a JSON object repeats a key during unique-key parsing."""


def bounded_utf8(value: object, *, max_bytes: int | None = None) -> bool:
    """Return whether value is UTF-8 encodable text within an optional byte limit."""
    if not isinstance(value, str):
        return False
    try:
        size = len(value.encode("utf-8"))
    except UnicodeError:
        return False
    return max_bytes is None or size <= max_bytes


def encoded(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def load_unique_json(text: str, *, document: str) -> Any:
    def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                displayed_key = ascii(key) if key and not key.isprintable() else key
                raise DuplicateJsonKeyError(f"{document} contains duplicate JSON key: {displayed_key}")
            result[key] = value
        return result

    return json.loads(text, object_pairs_hook=unique_object)
