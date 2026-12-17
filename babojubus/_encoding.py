import json
from typing import Any


MAX_TASK_BYTES = 2 * 1024 * 1024


class DuplicateJsonKeyError(ValueError):
    """Raised when a JSON object repeats a key during unique-key parsing."""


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
