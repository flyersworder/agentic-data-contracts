"""Read JSON without silently discarding an earlier value for a repeated key."""

import json
from typing import Any


class DuplicateKeyError(ValueError):
    """A key occurs more than once in a single JSON object."""


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise DuplicateKeyError(f"duplicate key {key!r}")
        result[key] = value
    return result


def load_json(text: str) -> Any:
    return json.loads(text, object_pairs_hook=_unique_object)
