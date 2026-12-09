"""The one YAML loader the library reads contracts and semantic sources with.

PyYAML keeps the last value of a repeated mapping key and raises nothing, so
an earlier ``required_filter``, or a whole ``metrics`` section, vanished before
any validation saw it (#180). This loader is ``yaml.SafeLoader`` with one
change: a repeated key is a ``ConstructorError``, naming the key and both
lines. That is a ``yaml.YAMLError``, so a semantic source with one fails closed
as ``SemanticSourceUnavailableError``, as a malformed source already does.
"""

from __future__ import annotations

from typing import Any

import yaml
from yaml.constructor import ConstructorError
from yaml.nodes import MappingNode

_MERGE_TAG = "tag:yaml.org,2002:merge"


class _UniqueKeyLoader(yaml.SafeLoader):
    def construct_mapping(self, node: MappingNode, deep: bool = False) -> Any:
        # Checked before ``flatten_mapping`` folds merged keys in: a key that
        # overrides one brought in by ``<<: *anchor`` is legal YAML, not a
        # repeat.
        first: dict[Any, int] = {}
        for key_node, _ in node.value:
            if key_node.tag == _MERGE_TAG:
                continue
            key = self.construct_object(key_node, deep=deep)
            try:
                line = first.get(key)
            except TypeError:
                continue  # unhashable: the base class names that error
            if line is not None:
                raise ConstructorError(
                    "while constructing a mapping",
                    node.start_mark,
                    f"found duplicate key {key!r} (first at line {line});"
                    " YAML would keep only the last value",
                    key_node.start_mark,
                )
            first[key] = key_node.start_mark.line + 1
        return super().construct_mapping(node, deep=deep)


def load_yaml(text: str, *, name: str | None = None) -> Any:
    """``yaml.safe_load`` that rejects a repeated mapping key.

    *name*, usually the file path, is what error marks call the document.
    """
    loader = _UniqueKeyLoader(text)
    if name is not None:
        loader.name = name
    try:
        return loader.get_single_data()
    finally:
        loader.dispose()
