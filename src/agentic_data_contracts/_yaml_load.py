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
    def __init__(self, stream: str) -> None:
        super().__init__(stream)
        self._checked: set[int] = set()

    def flatten_mapping(self, node: MappingNode) -> None:
        # Checked here, before ``super`` folds merged keys in: a key that
        # overrides one brought in by ``<<: *anchor`` is legal YAML, not a
        # repeat. ``flatten_mapping`` reaches every mapping, a merge value
        # included, before it is changed, and it changes the node in place:
        # an anchored merge value reached again through an alias already holds
        # the merged keys, so each node is checked once.
        if id(node) not in self._checked:
            self._checked.add(id(node))
            self._check_unique(node)
        super().flatten_mapping(node)

    def _check_unique(self, node: MappingNode) -> None:
        first: dict[Any, int] = {}
        for key_node, _ in node.value:
            if key_node.tag == _MERGE_TAG:
                continue
            key = self.construct_object(key_node)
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
