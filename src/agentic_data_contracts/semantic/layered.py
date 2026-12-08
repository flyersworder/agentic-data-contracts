"""Several semantic sources merged into one, in list order (``semantic.sources``).

Each layer *adds* entities. Where two layers add the same entity, identical
copies count once, descriptive data is taken from the first layer that has
it, and enforced data that differs is a conflict: a ``ValueError`` naming the
sources. Which fields are which is recorded in the module constants below.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from typing import Any

from agentic_data_contracts.adapters.base import Column, TableSchema
from agentic_data_contracts.semantic.base import (
    ExtensibleSemanticSource,
    MetricDefinition,
    MetricImpact,
    Relationship,
    SemanticSource,
    build_relationship_index,
    fuzzy_search_metrics,
    jsonify_extras,
)

#: Metric fields that define what the metric computes or that validators
#: check. Two sources differing on any of them conflict.
METRIC_COMPARED = (
    "sql_expression",
    "source_model",
    "filters",
    "from_sql",
    "grain",
    "untranslated",
    "sensitivity",
    "decompositions",
    "drill_by",
)
#: Metric fields only shown to the agent or owned by the data team: the first
#: source with a non-default value wins, so a routine stewardship update in one
#: product never forces a conflict resolution.
METRIC_FIRST_WINS = (
    "description",
    "tier",
    "domains",
    "indicator_kind",
    "business_owner",
    "operational_owner",
    "last_reviewed",
)
RELATIONSHIP_COMPARED = ("type", "required_filter", "preferred")
_FLIP = {"many_to_one": "one_to_many", "one_to_many": "many_to_one"}

_IMPACT_COMPARED = tuple(f.name for f in fields(MetricImpact))
_COMPARED_BY_KIND: dict[str, tuple[str, ...]] = {
    "metric": METRIC_COMPARED,
    "relationship": RELATIONSHIP_COMPARED,
    "metric_impact": _IMPACT_COMPARED,
}


@dataclass(frozen=True)
class Layer:
    name: str
    source: SemanticSource
    annotations: Mapping[str, Any] = field(default_factory=dict)
    overlay: bool = False  # loaded in layered mode; its references are checked


@dataclass
class _Conflict[T]:
    """Candidates for one entity that differ on a compared field."""

    kind: str
    key: str
    candidates: list[tuple[str, T]]

    def differing_field(self) -> str:
        _, first = self.candidates[0]
        for name in _COMPARED_BY_KIND[self.kind]:
            if any(
                getattr(v, name) != getattr(first, name) for _, v in self.candidates
            ):
                return name
        raise AssertionError(f"{self.kind} {self.key!r} recorded with no difference")

    def message(self) -> str:
        names = ", ".join(repr(name) for name, _ in self.candidates)
        return (
            f"{self.kind} {self.key!r} is defined differently by sources {names}:"
            f" they differ on {self.differing_field()!r}. Make the definitions"
            " identical, or choose one with `use: <source name>` in a later"
            " source's annotations."
        )


def _is_default(value: Any) -> bool:
    # The defaults of `MetricDefinition` and `Relationship` fields; a source
    # that writes one explicitly is read as not having set the field.
    return value is None or value is False or value == "" or value == []


def _collect[T](
    layers: Sequence[Layer],
    items: Callable[[SemanticSource], Iterable[T]],
    identity: Callable[[T], Hashable],
) -> tuple[dict[Any, list[tuple[str, T]]], dict[Any, int]]:
    """Candidates per identity in layer order, and the layer that first had it."""
    candidates: dict[Any, list[tuple[str, T]]] = {}
    first_layer: dict[Any, int] = {}
    for i, layer in enumerate(layers):
        for item in items(layer.source):
            ident = identity(item)
            candidates.setdefault(ident, []).append((layer.name, item))
            first_layer.setdefault(ident, i)
    return candidates, first_layer


def _conflicts[T](
    kind: str, key: str, candidates: list[tuple[str, T]]
) -> list[_Conflict[T]]:
    compared = _COMPARED_BY_KIND[kind]
    _, first = candidates[0]
    ref = tuple(getattr(first, f) for f in compared)
    if all(tuple(getattr(v, f) for f in compared) == ref for _, v in candidates):
        return []
    return [_Conflict(kind, key, candidates)]


def _pick[T](candidates: list[tuple[str, T]], chosen: str | None) -> tuple[str, T]:
    if chosen is None:
        return candidates[0]
    return next(c for c in candidates if c[0] == chosen)


def _edge_key(r: Relationship) -> str:
    return f"{r.from_} -> {r.to}"


def _orient(r: Relationship, like: Relationship) -> Relationship:
    """*r* read from *like*'s ``from_`` end, so the two compare field by field."""
    if r.from_ == like.from_:
        return r
    return replace(r, from_=r.to, to=r.from_, type=_FLIP.get(r.type, r.type))


def _merge_metric(
    candidates: list[tuple[str, MetricDefinition]],
    winner: tuple[str, MetricDefinition],
) -> tuple[MetricDefinition, dict[str, str]]:
    """The winner's compared fields, plus the first non-default descriptive ones.

    Returns the merged metric and, per non-default field, the source it came
    from.
    """
    winner_name, winner_metric = winner
    provenance = {
        f: winner_name
        for f in METRIC_COMPARED
        if not _is_default(getattr(winner_metric, f))
    }
    updates: dict[str, Any] = {}
    for f in METRIC_FIRST_WINS:
        for name, m in candidates:
            value = getattr(m, f)
            if not _is_default(value):
                updates[f] = value
                provenance[f] = name
                break
    return replace(winner_metric, **updates), provenance


def _merge_relationship(
    candidates: list[tuple[str, Relationship]],
    winner: tuple[str, Relationship],
) -> tuple[Relationship, dict[str, str]]:
    """The winner's compared fields, plus the first non-empty description.

    *candidates* are already oriented like the first one, so the merged edge
    keeps the first source's direction whichever candidate wins.
    """
    winner_name, winner_rel = winner
    provenance = {
        f: winner_name
        for f in RELATIONSHIP_COMPARED
        if not _is_default(getattr(winner_rel, f))
    }
    merged = winner_rel
    for name, r in candidates:
        if r.description:
            merged = replace(merged, description=r.description)
            provenance["description"] = name
            break
    return merged, provenance


def _merge_table(tables: Iterable[TableSchema]) -> TableSchema:
    """Union of columns in first-seen order; the first non-empty text wins."""
    description = ""
    columns: dict[str, Column] = {}
    for t in tables:
        description = description or t.description
        for c in t.columns:
            seen = columns.get(c.name)
            if seen is None:
                columns[c.name] = replace(c)
            else:
                seen.type = seen.type or c.type
                seen.description = seen.description or c.description
    return TableSchema(columns=list(columns.values()), description=description)


def _merge_extras(sources: Iterable[SemanticSource]) -> dict[str, Any]:
    """First wins per key, one level deeper where both values are mappings.

    One level covers Ossie's ``ossie_*: {<model name>: ...}`` sections, where
    two products each contribute their own models.
    """
    merged: dict[str, Any] = {}
    for source in sources:
        if not isinstance(source, ExtensibleSemanticSource):
            continue
        for key, value in source.get_extras().items():
            if key not in merged:
                # Copied, so filling it below never writes into a source.
                merged[key] = dict(value) if isinstance(value, dict) else value
            elif isinstance(merged[key], dict) and isinstance(value, dict):
                for sub_key, sub_value in value.items():
                    merged[key].setdefault(sub_key, sub_value)
    return jsonify_extras(merged, source="LayeredSource")


def _check_layers(layers: Sequence[Layer]) -> None:
    if not layers:
        raise ValueError("LayeredSource needs at least one source")
    seen: set[str] = set()
    for layer in layers:
        if layer.name in seen:
            raise ValueError(f"source name {layer.name!r} is used more than once")
        seen.add(layer.name)
    if layers[0].annotations:
        raise ValueError(
            f"source {layers[0].name!r} carries annotations but is the first"
            " source: there is nothing earlier to annotate"
        )


class LayeredSource:
    """Several semantic sources merged into one, earlier sources first.

    Implements ``SemanticSource`` and ``ExtensibleSemanticSource``.
    """

    def __init__(self, layers: Sequence[Layer]) -> None:
        _check_layers(layers)
        self._layers = list(layers)

        metric_cands, metric_first = _collect(
            layers, lambda s: s.get_metrics(), lambda m: m.name
        )
        rel_cands, rel_first = _collect(
            layers,
            lambda s: s.get_relationships(),
            lambda r: frozenset((r.from_, r.to)),
        )
        rel_cands = {
            ends: [(name, _orient(r, cands[0][1])) for name, r in cands]
            for ends, cands in rel_cands.items()
        }
        impact_cands, impact_first = _collect(
            layers,
            lambda s: s.get_metric_impacts(),
            lambda i: (i.from_metric, i.to_metric),
        )

        conflicts: list[_Conflict[Any]] = []
        for name, cands in metric_cands.items():
            conflicts += _conflicts("metric", name, cands)
        for cands in rel_cands.values():
            conflicts += _conflicts("relationship", _edge_key(cands[0][1]), cands)
        for (from_m, to_m), cands in impact_cands.items():
            conflicts += _conflicts("metric_impact", f"{from_m} -> {to_m}", cands)

        # The one place a conflict gets resolved: (kind, key) -> the source
        # whose definition wins. Nothing fills it yet, so every conflict stands.
        choices: dict[tuple[str, str], str] = {}
        unresolved = [c for c in conflicts if (c.kind, c.key) not in choices]
        if unresolved:
            raise ValueError("\n".join(c.message() for c in unresolved))

        # (kind, key, field) -> the source that supplied a non-default value,
        # and (kind, key) -> index of the first layer with the entity. Keys
        # are a metric's name, an edge as "from -> to" in its merged
        # orientation, a metric impact as "from -> to", a table as
        # "schema.table".
        self._provenance: dict[tuple[str, str, str], str] = {}
        self._first_layer: dict[tuple[str, str], int] = {}

        self._metrics: dict[str, MetricDefinition] = {}
        for name, cands in metric_cands.items():
            winner = _pick(cands, choices.get(("metric", name)))
            merged, prov = _merge_metric(cands, winner)
            self._metrics[name] = merged
            self._record("metric", name, metric_first[name], prov)

        self._relationships: dict[frozenset[str], Relationship] = {}
        for ends, cands in rel_cands.items():
            key = _edge_key(cands[0][1])
            winner = _pick(cands, choices.get(("relationship", key)))
            merged_rel, prov = _merge_relationship(cands, winner)
            self._relationships[ends] = merged_rel
            self._record("relationship", key, rel_first[ends], prov)

        self._metric_impacts: list[MetricImpact] = []
        for (from_m, to_m), cands in impact_cands.items():
            key = f"{from_m} -> {to_m}"
            _, impact = _pick(cands, choices.get(("metric_impact", key)))
            self._metric_impacts.append(impact)
            self._record("metric_impact", key, impact_first[(from_m, to_m)], {})

        table_cands, table_first = _collect(
            layers, lambda s: s.get_table_schemas().items(), lambda kv: kv[0]
        )
        self._tables: dict[str, TableSchema] = {}
        for key, cands in table_cands.items():
            self._tables[key] = _merge_table(t for _, (_, t) in cands)
            self._record("table", key, table_first[key], {})

        self._extras = _merge_extras(layer.source for layer in layers)
        self._rel_index = build_relationship_index(list(self._relationships.values()))

    def _record(
        self, kind: str, key: str, first_layer: int, provenance: dict[str, str]
    ) -> None:
        self._first_layer[(kind, key)] = first_layer
        for f, source_name in provenance.items():
            self._provenance[(kind, key, f)] = source_name

    def get_metrics(self) -> list[MetricDefinition]:
        return list(self._metrics.values())

    def get_metric(self, name: str) -> MetricDefinition | None:
        return self._metrics.get(name)

    def search_metrics(self, query: str) -> list[MetricDefinition]:
        return fuzzy_search_metrics(self.get_metrics(), self.get_metric, query)

    def get_relationships(self) -> list[Relationship]:
        return list(self._relationships.values())

    def get_relationships_for_table(self, table: str) -> list[Relationship]:
        return list(self._rel_index.get(table, []))

    def get_table_schema(self, schema: str, table: str) -> TableSchema | None:
        return self._tables.get(f"{schema}.{table}")

    def get_table_schemas(self) -> dict[str, TableSchema]:
        return dict(self._tables)

    def get_metric_impacts(self) -> list[MetricImpact]:
        return list(self._metric_impacts)

    def get_extras(self) -> dict[str, Any]:
        """The sources' extras merged: first wins, one level into mappings.

        Shallow copy, consistent with ``get_metrics`` and ``get_relationships``.
        """
        return dict(self._extras)
