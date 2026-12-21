"""Several semantic sources merged into one, in list order (``semantic.sources``).

Each layer *adds* entities. Where two layers add the same entity, identical
copies count once, descriptive data is taken from the first layer that has
it, and enforced data that differs is a conflict: a ``ValueError`` naming the
sources. Which fields are which is recorded in the module constants below.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Hashable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from agentic_data_contracts.adapters.base import Column, TableSchema
from agentic_data_contracts.semantic.base import (
    ExtensibleSemanticSource,
    MetricDefinition,
    MetricImpact,
    Relationship,
    SemanticSource,
    _apply_convention_default,
    _DecompositionCycleError,
    build_relationship_index,
    fuzzy_search_metrics,
    jsonify_extras,
    require_text,
    validate_decompositions,
    validate_drill_by,
    validate_sensitivity,
)
from agentic_data_contracts.semantic.yaml_source import (
    YamlSource,
    _check_metric_keys,
    _parse_metric,
)

logger = logging.getLogger(__name__)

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
#: The two endpoints identify an edge, in either direction, so they are never
#: compared.
RELATIONSHIP_IDENTITY = ("from_", "to")
RELATIONSHIP_COMPARED = ("type", "required_filter", "preferred")
RELATIONSHIP_FIRST_WINS = ("description",)
_FLIP = {"many_to_one": "one_to_many", "one_to_many": "many_to_one"}

#: Fields a later source's ``annotations`` may fill on an earlier entity. An
#: annotation adds what the agent needs; it never changes what a metric
#: computes or which rows a join returns.
METRIC_ANNOTATABLE = (
    "domains",
    "tier",
    "indicator_kind",
    "decompositions",
    "drill_by",
    "sensitivity",
)
RELATIONSHIP_ANNOTATABLE = ("required_filter", "preferred")
#: Fields that define the metric (or, for ``type``, the join). Annotating one
#: is refused with a pointer at ``use``: the overlay adds its own definition
#: and chooses it, so the change is a visible conflict resolution.
METRIC_DEFINITIONAL = (
    "sql_expression",
    "source_model",
    "filters",
    "from_sql",
    "grain",
    "untranslated",
)
_RELATIONSHIP_DEFINITIONAL = ("type",)
# Keys an annotation entry reads besides the annotatable fields: `notes`
# appends to the description, `use` chooses a conflict's winner, and
# `from`/`to` name an edge or impact.
_METRIC_RESERVED = ("notes", "use")
_RELATIONSHIP_RESERVED = ("from", "to", "notes", "use")
_IMPACT_ANNOTATION_KEYS = ("from", "to", "use")

#: Compared fields whose value a losing candidate may set and a `use` would
#: discard, since it takes the winner's whole definition. `LayeredSource` warns
#: when the merged value lacks the loser's: if the winner left the field unset
#: the overlay can annotate it back; if not, only a different choice keeps it.
_DROP_WARNED_BY_KIND: dict[str, tuple[str, ...]] = {
    "metric": ("sensitivity", "decompositions", "drill_by"),
    "relationship": ("required_filter", "preferred"),
}

#: A metric impact's two endpoints identify it, so they are never compared.
#: `direction` and `confidence` change what the agent concludes, so a
#: difference conflicts; the rest is the data team's stewardship text, first
#: source wins silently, as a metric's description does.
IMPACT_IDENTITY = ("from_metric", "to_metric")
IMPACT_COMPARED = ("direction", "confidence")
IMPACT_FIRST_WINS = ("evidence", "description", "last_reviewed")
_COMPARED_BY_KIND: dict[str, tuple[str, ...]] = {
    "metric": METRIC_COMPARED,
    "relationship": RELATIONSHIP_COMPARED,
    "metric_impact": IMPACT_COMPARED,
}


@dataclass(frozen=True)
class Layer:
    name: str
    source: SemanticSource
    # None: the source has no `annotations` block. A mapping, even empty, is
    # one, which is an error on the first layer.
    annotations: Mapping[str, Any] | None = None
    overlay: bool = False  # loaded in layered mode; its references are checked


@dataclass
class _Conflict[T]:
    """Candidates for one entity that differ on a compared field."""

    kind: str
    key: str
    candidates: list[tuple[str, T]]

    def differing_fields(self) -> str:
        """Every compared field the candidates differ on, quoted, in field order.

        All of them, not the first: choosing one source takes its whole
        definition, so the author must see everything the choice discards.
        """
        _, first = self.candidates[0]
        names = [
            name
            for name in _COMPARED_BY_KIND[self.kind]
            if any(getattr(v, name) != getattr(first, name) for _, v in self.candidates)
        ]
        if not names:
            raise AssertionError(
                f"{self.kind} {self.key!r} recorded with no difference"
            )
        return ", ".join(repr(name) for name in names)

    def sources(self) -> list[str]:
        """The candidates' source names in layer order, each once."""
        return list(dict.fromkeys(name for name, _ in self.candidates))

    def message(self) -> str:
        sources = self.sources()
        names = ", ".join(repr(name) for name in sources)
        # The placement `_resolve_uses` enforces: the last candidate's source
        # (an explicit override, where the overlay is a candidate itself) or
        # any source after it.
        return (
            f"{self.kind} {self.key!r} is defined differently by sources {names}:"
            f" they differ on {self.differing_fields()}. Make the definitions"
            " identical, or choose one: add `use: <source name>` for it under"
            f" `annotations` in source {sources[-1]!r} or a source listed after"
            " it."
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


def _differs[T](kind: str, candidates: list[tuple[str, T]]) -> bool:
    compared = _COMPARED_BY_KIND[kind]
    _, first = candidates[0]
    ref = tuple(getattr(first, f) for f in compared)
    return any(tuple(getattr(v, f) for f in compared) != ref for _, v in candidates)


def _conflict[T](
    kind: str, key: str, candidates: list[tuple[str, T]]
) -> _Conflict[T] | None:
    """The conflict among *candidates*, or None when they agree.

    Copies from one source must agree among themselves first: `use` names a
    source, so it cannot choose between two copies inside the same one.
    """
    by_source: dict[str, list[tuple[str, T]]] = {}
    for name, item in candidates:
        by_source.setdefault(name, []).append((name, item))
    for name, own in by_source.items():
        if _differs(kind, own):
            field_names = _Conflict(kind, key, own).differing_fields()
            raise ValueError(
                f"{kind} {key!r} is declared twice, differently, within source"
                f" {name!r}: the copies differ on {field_names}. `use` names a"
                " source, so it cannot choose between them; remove one."
            )
    if not _differs(kind, candidates):
        return None
    return _Conflict(kind, key, candidates)


def _pick[T](candidates: list[tuple[str, T]], use: _Use | None) -> tuple[str, T]:
    if use is None:
        return candidates[0]
    return next(c for c in candidates if c[0] == use.chosen)


@dataclass(frozen=True)
class _Dropped:
    """A guarded field whose losing candidates set a value a `use` may discard.

    Whether it was discarded is decided against the merged value once the
    annotations have applied (`lost`), since an annotation can restore it.
    """

    kind: str
    key: str
    field_name: str
    losers: tuple[tuple[str, Any], ...]  # (source, its non-default value)
    use: _Use
    winner_set: bool  # the chosen definition set the field itself

    def lost(self, final: Any) -> list[str]:
        """The losing sources whose value *final*, the merged value, lacks."""
        return list(
            dict.fromkeys(
                name
                for name, value in self.losers
                if not _keeps(self.field_name, final, value)
            )
        )

    def message(self, losers: Sequence[str], final: Any) -> str:
        noun = "source" if len(losers) == 1 else "sources"
        names = ", ".join(repr(n) for n in losers)
        chosen, resolver = self.use.chosen, self.use.source
        head = (
            f"{self.kind} {self.key!r}: `use: {chosen!r}` in source"
            f" {resolver!r} takes the definition from source {chosen!r}"
        )
        if not self.winner_set and not _is_default(final):
            # The overlay's own annotation filled the field, with a value that
            # lacks the loser's: the annotation exists, so change its value.
            return (
                f"{head}, which leaves {self.field_name!r} unset, but an"
                f" annotation in source {resolver!r} set a different value, so"
                f" the value set by {noun} {names} is dropped. To keep it,"
                f" change the value of the {self.field_name!r} annotation in"
                f" source {resolver!r} to carry it."
            )
        if not self.winner_set:
            return (
                f"{head}, which leaves {self.field_name!r} unset, so the value"
                f" set by {noun} {names} is dropped. To keep it, annotate"
                f" {self.field_name!r} on this {self.kind} under `annotations`"
                f" in source {resolver!r}, beside the `use`: an annotation fills"
                " a field the chosen definition left unset."
            )
        # An annotation fills only an unset field, so it cannot help here.
        if chosen == resolver:
            remedy = (
                f"change {self.field_name!r} in source {chosen!r}, the chosen"
                " definition, to carry it, or choose another source"
            )
        else:
            remedy = (
                "choose another source, or add this"
                f" {self.kind} to source {resolver!r} with the value you want"
                f" and choose it with `use: {resolver!r}`"
            )
        return (
            f"{head}, whose {self.field_name!r} differs from the value set by"
            f" {noun} {names}, so that value is dropped. An annotation cannot"
            " restore it: it fills only a field the chosen definition left"
            f" unset. To keep it, {remedy}."
        )


def _keeps(field_name: str, final: Any, value: Any) -> bool:
    """Whether the merged *final* value carries a loser's *value*.

    A sensitivity list carries it when it holds every one of its entries;
    any other field only when equal.
    """
    if field_name == "sensitivity":
        return all(entry in (final or []) for entry in value)
    return final == value


def _dropped[T](
    kind: str, key: str, candidates: list[tuple[str, T]], use: _Use | None
) -> list[_Dropped]:
    """Guarded fields whose losers set a value; none without a `use`."""
    if use is None:
        return []
    _, winner = _pick(candidates, use)
    dropped = []
    for f in _DROP_WARNED_BY_KIND.get(kind, ()):
        losers = tuple(
            (name, getattr(item, f))
            for name, item in candidates
            if name != use.chosen and not _is_default(getattr(item, f))
        )
        if losers:
            winner_set = not _is_default(getattr(winner, f))
            dropped.append(_Dropped(kind, key, f, losers, use, winner_set))
    return dropped


@dataclass(frozen=True)
class _Use:
    """An annotation entry's ``use``: source *chosen* wins entity *ident*."""

    index: int  # the layer holding the entry
    source: str
    kind: str
    ident: Hashable  # as `_collect` keys the entity, so either edge direction matches
    chosen: str


def _read_uses(index: int, source: str, ann: _Annotations) -> list[_Use]:
    def use(kind: str, ident: Hashable, entity: str, value: Any) -> _Use:
        where = f"source {source!r} annotation on {entity} use"
        return _Use(index, source, kind, ident, require_text(value, where=where))

    uses = [
        use("metric", key, f"metric {key!r}", entry["use"])
        for key, entry in ann.metrics.items()
        if "use" in entry
    ]
    for entry in ann.relationships:
        if "use" in entry:
            from_, to = _endpoints(source, "relationships", entry)
            entity = f"relationship '{from_} -> {to}'"
            ident = frozenset((from_, to))
            uses.append(use("relationship", ident, entity, entry["use"]))
    for entry in ann.metric_impacts:
        if "use" in entry:
            from_m, to_m = _endpoints(source, "metric_impacts", entry)
            entity = f"metric_impact '{from_m} -> {to_m}'"
            uses.append(use("metric_impact", (from_m, to_m), entity, entry["use"]))
    return uses


def _resolve_uses(
    uses: Iterable[_Use],
    keys: Mapping[tuple[str, Hashable], str],
    first_layer: Mapping[tuple[str, Hashable], int],
    conflicts: Mapping[tuple[str, Hashable], _Conflict[Any]],
    layer_index: Mapping[str, int],
) -> dict[tuple[str, str], _Use]:
    """``(kind, key) -> the use`` for every conflict a ``use`` resolves.

    *keys*, *first_layer* and *conflicts* are indexed by ``(kind, identity)``;
    *layer_index* maps a source name to its position in the list.
    """
    choices: dict[tuple[str, str], _Use] = {}
    resolved_by: dict[tuple[str, Hashable], str] = {}
    for use in uses:
        entity = (use.kind, use.ident)
        first = first_layer.get(entity)
        if first is None or first >= use.index:
            # No earlier source declares it: the annotation pass reports that
            # as it reports any unmatched annotation.
            continue
        key = keys[entity]
        conflict = conflicts.get(entity)
        if conflict is None:
            raise ValueError(
                f"source {use.source!r} has `use: {use.chosen!r}` on {use.kind}"
                f" {key!r}, but there is no conflict on it to resolve. Remove the"
                " stale `use`; left in place it would silently settle a future"
                " conflict."
            )
        if use.chosen not in conflict.sources():
            raise ValueError(
                f"source {use.source!r} resolves {use.kind} {key!r} with"
                f" use: {use.chosen!r}, which must name one of"
                f" {conflict.sources()}, the sources that define it"
            )
        # "A later source resolves it": a resolver listed before a candidate
        # never saw that candidate's definition. Equal is the explicit
        # override, where the overlay chooses its own addition.
        later = [n for n in conflict.sources() if layer_index[n] > use.index]
        if later:
            noun = "source" if len(later) == 1 else "sources"
            names = ", ".join(repr(n) for n in later)
            raise ValueError(
                f"`use` in source {use.source!r} for {use.kind} {key!r} comes"
                f" before candidate {noun} {names}; a `use` must be in the last"
                " candidate's source or a source listed after it"
            )
        prior = resolved_by.get(entity)
        if prior is not None:
            raise ValueError(
                f"{use.kind} {key!r} is resolved twice, by sources {prior!r} and"
                f" {use.source!r}; keep one `use`"
            )
        resolved_by[entity] = use.source
        choices[(conflict.kind, conflict.key)] = use
    return choices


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
    updates: dict[str, Any] = {}
    for f in RELATIONSHIP_FIRST_WINS:
        for name, r in candidates:
            value = getattr(r, f)
            if not _is_default(value):
                updates[f] = value
                provenance[f] = name
                break
    return replace(winner_rel, **updates), provenance


def _merge_impact(
    candidates: list[tuple[str, MetricImpact]],
    winner: tuple[str, MetricImpact],
) -> tuple[MetricImpact, dict[str, str]]:
    """The winner's compared fields, plus the first non-default stewardship text."""
    winner_name, winner_impact = winner
    provenance = {
        f: winner_name
        for f in IMPACT_COMPARED
        if not _is_default(getattr(winner_impact, f))
    }
    updates: dict[str, Any] = {}
    for f in IMPACT_FIRST_WINS:
        for name, i in candidates:
            value = getattr(i, f)
            if not _is_default(value):
                updates[f] = value
                provenance[f] = name
                break
        else:
            updates[f] = getattr(winner_impact, f)
    return replace(winner_impact, **updates), provenance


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


@dataclass(frozen=True)
class _Annotations:
    """One layer's ``annotations``, shape-checked; a bare header is empty."""

    metrics: dict[str, Mapping[str, Any]]
    relationships: list[Mapping[str, Any]]
    metric_impacts: list[Mapping[str, Any]]


def _read_annotations(layer: Layer) -> _Annotations:
    # `YamlSource` only checked the section names; their contents are checked
    # here, where the layer's name is known and can go in the message.
    ann = layer.annotations or {}
    where = f"source {layer.name!r}: annotations"
    metrics = ann.get("metrics")
    if metrics is None:
        metrics = {}
    if not isinstance(metrics, Mapping):
        raise ValueError(
            f"{where}.metrics must be a mapping of metric name to fields,"
            f" got {type(metrics).__name__}"
        )
    for key, entry in metrics.items():
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"{where}.metrics has a blank or non-text key {key!r}")
        if not isinstance(entry, Mapping):
            raise ValueError(
                f"{where}.metrics[{key!r}] must be a mapping of fields,"
                f" got {type(entry).__name__}"
            )
    lists: dict[str, list[Mapping[str, Any]]] = {}
    for section in ("relationships", "metric_impacts"):
        value = ann.get(section)
        if value is None:
            value = []
        if not isinstance(value, list):
            raise ValueError(
                f"{where}.{section} must be a list of entries,"
                f" got {type(value).__name__}"
            )
        for i, entry in enumerate(value):
            if not isinstance(entry, Mapping):
                raise ValueError(
                    f"{where}.{section}[{i}] must be a mapping,"
                    f" got {type(entry).__name__}"
                )
        lists[section] = value
    return _Annotations(dict(metrics), lists["relationships"], lists["metric_impacts"])


def _check_annotation_keys(
    source: str,
    entity: str,
    entry: Mapping[str, Any],
    allowed: tuple[str, ...],
    definitional: tuple[str, ...],
) -> None:
    for key in entry:
        if key in allowed:
            continue
        if key in definitional:
            hint = (
                "it defines the entity. To change it, add your own definition"
                " and choose it with `use`, naming your source"
            )
        elif key == "description":
            hint = (
                "the description is the earlier source's text; add to it with `notes`"
            )
        else:
            hint = f"accepted keys are {sorted(allowed)}"
        raise ValueError(
            f"source {source!r} annotates {entity}: {key!r} is not annotatable; {hint}"
        )


def _endpoints(source: str, section: str, entry: Mapping[str, Any]) -> tuple[str, str]:
    where = f"source {source!r} annotations.{section}[]"
    return (
        require_text(entry.get("from"), where=f"{where} from"),
        require_text(entry.get("to"), where=f"{where} to"),
    )


def _parse_metric_fields(
    source: str, key: str, values: Mapping[str, Any], layer_source: SemanticSource
) -> MetricDefinition:
    """Annotated values read by ``YamlSource``'s own parser.

    So a value means what it would in an addition: ``tier: gold`` becomes
    ``["gold"]``, a sensitivity entry becomes a ``SensitivityProperty``, a
    decomposition gets the annotating file's convention default, and an
    unknown nested key is refused or warned about under the file's
    ``expected_extras``. Messages locate the value as
    ``annotations.metrics[<key>]``.
    """
    convention = expected_extras = None
    if isinstance(layer_source, YamlSource):
        convention = layer_source._decomposition_convention
        expected_extras = layer_source._expected_extras
    entry = {"name": key, **values}
    where = f"annotations.metrics[{key!r}]"
    try:
        _check_metric_keys(
            entry,
            label=f"source {source!r} {where}",
            strict=expected_extras is not None,
        )
        parsed = _parse_metric(entry, where=where)
        _apply_convention_default([parsed], convention)
        validate_sensitivity([parsed])
    except ValueError as e:
        raise ValueError(
            f"source {source!r} annotates metric {key!r} with a value that"
            f" does not load: {e}"
        ) from e
    return parsed


def _read_notes(source: str, entity: str, value: Any) -> str:
    return require_text(value, where=f"source {source!r} annotation on {entity} notes")


def _append_notes(description: str, notes: str) -> str:
    return f"{description}\n\n{notes}" if description else notes


def _check_layers(layers: Sequence[Layer]) -> None:
    if not layers:
        raise ValueError("LayeredSource needs at least one source")
    seen: set[str] = set()
    for layer in layers:
        if layer.name in seen:
            raise ValueError(f"source name {layer.name!r} is used more than once")
        seen.add(layer.name)
    if layers[0].annotations is not None:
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

        # Every compared entity indexed by (kind, identity): its candidates,
        # display key and first layer, for conflict detection and `use`.
        entity_cands: dict[tuple[str, Hashable], list[tuple[str, Any]]] = {}
        keys: dict[tuple[str, Hashable], str] = {}
        first_by_entity: dict[tuple[str, Hashable], int] = {}
        for name, cands in metric_cands.items():
            entity_cands[("metric", name)] = cands
            keys[("metric", name)] = name
            first_by_entity[("metric", name)] = metric_first[name]
        for ends, cands in rel_cands.items():
            entity_cands[("relationship", ends)] = cands
            keys[("relationship", ends)] = _edge_key(cands[0][1])
            first_by_entity[("relationship", ends)] = rel_first[ends]
        for ident, cands in impact_cands.items():
            entity_cands[("metric_impact", ident)] = cands
            keys[("metric_impact", ident)] = f"{ident[0]} -> {ident[1]}"
            first_by_entity[("metric_impact", ident)] = impact_first[ident]

        conflicts: dict[tuple[str, Hashable], _Conflict[Any]] = {}
        for entity, cands in entity_cands.items():
            conflict = _conflict(entity[0], keys[entity], cands)
            if conflict is not None:
                conflicts[entity] = conflict

        annotations = [_read_annotations(layer) for layer in layers]
        uses = [
            use
            for index, layer in enumerate(layers)
            for use in _read_uses(index, layer.name, annotations[index])
        ]
        # The one place a conflict gets resolved: (kind, key) -> the source
        # whose definition wins, which `_pick` reads below.
        layer_index = {layer.name: i for i, layer in enumerate(layers)}
        choices = _resolve_uses(uses, keys, first_by_entity, conflicts, layer_index)
        unresolved = [c for c in conflicts.values() if (c.kind, c.key) not in choices]
        if unresolved:
            raise ValueError("\n".join(c.message() for c in unresolved))

        # (kind, key, field) -> the source that supplied a non-default value,
        # and (kind, key) -> index of the first layer with the entity. Keys
        # are a metric's name, an edge as "from -> to" in its merged
        # orientation, a metric impact as "from -> to", a table as
        # "schema.table".
        self._provenance: dict[tuple[str, str, str], str] = {}
        self._first_layer: dict[tuple[str, str], int] = {}

        # (kind, key) -> the source whose definition won, for the reference
        # checks: provenance alone omits an entity whose fields are all default.
        winners: dict[tuple[str, str], str] = {}
        # Values a `use` may discard, each with a reader of the merged field:
        # checked once the annotations, which can restore them, apply.
        dropped: list[tuple[_Dropped, Callable[[], Any]]] = []

        self._metrics: dict[str, MetricDefinition] = {}
        for name, cands in metric_cands.items():
            use = choices.get(("metric", name))
            winner = _pick(cands, use)
            winners[("metric", name)] = winner[0]
            dropped.extend(
                (d, lambda n=name, f=d.field_name: getattr(self._metrics[n], f))
                for d in _dropped("metric", name, cands, use)
            )
            merged, prov = _merge_metric(cands, winner)
            self._metrics[name] = merged
            self._record("metric", name, metric_first[name], prov)

        self._relationships: dict[frozenset[str], Relationship] = {}
        for ends, cands in rel_cands.items():
            key = _edge_key(cands[0][1])
            use = choices.get(("relationship", key))
            winner = _pick(cands, use)
            winners[("relationship", key)] = winner[0]
            dropped.extend(
                (d, lambda e=ends, f=d.field_name: getattr(self._relationships[e], f))
                for d in _dropped("relationship", key, cands, use)
            )
            merged_rel, prov = _merge_relationship(cands, winner)
            self._relationships[ends] = merged_rel
            self._record("relationship", key, rel_first[ends], prov)

        self._metric_impacts: list[MetricImpact] = []
        for (from_m, to_m), cands in impact_cands.items():
            key = f"{from_m} -> {to_m}"
            winner = _pick(cands, choices.get(("metric_impact", key)))
            winners[("metric_impact", key)] = winner[0]
            merged_impact, prov = _merge_impact(cands, winner)
            self._metric_impacts.append(merged_impact)
            self._record("metric_impact", key, impact_first[(from_m, to_m)], prov)

        table_cands, table_first = _collect(
            layers, lambda s: s.get_table_schemas().items(), lambda kv: kv[0]
        )
        self._tables: dict[str, TableSchema] = {}
        for key, cands in table_cands.items():
            self._tables[key] = _merge_table(t for _, (_, t) in cands)
            self._record("table", key, table_first[key], {})

        self._extras = _merge_extras(layer.source for layer in layers)
        # `use` has chosen the winners above; the rest of each entry (fields,
        # `notes`) applies here to the merged entity under the fill-unset rule.
        for index, layer in enumerate(self._layers):
            self._apply_annotations(index, layer.name, annotations[index])
        for drop, current in dropped:
            final = current()
            lost = drop.lost(final)
            if lost:
                logger.warning("%s", drop.message(lost, final))
        # Built after the annotations, which can fill an edge's fields.
        self._rel_index = build_relationship_index(list(self._relationships.values()))

        # Overlay `yaml` layers defer these checks at their own load, so the
        # merged result is where a reference into a product is first checked.
        self._validate_metrics(winners)
        self._check_overlay_references(winners)

    def _validate_metrics(self, winners: Mapping[tuple[str, str], str]) -> None:
        """Run the base validators per metric so a failure names its source.

        The source is the one that supplied the failing field: the annotating
        overlay when an annotation filled it, else the winning definition.
        """

        def run(m: MetricDefinition, field_name: str, check: Callable[[], None]):
            try:
                check()
            except ValueError as e:
                source = self._provenance.get(
                    ("metric", m.name, field_name), winners[("metric", m.name)]
                )
                raise ValueError(f"{e} (declared by source {source!r})") from e

        metrics = list(self._metrics.values())
        # Operand resolution needs every name but not every decomposition, so
        # each metric is checked beside operand-less stand-ins; only a cycle,
        # which spans metrics, is left to the whole-set call below.
        stand_ins = [replace(m, decompositions=[]) for m in metrics]
        for m in metrics:
            if m.decompositions:
                run(
                    m,
                    "decompositions",
                    lambda: validate_decompositions([m, *stand_ins]),
                )
            run(m, "drill_by", lambda: validate_drill_by([m], self._tables))
            run(m, "sensitivity", lambda: validate_sensitivity([m]))
        try:
            validate_decompositions(metrics)
        except _DecompositionCycleError as e:
            declared = {
                self._provenance.get(
                    ("metric", name, "decompositions"), winners[("metric", name)]
                )
                for name in e.members
            }
            names = [layer.name for layer in self._layers if layer.name in declared]
            noun = "source" if len(names) == 1 else "sources"
            listed = ", ".join(repr(n) for n in names)
            raise ValueError(f"{e} (declared by {noun} {listed})") from e

    def _check_overlay_references(self, winners: Mapping[tuple[str, str], str]) -> None:
        """Fail on overlay-owned edges and impacts that point at renamed things.

        Only entities whose winning definition came from an overlay layer are
        checked: a product's own entities were validated by the product, and an
        overlay repeating one of them did not contribute it.
        """
        overlays = {layer.name for layer in self._layers if layer.overlay}
        for rel in self._relationships.values():
            source = winners[("relationship", _edge_key(rel))]
            if source not in overlays:
                continue
            for endpoint in (rel.from_, rel.to):
                table_key, _, column = endpoint.rpartition(".")
                table = self._tables.get(table_key)
                # An undeclared table is skipped, as `validate_drill_by` does.
                if table is not None and all(c.name != column for c in table.columns):
                    raise ValueError(
                        f"source {source!r} relationship {_edge_key(rel)!r}:"
                        f" endpoint {endpoint!r} names table {table_key!r}, which"
                        f" has no column {column!r}. If the column was renamed,"
                        " update the join; if it exists, declare it under `tables`"
                        " in this source."
                    )
        for impact in self._metric_impacts:
            key = f"{impact.from_metric} -> {impact.to_metric}"
            source = winners[("metric_impact", key)]
            if source not in overlays:
                continue
            for end in (impact.from_metric, impact.to_metric):
                if end not in self._metrics:
                    raise ValueError(
                        f"source {source!r} metric_impact {key!r}: {end!r} is not"
                        " a metric in the merged sources."
                    )

    def _record(
        self, kind: str, key: str, first_layer: int, provenance: dict[str, str]
    ) -> None:
        self._first_layer[(kind, key)] = first_layer
        for f, source_name in provenance.items():
            self._provenance[(kind, key, f)] = source_name

    # --- Annotations: applied after the merge, in layer order ---------------

    def _apply_annotations(self, index: int, source: str, ann: _Annotations) -> None:
        for key, entry in ann.metrics.items():
            self._annotate_metric(index, source, key, entry)
        for entry in ann.relationships:
            self._annotate_relationship(index, source, entry)
        for entry in ann.metric_impacts:
            self._annotate_metric_impact(index, source, entry)

    def _require_earlier(
        self, kind: str, key: str, index: int, source: str, hint: str = ""
    ) -> None:
        """Refuse an annotation whose target no layer before *index* declares.

        Additions and annotations are separate sections so that a renamed
        upstream entity makes the annotation fail instead of becoming an
        addition; this is that failure.
        """
        first = self._first_layer.get((kind, key))
        if first is not None and first < index:
            return
        if first == index:
            hint = (
                "; it is this source's own addition, so write the field on the"
                " addition itself"
            )
        elif not hint:
            hint = "; update or remove the annotation"
        raise ValueError(
            f"source {source!r} annotates {kind} {key!r}, but no earlier source"
            f" declares it{hint}"
        )

    def _claim(self, kind: str, key: str, field_name: str, source: str) -> None:
        """Record *source* as setting a field, refusing one already set.

        An annotation fills only what no one has set, so it can never
        silently replace a product's value (or an earlier overlay's).
        """
        prior = self._provenance.get((kind, key, field_name))
        if prior is not None:
            raise ValueError(
                f"{kind} {key!r}: {field_name!r} is already set by source"
                f" {prior!r}, so source {source!r} cannot annotate it. An"
                " annotation only fills fields no other source has set."
            )
        self._provenance[(kind, key, field_name)] = source

    def _annotate_metric(
        self, index: int, source: str, key: str, entry: Mapping[str, Any]
    ) -> None:
        entity = f"metric {key!r}"
        _check_annotation_keys(
            source,
            entity,
            entry,
            METRIC_ANNOTATABLE + _METRIC_RESERVED,
            METRIC_DEFINITIONAL,
        )
        suggestions = [
            name
            for name in self._metrics
            if name.endswith(f".{key}") and self._first_layer[("metric", name)] < index
        ]
        hint = (
            f"; did you mean {' or '.join(repr(n) for n in suggestions)}?"
            if suggestions
            else ""
        )
        self._require_earlier("metric", key, index, source, hint)
        # `use` was read by `_read_uses` to pick a conflict's winner.
        values = {f: v for f, v in entry.items() if f in METRIC_ANNOTATABLE}
        updates: dict[str, Any] = {}
        if values:
            layer_source = self._layers[index].source
            parsed = _parse_metric_fields(source, key, values, layer_source)
            for f in values:
                self._claim("metric", key, f, source)
                updates[f] = getattr(parsed, f)
        metric = self._metrics[key]
        if "notes" in entry:
            notes = _read_notes(source, entity, entry["notes"])
            updates["description"] = _append_notes(metric.description, notes)
        self._metrics[key] = replace(metric, **updates)

    def _annotate_relationship(
        self, index: int, source: str, entry: Mapping[str, Any]
    ) -> None:
        from_, to = _endpoints(source, "relationships", entry)
        rel = self._relationships.get(frozenset((from_, to)))
        # Either direction names the edge; messages use its merged direction.
        key = _edge_key(rel) if rel is not None else f"{from_} -> {to}"
        entity = f"relationship {key!r}"
        _check_annotation_keys(
            source,
            entity,
            entry,
            RELATIONSHIP_ANNOTATABLE + _RELATIONSHIP_RESERVED,
            _RELATIONSHIP_DEFINITIONAL,
        )
        self._require_earlier("relationship", key, index, source)
        assert rel is not None  # `_require_earlier` found it
        updates: dict[str, Any] = {}
        if "required_filter" in entry:
            self._claim("relationship", key, "required_filter", source)
            updates["required_filter"] = entry["required_filter"]
        if "preferred" in entry:
            self._claim("relationship", key, "preferred", source)
            # As `YamlSource` reads it: a bare `preferred:` is False, not None.
            updates["preferred"] = bool(entry["preferred"] or False)
        if "notes" in entry:
            notes = _read_notes(source, entity, entry["notes"])
            updates["description"] = _append_notes(rel.description, notes)
        self._relationships[frozenset((from_, to))] = replace(rel, **updates)

    def _annotate_metric_impact(
        self, index: int, source: str, entry: Mapping[str, Any]
    ) -> None:
        # An impact has nothing to fill: an entry exists only to carry `use`.
        from_m, to_m = _endpoints(source, "metric_impacts", entry)
        key = f"{from_m} -> {to_m}"
        _check_annotation_keys(
            source, f"metric_impact {key!r}", entry, _IMPACT_ANNOTATION_KEYS, ()
        )
        self._require_earlier("metric_impact", key, index, source)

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
