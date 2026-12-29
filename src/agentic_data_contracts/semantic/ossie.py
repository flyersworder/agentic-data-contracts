"""Apache Ossie (incubating) semantic model source.

Reads a model written against the Ossie core spec — the vendor-neutral
YAML/JSON format for metrics, dimensions and joins that began as Open
Semantic Interchange and is now in the Apache Incubator.

Scope, and why it is drawn here
-------------------------------
Ossie standardises what a metric *is*; this library enforces what an agent
may *do* with it. The spec is therefore a strict subset of our semantic
vocabulary: an Ossie ``Metric`` carries only ``name``, ``expression``,
``description``, ``datatype``, ``ai_context`` and ``nonportable_extensions``,
plus display-only ``display_name`` and ``extended_metadata``, not read here.
Ownership, review dates, tiers, decompositions, drill-by dimensions and the
metric-impact graph have no home in the spec (they sit on its roadmap as
discussions #40 and #53).

Every entity in ``ossie-schema.json`` (model, dataset, field, metric,
relationship) sets ``additionalProperties: false``, so those cannot be
smuggled in as extra keys. The spec's own escape hatch is
``nonportable_extensions``, a list of ``{vendor_name, data}`` where ``data`` is
an object. We read our own model-level vendor block back into real
vocabulary and carry every other vendor's block, at any level, verbatim
through ``get_extras()`` — the same boundary ``YamlSource`` draws: the
framework carries extras and, on request, places them in the prompt, but
never interprets them.

Fields and columns
------------------
A dataset field is a name over an expression, and the table schema registered
for the dataset holds the *physical* columns those expressions read: a field
``customer_name`` whose expression is ``name`` registers the column ``name``,
and a computed field (``subtotal - discount``) registers none. Relationships
join on fields, so their endpoints are mapped to columns the same way.
Metric expressions are passed through unchanged; they name the model's
datasets and fields, and translating them to physical SQL is not done here.

Churn
-----
The spec is ``0.3.0.dev0``, with ``0.3.0`` not yet released, and it has changed
shape under this module: the ``semantic_model`` wrapper was removed (#383),
``expression.sql`` was added (#617), metrics may sit on a dataset (#591),
``Relationship.cardinality`` was added (#794), a dataset ``source`` may be an
object (#704), and ``expression.dialects`` and ``custom_extensions`` were
renamed ``nonportable_dialects`` (#817) and ``nonportable_extensions`` (#522),
the latter with object ``data``. Each legacy shape is still read and named
once per document. ``dialect`` is treated as an opaque string and never
validated, as the spec itself accepts any non-empty string.
"""

from __future__ import annotations

import dataclasses
import logging
from pathlib import Path
from typing import Any

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from agentic_data_contracts._json_load import UnreadableJsonError, load_json
from agentic_data_contracts._yaml_load import load_yaml
from agentic_data_contracts.adapters.base import Column, TableSchema
from agentic_data_contracts.semantic.base import (
    FAN_OUT_TYPES,
    MetricDefinition,
    MetricImpact,
    Relationship,
    _apply_convention_default,
    _parse_convention_default,
    as_mapping,
    as_text,
    build_relationship_index,
    entry_list,
    entry_mapping,
    fuzzy_search_metrics,
    jsonify_extras,
    parse_review_date,
    require_text,
    validate_decompositions,
    validate_drill_by,
    validate_sensitivity,
)
from agentic_data_contracts.semantic.yaml_source import (
    DECOMPOSITION_CONVENTION_KEYS,
    METRIC_IMPACT_KEYS,
    METRIC_KEYS,
    _check_entry_keys,
    _check_metric_keys,
    _parse_metric,
)

logger = logging.getLogger(__name__)

#: Vendor key this project claims in ``nonportable_extensions``. Ossie's ``Vendor``
#: is a free-form string, so a namespace is claimed by convention, not registry.
OSSIE_VENDOR = "AGENTIC_DATA_CONTRACTS"

#: The top-level keys of our vendor block that are read; any other is named.
VENDOR_BLOCK_KEYS = frozenset({"metrics", "metric_impacts", "decomposition_convention"})
#: A vendor-block metric entry reads what a ``yaml`` metric entry does, except
#: what the Ossie metric itself supplies: its name, description and expression,
#: and ``untranslated``, which is set from the expression (#183).
_OSSIE_SUPPLIED = frozenset({"name", "description", "sql_expression", "untranslated"})
VENDOR_METRIC_KEYS = METRIC_KEYS - _OSSIE_SUPPLIED

#: The one dialect the spec defines, and the language of ``expression.sql``.
_OSSIE_SQL = "OSSIE_SQL_2026"

#: Dialect preference when the caller names none. ``ANSI_SQL`` comes first
#: because the expression is handed to an agent that runs it on a warehouse,
#: and ANSI is the declared dialect closest to that; Ossie SQL is the spec's
#: own portable language, which a consumer is expected to translate. Dialect
#: names are compared case-folded, so the proposal's ``Ossie_SQL_2026``
#: spelling and the spec's ``OSSIE_SQL_2026`` name one dialect.
_DEFAULT_DIALECT_PREFERENCE = ("ANSI_SQL", _OSSIE_SQL)

#: Dialects in Ossie's registry (extensions/nonportable_dialects.md) that are formula or
#: query languages rather than SQL. The fallback never picks one: handed over
#: as SQL, a Tableau or DAX formula is a query the agent would run or "fix".
#: An unregistered dialect is still a fallback, since a vendor's own name
#: (``DENODO``, ``DUCKDB``) may well be SQL. Compared case-folded.
_NON_SQL_DIALECTS = frozenset(
    d.casefold()
    for d in (
        "TABLEAU",
        "DAX",
        "MDX",
        "MAQL",
        "SIGMA",
        "THOUGHTSPOT",
        "HOLISTICS_AQL",
        "SPARQL",
        "QLIK_EXPRESSION",
    )
)

#: Dialects tried, in order, when a field expression does not parse as plain
#: SQL: BigQuery reads a backtick-quoted identifier, T-SQL a bracketed one.
_QUOTING_DIALECTS = ("bigquery", "tsql")

#: The ``version`` this module reads (``ossie-schema.json`` pins it with
#: ``const``), and the earlier ones whose shapes it still reads as legacy.
#: ``0.3.0`` is accepted ahead of its release, on the ``0.3.0.dev0`` spec: the
#: commit this module was checked against is named in docs/architecture.md.
_SPEC_VERSION = "0.3.0"
_KNOWN_VERSIONS = frozenset({_SPEC_VERSION, "0.3.0.dev0", "0.2.0.dev0", "0.1.1"})

#: Root keys of a legacy ``semantic_model`` document. ``dialects`` and
#: ``vendors`` were root declarations of the dialects and vendors in use,
#: which the current spec's migration note says to drop; they carry nothing
#: to read.
_WRAPPER_KEYS = frozenset({"version", "semantic_model", "dialects", "vendors"})

#: Keys ``0.3.0.dev0`` renamed: current name -> (old name, what changed).
#: With both on one entity, dialects take the current key alone: one dialect
#: in both lists is the likely case, and the fallback to the first declared
#: entry would otherwise depend on list order. Extension blocks are merged,
#: the current key's block kept for a vendor in both: two vendors' blocks
#: under the two spellings are a producer upgraded beside an author who was
#: not, and dropping either loses a whole vendor.
_MERGED_ON_BOTH = frozenset({"nonportable_extensions"})
_RENAMED_KEYS: dict[str, tuple[str, str]] = {
    "nonportable_dialects": (
        "dialects",
        "calls it `nonportable_dialects` (apache/ossie#817)",
    ),
    "nonportable_extensions": (
        "custom_extensions",
        "calls it `nonportable_extensions`, with `data` an object rather than"
        " a JSON string (apache/ossie#522)",
    ),
}

#: Keys a model may hold: the current spec's root properties, plus the legacy
#: ``custom_extensions``. Ossie sets ``additionalProperties: false``, so any
#: other key is an authoring slip or a rename this module has not caught up
#: with, and is named rather than dropped.
_MODEL_KEYS = frozenset(
    {
        "version",
        "name",
        "description",
        "ai_context",
        "datasets",
        "relationships",
        "metrics",
        "nonportable_extensions",
        "custom_extensions",
    }
)

#: What each declared ``Relationship.cardinality`` claims, as
#: ``(from side unique, to side unique)`` (apache/ossie#794). Matched with case
#: and underscores ignored, so ``one_to_many`` reads as ``OneToMany``. The spec
#: has no many-to-many; it is read when written, and named.
_CARDINALITY_CLAIMS: dict[str, tuple[bool, bool]] = {
    "manytoone": (False, True),
    "onetomany": (True, False),
    "onetoone": (True, True),
    "manytomany": (False, False),
}

#: An absent cardinality means ``ManyToOne`` in the spec.
_DEFAULT_CLAIM = _CARDINALITY_CLAIMS["manytoone"]

#: Cardinality by ``(from_columns are a key, to_columns are a key)``.
_CARDINALITY: dict[tuple[bool, bool], str] = {
    (True, True): "one_to_one",
    (False, True): "many_to_one",
    (True, False): "one_to_many",
    (False, False): "many_to_many",
}


def _is_key(columns: list[str], keys: list[tuple[str, ...]]) -> bool:
    """Whether *columns* are exactly one of *keys*, as before #794.

    Names match exactly, as relationship endpoints are resolved to fields.
    The spec resolves names case-insensitively; folding case here alone would
    recognise a key whose endpoint then resolves to a different column.
    """
    return tuple(columns) in {tuple(k) for k in keys}


def _normalize_ai_context(value: Any) -> dict[str, Any] | None:
    """Coerce Ossie's ``ai_context`` union to its object form.

    The schema allows either a bare string or an object with ``instructions``,
    ``synonyms`` and ``examples``. Normalising at the edge means consumers
    reading ``get_extras()`` never have to branch on the shape.
    """
    if value is None:
        return None
    if isinstance(value, str):
        return {"instructions": value}
    if isinstance(value, dict):
        return dict(value)
    return None


def _looks_like_query(source: str) -> bool:
    """Whether a string ``dataset.source`` is a query, not a table reference.

    Ossie allows either. Whitespace is the discriminator: a table reference is
    a dotted identifier path, and while a quoted identifier *may* contain a
    space, that is rare enough that treating it as a query only costs a
    debug-level log instead of a warning.
    """
    return any(c.isspace() for c in source.strip())


def _table_key(source: str) -> str | None:
    """Reduce a string ``dataset.source`` to our two-part ``schema.table`` key.

    Ossie sources are ``database.schema.table`` or a query. Our keys are
    two-part because ``Relationship`` endpoints are ``schema.table.column``
    and ``build_relationship_index`` recovers the table with one ``rsplit``;
    carrying the database part would make every endpoint four deep and break
    that contract. The database qualifier is therefore dropped, which can
    collide if one model spans two databases with matching schema and table
    names — logged when it happens.

    A query-backed dataset has no physical table to key on and returns None.
    """
    candidate = source.strip()
    if not candidate or any(c.isspace() for c in candidate):
        return None
    parts = candidate.split(".")
    if len(parts) < 2:
        return None
    return ".".join(parts[-2:])


def _structured_table_key(source: dict[str, Any], *, where: str) -> str | None:
    """:func:`_table_key` for a source written as an object (apache/ossie#704).

    ``table`` is the only kind the spec defines, and it requires a consumer to
    reject any other. Each identifier part is one name as stored, so a dot in
    it is no separator. Our keys cannot say that, and a guess could register
    the columns under another table, so such a name returns None, as does one
    with no schema.
    """
    kind = source.get("kind")
    if kind != "table":
        raise ValueError(
            f"{where}: its source has `kind` {kind!r}; the only kind read is 'table'."
        )
    parts = source.get("identifier")
    if (
        not isinstance(parts, list)
        or not parts
        or not all(isinstance(part, str) and part.strip() for part in parts)
    ):
        raise ValueError(
            f"{where}: the `identifier` of its source must be a non-empty list"
            f" of non-empty strings, got {parts!r}."
        )
    schema_and_table = parts[-2:]
    if len(schema_and_table) < 2 or any("." in part for part in schema_and_table):
        return None
    return ".".join(schema_and_table)


def _extension_blocks(
    entries: Any, *, where: str, own_vendor: str | None = None
) -> dict[str, Any]:
    """Each vendor's extension payload, parsed, keyed by vendor.

    The current spec's ``nonportable_extensions`` holds ``data`` as an object,
    used as it is. The legacy ``custom_extensions`` held it as a JSON
    *string*, so a neighbouring vendor's malformed block is a real
    possibility. It is carried verbatim rather than raised on: another
    vendor's typo must not stop this library from enforcing a contract.

    *own_vendor*'s block is the contract, so one that does not parse, or that
    has no ``data``, raises: its metrics' ``filters`` would go missing. Pass it
    only where that block is read.

    The schema does not forbid one vendor twice in a list. The later block
    wins, and the earlier one is named rather than dropped silently. Only the
    block that wins is parsed.
    """
    kept: dict[str, dict[str, Any]] = {}
    for extension in entry_list(entries, where=f"{where} extensions"):
        vendor = extension.get("vendor_name")
        if not vendor:
            continue
        if vendor in kept:
            logger.warning(
                "OssieSource: %s declares vendor %r in its extensions more"
                " than once; the last block is kept and the earlier dropped.",
                where,
                vendor,
            )
        kept[vendor] = extension

    blocks: dict[str, Any] = {}
    for vendor, extension in kept.items():
        if vendor == own_vendor and "data" not in extension:
            raise ValueError(
                f"{where}: our own extension block (vendor {vendor!r}) has no"
                f" `data`; its keys are {sorted(map(str, extension))}."
            )
        payload: Any = extension.get("data", "")
        if isinstance(payload, str):
            try:
                payload = load_json(payload)
            except ValueError as exc:
                if vendor == own_vendor:
                    raise UnreadableJsonError(
                        f"{where}: the `data` of our own extension block"
                        f" (vendor {vendor!r}) is not valid JSON: {exc}"
                    ) from exc
                logger.warning(
                    "OssieSource: the extension payload for vendor %r is"
                    " not valid JSON (%s); carried verbatim as a string.",
                    vendor,
                    exc,
                )
        blocks[vendor] = payload
    return blocks


def _with_computed(description: str, computed: list[str]) -> str:
    """A table description followed by the computed fields that are no column."""
    if not computed:
        return description
    note = "Computed Ossie fields, not columns of this table: " + "; ".join(computed)
    return f"{description}\n\n{note}" if description else note


def _require_datasets(model: dict[str, Any], path: str | Path) -> None:
    """A model with no dataset is an empty source; the schema requires one."""
    if not entry_list(model.get("datasets"), where="datasets"):
        raise ValueError(
            f"Ossie model {path}: model {model.get('name')!r} has no datasets;"
            " the spec requires at least one."
        )


def _physical_column(expression: str) -> str | None:
    """The column a field's expression reads, or None for a computed field.

    A field's ``name`` is what the model calls it and its expression is what
    the table holds, so ``customer_name: name`` is the column ``name``. A
    computed field (``subtotal - discount``) is no column at all.

    sqlglot reads keywords and niladic functions (``current_date``, ``TRUE``,
    ``NULL``) as what they are, not as columns, in every dialect tried. The
    first dialect that reads the expression as a column names it: plain SQL,
    then those whose identifier quoting it may use (plain SQL reads
    ``[amount]`` as an array). Any sqlglot error, a tokenizer one included,
    means that dialect names no column.
    """
    text = expression.strip()
    for dialect in (None, *_QUOTING_DIALECTS):
        try:
            node = sqlglot.parse_one(text, read=dialect)
        except SqlglotError:
            continue
        if isinstance(node, exp.Column):
            return node.name
    return None


def _models(raw: Any, path: str | Path) -> list[dict[str, Any]]:
    """The models an Ossie document holds, in either shape the spec has had.

    The current spec (apache/ossie#383) makes a document one model, with its
    ``name``, ``datasets`` and ``metrics`` at the root, and rejects the earlier
    ``semantic_model`` array. That array is still read, so files written before
    the change keep working, but it is named as legacy.

    Every way of finding no model is an error rather than an empty source. An
    empty source enforces nothing an agent can see, and nothing downstream
    tells it apart from a model that has no metrics: reading a current
    document through the old wrapper looked exactly like that.
    """
    if not isinstance(raw, dict):
        raise ValueError(
            f"Ossie model {path}: expected a mapping with `datasets` at the"
            f" root, got {type(raw).__name__}."
        )
    flat, wrapped = "datasets" in raw, "semantic_model" in raw
    if flat and wrapped:
        raise ValueError(
            f"Ossie model {path} has both root `datasets` and a legacy"
            " `semantic_model` list; reading either would drop the other's"
            " models. Keep one model per document, at the root."
        )
    if flat:
        _require_datasets(raw, path)
        return [raw]
    if not wrapped:
        raise ValueError(
            f"Ossie model {path} has no `datasets` at the root. A current"
            " Ossie document is one model, with `name` and `datasets` at the"
            " root (the earlier `semantic_model` list is also read)."
        )
    stray = sorted(str(k) for k in raw if k not in _WRAPPER_KEYS)
    if stray:
        logger.warning(
            "OssieSource: %s has key(s) beside its `semantic_model` list, which"
            " are not read: %s. In a legacy document every model property sits"
            " inside a `semantic_model` entry.",
            path,
            ", ".join(stray),
        )
    models = entry_list(raw.get("semantic_model"), where="semantic_model")
    if not models:
        raise ValueError(
            f"Ossie model {path}: the `semantic_model` list holds no model."
        )
    for model in models:
        _require_datasets(model, path)
    logger.warning(
        "OssieSource: %s uses the `semantic_model` list, which the current"
        " Ossie spec no longer accepts (apache/ossie#383). It is still read;"
        " to migrate, write one model per document with its properties at the"
        " root.",
        path,
    )
    return models


class OssieSource:
    """Loads metric and table definitions from an Apache Ossie semantic model."""

    def __init__(
        self,
        path: str | Path,
        *,
        dialect: str | None = None,
        vendor: str = OSSIE_VENDOR,
        _text: str | None = None,
    ) -> None:
        """Parse an Ossie model file.

        Args:
            path: Path to the Ossie YAML (or JSON — YAML is a superset).
            dialect: Preferred expression dialect, matched ignoring case. When
                a metric or field has no expression in it, selection falls
                back to ``ANSI_SQL``, then ``expression.sql``, then the first
                declared dialect.
            vendor: Extension vendor name to read back as real
                vocabulary. Everything under any other vendor rides in extras.
        """
        raw = (
            load_yaml(
                _text if _text is not None else Path(path).read_text(encoding="utf-8"),
                name=str(path),
            )
            or {}
        )
        version = raw.get("version") if isinstance(raw, dict) else None
        # Absent is read without remark, as a document from before #691.
        if version is not None and str(version) not in _KNOWN_VERSIONS:
            logger.warning(
                "OssieSource: %s declares Ossie spec version %r; this module"
                " reads %s and earlier, so keys added or renamed since may be"
                " misread or dropped.",
                path,
                str(version),
                _SPEC_VERSION,
            )
        self._dialect_preference: tuple[str, ...] = tuple(
            d.casefold()
            for d in (
                (dialect, *_DEFAULT_DIALECT_PREFERENCE)
                if dialect
                else _DEFAULT_DIALECT_PREFERENCE
            )
        )
        self._vendor = vendor

        self._metrics: list[MetricDefinition] = []
        self._metric_names: set[str] = set()
        self._tables: dict[str, TableSchema] = {}
        self._relationships: list[Relationship] = []
        self._metric_impacts: list[MetricImpact] = []
        # All keyed by model name first. Ossie namespaces entity names per
        # model, and a legacy document holds a list of models, so two models
        # in one file may each declare a `customer` dataset or a block from
        # the same vendor. A flat key would silently drop the first.
        self._ai_context: dict[str, dict[str, dict[str, Any]]] = {}
        self._foreign_extensions: dict[str, dict[str, Any]] = {}
        self._entity_extensions: dict[str, dict[str, dict[str, Any]]] = {}
        # (current key, legacy one ignored beside it) -> places using the
        # legacy key. Warned once per key after the load: a pre-0.3 document
        # uses the old spelling everywhere, and one warning per expression
        # would bury every other one.
        self._legacy_uses: dict[tuple[str, bool], int] = {}

        for model in _models(raw, path):
            self._load_model(model)
        self._warn_legacy_keys(path)

        self._rel_index = build_relationship_index(self._relationships)
        validate_decompositions(self._metrics)
        validate_drill_by(self._metrics, self._tables)
        validate_sensitivity(self._metrics)

    # -- parsing ----------------------------------------------------------

    def _load_model(self, model: dict[str, Any]) -> None:
        """Parse one model: the document itself, or a legacy list entry.

        Dataset names are resolved to table keys per model, not globally:
        Ossie scopes names inside a model, so two models in one file may each
        declare a ``customer`` dataset pointing at different tables.
        """
        model_name = str(model.get("name", ""))
        unknown = sorted(str(k) for k in model if k not in _MODEL_KEYS)
        if unknown:
            logger.warning(
                "OssieSource: model %r has key(s) the Ossie spec does not"
                " define, which are not read: %s.",
                model_name,
                ", ".join(unknown),
            )
        self._record_ai_context(model_name, "models", model_name, model)

        name_to_table: dict[str, str] = {}
        keys_by_dataset: dict[str, list[tuple[str, ...]]] = {}
        # Per dataset, each field's physical column, or None when computed.
        # Relationships join on fields, and their endpoints must be columns.
        columns_by_dataset: dict[str, dict[str, str | None]] = {}
        # Model-scoped metrics are named bare. A dataset-scoped one
        # (apache/ossie#591) is named `dataset.metric`, as the spec references
        # it, which also keeps it apart from a model-scoped one of that name.
        metrics: list[tuple[str, dict[str, Any]]] = []

        for dataset in entry_list(
            model.get("datasets"), where=f"{model_name} datasets"
        ):
            name = require_text(
                dataset.get("name"), where=f"Ossie model {model_name!r} dataset name"
            )
            self._record_ai_context(model_name, "datasets", name, dataset)
            self._record_entity_extensions(model_name, "datasets", name, dataset)
            keys_by_dataset[name] = self._unique_key_sets(dataset)
            columns, field_columns, computed = self._read_fields(
                model_name, name, dataset
            )
            columns_by_dataset[name] = field_columns
            metrics.extend(
                self._named_metrics(
                    dataset.get("metrics"),
                    where=f"Ossie dataset {name!r} metrics",
                    prefix=f"{name}.",
                )
            )

            source = dataset.get("source", "")
            if isinstance(source, dict):
                key = _structured_table_key(
                    source, where=f"Ossie model {model_name!r} dataset {name!r}"
                )
                is_query = False
            else:
                key = _table_key(str(source))
                is_query = _looks_like_query(str(source))
            if key is None:
                # A query-defined dataset legitimately has no table to key on,
                # so that case stays at debug. A table we cannot key is worth a
                # warning: an undeclared table makes `validate_drill_by`
                # soft-skip, so column validation is off rather than failing.
                log = logger.debug if is_query else logger.warning
                log(
                    "OssieSource: dataset %r has no resolvable schema.table in"
                    " its source %r, so no table schema is registered for it."
                    " Expected `database.schema.table` or `schema.table`, with"
                    " no dot inside the schema or table name.",
                    name,
                    source,
                )
                continue
            if key in self._tables:
                logger.warning(
                    "OssieSource: dataset %r maps to table key %r, which is"
                    " already declared; the database qualifier is dropped from"
                    " %r, so two databases sharing a schema and table name"
                    " collide. The later dataset wins.",
                    name,
                    key,
                    source,
                )
            name_to_table[name] = key
            self._tables[key] = TableSchema(
                columns=columns,
                # Beside the `fields` already read. An Ossie dataset's own
                # description is the table-level gloss #89 had nowhere to put,
                # followed by the computed fields a metric may name.
                description=_with_computed(
                    as_text(dataset.get("description")), computed
                ),
            )

        self._load_relationships(
            model, model_name, name_to_table, keys_by_dataset, columns_by_dataset
        )
        overlay = self._vendor_overlay(model, model_name)
        metrics.extend(
            self._named_metrics(
                model.get("metrics"), where=f"Ossie model {model_name!r} metrics"
            )
        )
        overlay_metrics = entry_mapping(
            overlay.get("metrics"), where="vendor block metrics"
        )
        self._check_overlay_keys(
            overlay, overlay_metrics, model_name, {n for n, _ in metrics}
        )
        self._warn_unmatched_overlay(overlay_metrics, [n for n, _ in metrics])
        # Scoped to the metrics this model contributes: ``self._metrics``
        # accumulates across a legacy document's models, so applying the
        # default to the whole list would stamp one model's house convention
        # onto another's. Ossie namespaces entities per model; so does this.
        first_metric = len(self._metrics)
        self._load_metrics(metrics, model_name, overlay_metrics)
        _apply_convention_default(
            self._metrics[first_metric:],
            _parse_convention_default(overlay.get("decomposition_convention")),
        )
        self._load_metric_impacts(
            entry_list(
                overlay.get("metric_impacts"), where="vendor block metric_impacts"
            )
        )

    def _read_fields(
        self, model_name: str, dataset_name: str, dataset: dict[str, Any]
    ) -> tuple[list[Column], dict[str, str | None], list[str]]:
        """A dataset's physical columns, each field's column, its computed fields.

        A field names what the model calls a value and its expression names
        what the table holds, so the column is read off the expression. A
        computed field is no column. A field written without an expression,
        which the spec does not allow, keeps its name as the column, as it did
        before fields were read this way.

        Metric expressions still name fields, not columns, and are not
        translated here. So the bridge goes where the agent reads the table: a
        column named apart from its field says the field's name in its
        description, and each computed field is returned as
        ``name = expression`` for the table's description.
        """
        columns: dict[str, Column] = {}
        aliases: dict[str, list[str]] = {}
        field_columns: dict[str, str | None] = {}
        computed: list[str] = []
        for f in entry_list(
            dataset.get("fields"), where=f"Ossie dataset {dataset_name!r} fields"
        ):
            field_name = require_text(
                f.get("name"), where=f"Ossie dataset {dataset_name!r} field name"
            )
            qualified = f"{dataset_name}.{field_name}"
            self._record_ai_context(model_name, "fields", qualified, f)
            self._record_entity_extensions(model_name, "fields", qualified, f)
            expression = self._choose_expression(f)
            formulas = self._bi_formulas(f)
            if expression:
                column = _physical_column(expression)
            elif formulas:
                # A BI formula is no evidence of a column, and the field's
                # name is what the BI tool calls it.
                column = None
            else:
                column = field_name
            field_columns[field_name] = column
            if column is None:
                computed.append(f"{field_name} = {expression or '; '.join(formulas)}")
                continue
            if field_name != column:
                aliases.setdefault(column, []).append(field_name)
            columns.setdefault(
                column,
                Column(
                    name=column,
                    type=as_text(f.get("datatype")),
                    description=as_text(f.get("description")),
                ),
            )
        for column, names in aliases.items():
            col = columns[column]
            note = f"(Ossie field: {', '.join(names)})"
            col.description = f"{col.description} {note}".strip()
        return list(columns.values()), field_columns, computed

    @staticmethod
    def _named_metrics(
        entries: Any, *, where: str, prefix: str = ""
    ) -> list[tuple[str, dict[str, Any]]]:
        return [
            (prefix + require_text(m.get("name"), where=f"{where} name"), m)
            for m in entry_list(entries, where=where)
        ]

    def _check_overlay_keys(
        self,
        overlay: dict[str, Any],
        overlay_metrics: dict[str, Any],
        model_name: str,
        declared: set[str],
    ) -> None:
        """Name every vendor-block key that is not read (#183).

        The checks are ``YamlSource``'s, so a key means and is reported the
        same in either source. Three slips get their own message: a field the
        Ossie metric supplies, a metric the model does not declare (named by
        ``_warn_unmatched_overlay``, and not checked further, since its
        settings apply to nothing), and a top-level ``relationships``, since
        an agent team's ``required_filter`` or ``preferred`` has no Ossie home.
        """
        block = f"{self._vendor} block of model {model_name!r}"
        if "relationships" in overlay:
            logger.warning(
                "OssieSource: the %s has a 'relationships' key, which it does"
                " not read: relationships come from the Ossie model's own"
                " `relationships`. A `required_filter` or `preferred` has no"
                " Ossie home; declare it in a `yaml` entry under the"
                " contract's `semantic.sources`: in its"
                " `annotations.relationships` for an edge the Ossie model"
                " declares, or in its own `relationships` for a new one.",
                block,
            )
        _check_entry_keys(
            {k: v for k, v in overlay.items() if k != "relationships"},
            VENDOR_BLOCK_KEYS,
            where=block,
            strict=False,
            source="OssieSource",
        )
        for name, entry in overlay_metrics.items():
            if name not in declared:
                continue
            where = f"{block} metrics[{name!r}]"
            supplied = sorted(set(entry) & _OSSIE_SUPPLIED)
            if supplied:
                logger.warning(
                    "OssieSource: the %s sets %s, which the Ossie metric"
                    " itself supplies; the block's value is not applied. Set"
                    " it on the metric.",
                    where,
                    supplied,
                )
            _check_metric_keys(
                {k: v for k, v in entry.items() if k not in _OSSIE_SUPPLIED},
                known=VENDOR_METRIC_KEYS,
                label=where,
                strict=False,
                source="OssieSource",
            )
        for i, impact in enumerate(
            entry_list(overlay.get("metric_impacts"), where=f"{block} metric_impacts")
        ):
            _check_entry_keys(
                impact,
                METRIC_IMPACT_KEYS,
                where=f"{block} metric_impacts[{i}]",
                strict=False,
                source="OssieSource",
            )
        convention = overlay.get("decomposition_convention")
        if isinstance(convention, dict):
            _check_entry_keys(
                convention,
                DECOMPOSITION_CONVENTION_KEYS,
                where=f"{block} decomposition_convention",
                strict=False,
                source="OssieSource",
            )

    def _warn_unmatched_overlay(
        self, overlay_metrics: dict[str, Any], names: list[str]
    ) -> None:
        """Name a vendor-block key that reaches no metric.

        Its owners, tier and decompositions would otherwise vanish. Moving a
        metric onto its dataset renames it to ``dataset.metric``, which is the
        likeliest way for a key to stop matching, so that form is suggested.
        """
        known = set(names)
        for key in overlay_metrics:
            if key in known:
                continue
            scoped = [n for n in names if n.endswith(f".{key}")]
            hint = f" Did you mean {', '.join(map(repr, scoped))}?" if scoped else ""
            logger.warning(
                "OssieSource: the %s block names metric %r, which this model"
                " does not declare; its settings apply to nothing.%s",
                self._vendor,
                key,
                hint,
            )

    @staticmethod
    def _unique_key_sets(dataset: dict[str, Any]) -> list[tuple[str, ...]]:
        """Every column set that uniquely identifies a row in *dataset*."""
        keys: list[tuple[str, ...]] = []
        primary = dataset.get("primary_key") or []
        if primary:
            keys.append(tuple(primary))
        for unique in dataset.get("unique_keys") or []:
            if unique:
                keys.append(tuple(unique))
        return keys

    def _load_relationships(
        self,
        model: dict[str, Any],
        model_name: str,
        name_to_table: dict[str, str],
        keys_by_dataset: dict[str, list[tuple[str, ...]]],
        columns_by_dataset: dict[str, dict[str, str | None]],
    ) -> None:
        """Translate Ossie relationships into single-column edges.

        Ossie relationships are dataset-to-dataset with parallel
        ``from_columns``/``to_columns`` lists, and a ``cardinality``
        (apache/ossie#794) that is ``ManyToOne`` when absent.

        The keys are read one side at a time: a side whose dataset declares
        keys is unique exactly when its columns are one of them, and a side
        with no keys is taken at the cardinality. With no cardinality declared
        (or an unknown one), that reading is the type, as before #794.

        A declared cardinality stands, with one exception: when the keys read
        a type in ``FAN_OUT_TYPES`` and the declaration is not one, the keys'
        reading is the type. ``RelationshipChecker._check_fan_out`` fires only
        on those types, so the keys may add the fan-out flag but must never
        take it away: a ``ManyToOne`` whose ``to`` side is keyed on another
        column matches several ``to`` rows per ``from`` row, and reading the
        declaration would keep the check off (#176). A declaration that
        already fans out stands, so its type, and a frozen digest, does not
        move. A declaration the keys contradict is named either way.

        Keys are optional in Ossie, and absence of a key is not evidence of
        fan-out, so a dataset with no keys contradicts nothing — otherwise
        every model that simply omits keys would flood the fan-out checker
        with false positives.

        Composite joins are skipped rather than split. Our ``Relationship``
        has single-column endpoints, so emitting one edge per column pair
        would assert two independent joins that are individually wrong — a
        silent correctness bug in any path the join planner walks. Skipping
        loudly is the honest failure, matching ``CubeSource``.
        """
        for rel in entry_list(
            model.get("relationships"), where=f"{model_name} relationships"
        ):
            rel_name = rel.get("name", "<unnamed>")
            from_cols = rel.get("from_columns") or []
            to_cols = rel.get("to_columns") or []
            if len(from_cols) != 1 or len(to_cols) != 1:
                logger.warning(
                    "OssieSource: relationship %r joins on %d column(s);"
                    " Relationship endpoints are single columns, so this edge"
                    " is skipped rather than split into independently-wrong"
                    " pairs. No semantic source can express a composite join"
                    " yet; the agent will not see this one.",
                    rel_name,
                    max(len(from_cols), len(to_cols)),
                )
                continue

            from_table = name_to_table.get(rel.get("from", ""))
            to_table = name_to_table.get(rel.get("to", ""))
            if from_table is None or to_table is None:
                logger.warning(
                    "OssieSource: relationship %r references a dataset with no"
                    " physical table (query-backed or undeclared); skipped.",
                    rel_name,
                )
                continue

            # Relationships join on fields; an endpoint is a physical column.
            # A field not declared is taken as the column it names.
            from_fields = columns_by_dataset.get(rel.get("from", ""), {})
            to_fields = columns_by_dataset.get(rel.get("to", ""), {})
            from_column = from_fields.get(from_cols[0], from_cols[0])
            to_column = to_fields.get(to_cols[0], to_cols[0])
            if from_column is None or to_column is None:
                logger.warning(
                    "OssieSource: relationship %r joins on a computed field,"
                    " which is no column to join on; skipped.",
                    rel_name,
                )
                continue

            self._record_ai_context(model_name, "relationships", rel_name, rel)
            self._record_entity_extensions(model_name, "relationships", rel_name, rel)
            ai = _normalize_ai_context(rel.get("ai_context")) or {}
            declared = rel.get("cardinality")
            claim, explicit = self._cardinality_claim(rel_name, declared)
            from_keys = keys_by_dataset.get(rel.get("from", ""), [])
            to_keys = keys_by_dataset.get(rel.get("to", ""), [])
            # What the keys say, a side without keys taken at the claim.
            from_unique = _is_key(from_cols, from_keys) if from_keys else claim[0]
            to_unique = _is_key(to_cols, to_keys) if to_keys else claim[1]
            by_keys = _CARDINALITY[(from_unique, to_unique)]
            rel_type = by_keys
            if explicit:
                # The declaration stands, unless the keys say the join fans
                # out and it does not: keys may add the fan-out flag but never
                # take it away.
                declared_type = _CARDINALITY[claim]
                adds_fan_out = (
                    by_keys in FAN_OUT_TYPES and declared_type not in FAN_OUT_TYPES
                )
                rel_type = by_keys if adds_fan_out else declared_type
                contradicted = [
                    side
                    for side, claimed, keyed, unique in (
                        ("from", claim[0], bool(from_keys), from_unique),
                        ("to", claim[1], bool(to_keys), to_unique),
                    )
                    if claimed and keyed and not unique
                ]
                if contradicted:
                    logger.warning(
                        "OssieSource: relationship %r declares cardinality %r,"
                        " but its %s columns are not a declared key of that"
                        " dataset; it is read as %s.",
                        rel_name,
                        declared,
                        " and ".join(contradicted),
                        rel_type,
                    )

            self._relationships.append(
                Relationship(
                    from_=f"{from_table}.{from_column}",
                    to=f"{to_table}.{to_column}",
                    type=rel_type,
                    description=str(ai.get("instructions", "")),
                )
            )

    @staticmethod
    def _cardinality_claim(
        rel_name: str, declared: Any
    ) -> tuple[tuple[bool, bool], bool]:
        """What a cardinality says of each side, and whether it was declared.

        An unknown value is named and read as if absent: the default, with
        the keys deciding, as before #794.
        """
        if declared is None:
            return _DEFAULT_CLAIM, False
        spelled = "".join(c for c in str(declared) if c not in "_- ").casefold()
        claim = _CARDINALITY_CLAIMS.get(spelled)
        if claim is None:
            logger.warning(
                "OssieSource: relationship %r declares cardinality %r, which is"
                " not ManyToOne, OneToMany or OneToOne; it is read as if"
                " absent, from the keys.",
                rel_name,
                declared,
            )
            return _DEFAULT_CLAIM, False
        if claim == _CARDINALITY_CLAIMS["manytomany"]:
            logger.warning(
                "OssieSource: relationship %r declares cardinality %r, which the"
                " Ossie spec does not define; it is read as many_to_many.",
                rel_name,
                declared,
            )
        return claim, True

    def _load_metrics(
        self,
        metrics: list[tuple[str, dict[str, Any]]],
        model_name: str,
        overlay: dict[str, Any],
    ) -> None:
        """Build each metric, refusing one with no expression.

        ``source_model`` comes only from our vendor block. Without a
        ``from_sql`` it says the expression reads that table alone, and an
        Ossie expression names the model's datasets and fields, which may be
        renamed or computed, so nothing in the spec supports the claim.
        """
        for name, metric in metrics:
            self._record_ai_context(model_name, "metrics", name, metric)
            self._record_entity_extensions(model_name, "metrics", name, metric)
            expression = self._choose_expression(metric)
            # Written only in BI formula languages: valid Ossie with no SQL to
            # run. Kept, with the formulas as the reason, as dbt and Cube
            # report a metric they cannot express (#123).
            formulas = [] if expression else self._bi_formulas(metric)
            untranslated = (
                "written only in non-SQL dialects, so there is no SQL"
                f" expression to run; its definition: {'; '.join(formulas)}"
                if formulas
                else None
            )
            if not expression and not formulas:
                raise ValueError(
                    f"Ossie metric {name!r} has no expression: expected"
                    " `expression.sql` or a non-empty"
                    " `expression.nonportable_dialects`."
                )
            if name in self._metric_names:
                logger.warning(
                    "OssieSource: duplicate metric name %r; lookups return the"
                    " first one declared.",
                    name,
                )
            self._metric_names.add(name)
            # Our vendor block's fields, read by ``YamlSource``'s own parser so
            # the block reads every field a yaml metric does (#183). Keys the
            # Ossie metric supplies were named by ``_check_overlay_keys``.
            extra = overlay.get(name, {})
            governance = _parse_metric(
                {
                    **{k: v for k, v in extra.items() if k in VENDOR_METRIC_KEYS},
                    "name": name,
                },
                where=f"{self._vendor} block metrics[{name!r}]",
            )
            self._metrics.append(
                dataclasses.replace(
                    governance,
                    description=as_text(metric.get("description")),
                    sql_expression=expression,
                    untranslated=untranslated,
                )
            )

    def _load_metric_impacts(self, impacts: list[dict[str, Any]]) -> None:
        for impact in impacts:
            self._metric_impacts.append(
                MetricImpact(
                    from_metric=require_text(
                        impact.get("from"), where="Ossie metric_impacts[] from"
                    ),
                    to_metric=require_text(
                        impact.get("to"), where="Ossie metric_impacts[] to"
                    ),
                    direction=as_text(impact.get("direction"), "positive"),
                    confidence=as_text(impact.get("confidence"), "hypothesized"),
                    evidence=as_text(impact.get("evidence")),
                    description=as_text(impact.get("description")),
                    last_reviewed=parse_review_date(impact.get("last_reviewed")),
                )
            )

    def _choose_expression(self, entity: dict[str, Any]) -> str:
        """Choose one dialect's expression, deterministically; "" for none.

        The spec requires implementations to resolve multi-dialect
        expressions deterministically. Preference order is the caller's
        dialect, then the portable defaults, then the first declared entry —
        the last step chosen so a model written only in a vendor dialect
        still yields an expression. Dialect names are compared case-folded.
        An entity with no expression yields "", which a metric refuses.
        """
        expression = entity.get("expression")
        # `expression` authored as a bare list — a plausible slip, since its
        # payload is a list — has no dialects or `sql` to read, so it yields "".
        if not isinstance(expression, dict):
            return ""
        # An entry with an empty expression is no expression: kept, it would
        # be chosen ahead of a real one in a later dialect or in `sql`.
        dialects = [
            d
            for d in self._dialect_entries(expression)
            if isinstance(d, dict) and as_text(d.get("expression"))
        ]
        by_dialect = {
            as_text(d.get("dialect")).casefold(): as_text(d.get("expression"))
            for d in dialects
            if d.get("dialect")
        }
        # `sql` is the spec's one portable expression, written in Ossie SQL. The
        # spec gives an `OSSIE_SQL_2026` entry no meaning (apache/ossie#868),
        # but earlier versions did, so it stands in when there is no `sql`.
        portable = as_text(expression.get("sql"))
        if portable:
            by_dialect[_OSSIE_SQL.casefold()] = portable
        for preferred in self._dialect_preference:
            if preferred in by_dialect:
                return by_dialect[preferred]
        # The last resort is any declared entry *but* a BI formula: handed to
        # the agent as SQL, `SUM([Profit])` reads as a query to run or repair.
        for d in dialects:
            if as_text(d.get("dialect")).casefold() not in _NON_SQL_DIALECTS:
                return as_text(d.get("expression"))
        return ""

    def _bi_formulas(self, entity: dict[str, Any]) -> list[str]:
        """``DIALECT: formula`` for each non-SQL entry an entity declares."""
        expression = entity.get("expression")
        if not isinstance(expression, dict):
            return []
        return [
            f"{as_text(d.get('dialect'))}: {as_text(d.get('expression'))}"
            for d in self._dialect_entries(expression, count=False)
            if isinstance(d, dict)
            and as_text(d.get("dialect")).casefold() in _NON_SQL_DIALECTS
        ]

    def _dialect_entries(
        self, expression: dict[str, Any], *, count: bool = True
    ) -> list[Any]:
        """An expression's per-dialect entries; ``count`` off for a re-read."""
        entries = self._renamed(expression, "nonportable_dialects", count=count)
        return entries if isinstance(entries, list) else []

    def _renamed(self, entity: dict[str, Any], key: str, *, count: bool = True) -> Any:
        """*entity*'s value under *key*, or under the name it had before 0.3.

        The old name is still read and counted, for one warning per document
        after the load (:meth:`_warn_legacy_keys`). An entity with both is
        read as ``_MERGED_ON_BOTH`` says.
        """
        legacy_key = _RENAMED_KEYS[key][0]
        current, legacy = entity.get(key), entity.get(legacy_key)
        if legacy is not None and count:
            use = (key, current is not None)
            self._legacy_uses[use] = self._legacy_uses.get(use, 0) + 1
        if (
            key in _MERGED_ON_BOTH
            and isinstance(current, list)
            and isinstance(legacy, list)
        ):
            # Legacy first: a vendor in both keeps the later, current block,
            # and `_extension_blocks` names it.
            return legacy + current
        return current if current is not None else legacy

    def _warn_legacy_keys(self, path: str | Path) -> None:
        """One warning per legacy key the document uses, with its count."""
        for (key, ignored), uses in self._legacy_uses.items():
            legacy_key, change = _RENAMED_KEYS[key]
            if ignored:
                outcome = (
                    f"both are read, and a vendor in both keeps its `{key}` block"
                    if key in _MERGED_ON_BOTH
                    else f"`{legacy_key}` is ignored there"
                )
                logger.warning(
                    "OssieSource: %s has %d entity(ies) with both `%s` and `%s`; %s.",
                    path,
                    uses,
                    legacy_key,
                    key,
                    outcome,
                )
            else:
                logger.warning(
                    "OssieSource: %s uses `%s` in %d place(s); the current spec"
                    " %s. It is still read.",
                    path,
                    legacy_key,
                    uses,
                    change,
                )

    # -- extensions -------------------------------------------------------

    def _vendor_overlay(self, model: dict[str, Any], model_name: str) -> dict[str, Any]:
        """Split model-level extension blocks into ours and foreign extras.

        Parsing, and the handling of malformed or repeated blocks, is
        :func:`_extension_blocks`'s.
        """
        blocks = _extension_blocks(
            self._renamed(model, "nonportable_extensions"),
            where=f"model {model_name!r}",
            own_vendor=self._vendor,
        )
        payload = blocks.pop(self._vendor, {})
        if blocks:
            self._foreign_extensions.setdefault(model_name, {}).update(blocks)
        if payload is None:
            logger.warning(
                "OssieSource: model %r: `data` is empty in our own extension"
                " block (vendor %r), so nothing is read from it. If it has"
                " content, check that it is indented under `data`.",
                model_name,
                self._vendor,
            )
        return as_mapping(
            payload,
            where=f"model {model_name!r}: the `data` of our own extension block"
            f" (vendor {self._vendor!r})",
        )

    def _record_entity_extensions(
        self, model_name: str, kind: str, name: str, entity: dict[str, Any]
    ) -> None:
        """Carry the vendor blocks a dataset, field, metric or relationship holds.

        The schema allows ``nonportable_extensions`` on each, and producers use
        them: NVIDIA Auto-Ontology puts a metric's physical SQL on the metric.
        Our own block is read only at the model level, where it is keyed by
        metric name, so one found here is named rather than half-applied.
        """
        blocks = _extension_blocks(
            self._renamed(entity, "nonportable_extensions"), where=f"{kind} {name!r}"
        )
        if blocks.pop(self._vendor, None) is not None:
            logger.warning(
                "OssieSource: %s %r carries a %s block, which is read only at"
                " the model level; move it to the model-level block, keyed by"
                " metric name. It is ignored here.",
                kind,
                name,
                self._vendor,
            )
        if blocks:
            model = self._entity_extensions.setdefault(model_name, {})
            model.setdefault(kind, {})[name] = blocks

    def _record_ai_context(
        self, model_name: str, kind: str, name: str, entity: dict[str, Any]
    ) -> None:
        context = _normalize_ai_context(entity.get("ai_context"))
        if context is None or not name:
            return
        model = self._ai_context.setdefault(model_name, {})
        model.setdefault(kind, {})[name] = context

    # -- SemanticSource ---------------------------------------------------

    def get_metrics(self) -> list[MetricDefinition]:
        return list(self._metrics)

    def get_metric(self, name: str) -> MetricDefinition | None:
        for m in self._metrics:
            if m.name == name:
                return m
        return None

    def search_metrics(self, query: str) -> list[MetricDefinition]:
        return fuzzy_search_metrics(self._metrics, self.get_metric, query)

    def get_relationships(self) -> list[Relationship]:
        return list(self._relationships)

    def get_relationships_for_table(self, table: str) -> list[Relationship]:
        return list(self._rel_index.get(table, []))

    def get_table_schema(self, schema: str, table: str) -> TableSchema | None:
        return self._tables.get(f"{schema}.{table}")

    def get_table_schemas(self) -> dict[str, TableSchema]:
        return dict(self._tables)

    def get_metric_impacts(self) -> list[MetricImpact]:
        return list(self._metric_impacts)

    # -- ExtensibleSemanticSource -----------------------------------------

    def get_extras(self) -> dict[str, Any]:
        """Ossie content this library carries but does not interpret.

        Three sections, each keyed by model name first:

        ``ossie_ai_context``
            Every ``ai_context`` in the file, grouped by model then by entity
            kind. The spec's AI-grounding channel — synonyms, instructions,
            example questions — which has no counterpart in our vocabulary.
            Carried, not indexed: ``search_metrics`` still matches on name and
            description only, so Ossie synonyms never silently change
            retrieval.

        ``ossie_custom_extensions``
            Every model-level vendor block *except* ours, grouped by model
            then by vendor name; a legacy JSON-string payload is parsed where
            possible. The name predates ``nonportable_extensions`` and is
            kept, since renderers and frozen contracts name it.

        ``ossie_entity_extensions``
            Every vendor block on a dataset, field, metric or relationship,
            grouped by model, then entity kind (``datasets``, ``fields``,
            ``metrics``, ``relationships``), then entity name, then vendor.
            Fields are named ``dataset.field`` and dataset-scoped metrics
            ``dataset.metric``.

        A section is omitted entirely when empty rather than emitted as ``{}``.
        Extras ride into the contract's inline snapshot and its canonical
        bytes, so an always-present empty dict would add a noise key to every
        Ossie contract's digest and would trip a contract that declares
        ``expected_extras`` on rehydrate.

        Reachable in a prompt only when named in
        ``XmlPromptRenderer(extra_sections=...)``, like any other extras.
        """
        extras: dict[str, Any] = {}
        if self._ai_context:
            extras["ossie_ai_context"] = self._ai_context
        if self._foreign_extensions:
            extras["ossie_custom_extensions"] = self._foreign_extensions
        if self._entity_extensions:
            extras["ossie_entity_extensions"] = self._entity_extensions
        # Vendor payloads and ai_context are author-controlled and reach
        # ``contract_canonical_bytes`` through ``json.dumps``, so they get the
        # same coercion YamlSource applies to its own extras. This also
        # deep-copies, keeping ``get_extras`` a non-aliasing read like
        # ``get_metrics`` and ``get_relationships``.
        return jsonify_extras(extras, source="OssieSource")
