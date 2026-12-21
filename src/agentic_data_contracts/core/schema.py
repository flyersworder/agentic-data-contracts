"""Pydantic models for YAML data contract validation."""

from __future__ import annotations

import re
from datetime import date
from enum import StrEnum
from typing import Any, Self

from pydantic import BaseModel, Field, field_validator, model_validator

_SHA256_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


class Enforcement(StrEnum):
    BLOCK = "block"
    WARN = "warn"
    LOG = "log"


class SemanticSource(BaseModel):
    # Strict: a misspelled key (say ``digets``) must fail loudly. Silently
    # ignoring it would drop a pin the author believes is enforced.
    model_config = {"extra": "forbid"}

    type: str  # dbt | cube | ossie | yaml | custom
    # ``path`` references an external file; ``inline`` is a self-contained
    # snapshot of the semantics (YAML-source raw format) written by
    # ``DataContract.freeze_semantic_source()``. When ``inline`` is present it
    # wins, so a frozen contract is portable with no filesystem access. At least
    # one of the two must be set.
    path: str | None = None
    inline: dict[str, Any] | None = None
    # Load-time lint policy for a ``yaml`` source, threaded into
    # ``YamlSource(expected_extras=...)``. ``None`` (absent) keeps the
    # warn-and-carry default; a list — including the empty list, which is strict
    # mode — makes any undeclared top-level key a load error. Ignored by the
    # dbt, cube, and ossie loaders: the first two have no extras concept, and
    # an Ossie model's extras are synthesized by the parser under fixed keys
    # rather than authored as free top-level sections.
    #
    # Must not reach ``contract_digest``: a serialized field — even as ``null``
    # — would move every existing digest and invalidate every published ARD
    # attestation, and this is a policy about *reading* the source, not part of
    # what the agent sees. That exclusion lives in ``contract_canonical_bytes``
    # (``_CANONICAL_EXCLUDE``), NOT here as ``Field(exclude=True)``: a
    # field-level exclusion applies to every ``model_dump()``, so a tool that
    # round-trips a contract locally would silently lose the declaration and get
    # back the warning it had silenced.
    expected_extras: list[str] | None = None
    # Preferred expression dialect for an ``ossie`` source, threaded into
    # ``OssieSource(dialect=...)``: an engine-specific
    # ``nonportable_dialects`` entry in it beats the portable ``sql``. Ignored,
    # with a warning, by the other loaders. A load-time choice like
    # ``expected_extras``, and kept out of ``contract_digest`` the same way:
    # the frozen snapshot holds the expressions it chose, so the digest already
    # covers its effect. ``freeze_semantic_source`` clears it.
    dialect: str | None = None
    # Names this entry inside ``semantic.sources``, where it is required and
    # unique; a single ``semantic.source`` ignores it. Layered load errors name
    # the source by it. Kept out of ``contract_digest`` like ``dialect``
    # (``_CANONICAL_EXCLUDE``): it is spent once the sources are merged and
    # frozen, so serializing it, even as ``null``, would move existing digests.
    name: str | None = None
    # Expected ``sha256:<64 hex>`` digest of the file at ``path``, checked on
    # load (see ``semantic_source_digest()`` in ``core.pinning``). Normalized to
    # lowercase. Only meaningful with ``path``: an inline snapshot has no file
    # to check.
    #
    # Must not reach ``contract_digest``: it is a check on *reading* the source,
    # not part of what the agent sees, and a serialized field, even as ``null``,
    # would move every existing digest. The exclusion lives in
    # ``contract_canonical_bytes`` (``_CANONICAL_EXCLUDE``); the check itself
    # runs in ``DataContract._load_semantic_source_from_file``.
    digest: str | None = None
    # Free-form label saying where the file came from (a URL, a repo ref). It is
    # documentation for people, never read by the loader. Kept out of
    # ``contract_digest`` for the same reason as ``digest``.
    origin: str | None = None

    @field_validator("digest")
    @classmethod
    def _digest_well_formed(cls, v: str | None) -> str | None:
        if v is None:
            return v
        normalized = v.strip().lower()
        if not _SHA256_DIGEST.fullmatch(normalized):
            raise ValueError(
                f"digest must look like 'sha256:<64 hex>', got {v!r}; compute it"
                " with semantic_source_digest()"
            )
        return normalized

    @model_validator(mode="after")
    def path_or_inline_required(self) -> Self:
        if self.path is None and self.inline is None:
            raise ValueError(
                "semantic.source must set either 'path' (an external file) or"
                " 'inline' (a frozen snapshot) — got neither"
            )
        if self.digest is not None and (self.path is None or self.inline is not None):
            raise ValueError(
                "semantic.source 'digest' pins the file at 'path'; an 'inline'"
                " snapshot cannot be checked, so drop 'digest' or use 'path'"
            )
        return self


class AllowedTable(BaseModel):
    schema_: str = Field(alias="schema")
    tables: list[str] = Field(default_factory=list)
    description: str | None = None
    preferred: bool = False
    allowed_principals: list[str] | None = None
    blocked_principals: list[str] | None = None

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def principals_mutually_exclusive(self) -> Self:
        if self.allowed_principals is not None and self.blocked_principals is not None:
            raise ValueError(
                f"AllowedTable for schema '{self.schema_}' cannot set both "
                f"allowed_principals and blocked_principals — pick one"
            )
        return self


class RequiredFilterValues(BaseModel):
    """Per-principal allowlist of literal values for a WHERE-clause column.

    Pairs with ``QueryCheck.required_filter_values``: when a query references
    ``column``, every literal in the predicate must be a subset of the values
    keyed under the resolved principal. Principals absent from the map fall
    through (the rule does not apply to them) — pair with ``allowed_principals``
    on the rule for a hard deny on unknown callers.
    """

    model_config = {"extra": "forbid"}

    column: str
    values_by_principal: dict[str, list[str | int | float]]

    @field_validator("values_by_principal")
    @classmethod
    def values_non_empty(
        cls, v: dict[str, list[str | int | float]]
    ) -> dict[str, list[str | int | float]]:
        for principal, values in v.items():
            if not values:
                raise ValueError(
                    f"values_by_principal[{principal!r}] must be non-empty; "
                    f"omit the key entirely to deny that principal"
                )
        return v


class QueryCheck(BaseModel):
    required_filter: str | None = None
    required_filter_values: RequiredFilterValues | None = None
    no_select_star: bool | None = None
    blocked_columns: list[str] | None = None
    require_limit: bool | None = None
    max_joins: int | None = None

    @model_validator(mode="after")
    def at_most_one_filter(self) -> Self:
        if self.required_filter is not None and self.required_filter_values is not None:
            raise ValueError(
                "QueryCheck must not set both required_filter and "
                "required_filter_values — pick one (they target the same column)"
            )
        return self


class ResultCheck(BaseModel):
    column: str | None = None
    min_value: float | None = None
    max_value: float | None = None
    not_null: bool | None = None
    min_rows: int | None = None
    max_rows: int | None = None


class SemanticRule(BaseModel):
    model_config = {"extra": "forbid"}

    name: str
    description: str
    enforcement: Enforcement
    table: str | None = None
    allowed_principals: list[str] | None = None
    blocked_principals: list[str] | None = None
    query_check: QueryCheck | None = None
    result_check: ResultCheck | None = None

    @field_validator("table")
    @classmethod
    def table_must_be_qualified(cls, v: str | None) -> str | None:
        if v is not None and v != "*" and "." not in v:
            raise ValueError(
                f"table must be fully qualified as 'schema.table', got '{v}'"
            )
        return v

    @model_validator(mode="after")
    def at_most_one_check(self) -> Self:
        if self.query_check is not None and self.result_check is not None:
            raise ValueError("Rule must not have both query_check and result_check")
        return self

    @model_validator(mode="after")
    def principals_mutually_exclusive(self) -> Self:
        if self.allowed_principals is not None and self.blocked_principals is not None:
            raise ValueError(
                f"Rule '{self.name}' cannot set both allowed_principals "
                f"and blocked_principals — pick one"
            )
        return self


class Domain(BaseModel):
    """Catalog metadata for a business domain.

    A domain carries only governance/catalog facts — summary, description,
    ownership, and review cadence. Membership is metric-first: each metric
    declares the domains it belongs to (``MetricDefinition.domains``), so the
    domain does not list its metrics. Enumerate members by reverse-lookup with
    ``agentic_data_contracts.semantic.base.metrics_in_domain``.

    ``extra="forbid"`` so a stale ``metrics:`` key from a pre-0.26 contract fails
    loudly at load time rather than being silently dropped (which would leave the
    domain with no discoverable members).
    """

    model_config = {"extra": "forbid"}

    name: str
    summary: str
    description: str
    tables: list[str] = Field(default_factory=list)
    last_reviewed: date | None = None
    # Owners are teams, not individuals (convention, not validated): the
    # business owner owns the definition + review cadence, the operational
    # owner owns data health (DQ, backfills).
    business_owner: str | None = None
    operational_owner: str | None = None


class SemanticConfig(BaseModel):
    model_config = {"extra": "forbid"}

    source: SemanticSource | None = None
    # An ordered list of named semantic sources, merged at load, as the layered
    # alternative to a single ``source``. Always ``None`` after freezing, and
    # kept out of ``contract_digest`` (``_CANONICAL_EXCLUDE``).
    sources: list[SemanticSource] | None = None
    allowed_tables: list[AllowedTable] = Field(default_factory=list)
    forbidden_operations: list[str] = Field(default_factory=list)
    rules: list[SemanticRule] = Field(default_factory=list)
    domains: list[Domain] = Field(default_factory=list)

    @model_validator(mode="after")
    def _one_source_form(self) -> Self:
        if self.sources is None:
            return self
        if self.source is not None:
            raise ValueError(
                "semantic sets both `source` and `sources` — pick one: use"
                " `source` for a single source, `sources` for a layered list"
            )
        if not self.sources:
            raise ValueError("semantic `sources` is empty — list at least one source")
        seen: set[str] = set()
        for i, entry in enumerate(self.sources):
            if entry.name is None:
                raise ValueError(f"semantic.sources[{i}] needs a `name`")
            # A `use` value is stripped before it is matched, so a padded name
            # could never be chosen, and a blank one names nothing.
            if not entry.name.strip():
                raise ValueError(
                    f"semantic.sources[{i}] name is blank; rename it, since a"
                    " `use` chooses a source by its name"
                )
            if entry.name != entry.name.strip():
                raise ValueError(
                    f"semantic.sources[{i}] name {entry.name!r} has leading or"
                    " trailing whitespace, which a `use` cannot match; rename"
                    f" it to {entry.name.strip()!r}"
                )
            if entry.name in seen:
                raise ValueError(
                    f"semantic.sources has a duplicate source name '{entry.name}'"
                )
            seen.add(entry.name)
            # An inline snapshot is always read as yaml, so inside `sources`
            # any other type would be ignored without a word and the entry
            # loaded as a yaml overlay. A single `source` is left as it was.
            if entry.inline is not None and entry.type.lower() != "yaml":
                raise ValueError(
                    f"semantic.sources entry '{entry.name}' has type"
                    f" '{entry.type}' and an inline snapshot, but an inline"
                    " entry is always read as a yaml source. Set `type: yaml`,"
                    " or replace `inline` with a `path` to the"
                    f" {entry.type} file."
                )
        return self


class ResourceConfig(BaseModel):
    cost_limit_usd: float | None = None
    # gt=0: zero is not "no limit" (that is None), and would block every query.
    # allow_inf_nan=False: YAML `.inf` is not "no limit" either, and no timer
    # can be armed for it.
    max_query_time_seconds: float | None = Field(
        default=None, gt=0, allow_inf_nan=False
    )
    max_retries: int | None = None
    max_rows_scanned: int | None = None
    token_budget: int | None = None


class TemporalConfig(BaseModel):
    max_duration_seconds: float | None = None


class SuccessCriterionConfig(BaseModel):
    name: str
    weight: float = Field(ge=0.0, le=1.0, default=1.0)


class DataContractSchema(BaseModel):
    version: str = "1.0"
    name: str
    semantic: SemanticConfig
    resources: ResourceConfig | None = None
    temporal: TemporalConfig | None = None
    success_criteria: list[SuccessCriterionConfig] = Field(default_factory=list)
