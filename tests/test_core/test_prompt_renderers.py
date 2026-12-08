"""Tests for PromptRenderer protocol and XmlPromptRenderer."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest

from agentic_data_contracts.core.contract import DataContract
from agentic_data_contracts.core.prompt import PromptRenderer, XmlPromptRenderer
from agentic_data_contracts.core.schema import (
    AllowedTable,
    DataContractSchema,
    Domain,
    SemanticConfig,
)
from agentic_data_contracts.semantic.base import (
    MetricDefinition,
    MetricImpact,
    Relationship,
)
from agentic_data_contracts.semantic.yaml_source import YamlSource

# ---------------------------------------------------------------------------
# FakeSemanticSource — mirrors test_scalability.py
# ---------------------------------------------------------------------------


class FakeSemanticSource:
    """Fake source with configurable metric count."""

    def __init__(
        self, count: int, *, domains: dict[str, list[str]] | None = None
    ) -> None:
        self._metrics = [
            MetricDefinition(
                name=f"metric_{i}",
                description=f"Description for metric {i}",
                sql_expression=f"SUM(col_{i})",
            )
            for i in range(count)
        ]
        self._domains = domains

    def get_metrics(self) -> list[MetricDefinition]:
        return list(self._metrics)

    def get_metric(self, name: str) -> MetricDefinition | None:
        for m in self._metrics:
            if m.name == name:
                return m
        return None

    def get_table_schema(self, schema: str, table: str):  # noqa: ANN201
        return None

    def get_table_schemas(self):  # noqa: ANN201
        return {}

    def search_metrics(self, query: str) -> list[MetricDefinition]:
        return []

    def get_relationships(self) -> list[Relationship]:
        return []

    def get_relationships_for_table(self, table: str) -> list[Relationship]:
        return []

    def get_metric_impacts(self) -> list[MetricImpact]:
        return []


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _load(fixtures_dir: Path) -> DataContract:
    return DataContract.from_yaml(fixtures_dir / "valid_contract.yml")


def _make_contract_with_domains() -> DataContract:
    # Domains are catalog-only; metric membership lives on the metrics.
    domains = [
        Domain(
            name="domain_a",
            summary="Domain A",
            description="Domain A metrics.",
        ),
        Domain(
            name="domain_b",
            summary="Domain B",
            description="Domain B metrics.",
        ),
    ]
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            allowed_tables=[
                AllowedTable.model_validate({"schema": "public", "tables": ["t"]}),
            ],
            domains=domains,
        ),
    )
    return DataContract(schema)


def _make_minimal_contract() -> DataContract:
    schema = DataContractSchema(
        name="minimal",
        semantic=SemanticConfig(
            allowed_tables=[
                AllowedTable.model_validate({"schema": "public", "tables": ["t"]}),
            ],
        ),
    )
    return DataContract(schema)


# ---------------------------------------------------------------------------
# Test 1 — protocol conformance
# ---------------------------------------------------------------------------


def test_claude_renderer_satisfies_protocol() -> None:
    renderer = XmlPromptRenderer()
    assert isinstance(renderer, PromptRenderer)


# ---------------------------------------------------------------------------
# Test 2 — allowed_tables section
# ---------------------------------------------------------------------------


def test_claude_renderer_allowed_tables(fixtures_dir: Path) -> None:
    contract = _load(fixtures_dir)
    renderer = XmlPromptRenderer()
    output = renderer.render(contract)

    assert '<data_contract name="revenue-analysis">' in output
    assert "</data_contract>" in output
    assert "<allowed_tables>" in output
    assert "</allowed_tables>" in output
    assert "Only query these tables:" in output
    assert "analytics.orders" in output
    assert "analytics.customers" in output
    assert "analytics.subscriptions" in output


def test_claude_renderer_allowed_tables_with_schema_annotations() -> None:
    """description and preferred on AllowedTable should surface in the prompt."""
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            allowed_tables=[
                AllowedTable.model_validate(
                    {
                        "schema": "analytics",
                        "tables": ["orders"],
                        "description": "Curated analytics layer",
                        "preferred": True,
                    }
                ),
                AllowedTable.model_validate(
                    {
                        "schema": "raw",
                        "tables": ["events"],
                        "description": "Raw ingestion tables",
                    }
                ),
                AllowedTable.model_validate({"schema": "staging", "tables": ["_tmp"]}),
            ],
        ),
    )
    output = XmlPromptRenderer().render(DataContract(schema))

    # Annotated schemas appear with their metadata.
    assert 'name="analytics"' in output
    assert 'preferred="true"' in output
    assert 'description="Curated analytics layer"' in output
    assert 'name="raw"' in output
    assert 'description="Raw ingestion tables"' in output

    # Schemas without annotations are not listed in the schema-annotation block
    # (they still appear in the flat table list).
    assert 'name="staging"' not in output
    assert "staging._tmp" in output


# ---------------------------------------------------------------------------
# Test 3 — constraints section
# ---------------------------------------------------------------------------


def test_claude_renderer_constraints(fixtures_dir: Path) -> None:
    contract = _load(fixtures_dir)
    renderer = XmlPromptRenderer()
    output = renderer.render(contract)

    assert "<constraints>" in output
    assert "</constraints>" in output

    # forbidden operations
    assert "DELETE" in output
    assert "DROP" in output
    assert "TRUNCATE" in output
    assert "UPDATE" in output
    assert "INSERT" in output

    # block rules
    assert "violations block execution" in output
    assert "tenant_isolation" in output
    assert "no_select_star" in output

    # warn rules
    assert "violations produce warnings" in output
    assert "use_approved_metrics" in output


# ---------------------------------------------------------------------------
# Test 4 — resource_limits section
# ---------------------------------------------------------------------------


def test_claude_renderer_resource_limits(fixtures_dir: Path) -> None:
    contract = _load(fixtures_dir)
    renderer = XmlPromptRenderer()
    output = renderer.render(contract)

    assert "<resource_limits>" in output
    assert "</resource_limits>" in output

    # resource values
    assert "5.00" in output  # cost_limit_usd
    assert "30" in output  # max_query_time_seconds
    assert "3" in output  # max_retries
    assert "1000000" in output or "1,000,000" in output  # max_rows_scanned
    assert "50000" in output or "50,000" in output  # token_budget

    # temporal value merged in
    assert "300" in output  # max_duration_seconds


# ---------------------------------------------------------------------------
# Test 5 — no resources omits section
# ---------------------------------------------------------------------------


def test_claude_renderer_no_resources() -> None:
    contract = _make_minimal_contract()
    renderer = XmlPromptRenderer()
    output = renderer.render(contract)

    assert "<resource_limits>" not in output


def test_claude_renderer_no_constraints() -> None:
    """Contracts with no forbidden ops or rules omit the constraints section."""
    contract = _make_minimal_contract()
    renderer = XmlPromptRenderer()
    output = renderer.render(contract)

    assert "<constraints>" not in output


# ---------------------------------------------------------------------------
# Test 6 — small metric set with semantic_source.yml
# ---------------------------------------------------------------------------


def test_claude_renderer_metrics_small_set(fixtures_dir: Path) -> None:
    contract = _load(fixtures_dir)
    source = YamlSource(fixtures_dir / "semantic_source.yml")
    renderer = XmlPromptRenderer()
    output = renderer.render(contract, semantic_source=source)

    # valid_contract.yml has domains, so we get <available_domains> instead
    assert "<available_domains>" in output
    assert "</available_domains>" in output
    assert "revenue" in output
    assert "engagement" in output


# ---------------------------------------------------------------------------
# Test 7 — large metric set (>20) with domains
# ---------------------------------------------------------------------------


def test_claude_renderer_metrics_large_set_with_domains() -> None:
    contract = _make_contract_with_domains()
    source = FakeSemanticSource(30)
    renderer = XmlPromptRenderer()
    output = renderer.render(contract, semantic_source=source)

    assert "<available_domains>" in output
    assert "domain_a" in output
    assert "domain_b" in output
    # Above the detail threshold, names are still listed (descriptions never
    # are, with domains). This fake source declares no domains, so all 30
    # names go in the one group for metrics outside every cataloged domain.
    assert '<metric name="metric_0" />' in output
    assert '<metric name="metric_29" />' in output
    assert "Description for metric 0" not in output
    assert "<other_metrics>" in output


# ---------------------------------------------------------------------------
# Test 8 — large metric set (>20) without domains
# ---------------------------------------------------------------------------


def test_claude_renderer_metrics_large_set_no_domains() -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            allowed_tables=[
                AllowedTable.model_validate({"schema": "public", "tables": ["t"]}),
            ],
        ),
    )
    contract = DataContract(schema)
    source = FakeSemanticSource(30)
    renderer = XmlPromptRenderer()
    output = renderer.render(contract, semantic_source=source)

    assert "<available_metrics>" in output
    # Above the detail threshold: every name, no descriptions.
    assert '<metric name="metric_0" />' in output
    assert '<metric name="metric_29" />' in output
    assert "Description for metric 0" not in output


# ---------------------------------------------------------------------------
# Test 9 — no semantic source but contract has source config → fallback tag
# ---------------------------------------------------------------------------


def test_claude_renderer_no_semantic_source_with_config_and_domains(
    fixtures_dir: Path,
) -> None:
    """Contract with domains + source config but no source object → domain index."""
    contract = _load(fixtures_dir)
    renderer = XmlPromptRenderer()
    output = renderer.render(contract, semantic_source=None)

    assert "<available_domains>" in output
    assert "revenue" in output
    assert "<available_metrics>" not in output


def test_claude_renderer_no_semantic_source_with_config_no_domains() -> None:
    """Contract with source config but no domains → semantic_source fallback tag."""
    from agentic_data_contracts.core.schema import (
        SemanticSource as SemanticSourceConfig,
    )

    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            allowed_tables=[
                AllowedTable.model_validate({"schema": "public", "tables": ["t"]})
            ],
            source=SemanticSourceConfig(type="dbt", path="./manifest.json"),
        ),
    )
    contract = DataContract(schema)
    renderer = XmlPromptRenderer()
    output = renderer.render(contract, semantic_source=None)

    assert "<semantic_source>" in output
    assert "</semantic_source>" in output
    assert "dbt" in output
    assert "<available_domains>" not in output
    assert "<available_metrics>" not in output


# ---------------------------------------------------------------------------
# Test 10 — relationships present
# ---------------------------------------------------------------------------


def test_claude_renderer_relationships(fixtures_dir: Path) -> None:
    contract = _load(fixtures_dir)
    source = YamlSource(fixtures_dir / "semantic_source.yml")
    renderer = XmlPromptRenderer()
    output = renderer.render(contract, semantic_source=source)

    assert "<table_relationships>" in output
    assert "</table_relationships>" in output
    assert "analytics.orders.customer_id" in output
    assert "analytics.customers.id" in output


def test_claude_renderer_relationship_preferred_attribute(
    fixtures_dir: Path,
) -> None:
    """A Relationship with preferred=True surfaces as preferred="true" in XML."""
    source = YamlSource(fixtures_dir / "relationships_preferred.yml")
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            allowed_tables=[
                AllowedTable.model_validate(
                    {"schema": "analytics", "tables": ["orders", "users"]}
                ),
            ],
        ),
    )
    output = XmlPromptRenderer().render(DataContract(schema), semantic_source=source)

    # Preferred edge carries the attribute on its <relationship> tag.
    assert 'preferred="true"' in output
    # Non-preferred edges in the same fixture do not.
    assert output.count('preferred="true"') == 1


# ---------------------------------------------------------------------------
# Test 11 — no relationships omits section
# ---------------------------------------------------------------------------


def test_claude_renderer_no_relationships() -> None:
    contract = _make_minimal_contract()
    source = FakeSemanticSource(5)  # get_relationships() returns []
    renderer = XmlPromptRenderer()
    output = renderer.render(contract, semantic_source=source)

    assert "<table_relationships>" not in output


# ---------------------------------------------------------------------------
# Test 12 — custom renderer via to_system_prompt
# ---------------------------------------------------------------------------


def test_custom_renderer_via_to_system_prompt(fixtures_dir: Path) -> None:
    """Users can pass their own renderer to to_system_prompt."""

    class MyRenderer:
        def render(self, contract, semantic_source=None, principal=None):
            return f"CUSTOM: {contract.name}"

    dc = DataContract.from_yaml(fixtures_dir / "valid_contract.yml")
    prompt = dc.to_system_prompt(semantic_source=None, renderer=MyRenderer())
    assert prompt == "CUSTOM: revenue-analysis"


def test_to_system_prompt_defaults_to_claude_renderer(fixtures_dir: Path) -> None:
    dc = DataContract.from_yaml(fixtures_dir / "valid_contract.yml")
    prompt = dc.to_system_prompt(semantic_source=None)
    assert '<data_contract name="revenue-analysis">' in prompt
    assert "<constraints>" in prompt


# ---------------------------------------------------------------------------
# Principal-scoped rendering of required_filter_values
# ---------------------------------------------------------------------------


def test_filter_values_rendered_for_caller(fixtures_dir: Path) -> None:
    """When the caller is in the values_by_principal map, render their row inline
    so the agent knows the constraint upfront."""
    dc = DataContract.from_yaml(fixtures_dir / "filter_values_contract.yml")
    prompt = dc.to_system_prompt(principal="partner@co.com")
    assert "partner_account_scope" in prompt
    assert "account_id" in prompt
    # Partner's own values appear:
    assert "123" in prompt
    assert "456" in prompt
    # Other principals' values must NOT leak:
    assert "999" not in prompt
    assert "vip@co.com" not in prompt


def test_filter_values_omitted_for_unmapped_caller(fixtures_dir: Path) -> None:
    """A caller not in the values map should not see any per-principal values
    (the rule does not apply to them)."""
    dc = DataContract.from_yaml(fixtures_dir / "filter_values_contract.yml")
    prompt = dc.to_system_prompt(principal="other@co.com")
    assert "partner_account_scope" in prompt  # rule still listed
    # No principal-specific values leak:
    assert "123" not in prompt
    assert "456" not in prompt
    assert "999" not in prompt


def test_filter_values_omitted_when_no_principal(fixtures_dir: Path) -> None:
    """No identity → render the rule's name/description but not any values."""
    dc = DataContract.from_yaml(fixtures_dir / "filter_values_contract.yml")
    prompt = dc.to_system_prompt()
    assert "partner_account_scope" in prompt
    assert "123" not in prompt
    assert "999" not in prompt
    assert "</data_contract>" in prompt


def test_fallback_omits_path_for_frozen_contract(fixtures_dir: Path) -> None:
    """A frozen (inline-only) contract has no external path; the semantic-source
    fallback must not emit `<path>None</path>`."""
    dc = DataContract.from_yaml(fixtures_dir / "roundtrip_contract.yml")
    dc.freeze_semantic_source()  # path -> None
    prompt = dc.to_system_prompt()  # no semantic_source -> fallback renders
    assert "<path>None</path>" not in prompt
    assert "<path>" not in prompt


# ---------------------------------------------------------------------------
# Constructor-parameter detail thresholds
# ---------------------------------------------------------------------------


def _rel_source(count: int):  # noqa: ANN202
    """A source carrying `count` distinct relationships and nothing else."""

    class _Source(FakeSemanticSource):
        def __init__(self) -> None:
            super().__init__(0)
            self._rels = [
                Relationship(
                    from_=f"analytics.t{i}.id",
                    to=f"analytics.t{i + 1}.t{i}_id",
                    description=f"join {i}",
                )
                for i in range(count)
            ]

        def get_relationships(self) -> list[Relationship]:
            return list(self._rels)

    return _Source()


def test_relationship_threshold_none_never_degrades() -> None:
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        _rel_source(52),
        renderer=XmlPromptRenderer(relationship_detail_threshold=None),
    )
    assert "<from>analytics.t0.id</from>" in prompt
    assert "join_count=" not in prompt


def test_threshold_below_default_degrades_earlier_than_the_class_default() -> None:
    """5 relationships degrade at 3 but would NOT degrade at the class default 30."""
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        _rel_source(5),
        renderer=XmlPromptRenderer(relationship_detail_threshold=3),
    )
    assert "join_count=" in prompt
    assert "<from>analytics.t0.id</from>" not in prompt


def test_threshold_above_default_keeps_detail_the_class_default_would_drop() -> None:
    """52 relationships keep detail at 100 but WOULD degrade at the class default 30."""
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        _rel_source(52),
        renderer=XmlPromptRenderer(relationship_detail_threshold=100),
    )
    assert "<from>analytics.t0.id</from>" in prompt
    assert "join_count=" not in prompt


def test_omitted_threshold_falls_back_to_class_attribute() -> None:
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(_rel_source(52), renderer=XmlPromptRenderer())
    assert "join_count=" in prompt  # class default of 30 still applies


def test_subclass_class_attribute_still_wins_over_default() -> None:
    class Loose(XmlPromptRenderer):
        RELATIONSHIP_DETAIL_THRESHOLD = 100

    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(_rel_source(52), renderer=Loose())
    assert "<from>analytics.t0.id</from>" in prompt


def test_metric_threshold_none_never_degrades() -> None:
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        FakeSemanticSource(30),
        renderer=XmlPromptRenderer(metric_detail_threshold=None),
    )
    assert '<metric name="metric_0">' in prompt
    assert "metrics available" not in prompt


def test_metric_threshold_below_default_degrades_earlier() -> None:
    """5 metrics go names-only at 3 but would stay detailed at the default 20."""
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        FakeSemanticSource(5),
        renderer=XmlPromptRenderer(metric_detail_threshold=3),
    )
    assert '<metric name="metric_0" />' in prompt
    assert '<metric name="metric_0">' not in prompt


def test_metric_subclass_class_attribute_still_wins_over_default() -> None:
    class Loose(XmlPromptRenderer):
        METRIC_DETAIL_THRESHOLD = 100

    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(FakeSemanticSource(30), renderer=Loose())
    assert '<metric name="metric_0">' in prompt


# ---------------------------------------------------------------------------
# Degradation is logged and disclosed, not silent
# ---------------------------------------------------------------------------

_PROMPT_LOGGER = "agentic_data_contracts.core.prompt"


def _prompt_logs(caplog) -> list[str]:  # noqa: ANN001
    """Fully-formatted messages from the prompt logger only.

    ``caplog.records`` collects records from *every* logger that propagates, so
    filtering by name is what keeps these assertions from breaking when an
    unrelated library logs during the same call.
    """
    return [r.getMessage() for r in caplog.records if r.name == _PROMPT_LOGGER]


def test_relationship_degradation_logs(caplog) -> None:  # noqa: ANN001
    contract = _make_minimal_contract()
    with caplog.at_level(logging.INFO, logger=_PROMPT_LOGGER):
        contract.to_system_prompt(
            _rel_source(52),
            renderer=XmlPromptRenderer(relationship_detail_threshold=30),
        )
    assert any(
        "52 relationships exceeds relationship_detail_threshold=30" in m
        for m in _prompt_logs(caplog)
    )


def test_relationship_degradation_hint_names_what_it_dropped() -> None:
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        _rel_source(52),
        renderer=XmlPromptRenderer(relationship_detail_threshold=30),
    )
    assert "join keys omitted above threshold 30" in prompt


def test_metric_degradation_logs(caplog) -> None:  # noqa: ANN001
    contract = _make_minimal_contract()
    with caplog.at_level(logging.INFO, logger=_PROMPT_LOGGER):
        contract.to_system_prompt(
            FakeSemanticSource(30),
            renderer=XmlPromptRenderer(metric_detail_threshold=20),
        )
    assert any(
        "30 metrics exceeds metric_detail_threshold=20" in m
        for m in _prompt_logs(caplog)
    )


def test_no_log_when_not_degrading(caplog) -> None:  # noqa: ANN001
    contract = _make_minimal_contract()
    with caplog.at_level(logging.INFO, logger=_PROMPT_LOGGER):
        contract.to_system_prompt(_rel_source(5), renderer=XmlPromptRenderer())
    assert _prompt_logs(caplog) == []


# ---------------------------------------------------------------------------
# Consumer-named extras sections (opt-in by name, in both directions)
# ---------------------------------------------------------------------------


class _ExtrasSource(FakeSemanticSource):
    """A FakeSemanticSource that also satisfies ExtensibleSemanticSource."""

    def __init__(self, extras: dict[str, Any]) -> None:
        super().__init__(0)
        self._extras = extras

    def get_extras(self) -> dict[str, Any]:
        return dict(self._extras)


_EXTRAS = {"column_hints": [{"table": "analytics.orders", "prefer": "order_total"}]}


def test_extras_do_not_render_unless_named() -> None:
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        _ExtrasSource(_EXTRAS), renderer=XmlPromptRenderer()
    )
    assert "column_hints" not in prompt


def test_named_extra_renders_with_the_default_formatter() -> None:
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        _ExtrasSource(_EXTRAS),
        renderer=XmlPromptRenderer(extra_sections=["column_hints"]),
    )
    assert "<column_hints>" in prompt
    assert "</column_hints>" in prompt
    assert "prefer: order_total" in prompt
    assert prompt.index("<column_hints>") < prompt.index("</data_contract>")


def test_custom_callable_receives_name_and_payload_and_is_used_verbatim() -> None:
    seen: list[tuple[str, Any]] = []

    def render(name: str, payload: Any) -> list[str]:
        seen.append((name, payload))
        return [f"<{name}>CUSTOM</{name}>"]

    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        _ExtrasSource(_EXTRAS),
        renderer=XmlPromptRenderer(extra_sections={"column_hints": render}),
    )
    assert "<column_hints>CUSTOM</column_hints>" in prompt
    assert seen == [("column_hints", _EXTRAS["column_hints"])]


def test_named_sections_render_in_the_order_given() -> None:
    contract = _make_minimal_contract()
    src = _ExtrasSource({"b_section": ["b"], "a_section": ["a"]})
    prompt = contract.to_system_prompt(
        src, renderer=XmlPromptRenderer(extra_sections=["b_section", "a_section"])
    )
    assert prompt.index("<b_section>") < prompt.index("<a_section>")


def test_naming_an_absent_section_warns_and_renders_nothing(caplog) -> None:  # noqa: ANN001
    contract = _make_minimal_contract()
    with caplog.at_level(logging.WARNING, logger=_PROMPT_LOGGER):
        prompt = contract.to_system_prompt(
            _ExtrasSource(_EXTRAS),
            renderer=XmlPromptRenderer(extra_sections=["colum_hints"]),
        )
    assert "colum_hints" not in prompt
    assert any("colum_hints" in m for m in _prompt_logs(caplog))


def test_a_raising_custom_renderer_propagates() -> None:
    def boom(name: str, payload: Any) -> list[str]:
        raise RuntimeError("bad renderer")

    contract = _make_minimal_contract()
    with pytest.raises(RuntimeError, match="bad renderer"):
        contract.to_system_prompt(
            _ExtrasSource(_EXTRAS),
            renderer=XmlPromptRenderer(extra_sections={"column_hints": boom}),
        )


def test_non_extensible_source_renders_no_extras() -> None:
    contract = _make_minimal_contract()
    prompt = contract.to_system_prompt(
        FakeSemanticSource(3),
        renderer=XmlPromptRenderer(extra_sections=["column_hints"]),
    )
    assert "column_hints" not in prompt


def test_a_bare_string_of_extra_sections_is_rejected() -> None:
    """``str`` satisfies ``Sequence[str]``, so this would iterate characters.

    Against a non-extensible source that failure is completely silent: eleven
    single-character section names, none of them carried, nothing rendered.
    """
    with pytest.raises(TypeError, match=r"\['column_hints'\]"):
        XmlPromptRenderer(extra_sections="column_hints")


# ---------------------------------------------------------------------------
# Pre-v0.40.0 subclasses that define their own __init__
# ---------------------------------------------------------------------------


class _LegacySubclass(XmlPromptRenderer):
    """The shape that was legal before v0.40.0 gave the renderer a constructor.

    With no ``__init__`` on the base class, a subclass could define its own and
    never call ``super().__init__()``. Such a subclass has none of the instance
    attributes the render path now reads.
    """

    def __init__(self, tag: str) -> None:  # deliberately no super().__init__()
        self.tag = tag


def test_legacy_subclass_without_super_init_still_renders() -> None:
    contract = _make_minimal_contract()
    prompt = _LegacySubclass("x").render(contract, _rel_source(5))
    assert "<from>analytics.t0.id</from>" in prompt


def test_legacy_subclass_falls_back_to_the_class_attribute_thresholds() -> None:
    """Not just "does not crash": the class constants must still govern.

    They were kept at v0.40.0 precisely so subclass overrides keep working, so
    a subclass overriding the constant must degrade at *its* number.
    """

    class _LegacyLoose(_LegacySubclass):
        RELATIONSHIP_DETAIL_THRESHOLD = 3
        METRIC_DETAIL_THRESHOLD = 2
        METRIC_INDEX_THRESHOLD = 4

    contract = _make_minimal_contract()
    renderer = _LegacyLoose("x")
    assert "join_count=" in renderer.render(contract, _rel_source(5))
    names_only = renderer.render(contract, FakeSemanticSource(3))
    assert '<metric name="metric_0" />' in names_only
    assert "5 metrics available" in renderer.render(contract, FakeSemanticSource(5))


def test_legacy_subclass_renders_no_extras() -> None:
    """No ``extra_sections`` attribute means the opt-in list is empty, not a crash."""
    contract = _make_minimal_contract()
    prompt = _LegacySubclass("x").render(contract, _ExtrasSource(_EXTRAS))
    assert "column_hints" not in prompt


def test_semantic_source_fallback_renders_one_block_per_sources_entry() -> None:
    from agentic_data_contracts.core.schema import (
        SemanticSource as SemanticSourceConfig,
    )

    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            allowed_tables=[
                AllowedTable.model_validate({"schema": "public", "tables": ["t"]})
            ],
            sources=[
                SemanticSourceConfig(name="a", type="dbt", path="vendor/orders.yml"),
                SemanticSourceConfig(name="b", type="yaml", inline={"metrics": []}),
                SemanticSourceConfig(name="c", type="yaml", path="overlay.yml"),
            ],
        ),
    )
    output = XmlPromptRenderer().render(DataContract(schema), semantic_source=None)

    assert output.count("<semantic_source>") == 3
    assert output.count("</semantic_source>") == 3
    assert "<path>vendor/orders.yml</path>" in output
    assert "<path>overlay.yml</path>" in output
    assert output.index("vendor/orders.yml") < output.index("overlay.yml")
    assert output.count("Metric definitions are embedded in this contract.") == 1
