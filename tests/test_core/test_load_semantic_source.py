"""Tests for DataContract.load_semantic_source() auto-loading."""

import logging
from pathlib import Path

import pytest

from agentic_data_contracts.core.contract import (
    DataContract,
    SemanticSourceUnavailableError,
)
from agentic_data_contracts.core.schema import (
    DataContractSchema,
    SemanticConfig,
)
from agentic_data_contracts.core.schema import (
    SemanticSource as SemanticSourceConfig,
)
from agentic_data_contracts.semantic.cube import CubeSource
from agentic_data_contracts.semantic.dbt import DbtSource
from agentic_data_contracts.semantic.layered import LayeredSource
from agentic_data_contracts.semantic.ossie import OssieSource
from agentic_data_contracts.semantic.yaml_source import YamlSource


def test_load_yaml_source(fixtures_dir: Path) -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="yaml",
                path=str(fixtures_dir / "semantic_source.yml"),
            ),
        ),
    )
    dc = DataContract(schema)
    source = dc.load_semantic_source()
    assert isinstance(source, YamlSource)
    assert len(source.get_metrics()) == 2


def test_load_dbt_source(fixtures_dir: Path) -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="dbt",
                path=str(fixtures_dir / "sample_dbt_manifest.json"),
            ),
        ),
    )
    dc = DataContract(schema)
    source = dc.load_semantic_source()
    assert isinstance(source, DbtSource)
    assert len(source.get_metrics()) == 1


def test_load_cube_source(fixtures_dir: Path) -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="cube",
                path=str(fixtures_dir / "sample_cube_schema.yml"),
            ),
        ),
    )
    dc = DataContract(schema)
    source = dc.load_semantic_source()
    assert isinstance(source, CubeSource)
    assert len(source.get_metrics()) == 1


def test_load_ossie_source(fixtures_dir: Path) -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="ossie",
                path=str(fixtures_dir / "sample_ossie_model.yml"),
            ),
        ),
    )
    dc = DataContract(schema)
    source = dc.load_semantic_source()
    assert isinstance(source, OssieSource)
    assert len(source.get_metrics()) == 4


def test_load_no_source_returns_none() -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(),
    )
    dc = DataContract(schema)
    assert dc.load_semantic_source() is None


def test_load_unknown_type_raises() -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(type="unknown", path="foo.json"),
        ),
    )
    dc = DataContract(schema)
    with pytest.raises(ValueError, match="Unknown semantic source type"):
        dc.load_semantic_source()


def test_load_case_insensitive(fixtures_dir: Path) -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="YAML",
                path=str(fixtures_dir / "semantic_source.yml"),
            ),
        ),
    )
    dc = DataContract(schema)
    source = dc.load_semantic_source()
    assert isinstance(source, YamlSource)


def test_load_relative_path_resolves_from_contract_dir(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    """Relative paths in source.path should resolve against the contract file's dir."""
    # Copy the semantic source into tmp_path alongside the contract
    import shutil

    shutil.copy(fixtures_dir / "semantic_source.yml", tmp_path / "semantic_source.yml")
    contract_yaml = (
        "name: test\n"
        "semantic:\n"
        "  allowed_tables:\n"
        "    - schema: analytics\n"
        "      tables: [orders]\n"
        "  source:\n"
        "    type: yaml\n"
        "    path: ./semantic_source.yml\n"
    )
    (tmp_path / "contract.yml").write_text(contract_yaml)
    dc = DataContract.from_yaml(tmp_path / "contract.yml")
    source = dc.load_semantic_source()
    assert isinstance(source, YamlSource)
    assert len(source.get_metrics()) == 2


def test_load_relative_path_from_subdirectory(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    """Relative path with ../ resolves from contract dir."""
    # Put a semantic file in tmp_path
    semantic_content = (
        "metrics:\n  - name: m1\n    description: test\n    sql_expression: '1'\n"
    )
    (tmp_path / "semantic.yml").write_text(semantic_content)

    # Put a contract in a subdirectory that references ../semantic.yml
    subdir = tmp_path / "contracts"
    subdir.mkdir()
    contract_yaml = (
        "name: test\n"
        "semantic:\n"
        "  allowed_tables:\n"
        "    - schema: s\n"
        "      tables: [t]\n"
        "  source:\n"
        "    type: yaml\n"
        "    path: ../semantic.yml\n"
    )
    (subdir / "contract.yml").write_text(contract_yaml)
    dc = DataContract.from_yaml(subdir / "contract.yml")
    source = dc.load_semantic_source()
    assert isinstance(source, YamlSource)
    assert len(source.get_metrics()) == 1


def test_load_absolute_path_unaffected_by_source_dir(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    """Absolute paths should work regardless of _source_dir."""
    abs_path = str(fixtures_dir / "semantic_source.yml")
    contract_yaml = (
        "name: test\n"
        "semantic:\n"
        "  allowed_tables:\n"
        "    - schema: analytics\n"
        "      tables: [orders]\n"
        "  source:\n"
        "    type: yaml\n"
        "    path: " + abs_path + "\n"
    )
    # Contract in tmp_path, but semantic source path is absolute
    (tmp_path / "contract.yml").write_text(contract_yaml)
    dc = DataContract.from_yaml(tmp_path / "contract.yml")
    source = dc.load_semantic_source()
    assert isinstance(source, YamlSource)
    assert len(source.get_metrics()) == 2


def test_from_yaml_string_has_no_source_dir() -> None:
    """Contracts loaded from strings have no _source_dir (backward compat)."""
    contract_yaml = (
        "name: test\nsemantic:\n  allowed_tables:\n    - schema: s\n      tables: [t]\n"
    )
    dc = DataContract.from_yaml_string(contract_yaml)
    assert dc._source_dir is None


def test_declared_but_missing_source_fails_closed(fixtures_dir: Path) -> None:
    """A declared-but-unavailable semantic source must fail closed.

    It raises a governance-specific error rather than a bare FileNotFoundError,
    so calling applications cannot silently swallow it under generic file-error
    handling and proceed with relationship/metric enforcement (and the discovery
    tools) silently degraded.
    """
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="yaml", path=str(fixtures_dir / "does_not_exist.yml")
            ),
        ),
    )
    dc = DataContract(schema)
    with pytest.raises(SemanticSourceUnavailableError):
        dc.load_semantic_source()
    # Design intent: NOT a FileNotFoundError subclass, so an app's file-error
    # handling won't catch it and fall through to under-enforcement.
    assert not issubclass(SemanticSourceUnavailableError, FileNotFoundError)


def test_freeze_makes_source_self_contained(fixtures_dir: Path, tmp_path: Path) -> None:
    """After freezing, the semantic source loads with NO access to the original
    file — the contract carries its own semantics (portability)."""
    import shutil

    shutil.copy(fixtures_dir / "relationships_checker.yml", tmp_path / "rels.yml")
    (tmp_path / "contract.yml").write_text(
        "name: test\n"
        "semantic:\n"
        "  allowed_tables:\n"
        "    - schema: analytics\n"
        "      tables: [orders, customers]\n"
        "  source:\n"
        "    type: yaml\n"
        "    path: rels.yml\n"
    )
    dc = DataContract.from_yaml(tmp_path / "contract.yml")
    dc.freeze_semantic_source()
    assert dc.schema.semantic.source is not None
    assert dc.schema.semantic.source.inline is not None  # snapshot populated

    # Delete the original source file: a frozen contract must not need it.
    (tmp_path / "rels.yml").unlink()
    source = dc.load_semantic_source()
    assert source is not None
    # relationships_checker.yml declares 3 relationships — all survive the freeze.
    assert len(source.get_relationships()) == 3


def test_freeze_is_idempotent_and_noop_without_source() -> None:
    """Re-freezing leaves the snapshot untouched; freezing a source-less contract
    is a harmless no-op."""
    no_source = DataContract(DataContractSchema(name="test", semantic=SemanticConfig()))
    no_source.freeze_semantic_source()  # must not raise
    assert no_source.schema.semantic.source is None

    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="yaml", path=str(Path(__file__).parent.parent / "fixtures")
            ),
        ),
    )
    # Pre-populate an inline snapshot; a second freeze must leave it identical.
    dc = DataContract(schema)
    source = dc.schema.semantic.source
    assert source is not None
    source.inline = {"relationships": []}
    sentinel = source.inline
    dc.freeze_semantic_source()
    assert source.inline is sentinel


# ---------------------------------------------------------------------------
# semantic.source.expected_extras — declaring extras from the contract YAML
# ---------------------------------------------------------------------------

_YAML_SOURCE_LOGGER = "agentic_data_contracts.semantic.yaml_source"

_SEMANTIC_WITH_EXTRAS = (
    "metrics: []\ncolumn_hints:\n  - table: analytics.orders\n    prefer: order_total\n"
)


def _write_contract(tmp_path: Path, *, expected_extras: str = "") -> DataContract:
    """A contract at ``tmp_path`` pointing at a semantic YAML carrying extras.

    *expected_extras* is spliced in as raw YAML so these tests exercise the real
    parse path — the distinction between an omitted key and an empty list is
    exactly what is under test, and building the model by hand would skip it.
    """
    (tmp_path / "semantic.yml").write_text(_SEMANTIC_WITH_EXTRAS)
    (tmp_path / "contract.yml").write_text(
        "name: test\n"
        "semantic:\n"
        "  source:\n"
        "    type: yaml\n"
        "    path: semantic.yml\n" + expected_extras
    )
    return DataContract.from_yaml(tmp_path / "contract.yml")


def _yaml_source_logs(caplog) -> list[str]:  # noqa: ANN001
    return [r.getMessage() for r in caplog.records if r.name == _YAML_SOURCE_LOGGER]


def test_expected_extras_from_yaml_silences_the_load_warning(
    tmp_path: Path,
    caplog,  # noqa: ANN001
) -> None:
    """The whole point: a consumer with deliberate extras can stop the warning.

    With no way to declare them from the contract, ``from_yaml`` +
    ``load_semantic_source`` warned on every load and could not be silenced —
    which trains readers to ignore the log.
    """
    dc = _write_contract(
        tmp_path, expected_extras="    expected_extras: [column_hints]\n"
    )
    with caplog.at_level(logging.WARNING, logger=_YAML_SOURCE_LOGGER):
        source = dc.load_semantic_source()
    assert isinstance(source, YamlSource)
    assert source.get_extras() == {
        "column_hints": [{"table": "analytics.orders", "prefer": "order_total"}]
    }
    assert _yaml_source_logs(caplog) == []


def test_expected_extras_from_yaml_turns_a_typo_into_a_load_error(
    tmp_path: Path,
) -> None:
    dc = _write_contract(
        tmp_path, expected_extras="    expected_extras: [join_paths]\n"
    )
    with pytest.raises(ValueError, match="column_hints"):
        dc.load_semantic_source()


def test_empty_expected_extras_from_yaml_is_strict_mode(tmp_path: Path) -> None:
    """``[]`` must not collapse to ``None``: it means "no extras at all"."""
    dc = _write_contract(tmp_path, expected_extras="    expected_extras: []\n")
    source_config = dc.schema.semantic.source
    assert source_config is not None
    assert source_config.expected_extras == []  # survived the parse as a list
    with pytest.raises(ValueError, match="column_hints"):
        dc.load_semantic_source()


def test_omitted_expected_extras_still_warns_and_carries(
    tmp_path: Path,
    caplog,  # noqa: ANN001
) -> None:
    """Absent means warn-and-carry, so every existing contract keeps loading."""
    dc = _write_contract(tmp_path)
    source_config = dc.schema.semantic.source
    assert source_config is not None
    assert source_config.expected_extras is None
    with caplog.at_level(logging.WARNING, logger=_YAML_SOURCE_LOGGER):
        source = dc.load_semantic_source()
    assert isinstance(source, YamlSource)
    assert set(source.get_extras()) == {"column_hints"}
    assert any("column_hints" in m for m in _yaml_source_logs(caplog))


def test_expected_extras_applies_to_the_inline_branch_too(tmp_path: Path) -> None:
    """A frozen contract rehydrates through ``from_raw``, which must see it too.

    Otherwise declaring the sections silences the warning right up until the
    contract is frozen for publication, and then it returns forever.
    """
    dc = _write_contract(
        tmp_path, expected_extras="    expected_extras: [column_hints]\n"
    )
    dc.freeze_semantic_source()
    source_config = dc.schema.semantic.source
    assert source_config is not None
    assert source_config.inline is not None
    assert source_config.path is None  # the inline branch from here on
    assert source_config.expected_extras == ["column_hints"]  # survives the freeze

    source = dc.load_semantic_source()
    assert isinstance(source, YamlSource)
    assert set(source.get_extras()) == {"column_hints"}

    # And it is genuinely enforced on that branch, not merely tolerated.
    source_config.expected_extras = []
    with pytest.raises(ValueError, match="column_hints"):
        dc.load_semantic_source()


def test_expected_extras_is_ignored_for_non_yaml_sources(fixtures_dir: Path) -> None:
    """Only ``YamlSource`` takes the parameter; dbt/cube must not be passed it."""
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="dbt",
                path=str(fixtures_dir / "sample_dbt_manifest.json"),
                expected_extras=["column_hints"],
            ),
        ),
    )
    source = DataContract(schema).load_semantic_source()
    assert isinstance(source, DbtSource)


def test_expected_extras_on_a_non_yaml_source_warns(
    fixtures_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Silently ignoring the policy lets an author believe strict mode is on.

    `expected_extras` is threaded only into `YamlSource`. An ossie source does
    produce extras, so declaring the policy there looks like it should work —
    and the mismatch would otherwise surface much later, as a load failure on
    a frozen contract.
    """
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="ossie",
                path=str(fixtures_dir / "sample_ossie_model.yml"),
                expected_extras=[],
            ),
        ),
    )
    with caplog.at_level(logging.WARNING):
        DataContract(schema).load_semantic_source()
    assert "expected_extras" in caplog.text
    assert "ossie" in caplog.text


# ---------------------------------------------------------------------------
# semantic.source.dialect — the expression dialect an ossie source prefers
# ---------------------------------------------------------------------------

_DIALECT_MODEL = """\
version: "0.3.0.dev0"
name: shop
datasets:
  - name: orders
    source: db.sales.orders
    fields:
      - name: order_id
        expression: {sql: order_id}
metrics:
  - name: order_count
    expression:
      sql: COUNT(DISTINCT orders.order_id)
      nonportable_dialects:
        - dialect: DUCKDB
          expression: COUNT(DISTINCT order_id)
"""


def _ossie_contract(tmp_path: Path, dialect: str = "") -> DataContract:
    (tmp_path / "model.yml").write_text(_DIALECT_MODEL)
    (tmp_path / "contract.yml").write_text(
        "name: dialect\n"
        "semantic:\n"
        "  allowed_tables:\n"
        "    - schema: sales\n"
        "      tables: [orders]\n"
        "  source:\n"
        "    type: ossie\n"
        "    path: model.yml\n" + (f"    dialect: {dialect}\n" if dialect else "")
    )
    return DataContract.from_yaml(tmp_path / "contract.yml")


def _order_count(dc: DataContract) -> str:
    source = dc.load_semantic_source()
    assert source is not None
    metric = source.get_metric("order_count")
    assert metric is not None
    return metric.sql_expression


def test_a_contract_chooses_the_ossie_expression_dialect(tmp_path: Path) -> None:
    dc = _ossie_contract(tmp_path, dialect="DUCKDB")
    assert _order_count(dc) == "COUNT(DISTINCT order_id)"


def test_without_a_dialect_the_portable_sql_is_chosen(tmp_path: Path) -> None:
    assert _order_count(_ossie_contract(tmp_path)) == "COUNT(DISTINCT orders.order_id)"


def test_freezing_keeps_the_chosen_dialect_and_drops_the_setting(
    tmp_path: Path,
) -> None:
    """The snapshot holds the expression the dialect chose; the setting is spent.

    Left on a frozen source, now ``type: yaml``, it would claim a choice the
    inline snapshot can no longer make.
    """
    dc = _ossie_contract(tmp_path, dialect="DUCKDB")
    dc.freeze_semantic_source()
    (tmp_path / "model.yml").unlink()
    assert dc.schema.semantic.source is not None
    assert dc.schema.semantic.source.dialect is None
    assert _order_count(dc) == "COUNT(DISTINCT order_id)"


def test_a_dialect_on_a_non_ossie_source_warns(
    fixtures_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    schema = DataContractSchema(
        name="test",
        semantic=SemanticConfig(
            source=SemanticSourceConfig(
                type="dbt",
                path=str(fixtures_dir / "sample_dbt_manifest.json"),
                dialect="SNOWFLAKE",
            ),
        ),
    )
    with caplog.at_level(logging.WARNING):
        source = DataContract(schema).load_semantic_source()
    assert isinstance(source, DbtSource)
    assert "dialect" in caplog.text
    assert "dbt" in caplog.text


# ---------------------------------------------------------------------------
# semantic.sources — several named sources loaded as one LayeredSource
# ---------------------------------------------------------------------------


def _sources_contract(tmp_path: Path, entries: str) -> DataContract:
    """A contract at ``tmp_path`` whose ``semantic.sources`` is *entries*.

    *entries* is spliced in as raw YAML, list items indented four spaces, so
    the tests go through the real parse path, relative paths included.
    """
    (tmp_path / "contract.yml").write_text(
        "name: layered\nsemantic:\n  sources:\n" + entries
    )
    return DataContract.from_yaml(tmp_path / "contract.yml")


def test_sources_load_as_layered_source(fixtures_dir: Path) -> None:
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    src = dc.load_semantic_source()
    assert isinstance(src, LayeredSource)

    revenue = src.get_metric("orders.revenue")
    assert revenue is not None
    assert revenue.domains == ["sales"]
    assert revenue.description == "Total order revenue\n\nExcludes refunds."

    customers = src.get_table_schema("sales", "customers")
    assert customers is not None
    assert {c.name for c in customers.columns} >= {"customer_id", "region"}

    (join,) = src.get_relationships()
    assert (join.from_, join.to) == (
        "sales.orders.customer_id",
        "sales.customers.customer_id",
    )
    assert join.required_filter == "customers.is_test = FALSE"
    # The filter's column is one the example declares: the overlay adds it to
    # the products' `customers` table under its own `tables:`.
    assert "is_test" in {c.name for c in customers.columns}

    added = src.get_metric("revenue_per_customer")
    assert added is not None
    assert added.decompositions[0].operands == [
        "orders.revenue",
        "customers.customer_count",
    ]
    # The products' `ai_context` and the overlay's declared extra both survive
    # the merge; a later freeze snapshots them from here.
    assert {"ossie_ai_context", "column_hints"} <= set(src.get_extras())


def test_sources_load_with_no_warnings(
    fixtures_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The overlay's `annotations` is layer vocabulary, not an undeclared extra."""
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    with caplog.at_level(logging.WARNING):
        dc.load_semantic_source()
    assert caplog.records == []


def test_missing_entry_file_fails_closed_naming_the_entry(tmp_path: Path) -> None:
    dc = _sources_contract(
        tmp_path, "    - {name: orders, type: yaml, path: missing.yml}\n"
    )
    with pytest.raises(SemanticSourceUnavailableError, match="entry 'orders'") as e:
        dc.load_semantic_source()
    assert "remove the entry from `semantic.sources`" in str(e.value)
    assert "`semantic.source` from" not in str(e.value)


def test_unparseable_entry_fails_closed_naming_the_entry(tmp_path: Path) -> None:
    (tmp_path / "overlay.yml").write_text("metrics: [unclosed\n")
    dc = _sources_contract(
        tmp_path,
        "    - {name: base, type: yaml, inline: {metrics: []}}\n"
        "    - {name: agent, type: yaml, path: overlay.yml}\n",
    )
    with pytest.raises(SemanticSourceUnavailableError, match="entry 'agent'"):
        dc.load_semantic_source()


@pytest.mark.parametrize(
    ("overlay", "inline"),
    [
        pytest.param("annotations: [1]\n", False, id="annotations-not-a-mapping"),
        pytest.param("annotations: {tables: {}}\n", False, id="unknown-section"),
        pytest.param("metrics: [{description: no name}]\n", False, id="content"),
        pytest.param("annotations: [1]\n", True, id="inline"),
    ],
)
def test_entry_content_errors_name_the_entry(
    tmp_path: Path, overlay: str, inline: bool
) -> None:
    """A content error inside one entry says which entry it came from."""
    if inline:
        entry = "    - {name: agent, type: yaml, inline: {annotations: [1]}}\n"
    else:
        (tmp_path / "overlay.yml").write_text(overlay)
        entry = "    - {name: agent, type: yaml, path: overlay.yml}\n"
    dc = _sources_contract(
        tmp_path, "    - {name: base, type: yaml, inline: {metrics: []}}\n" + entry
    )
    with pytest.raises(ValueError, match="^semantic.sources entry 'agent': ") as e:
        dc.load_semantic_source()
    assert isinstance(e.value.__cause__, ValueError)


def test_merge_errors_are_not_wrapped_again(tmp_path: Path) -> None:
    """`LayeredSource` names the sources itself; a second prefix is noise."""
    dc = _sources_contract(
        tmp_path,
        "    - name: base\n"
        "      type: yaml\n"
        "      inline: {annotations: {metrics: {m: {domains: [x]}}}}\n"
        "    - {name: agent, type: yaml, inline: {metrics: []}}\n",
    )
    with pytest.raises(ValueError, match="^source 'base' carries annotations"):
        dc.load_semantic_source()


@pytest.mark.parametrize(
    "first",
    [
        pytest.param(
            "    - {name: base, type: yaml, inline: {annotations: {}}}\n", id="inline"
        ),
        pytest.param("    - {name: base, type: yaml, path: base.yml}\n", id="file"),
    ],
)
def test_empty_annotations_on_the_first_entry_rejected(
    tmp_path: Path, first: str
) -> None:
    """Present is enough: an empty block still annotates nothing earlier."""
    (tmp_path / "base.yml").write_text("annotations: {}\nmetrics: []\n")
    dc = _sources_contract(
        tmp_path, first + "    - {name: agent, type: yaml, inline: {metrics: []}}\n"
    )
    with pytest.raises(
        ValueError, match="^source 'base' carries annotations but is the first"
    ):
        dc.load_semantic_source()


def test_non_text_top_level_key_in_an_entry_fails_at_load(tmp_path: Path) -> None:
    """An unquoted `2024:` is an int key, which freezing cannot write."""
    (tmp_path / "overlay.yml").write_text("metrics: []\n2024: custom\n")
    dc = _sources_contract(
        tmp_path,
        "    - name: base\n"
        "      type: yaml\n"
        "      expected_extras: []\n"
        "      inline: {metrics: [{name: m, sql_expression: SUM(x)}]}\n"
        "    - {name: agent, type: yaml, path: overlay.yml}\n",
    )
    with pytest.raises(
        ValueError, match=r"^semantic.sources entry 'agent': .*2024.*quote it"
    ):
        dc.load_semantic_source()


def test_non_text_top_level_key_in_a_single_source_still_warns_and_freezes(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The single-source path is left as it was: carried with a warning."""
    (tmp_path / "semantic.yml").write_text("metrics: []\n2024: custom\n")
    (tmp_path / "contract.yml").write_text(
        "name: single\nsemantic:\n  source:\n    type: yaml\n    path: semantic.yml\n"
    )
    dc = DataContract.from_yaml(tmp_path / "contract.yml")
    with caplog.at_level(logging.WARNING):
        src = dc.load_semantic_source()
    assert src is not None and "2024" in caplog.text
    dc.freeze_semantic_source()
    assert dc.schema.semantic.source is not None
    assert dc.schema.semantic.source.inline is not None


def test_entry_warnings_name_the_entry(
    fixtures_dir: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    dc = _sources_contract(
        tmp_path,
        "    - name: orders\n"
        "      type: ossie\n"
        f"      path: {fixtures_dir / 'layered' / 'orders.ossie.yml'}\n"
        "      expected_extras: []\n"
        "    - name: customers\n"
        "      type: ossie\n"
        f"      path: {fixtures_dir / 'layered' / 'customers.ossie.yml'}\n"
        "    - name: agent\n"
        "      type: yaml\n"
        f"      path: {fixtures_dir / 'layered' / 'overlay.yml'}\n"
        "      expected_extras: [column_hints]\n"
        "      dialect: DUCKDB\n",
    )
    with caplog.at_level(logging.WARNING):
        dc.load_semantic_source()
    assert "dialect 'DUCKDB' on semantic.sources entry 'agent'" in caplog.text
    assert "expected_extras on semantic.sources entry 'orders'" in caplog.text


def test_inline_entry_is_accepted(tmp_path: Path) -> None:
    """Freezing never writes an inline entry, but an author may."""
    dc = _sources_contract(
        tmp_path,
        "    - name: base\n"
        "      type: yaml\n"
        "      inline:\n"
        "        metrics:\n"
        "          - {name: revenue, sql_expression: SUM(amount)}\n"
        "    - name: agent\n"
        "      type: yaml\n"
        "      expected_extras: []\n"
        "      inline:\n"
        "        annotations:\n"
        "          metrics:\n"
        "            revenue: {domains: [sales]}\n",
    )
    src = dc.load_semantic_source()
    assert isinstance(src, LayeredSource)
    revenue = src.get_metric("revenue")
    assert revenue is not None
    assert revenue.domains == ["sales"]


def test_single_source_contract_unchanged(fixtures_dir: Path, tmp_path: Path) -> None:
    """A single `source` keeps its own path: no `LayeredSource` around it."""
    dc = DataContract.from_yaml(fixtures_dir / "roundtrip_contract.yml")
    assert dc.schema.semantic.source is not None
    src = dc.load_semantic_source()
    assert isinstance(src, YamlSource)
    assert not isinstance(src, LayeredSource)

    # And `annotations` on a single source is still an extra, as before.
    (tmp_path / "semantic.yml").write_text("annotations: {metrics: {}}\n")
    (tmp_path / "contract.yml").write_text(
        "name: single\nsemantic:\n  source:\n    type: yaml\n    path: semantic.yml\n"
    )
    single = DataContract.from_yaml(tmp_path / "contract.yml").load_semantic_source()
    assert isinstance(single, YamlSource)
    assert "annotations" in single.get_extras()
