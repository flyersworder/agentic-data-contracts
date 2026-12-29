"""OssieSource against the ``0.3.0.dev0`` core spec (#174).

Four upstream changes landed after OssieSource was last brought up to date,
and each made a current-spec document fail to load or load as less than it
says:

- apache/ossie#817 renamed ``expression.dialects`` to ``nonportable_dialects``.
  A metric written only in a dialect had no expression, and the load failed.
- apache/ossie#522 renamed ``custom_extensions`` to ``nonportable_extensions``
  and made ``data`` an object. Our own vendor block was never read, and its
  domains, tier and owners were dropped without a warning.
- apache/ossie#794 added ``Relationship.cardinality``. It was ignored, so an
  explicit ``OneToMany`` with no keys on the ``to`` dataset read as
  ``one_to_one``, which turns the fan-out check off.
- apache/ossie#691 pinned the root ``version`` to ``0.3.0.dev0``.

A fifth, apache/ossie#704, came later: a source may be an object naming a table.

The legacy spellings are still read, and named as legacy.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, cast

import pytest
import sqlglot
import yaml
from sqlglot import exp

from agentic_data_contracts.semantic.base import MetricDefinition
from agentic_data_contracts.semantic.layered import Layer, LayeredSource
from agentic_data_contracts.semantic.ossie import OssieSource
from agentic_data_contracts.semantic.yaml_source import YamlSource
from agentic_data_contracts.validation.checkers import RelationshipChecker

#: The reproduction from #174, verbatim.
_ISSUE_174 = """
version: "0.3.0.dev0"
name: shop
datasets:
  - name: customers
    source: db.sales.customers
    primary_key: [customer_id]
    fields:
      - name: customer_id
        expression: {sql: customer_id}
  - name: orders
    source: db.sales.orders
    fields:
      - name: order_id
        expression: {sql: order_id}
      - name: customer_id
        expression: {sql: customer_id}
relationships:
  - name: customer_orders
    from: customers
    to: orders
    from_columns: [customer_id]
    to_columns: [customer_id]
    cardinality: OneToMany
metrics:
  - name: order_count
    expression:
      nonportable_dialects:
        - dialect: DUCKDB
          expression: "COUNT(DISTINCT order_id)"
nonportable_extensions:
  - vendor_name: AGENTIC_DATA_CONTRACTS
    data: {"metrics": {"order_count": {"domains": ["sales"], "tier": ["north_star"]}}}
"""


def _doc(**overrides: Any) -> dict[str, Any]:
    """A minimal ``0.3.0.dev0`` document: one keyed dataset, no metrics."""
    doc: dict[str, Any] = {
        "version": "0.3.0.dev0",
        "name": "sales",
        "datasets": [
            {
                "name": "orders",
                "source": "analytics.public.orders",
                "primary_key": ["order_id"],
                "fields": [
                    {"name": "order_id", "expression": {"sql": "order_id"}},
                    {"name": "amount", "expression": {"sql": "amount"}},
                ],
            }
        ],
    }
    doc.update(overrides)
    return doc


def _load(tmp_path: Path, doc: Any, **kwargs: Any) -> OssieSource:
    path = tmp_path / "model.yml"
    path.write_text(doc if isinstance(doc, str) else yaml.safe_dump(doc))
    return OssieSource(path, **kwargs)


def _get(source: OssieSource, name: str) -> MetricDefinition:
    metric = source.get_metric(name)
    assert metric is not None, f"{name} did not load"
    return metric


def _metric(expression: dict[str, Any], name: str = "m") -> dict[str, Any]:
    return {"name": name, "expression": expression}


# --- the reproduction -----------------------------------------------------


def test_the_issue_reproduction_loads_its_dialect_expression(tmp_path: Path) -> None:
    source = _load(tmp_path, _ISSUE_174, dialect="DUCKDB")
    assert _get(source, "order_count").sql_expression == "COUNT(DISTINCT order_id)"


def test_the_issue_reproduction_keeps_its_vendor_block(tmp_path: Path) -> None:
    metric = _get(_load(tmp_path, _ISSUE_174), "order_count")
    assert (metric.domains, metric.tier) == (["sales"], ["north_star"])


def test_the_issue_reproduction_reads_its_declared_cardinality(
    tmp_path: Path,
) -> None:
    [rel] = _load(tmp_path, _ISSUE_174).get_relationships()
    assert (rel.from_, rel.to, rel.type) == (
        "sales.customers.customer_id",
        "sales.orders.customer_id",
        "one_to_many",
    )


# --- nonportable_dialects (apache/ossie#817) ------------------------------


def test_a_metric_written_only_in_nonportable_dialects_loads(tmp_path: Path) -> None:
    doc = _doc(
        metrics=[
            _metric(
                {
                    "nonportable_dialects": [
                        {"dialect": "SNOWFLAKE", "expression": "SUM(orders.amount)"}
                    ]
                }
            )
        ]
    )
    assert _get(_load(tmp_path, doc), "m").sql_expression == "SUM(orders.amount)"


def test_the_callers_dialect_beats_sql(tmp_path: Path) -> None:
    doc = _doc(
        metrics=[
            _metric(
                {
                    "sql": "SUM(orders.amount)",
                    "nonportable_dialects": [
                        {"dialect": "DUCKDB", "expression": "sum(amount)"}
                    ],
                }
            )
        ]
    )
    source = _load(tmp_path, doc, dialect="duckdb")
    assert _get(source, "m").sql_expression == "sum(amount)"


@pytest.mark.parametrize("dialect", ["TABLEAU", "QLIK_EXPRESSION"])
def test_a_nonportable_bi_formula_is_kept_as_untranslated(
    tmp_path: Path, dialect: str
) -> None:
    doc = _doc(
        metrics=[
            _metric(
                {
                    "nonportable_dialects": [
                        {"dialect": dialect, "expression": "SUM([Amount])"}
                    ]
                }
            )
        ]
    )
    metric = _get(_load(tmp_path, doc), "m")
    assert metric.sql_expression == ""
    assert metric.untranslated is not None
    assert f"{dialect}: SUM([Amount])" in metric.untranslated


def test_a_field_written_only_in_nonportable_dialects_is_its_column(
    tmp_path: Path,
) -> None:
    doc = _doc()
    doc["datasets"][0]["fields"].append(
        {
            "name": "net",
            "expression": {
                "nonportable_dialects": [
                    {"dialect": "SNOWFLAKE", "expression": "net_amount"}
                ]
            },
        }
    )
    table = _load(tmp_path, doc).get_table_schema("public", "orders")
    assert table is not None
    assert "net_amount" in [c.name for c in table.columns]


def test_legacy_dialects_still_load_and_are_named_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    doc = _doc(
        metrics=[
            _metric(
                {"dialects": [{"dialect": "ANSI_SQL", "expression": "SUM(x)"}]},
                name=f"m{i}",
            )
            for i in range(3)
        ]
    )
    with caplog.at_level(logging.WARNING):
        source = _load(tmp_path, doc)
    assert _get(source, "m0").sql_expression == "SUM(x)"
    legacy = [r for r in caplog.records if "`dialects`" in r.getMessage()]
    assert len(legacy) == 1
    assert "nonportable_dialects" in legacy[0].getMessage()


def test_nonportable_dialects_win_over_legacy_dialects_in_one_expression(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    doc = _doc(
        metrics=[
            _metric(
                {
                    "dialects": [{"dialect": "ANSI_SQL", "expression": "old"}],
                    "nonportable_dialects": [
                        {"dialect": "ANSI_SQL", "expression": "new"}
                    ],
                }
            )
        ]
    )
    with caplog.at_level(logging.WARNING):
        source = _load(tmp_path, doc)
    assert _get(source, "m").sql_expression == "new"
    assert any("ignored" in r.getMessage() for r in caplog.records)


def test_a_metric_with_no_expression_names_the_current_key(tmp_path: Path) -> None:
    doc = _doc(metrics=[_metric({})])
    with pytest.raises(ValueError, match="nonportable_dialects"):
        _load(tmp_path, doc)


# --- nonportable_extensions (apache/ossie#522) ----------------------------


def _ours(data: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"vendor_name": "AGENTIC_DATA_CONTRACTS", "data": data}]


def test_our_object_block_under_nonportable_extensions_is_read(
    tmp_path: Path,
) -> None:
    doc = _doc(
        metrics=[_metric({"sql": "SUM(orders.amount)"}, name="revenue")],
        nonportable_extensions=_ours(
            {"metrics": {"revenue": {"business_owner": "finance"}}}
        ),
    )
    assert _get(_load(tmp_path, doc), "revenue").business_owner == "finance"


def test_a_foreign_model_level_block_is_carried_as_an_object(tmp_path: Path) -> None:
    doc = _doc(nonportable_extensions=[{"vendor_name": "ACME", "data": {"k": [1, 2]}}])
    extras = _load(tmp_path, doc).get_extras()
    assert extras["ossie_custom_extensions"] == {"sales": {"ACME": {"k": [1, 2]}}}


def test_a_foreign_block_on_a_field_is_carried(tmp_path: Path) -> None:
    doc = _doc()
    doc["datasets"][0]["fields"][1]["nonportable_extensions"] = [
        {"vendor_name": "ACME", "data": {"unit": "EUR"}}
    ]
    extras = _load(tmp_path, doc).get_extras()
    assert extras["ossie_entity_extensions"] == {
        "sales": {"fields": {"orders.amount": {"ACME": {"unit": "EUR"}}}}
    }


def test_our_block_on_an_entity_under_the_current_key_is_named_as_unread(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    doc = _doc(
        metrics=[
            {
                **_metric({"sql": "SUM(orders.amount)"}),
                "nonportable_extensions": _ours({"tier": ["north_star"]}),
            }
        ]
    )
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, doc)
    assert any("read only at the model level" in r.getMessage() for r in caplog.records)


def test_legacy_custom_extensions_still_load_and_are_named_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    import json

    doc = _doc(
        metrics=[_metric({"sql": "SUM(orders.amount)"}, name="revenue")],
        custom_extensions=[
            {
                "vendor_name": "AGENTIC_DATA_CONTRACTS",
                "data": json.dumps({"metrics": {"revenue": {"tier": ["core"]}}}),
            }
        ],
    )
    doc["datasets"][0]["custom_extensions"] = [{"vendor_name": "ACME", "data": "{}"}]
    with caplog.at_level(logging.WARNING):
        source = _load(tmp_path, doc)
    assert _get(source, "revenue").tier == ["core"]
    legacy = [r for r in caplog.records if "`custom_extensions`" in r.getMessage()]
    assert len(legacy) == 1
    assert "nonportable_extensions" in legacy[0].getMessage()


def test_both_extension_spellings_on_one_entity_are_both_read(
    tmp_path: Path,
) -> None:
    """A producer on the new key beside our block on the old one: neither is lost."""
    import json

    doc = _doc(
        metrics=[_metric({"sql": "SUM(orders.amount)"}, name="revenue")],
        nonportable_extensions=[{"vendor_name": "ACME", "data": {"k": 1}}],
        custom_extensions=[
            {
                "vendor_name": "AGENTIC_DATA_CONTRACTS",
                "data": json.dumps({"metrics": {"revenue": {"tier": ["core"]}}}),
            }
        ],
    )
    source = _load(tmp_path, doc)
    assert _get(source, "revenue").tier == ["core"]
    assert source.get_extras()["ossie_custom_extensions"] == {
        "sales": {"ACME": {"k": 1}}
    }


def test_a_vendor_under_both_spellings_takes_the_current_block(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    doc = _doc(
        nonportable_extensions=[{"vendor_name": "ACME", "data": {"v": "new"}}],
        custom_extensions=[{"vendor_name": "ACME", "data": '{"v": "old"}'}],
    )
    with caplog.at_level(logging.WARNING):
        source = _load(tmp_path, doc)
    assert source.get_extras()["ossie_custom_extensions"] == {
        "sales": {"ACME": {"v": "new"}}
    }
    assert any("'ACME'" in r.getMessage() for r in caplog.records)


def test_an_unknown_root_key_beside_a_legacy_wrapper_is_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    model = _doc()
    del model["version"]
    doc = {
        "version": "0.2.0.dev0",
        "semantic_model": [model],
        "nonportable_extensions": _ours({"metrics": {}}),
    }
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, doc)
    assert any(
        "nonportable_extensions" in r.getMessage()
        and "semantic_model" in r.getMessage()
        for r in caplog.records
        if "not read" in r.getMessage()
    )


def test_a_legacy_wrappers_root_declarations_are_read_without_remark(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Earlier documents declared their dialects and vendors at the root."""
    model = _doc()
    del model["version"]
    doc = {
        "version": "0.2.0.dev0",
        "dialects": ["ANSI_SQL"],
        "vendors": ["ACME"],
        "semantic_model": [model],
    }
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, doc)
    assert not [r for r in caplog.records if "not read" in r.getMessage()]


def test_an_unknown_model_level_key_is_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    doc = _doc(vendor_extensions=_ours({"metrics": {}}))
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, doc)
    assert any("vendor_extensions" in r.getMessage() for r in caplog.records)


def test_a_current_document_loads_with_no_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Every key the current schema allows at the root is read without remark."""
    doc = _doc(
        description="d",
        ai_context="c",
        relationships=[],
        metrics=[_metric({"sql": "SUM(orders.amount)"})],
        nonportable_extensions=[{"vendor_name": "ACME", "data": {}}],
    )
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, doc)
    assert caplog.records == []


# --- cardinality (apache/ossie#794) ---------------------------------------


def _joined(
    cardinality: str | None,
    *,
    from_keys: list[str] | None = None,
    to_keys: list[str] | None = None,
) -> dict[str, Any]:
    """``orders.customer_id -> customers.customer_id`` with chosen keys."""

    def dataset(name: str, keys: list[str] | None) -> dict[str, Any]:
        ds: dict[str, Any] = {
            "name": name,
            "source": f"db.sales.{name}",
            "fields": [
                {"name": "id", "expression": {"sql": "id"}},
                {"name": "customer_id", "expression": {"sql": "customer_id"}},
            ],
        }
        if keys is not None:
            ds["primary_key"] = keys
        return ds

    rel: dict[str, Any] = {
        "name": "r",
        "from": "orders",
        "to": "customers",
        "from_columns": ["customer_id"],
        "to_columns": ["customer_id"],
    }
    if cardinality is not None:
        rel["cardinality"] = cardinality
    return _doc(
        datasets=[dataset("orders", from_keys), dataset("customers", to_keys)],
        relationships=[rel],
    )


def _type(tmp_path: Path, doc: dict[str, Any]) -> str:
    [rel] = _load(tmp_path, doc).get_relationships()
    return rel.type


@pytest.mark.parametrize(
    ("cardinality", "expected"),
    [
        ("ManyToOne", "many_to_one"),
        ("OneToMany", "one_to_many"),
        ("OneToOne", "one_to_one"),
        # Absent means ManyToOne in the spec.
        (None, "many_to_one"),
    ],
)
def test_a_declared_cardinality_stands_where_no_keys_are_declared(
    tmp_path: Path, cardinality: str | None, expected: str
) -> None:
    assert _type(tmp_path, _joined(cardinality)) == expected


def test_a_declared_cardinality_stands_beside_a_key_it_does_not_contradict(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """ManyToOne claims nothing of the ``from`` side, so a key there is no conflict."""
    doc = _joined("ManyToOne", from_keys=["customer_id"])
    with caplog.at_level(logging.WARNING):
        assert _type(tmp_path, doc) == "many_to_one"
    assert caplog.records == []


def test_keys_never_take_the_fan_out_flag_off_a_declaration(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A keyed ``from`` side that contradicts OneToMany: named, kept as declared.

    The keys read many_to_many, which fans out too (#176), so the declaration
    already carries the flag and stands: retyping it would only move digests
    and make a layered overlay that restates ``one_to_many`` conflict.
    """
    doc = _joined("OneToMany", from_keys=["id"])
    with caplog.at_level(logging.WARNING):
        assert _type(tmp_path, doc) == "one_to_many"
    [record] = caplog.records
    assert "'r'" in record.getMessage()
    assert "from" in record.getMessage()


def test_a_declared_fan_out_type_stands_beside_keys_that_read_another(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """ManyToMany whose ``from`` side is a key: the keys read one_to_many.

    Both fan out, so the declaration stands, as any declaration does unless
    the keys add a fan-out flag it lacks.
    """
    with caplog.at_level(logging.WARNING):
        doc = _joined("ManyToMany", from_keys=["customer_id"])
        assert _type(tmp_path, doc) == "many_to_many"


def test_an_overlay_restating_a_contradicted_declaration_merges(
    tmp_path: Path,
) -> None:
    """A yaml overlay that restates the declared type must not conflict."""
    ossie = _load(tmp_path, _joined("OneToMany", from_keys=["id"]))
    overlay = YamlSource.from_raw(
        {
            "relationships": [
                {
                    "from": "sales.orders.customer_id",
                    "to": "sales.customers.customer_id",
                    "type": "one_to_many",
                }
            ]
        },
        _layered=True,
    )
    merged = LayeredSource(
        [Layer("ossie", ossie), Layer("overlay", overlay, overlay=True)]
    )
    [rel] = merged.get_relationships()
    assert rel.type == "one_to_many"


def test_a_many_to_many_read_from_keys_reaches_the_fan_out_check(
    tmp_path: Path,
) -> None:
    """The issue's case end to end: a ManyToOne the keys contradict warns."""
    source = _load(tmp_path, _joined("ManyToOne", to_keys=["id"]))
    query = cast(
        exp.Expression,
        sqlglot.parse_one(
            "SELECT SUM(o.id) FROM sales.orders AS o"
            " JOIN sales.customers AS c ON o.customer_id = c.customer_id"
        ),
    )
    [warning] = RelationshipChecker(source.get_relationships()).check_joins(query)
    assert "many_to_many join (`orders` -> `customers`)" in warning


@pytest.mark.parametrize(
    ("cardinality", "from_keys"), [("ManyToOne", None), ("OneToOne", ["id"])]
)
def test_keys_that_read_many_to_many_override_a_declaration_and_are_named(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    cardinality: str,
    from_keys: list[str] | None,
) -> None:
    """A ``to`` side keyed on another column matches several rows (#176).

    Each order matches several customers, so reading the declaration would
    keep the fan-out check off for a join that multiplies rows.
    """
    doc = _joined(cardinality, from_keys=from_keys, to_keys=["id"])
    with caplog.at_level(logging.WARNING):
        assert _type(tmp_path, doc) == "many_to_many"
    [record] = caplog.records
    assert "'r'" in record.getMessage()
    assert cardinality in record.getMessage()


def test_a_contradiction_that_implies_no_fan_out_keeps_the_declaration(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """OneToOne whose ``from`` side is keyed elsewhere: named, kept as declared.

    The keys read many_to_one, which multiplies nothing, so the declaration
    stands.
    """
    doc = _joined("OneToOne", from_keys=["id"])
    with caplog.at_level(logging.WARNING):
        assert _type(tmp_path, doc) == "one_to_one"
    [record] = caplog.records
    assert "'r'" in record.getMessage()


def test_key_names_match_columns_exactly_as_endpoints_do(tmp_path: Path) -> None:
    """A key is matched as a relationship endpoint is resolved: by exact name.

    Folding case for keys alone would recognise ``Customer_ID`` as a key while
    the endpoint still resolved as a column named ``customer_id``, and would
    change the type, and so the frozen digest, of documents that loaded the
    same way before.
    """
    assert _type(tmp_path, _joined(None, from_keys=["Customer_ID"])) == "many_to_one"


def test_keys_that_read_one_to_many_override_a_declaration_and_are_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``to`` side keyed on another column fans out, whatever is declared.

    Reading the declaration would say many_to_one and keep the fan-out
    check off for a join that multiplies rows.
    """
    doc = _joined("OneToOne", from_keys=["customer_id"], to_keys=["id"])
    with caplog.at_level(logging.WARNING):
        assert _type(tmp_path, doc) == "one_to_many"
    [record] = caplog.records
    assert "'r'" in record.getMessage()
    assert "OneToOne" in record.getMessage()


def test_an_absent_cardinality_contradicted_by_keys_is_not_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The default is no one's claim; keys decide as they always have."""
    doc = _joined(None, from_keys=["customer_id"], to_keys=["id"])
    with caplog.at_level(logging.WARNING):
        assert _type(tmp_path, doc) == "one_to_many"
    assert caplog.records == []


@pytest.mark.parametrize("spelling", ["one_to_many", "one-to-many", "One To Many"])
def test_a_cardinality_is_matched_ignoring_case_and_separators(
    tmp_path: Path, spelling: str
) -> None:
    assert _type(tmp_path, _joined(spelling)) == "one_to_many"


def test_many_to_many_is_read_though_the_spec_has_no_name_for_it(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING):
        assert _type(tmp_path, _joined("ManyToMany")) == "many_to_many"
    assert any("ManyToMany" in r.getMessage() for r in caplog.records)


def test_an_unknown_cardinality_is_named_and_read_as_if_absent(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Keys decide, as with no cardinality; here they say the ``to`` side fans out."""
    doc = _joined("Sideways", from_keys=["customer_id"], to_keys=["id"])
    with caplog.at_level(logging.WARNING):
        assert _type(tmp_path, doc) == "one_to_many"
    assert any("Sideways" in r.getMessage() for r in caplog.records)


# --- version (apache/ossie#691) -------------------------------------------


def test_a_version_this_module_was_not_written_against_is_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, _doc(version="0.4.0.dev0"))
    [record] = caplog.records
    assert "0.4.0.dev0" in record.getMessage()
    assert "reads 0.3.0 and earlier" in record.getMessage()


@pytest.mark.parametrize("version", ["0.3.0", "0.2.0.dev0", "0.1.1", None])
def test_a_known_or_absent_version_is_read_without_remark(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, version: str | None
) -> None:
    doc = _doc(version=version)
    if version is None:
        del doc["version"]
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, doc)
    assert caplog.records == []


def test_an_unquoted_numeric_version_is_named_as_written(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """YAML reads ``version: 0.3`` as a float; it is still no known version."""
    doc = _doc()
    del doc["version"]
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, "version: 0.3\n" + yaml.safe_dump(doc))
    assert any("'0.3'" in r.getMessage() for r in caplog.records)


# --- structured table sources (apache/ossie#704) --------------------------


def _sourced(source: Any) -> dict[str, Any]:
    """:func:`_doc` with *source* on ``orders``, and a customer to join to."""
    doc = _doc(
        relationships=[
            {
                "name": "orders_to_customers",
                "from": "orders",
                "to": "customers",
                "from_columns": ["order_id"],
                "to_columns": ["customer_id"],
            }
        ]
    )
    doc["datasets"][0]["source"] = source
    doc["datasets"].append(
        {
            "name": "customers",
            "source": "analytics.public.customers",
            "primary_key": ["customer_id"],
            "fields": [{"name": "customer_id", "expression": {"sql": "customer_id"}}],
        }
    )
    return doc


def _table(*identifier: Any) -> dict[str, Any]:
    return {"kind": "table", "identifier": list(identifier)}


@pytest.mark.parametrize(
    "identifier",
    [
        ("public", "orders"),
        ("analytics", "public", "orders"),
        # Only the schema and table reach the key, so a dot before them is moot.
        ("example.com:analytics", "public", "orders"),
    ],
)
def test_a_table_named_by_its_parts_reads_as_the_dotted_string(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, identifier: tuple[str, ...]
) -> None:
    with caplog.at_level(logging.WARNING):
        parts = _load(tmp_path, _sourced(_table(*identifier)))
    assert caplog.records == []
    dotted = _load(tmp_path, _sourced("analytics.public.orders"))
    assert parts.get_table_schemas() == dotted.get_table_schemas()
    assert "public.orders" in parts.get_table_schemas()
    assert parts.get_relationships() == dotted.get_relationships()
    assert len(parts.get_relationships()) == 1


@pytest.mark.parametrize(
    "identifier", [("orders",), ("prod", "sales", "eu.orders"), ("a.b", "orders")]
)
def test_a_table_our_keys_cannot_name_is_skipped_with_a_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, identifier: tuple[str, ...]
) -> None:
    """All valid Ossie: a part is one name as stored, and may contain a dot.

    ``schema.table`` cannot say which dot separates, so guessing could register
    the columns under another table.
    """
    with caplog.at_level(logging.WARNING):
        source = _load(tmp_path, _sourced(_table(*identifier)))
    assert list(source.get_table_schemas()) == ["public.customers"]
    assert any(
        "'orders' has no resolvable schema.table" in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.parametrize(
    "source", [{"kind": "query", "sql": "SELECT 1"}, {"identifier": ["a", "b"]}, {}]
)
def test_a_source_of_another_kind_is_rejected(tmp_path: Path, source: Any) -> None:
    """The spec: a consumer MUST reject a ``kind`` it does not support."""
    with pytest.raises(ValueError, match=r"dataset 'orders'.*kind"):
        _load(tmp_path, _sourced(source))


@pytest.mark.parametrize(
    "identifier", [None, [], "public.orders", ["public", ""], ["public", 3]]
)
def test_a_table_source_with_a_bad_identifier_is_rejected(
    tmp_path: Path, identifier: Any
) -> None:
    source = {"kind": "table", "identifier": identifier}
    with pytest.raises(ValueError, match=r"dataset 'orders'.*`identifier`"):
        _load(tmp_path, _sourced(source))
