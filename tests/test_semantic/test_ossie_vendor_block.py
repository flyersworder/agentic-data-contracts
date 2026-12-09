"""The AGENTIC_DATA_CONTRACTS vendor block reads what a yaml source reads (#183).

It read a fixed set of keys and dropped every other one without a log line,
so a typo, or a ``MetricDefinition`` field a ``yaml`` source honours, loaded
as if it were never written.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest
import yaml

from agentic_data_contracts.semantic.base import MetricDefinition, Shadow
from agentic_data_contracts.semantic.ossie import OssieSource
from agentic_data_contracts.semantic.yaml_source import YamlSource

_SENSITIVITY = {
    "name": "region_mix",
    "description": "the count does not move when regions are relabelled",
    "shadow": {"table": "sales.orders_relabelled", "sql": "SELECT 1"},
    "expect": "unchanged",
}


def _doc(block: dict[str, Any]) -> dict[str, Any]:
    return {
        "version": "0.3.0.dev0",
        "name": "shop",
        "datasets": [
            {
                "name": "orders",
                "source": "sales.orders",
                "primary_key": ["order_id"],
                "fields": [
                    {"name": "order_id", "expression": {"sql": "order_id"}},
                    {"name": "region", "expression": {"sql": "region"}},
                ],
            }
        ],
        "metrics": [
            {
                "name": "order_count",
                "description": "Orders placed.",
                "expression": {"sql": "COUNT(DISTINCT orders.order_id)"},
            }
        ],
        "nonportable_extensions": [
            {"vendor_name": "AGENTIC_DATA_CONTRACTS", "data": block}
        ],
    }


def _load(tmp_path: Path, block: dict[str, Any]) -> OssieSource:
    path = tmp_path / "model.yml"
    path.write_text(yaml.safe_dump(_doc(block)))
    return OssieSource(path)


def _metric(source: OssieSource) -> MetricDefinition:
    metric = source.get_metric("order_count")
    assert metric is not None
    return metric


def _messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]


# --- fields a yaml source reads are read here too ---------------------------


def test_sensitivity_grain_and_from_sql_load_onto_the_metric(tmp_path: Path) -> None:
    metric = _metric(
        _load(
            tmp_path,
            {
                "metrics": {
                    "order_count": {
                        "sensitivity": [_SENSITIVITY],
                        "grain": "one row per order",
                        "from_sql": "sales.orders AS orders",
                    }
                }
            },
        )
    )
    [prop] = metric.sensitivity
    assert prop.name == "region_mix"
    assert prop.shadow == Shadow(table="sales.orders_relabelled", sql="SELECT 1")
    assert metric.grain == "one row per order"
    assert metric.from_sql == "sales.orders AS orders"


def test_the_core_metric_still_supplies_description_and_expression(
    tmp_path: Path,
) -> None:
    metric = _metric(_load(tmp_path, {"metrics": {"order_count": {"tier": "gold"}}}))
    assert metric.description == "Orders placed."
    assert metric.sql_expression == "COUNT(DISTINCT orders.order_id)"
    assert metric.tier == ["gold"]


def test_sensitivity_is_validated_as_a_yaml_source_validates_it(
    tmp_path: Path,
) -> None:
    twice = {"metrics": {"order_count": {"sensitivity": [_SENSITIVITY] * 2}}}
    with pytest.raises(ValueError, match="duplicate sensitivity property name"):
        _load(tmp_path, twice)


# --- keys it does not read are named -----------------------------------------


def test_the_issue_reproduction_names_the_typo_and_suggests_the_key(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    block = {
        "metrics": {"order_count": {"domains": ["sales"], "domian": ["finance"]}},
    }
    with caplog.at_level(logging.WARNING):
        metric = _metric(_load(tmp_path, block))
    assert metric.domains == ["sales"]
    [message] = _messages(caplog)
    assert message.startswith("OssieSource:")
    assert "'order_count'" in message
    assert "'domian'" in message
    assert "did you mean 'domains'" in message.lower()


def test_a_top_level_relationships_key_points_at_a_yaml_overlay(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    block = {
        "relationships": [
            {
                "from": "sales.orders.region",
                "to": "sales.regions.region",
                "required_filter": "regions.active",
            }
        ]
    }
    with caplog.at_level(logging.WARNING):
        source = _load(tmp_path, block)
    assert source.get_relationships() == []
    [message] = _messages(caplog)
    assert "'relationships'" in message
    assert "semantic.sources" in message
    assert "annotations.relationships" in message
    # A new edge, like this one, goes in the yaml layer's own relationships.
    assert "its own `relationships`" in message


def test_an_unknown_top_level_key_is_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, {"metric_impact": []})
    [message] = _messages(caplog)
    assert "'metric_impact'" in message
    assert "did you mean 'metric_impacts'" in message.lower()


def test_a_core_field_in_the_vendor_block_is_named_not_applied(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The Ossie metric owns its description; a second one would be dropped.

    The warning says so, rather than suggesting a vendor-block key.
    """
    block = {"metrics": {"order_count": {"description": "Overridden."}}}
    with caplog.at_level(logging.WARNING):
        metric = _metric(_load(tmp_path, block))
    assert metric.description == "Orders placed."
    [message] = _messages(caplog)
    assert "'description'" in message
    assert "Ossie metric" in message
    assert "did you mean" not in message.lower()


def test_warnings_name_the_model(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A legacy document holds several models; each one's block is its own."""
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, {"metrics": {"order_count": {"domian": ["x"]}}})
    [message] = _messages(caplog)
    assert "model 'shop'" in message


def test_settings_for_an_undeclared_metric_are_not_checked_further(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """They apply to nothing, which is the one thing worth saying about them."""
    block = {"metrics": {"ghost": {"decompositions": "not a list", "domian": 1}}}
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, block)
    [message] = _messages(caplog)
    assert "'ghost'" in message
    assert "applies to nothing" in message or "apply to nothing" in message


def test_an_unknown_key_in_a_nested_entry_is_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    block = {
        "metrics": {
            "order_count": {
                "drill_by": [
                    {
                        "dimension": "region",
                        "column": "sales.orders.region",
                        "colum": "x",
                    }
                ]
            }
        },
        "metric_impacts": [
            {"from": "order_count", "to": "order_count", "evidnce": "x"}
        ],
    }
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, block)
    messages = _messages(caplog)
    assert any("drill_by[0]" in m and "'colum'" in m for m in messages)
    assert any("metric_impacts[0]" in m and "'evidnce'" in m for m in messages)


def test_a_block_with_only_known_keys_logs_nothing(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    block = {
        "metrics": {
            "order_count": {
                "domains": ["sales"],
                "grain": "one row per order",
                "sensitivity": [_SENSITIVITY],
            }
        },
        "decomposition_convention": {"convention": "explicit"},
    }
    with caplog.at_level(logging.WARNING):
        _load(tmp_path, block)
    assert _messages(caplog) == []


# --- the suggestion is shared with YamlSource --------------------------------


def test_yaml_source_suggests_the_close_key_too(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "semantic.yml"
    path.write_text(
        yaml.safe_dump(
            {"metrics": [{"name": "m", "sql_expression": "1", "domian": ["x"]}]}
        )
    )
    with caplog.at_level(logging.WARNING):
        YamlSource(path)
    [message] = _messages(caplog)
    assert message.startswith("YamlSource:")
    assert "did you mean 'domains'" in message.lower()


def test_a_suggestion_needs_a_close_match(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``convention_operand`` is a real key elsewhere, not a typo of ``convention``."""
    with caplog.at_level(logging.WARNING):
        YamlSource.from_raw(
            {
                "decomposition_convention": {
                    "convention": "explicit",
                    "convention_operand": "rate",
                },
                "metrics": [{"name": "m", "sql_expression": "1"}],
            }
        )
    [message] = _messages(caplog)
    assert "'convention_operand'" in message
    assert "did you mean" not in message.lower()
