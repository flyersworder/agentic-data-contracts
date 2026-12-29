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

from agentic_data_contracts.core.contract import (
    DataContract,
    SemanticSourceUnavailableError,
)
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


# --- a block of ours that cannot be read fails the load ---------------------
#
# It was ignored with a warning, so a missing brace served every metric without
# the ``filters`` its author wrote.


_OURS = "AGENTIC_DATA_CONTRACTS"
_CUT_SHORT = '{"metrics": {"order_count": {"filters": ["region = 1"]}}'


def _write(tmp_path: Path, key: str, entry: dict[str, Any]) -> Path:
    doc = _doc({})
    del doc["nonportable_extensions"]
    doc[key] = [entry]
    path = tmp_path / "model.yml"
    path.write_text(yaml.safe_dump(doc))
    return path


@pytest.mark.parametrize("key", ["custom_extensions", "nonportable_extensions"])
def test_our_unparseable_block_fails_the_contract_load(
    tmp_path: Path, key: str
) -> None:
    """The error names the block: "line 1" is a line of the string, not the file."""
    path = _write(tmp_path, key, {"vendor_name": _OURS, "data": _CUT_SHORT})
    contract = DataContract.from_yaml_string(
        "version: '1.0'\nname: c\nsemantic:\n  source:\n"
        f"    type: ossie\n    path: {path}\n"
    )
    with pytest.raises(
        SemanticSourceUnavailableError,
        match=r"model 'shop'.*AGENTIC_DATA_CONTRACTS.*not valid JSON.*delimiter",
    ):
        contract.load_semantic_source()


@pytest.mark.parametrize("data", [[1], 3, False, "[1]", '"text"'])
def test_our_block_that_is_no_object_fails_the_load(tmp_path: Path, data: Any) -> None:
    path = _write(
        tmp_path, "nonportable_extensions", {"vendor_name": _OURS, "data": data}
    )
    with pytest.raises(
        ValueError, match=r"model 'shop'.*AGENTIC_DATA_CONTRACTS.*must be a mapping"
    ):
        OssieSource(path)


def test_our_block_without_data_fails_the_load(tmp_path: Path) -> None:
    """A misspelt ``data`` would otherwise lose the whole block."""
    path = _write(
        tmp_path,
        "nonportable_extensions",
        {"vendor_name": _OURS, "dta": {"metrics": {}}},
    )
    with pytest.raises(ValueError, match=r"AGENTIC_DATA_CONTRACTS.*has no `data`"):
        OssieSource(path)


def test_our_block_with_empty_data_loads_and_says_so(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A bare ``data:`` holds nothing to lose, unless its keys are mis-indented."""
    path = _write(
        tmp_path, "nonportable_extensions", {"vendor_name": _OURS, "data": None}
    )
    assert _metric(OssieSource(path)).filters == []
    assert any(_OURS in m and "`data` is empty" in m for m in _messages(caplog))


@pytest.mark.parametrize("data", [_CUT_SHORT, "[1]", [1], None])
def test_a_neighbours_unreadable_block_still_loads(tmp_path: Path, data: Any) -> None:
    path = _write(
        tmp_path, "nonportable_extensions", {"vendor_name": "NEIGHBOUR", "data": data}
    )
    carried = OssieSource(path).get_extras()["ossie_custom_extensions"]["shop"]
    assert carried["NEIGHBOUR"] == ([1] if data == "[1]" else data)


def test_a_superseded_block_of_ours_need_not_be_readable(tmp_path: Path) -> None:
    """A producer writing both keys keeps the current block; only it is read."""
    doc = _doc({"metrics": {"order_count": {"filters": ["region = 1"]}}})
    doc["custom_extensions"] = [{"vendor_name": _OURS, "data": _CUT_SHORT}]
    path = tmp_path / "model.yml"
    path.write_text(yaml.safe_dump(doc))
    assert _metric(OssieSource(path)).filters == ["region = 1"]


def test_the_block_that_wins_must_be_readable(tmp_path: Path) -> None:
    """Falling back to the block it replaced would serve stale settings."""
    doc = _doc({})
    doc["nonportable_extensions"] = [{"vendor_name": _OURS, "data": _CUT_SHORT}]
    doc["custom_extensions"] = [{"vendor_name": _OURS, "data": "{}"}]
    path = tmp_path / "model.yml"
    path.write_text(yaml.safe_dump(doc))
    with pytest.raises(ValueError, match="not valid JSON"):
        OssieSource(path)


@pytest.mark.parametrize(
    "entry",
    [{"data": _CUT_SHORT}, {"data": '{"a": 1, "a": 2}'}, {"data": [1]}, {}],
)
def test_our_block_on_an_entity_is_ignored_whatever_it_holds(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, entry: dict[str, Any]
) -> None:
    """It is never read there, so the author needs to hear it is misplaced."""
    doc = _doc({})
    doc["metrics"][0]["nonportable_extensions"] = [{"vendor_name": _OURS, **entry}]
    path = tmp_path / "model.yml"
    path.write_text(yaml.safe_dump(doc))
    assert _metric(OssieSource(path)).filters == []
    assert any("read only at the model level" in m for m in _messages(caplog))
