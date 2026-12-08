"""LayeredSource: several semantic sources merged into one."""

import logging

import pytest

from agentic_data_contracts.semantic.base import (
    ExtensibleSemanticSource,
    SemanticSource,
)
from agentic_data_contracts.semantic.layered import Layer, LayeredSource
from agentic_data_contracts.semantic.yaml_source import YamlSource


def _layer(name, raw, *, overlay=False):
    src = YamlSource.from_raw(raw, _layered=True)
    return Layer(name, src, annotations=src.layer_annotations, overlay=overlay)


def _metric(name, sql="SUM(x)", **kw):
    return {"name": name, "sql_expression": sql, **kw}


def test_union_of_metrics_in_layer_order():
    s = LayeredSource(
        [
            _layer("a", {"metrics": [_metric("m1")]}),
            _layer("b", {"metrics": [_metric("m2")]}),
        ]
    )
    assert [m.name for m in s.get_metrics()] == ["m1", "m2"]
    assert isinstance(s, SemanticSource) and isinstance(s, ExtensibleSemanticSource)


def test_identical_metric_counts_once():
    s = LayeredSource(
        [
            _layer("a", {"metrics": [_metric("m")]}),
            _layer("b", {"metrics": [_metric("m")]}),
        ]
    )
    assert len(s.get_metrics()) == 1


def test_same_product_listed_twice_is_deduplicated():  # Review Focus 3
    raw = {
        "metrics": [_metric("m")],
        "tables": [
            {"schema": "s", "table": "t", "columns": [{"name": "c", "type": "int"}]}
        ],
        "relationships": [{"from": "s.t.c", "to": "s.u.c"}],
        "metric_impacts": [{"from": "m", "to": "m2"}],
    }
    s = LayeredSource([_layer("v1", raw), _layer("v1_again", raw)])
    assert len(s.get_metrics()) == 1 and len(s.get_relationships()) == 1
    assert len(s.get_metric_impacts()) == 1


def test_metric_differing_in_compared_field_conflicts():
    with pytest.raises(ValueError, match=r"metric 'm'.*'a'.*'b'.*sql_expression"):
        LayeredSource(
            [
                _layer("a", {"metrics": [_metric("m", "SUM(x)")]}),
                _layer("b", {"metrics": [_metric("m", "SUM(y)")]}),
            ]
        )


def test_metric_first_wins_on_stewardship_fields():
    s = LayeredSource(
        [
            _layer(
                "a", {"metrics": [_metric("m", description="", business_owner="Sales")]}
            ),
            _layer(
                "b",
                {
                    "metrics": [
                        _metric(
                            "m",
                            description="B text",
                            business_owner="Ops",
                            last_reviewed="2026-01-01",
                        )
                    ]
                },
            ),
        ]
    )
    m = s.get_metric("m")
    assert m is not None
    assert (m.description, m.business_owner, str(m.last_reviewed)) == (
        "B text",
        "Sales",
        "2026-01-01",
    )


def test_shared_table_takes_union_of_columns_first_wins_on_text():
    def t(cols, d=""):
        table = {"schema": "crm", "table": "customers", "description": d}
        return {"tables": [{**table, "columns": cols}]}

    s = LayeredSource(
        [
            _layer("a", t([{"name": "id", "type": "int", "description": ""}], "A")),
            _layer(
                "b",
                t(
                    [
                        {"name": "id", "type": "bigint", "description": "B id"},
                        {"name": "region", "type": "text"},
                    ],
                    "B",
                ),
            ),
        ]
    )
    ts = s.get_table_schema("crm", "customers")
    assert ts is not None
    assert ts.description == "A"
    assert [(c.name, c.type, c.description) for c in ts.columns] == [
        ("id", "int", "B id"),
        ("region", "text", ""),
    ]


def test_relationship_in_opposite_direction_is_the_same_edge():
    s = LayeredSource(
        [
            _layer(
                "a",
                {
                    "relationships": [
                        {"from": "s.o.cid", "to": "s.c.id", "type": "many_to_one"}
                    ]
                },
            ),
            _layer(
                "b",
                {
                    "relationships": [
                        {"from": "s.c.id", "to": "s.o.cid", "type": "one_to_many"}
                    ]
                },
            ),
        ]
    )
    [r] = s.get_relationships()
    assert (r.from_, r.to, r.type) == ("s.o.cid", "s.c.id", "many_to_one")


def test_relationship_type_conflict_after_orienting():
    with pytest.raises(ValueError, match=r"s\.o\.cid -> s\.c\.id.*'a'.*'b'.*type"):
        LayeredSource(
            [
                _layer(
                    "a",
                    {
                        "relationships": [
                            {"from": "s.o.cid", "to": "s.c.id", "type": "many_to_one"}
                        ]
                    },
                ),
                _layer(
                    "b",
                    {
                        "relationships": [
                            {"from": "s.c.id", "to": "s.o.cid", "type": "many_to_one"}
                        ]
                    },
                ),
            ]
        )


def test_relationship_description_first_wins_silently(caplog):
    def edge(d):
        return {
            "relationships": [{"from": "s.o.cid", "to": "s.c.id", "description": d}]
        }

    with caplog.at_level(logging.WARNING):
        s = LayeredSource([_layer("a", edge("A")), _layer("b", edge("B"))])
    [r] = s.get_relationships()
    assert r.description == "A"
    assert not [rec for rec in caplog.records if rec.levelno >= logging.WARNING]


def test_metric_impact_differing_conflicts():
    def impact(c):
        return {"metric_impacts": [{"from": "m1", "to": "m2", "confidence": c}]}

    with pytest.raises(
        ValueError, match=r"metric_impact 'm1 -> m2'.*'a'.*'b'.*confidence"
    ):
        LayeredSource(
            [_layer("a", impact("verified")), _layer("b", impact("hypothesized"))]
        )


def test_extras_merge_one_level_first_wins_below():
    s = LayeredSource(
        [
            _layer("a", {"ossie_ai_context": {"orders": {"x": 1}}, "hints": "A"}),
            _layer(
                "b",
                {
                    "ossie_ai_context": {"crm": {"y": 2}, "orders": {"z": 3}},
                    "hints": "B",
                },
            ),
        ]
    )
    assert s.get_extras() == {
        "ossie_ai_context": {"orders": {"x": 1}, "crm": {"y": 2}},
        "hints": "A",
    }


def test_first_layer_with_annotations_rejected():
    with pytest.raises(
        ValueError, match="'a'.*first source.*nothing earlier to annotate"
    ):
        LayeredSource([_layer("a", {"annotations": {"metrics": {}}}), _layer("b", {})])


def test_conflict_names_every_candidate_in_layer_order():
    with pytest.raises(ValueError, match=r"metric 'm'.*'a', 'b', 'c'.*sql_expression"):
        LayeredSource(
            [
                _layer("a", {"metrics": [_metric("m", "SUM(x)")]}),
                _layer("b", {"metrics": [_metric("m", "SUM(x)")]}),
                _layer("c", {"metrics": [_metric("m", "SUM(y)")]}),
            ]
        )


def test_empty_and_duplicate_layer_names_rejected():
    with pytest.raises(ValueError, match="at least one"):
        LayeredSource([])
    with pytest.raises(ValueError, match="'a'.*more than once"):
        LayeredSource([_layer("a", {}), _layer("a", {})])


def test_records_provenance_and_first_layer_for_annotations():
    s = LayeredSource(
        [
            _layer("a", {"metrics": [_metric("m", business_owner="Sales")]}),
            _layer(
                "b",
                {
                    "metrics": [_metric("m", description="B text")],
                    "relationships": [
                        {"from": "s.o.cid", "to": "s.c.id", "required_filter": "f"}
                    ],
                },
            ),
        ]
    )
    assert s._provenance[("metric", "m", "business_owner")] == "a"
    assert s._provenance[("metric", "m", "description")] == "b"
    assert s._provenance[("metric", "m", "sql_expression")] == "a"
    assert ("metric", "m", "domains") not in s._provenance
    assert (
        s._provenance[("relationship", "s.o.cid -> s.c.id", "required_filter")] == "b"
    )
    assert s._first_layer[("metric", "m")] == 0
    assert s._first_layer[("relationship", "s.o.cid -> s.c.id")] == 1
