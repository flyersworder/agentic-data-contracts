"""LayeredSource: several semantic sources merged into one."""

import logging

import pytest

from agentic_data_contracts.semantic.base import (
    ExtensibleSemanticSource,
    SemanticSource,
    SensitivityProperty,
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


@pytest.mark.parametrize("block", [{"metrics": {}}, {}, None])
def test_first_layer_with_annotations_rejected(block):
    # Present is enough: an empty block or a bare header is still an error.
    with pytest.raises(
        ValueError, match="'a'.*first source.*nothing earlier to annotate"
    ):
        LayeredSource([_layer("a", {"annotations": block}), _layer("b", {})])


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


# --- Annotations -----------------------------------------------------------

P = {
    "metrics": [_metric("orders.revenue", description="Net revenue.")],
    "relationships": [{"from": "s.o.pid", "to": "s.p.id"}],
}


def _ov(ann, **extra):
    return _layer("agent", {"annotations": ann, **extra}, overlay=True)


def _revenue(s):
    m = s.get_metric("orders.revenue")
    assert m is not None
    return m


def test_annotation_fills_unset_metric_field():
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov({"metrics": {"orders.revenue": {"domains": ["sales"]}}}),
        ]
    )
    assert _revenue(s).domains == ["sales"]


def test_annotation_on_field_the_product_set_names_both_sources():
    p = {"metrics": [_metric("orders.revenue", domains=["finance"])]}
    with pytest.raises(
        ValueError, match=r"orders\.revenue.*domains.*'orders'.*'agent'"
    ):
        LayeredSource(
            [
                _layer("orders", p),
                _ov({"metrics": {"orders.revenue": {"domains": ["sales"]}}}),
            ]
        )


def test_second_overlay_cannot_refill_what_the_first_filled():
    with pytest.raises(
        ValueError, match=r"orders\.revenue.*domains.*'agent'.*'agent2'"
    ):
        LayeredSource(
            [
                _layer("orders", P),
                _ov({"metrics": {"orders.revenue": {"domains": ["sales"]}}}),
                _layer(
                    "agent2",
                    {
                        "annotations": {
                            "metrics": {"orders.revenue": {"domains": ["ops"]}}
                        }
                    },
                    overlay=True,
                ),
            ]
        )


def test_notes_append_as_a_paragraph_in_layer_order():
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov({"metrics": {"orders.revenue": {"notes": "Refunds lag."}}}),
            _layer(
                "agent2",
                {"annotations": {"metrics": {"orders.revenue": {"notes": "Use EUR."}}}},
                overlay=True,
            ),
        ]
    )
    assert _revenue(s).description == "Net revenue.\n\nRefunds lag.\n\nUse EUR."


def test_notes_on_empty_description_become_the_description():
    s = LayeredSource(
        [
            _layer("orders", {"metrics": [_metric("orders.revenue")]}),
            _ov({"metrics": {"orders.revenue": {"notes": "Refunds lag."}}}),
        ]
    )
    assert _revenue(s).description == "Refunds lag."


def test_blank_notes_rejected_naming_source_and_metric():
    with pytest.raises(ValueError, match=r"'agent'.*orders\.revenue.*notes"):
        LayeredSource(
            [
                _layer("orders", P),
                _ov({"metrics": {"orders.revenue": {"notes": "  "}}}),
            ]
        )


def test_definitional_field_rejected_with_use_hint():
    with pytest.raises(ValueError, match=r"'filters' is not annotatable.*`use`"):
        LayeredSource(
            [
                _layer("orders", P),
                _ov({"metrics": {"orders.revenue": {"filters": ["x > 0"]}}}),
            ]
        )


def test_stewardship_field_rejected():
    with pytest.raises(ValueError, match=r"'business_owner' is not annotatable"):
        LayeredSource(
            [
                _layer("orders", P),
                _ov({"metrics": {"orders.revenue": {"business_owner": "Agents"}}}),
            ]
        )


def test_unmatched_metric_annotation_suggests_dataset_name():  # Review Focus 2
    with pytest.raises(
        ValueError, match=r"'agent'.*'revenue'.*did you mean 'orders\.revenue'"
    ):
        LayeredSource(
            [_layer("orders", P), _ov({"metrics": {"revenue": {"domains": ["sales"]}}})]
        )


def test_annotation_cannot_target_its_own_layer_addition():
    with pytest.raises(ValueError, match="no earlier source declares"):
        LayeredSource(
            [
                _layer("orders", P),
                _ov(
                    {"metrics": {"win_rate": {"domains": ["s"]}}},
                    metrics=[_metric("win_rate")],
                ),
            ]
        )


def test_relationship_annotation_matches_either_direction():
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov(
                {
                    "relationships": [
                        {
                            "from": "s.p.id",
                            "to": "s.o.pid",
                            "required_filter": "s.p.is_current",
                            "preferred": True,
                        }
                    ]
                }
            ),
        ]
    )
    [r] = s.get_relationships()
    assert (r.required_filter, r.preferred) == ("s.p.is_current", True)
    [indexed] = s.get_relationships_for_table("s.p")
    assert indexed.required_filter == "s.p.is_current"


def test_relationship_notes_append_to_description():
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov(
                {
                    "relationships": [
                        {"from": "s.o.pid", "to": "s.p.id", "notes": "Fan-out."}
                    ]
                }
            ),
        ]
    )
    [r] = s.get_relationships()
    assert r.description == "Fan-out."


def test_relationship_annotation_on_field_the_product_set_names_both_sources():
    p = {
        "relationships": [
            {"from": "s.o.pid", "to": "s.p.id", "required_filter": "s.p.live"}
        ]
    }
    with pytest.raises(
        ValueError,
        match=r"s\.o\.pid -> s\.p\.id.*required_filter.*'orders'.*'agent'",
    ):
        LayeredSource(
            [
                _layer("orders", p),
                _ov(
                    {
                        "relationships": [
                            {
                                "from": "s.p.id",
                                "to": "s.o.pid",
                                "required_filter": "s.p.is_current",
                            }
                        ]
                    }
                ),
            ]
        )


def test_relationship_type_not_annotatable():
    with pytest.raises(ValueError, match=r"'type' is not annotatable.*`use`"):
        LayeredSource(
            [
                _layer("orders", P),
                _ov(
                    {
                        "relationships": [
                            {"from": "s.o.pid", "to": "s.p.id", "type": "one_to_one"}
                        ]
                    }
                ),
            ]
        )


def test_unmatched_relationship_annotation_rejected():
    with pytest.raises(
        ValueError, match=r"'agent'.*s\.o\.cid -> s\.c\.id.*no earlier source declares"
    ):
        LayeredSource(
            [
                _layer("orders", P),
                _ov(
                    {
                        "relationships": [
                            {"from": "s.o.cid", "to": "s.c.id", "preferred": True}
                        ]
                    }
                ),
            ]
        )


def test_annotated_sensitivity_is_parsed_like_yaml():
    prop = {
        "name": "ignores_test_orders",
        "description": "Test orders never count.",
        "shadow": {"table": "s.o", "sql": "SELECT * FROM s.o WHERE NOT test"},
        "expect": "unchanged",
    }
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov({"metrics": {"orders.revenue": {"sensitivity": [prop]}}}),
        ]
    )
    [sp] = _revenue(s).sensitivity
    assert isinstance(sp, SensitivityProperty)
    assert (sp.name, sp.shadow.table, sp.expect) == (
        "ignores_test_orders",
        "s.o",
        "unchanged",
    )


def test_annotated_value_that_fails_to_parse_names_source_and_metric():
    bad = {"name": "p", "description": "d", "shadow": {"table": "s.o", "sql": "x"}}
    with pytest.raises(ValueError, match=r"'agent'.*orders\.revenue") as exc:
        LayeredSource(
            [
                _layer("orders", P),
                _ov({"metrics": {"orders.revenue": {"sensitivity": [bad]}}}),
            ]
        )
    assert exc.value.__cause__ is not None


def test_stale_relationship_use_rejected_in_its_merged_direction():
    with pytest.raises(ValueError, match=r"'agent'.*s\.o\.pid -> s\.p\.id.*stale"):
        LayeredSource(
            [
                _layer("orders", P),
                _ov(
                    {
                        "relationships": [
                            {"from": "s.p.id", "to": "s.o.pid", "use": "orders"}
                        ]
                    }
                ),
            ]
        )


def test_metric_impact_annotation_accepts_only_from_to_use():
    # Acceptance of `use` is covered by test_use_resolves_a_metric_impact_conflict.
    p = {**P, "metric_impacts": [{"from": "a", "to": "b"}]}
    with pytest.raises(ValueError, match=r"'agent'.*a -> b.*'evidence' is not"):
        LayeredSource(
            [
                _layer("orders", p),
                _ov({"metric_impacts": [{"from": "a", "to": "b", "evidence": "x"}]}),
            ]
        )


def test_unmatched_metric_impact_annotation_rejected():
    with pytest.raises(ValueError, match=r"'agent'.*b -> a.*no earlier source"):
        LayeredSource(
            [
                _layer("orders", {**P, "metric_impacts": [{"from": "a", "to": "b"}]}),
                _ov({"metric_impacts": [{"from": "b", "to": "a", "use": "orders"}]}),
            ]
        )


@pytest.mark.parametrize(
    ("ann", "section"),
    [
        ({"metrics": [{"orders.revenue": {}}]}, "metrics"),
        ({"metrics": {"orders.revenue": ["sales"]}}, "metrics"),
        ({"relationships": {"from": "s.o.pid"}}, "relationships"),
        ({"relationships": ["s.o.pid -> s.p.id"]}, "relationships"),
        ({"metric_impacts": [["a", "b"]]}, "metric_impacts"),
    ],
)
def test_wrongly_shaped_annotation_section_names_source_and_section(ann, section):
    with pytest.raises(ValueError, match=rf"'agent'.*annotations\.{section}"):
        LayeredSource([_layer("orders", P), _ov(ann)])


def test_bare_annotation_section_header_is_empty():
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov({"metrics": None, "relationships": None, "metric_impacts": None}),
        ]
    )
    assert _revenue(s).description == "Net revenue."


def test_annotated_decomposition_takes_the_overlay_convention_default():
    # The same entry written as an addition in the overlay file would get the
    # file's default; an annotation must mean what an addition means.
    decomp = {"operator": "product", "operands": ["orders.count", "orders.aov"]}
    operands = {"metrics": [_metric("orders.count"), _metric("orders.aov")]}
    s = LayeredSource(
        [
            _layer("orders", P),
            _layer("operands", operands),
            _ov(
                {"metrics": {"orders.revenue": {"decompositions": [decomp]}}},
                decomposition_convention={"convention": "split_evenly"},
            ),
        ]
    )
    [d] = _revenue(s).decompositions
    assert d.convention == "split_evenly"


# --- use: resolving conflicts and explicit override ------------------------

A = _layer("orders", {"metrics": [_metric("cust.count", "COUNT(id)")]})
B = _layer("customers", {"metrics": [_metric("cust.count", "COUNT(DISTINCT id)")]})


def _count(s):
    m = s.get_metric("cust.count")
    assert m is not None
    return m


def test_use_picks_one_conflicting_definition():
    s = LayeredSource([A, B, _ov({"metrics": {"cust.count": {"use": "customers"}}})])
    assert _count(s).sql_expression == "COUNT(DISTINCT id)"


def test_use_naming_a_non_candidate_rejected():
    with pytest.raises(
        ValueError, match=r"use: 'crm'.*one of \['orders', 'customers'\]"
    ):
        LayeredSource([A, B, _ov({"metrics": {"cust.count": {"use": "crm"}}})])


def test_stale_use_rejected():
    with pytest.raises(ValueError, match=r"cust\.count.*no conflict.*stale"):
        LayeredSource([A, _ov({"metrics": {"cust.count": {"use": "orders"}}})])


def test_overlay_overrides_a_product_join_with_its_own_use():
    p = {"relationships": [{"from": "s.o.cid", "to": "c.c.id", "type": "many_to_one"}]}
    ov = _layer(
        "agent",
        {
            "relationships": [
                {"from": "s.o.cid", "to": "c.c.id", "type": "many_to_many"}
            ],
            "annotations": {
                "relationships": [{"from": "s.o.cid", "to": "c.c.id", "use": "agent"}]
            },
        },
        overlay=True,
    )
    [r] = LayeredSource([_layer("orders", p), ov]).get_relationships()
    assert r.type == "many_to_many"


def test_override_without_use_is_a_conflict():
    p = {"relationships": [{"from": "s.o.cid", "to": "c.c.id", "type": "many_to_one"}]}
    ov = _layer(
        "agent",
        {
            "relationships": [
                {"from": "s.o.cid", "to": "c.c.id", "type": "many_to_many"}
            ]
        },
        overlay=True,
    )
    with pytest.raises(
        ValueError, match=r"s\.o\.cid -> c\.c\.id.*'orders', 'agent'.*type"
    ):
        LayeredSource([_layer("orders", p), ov])


def test_use_with_annotation_fields_applies_them_to_the_choice():
    s = LayeredSource(
        [
            A,
            B,
            _ov(
                {
                    "metrics": {
                        "cust.count": {
                            "use": "customers",
                            "domains": ["crm"],
                            "notes": "Counts each customer once.",
                        }
                    }
                }
            ),
        ]
    )
    m = _count(s)
    assert m.sql_expression == "COUNT(DISTINCT id)"
    assert m.domains == ["crm"]
    assert m.description == "Counts each customer once."


def test_metric_impact_stewardship_text_first_wins_silently(caplog):
    def impact(text, reviewed):
        return {
            "metric_impacts": [
                {
                    "from": "m1",
                    "to": "m2",
                    "evidence": f"e-{text}",
                    "description": f"d-{text}",
                    "last_reviewed": reviewed,
                }
            ]
        }

    with caplog.at_level(logging.WARNING):
        s = LayeredSource(
            [
                _layer("a", impact("a", "2026-01-01")),
                _layer("b", impact("b", "2026-06-01")),
            ]
        )
    [i] = s.get_metric_impacts()
    assert (i.evidence, i.description) == ("e-a", "d-a")
    assert str(i.last_reviewed) == "2026-01-01"
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_metric_impact_merge_takes_first_text_and_winners_compared_fields():
    def impact(c, text):
        return {
            "metric_impacts": [
                {"from": "m1", "to": "m2", "confidence": c, "description": text}
            ]
        }

    s = LayeredSource(
        [
            _layer("a", impact("verified", "from a")),
            _layer("b", impact("hypothesized", "from b")),
            _ov({"metric_impacts": [{"from": "m1", "to": "m2", "use": "b"}]}),
        ]
    )
    [i] = s.get_metric_impacts()
    assert i.confidence == "hypothesized"
    assert i.description == "from a"


def test_use_that_only_resolved_an_impact_description_is_stale():
    def impact(text):
        return {"metric_impacts": [{"from": "m1", "to": "m2", "description": text}]}

    with pytest.raises(ValueError, match=r"m1 -> m2.*no conflict.*stale"):
        LayeredSource(
            [
                _layer("a", impact("x")),
                _layer("b", impact("y")),
                _ov({"metric_impacts": [{"from": "m1", "to": "m2", "use": "b"}]}),
            ]
        )


def test_use_resolves_a_metric_impact_conflict():
    def impact(c):
        return {"metric_impacts": [{"from": "m1", "to": "m2", "confidence": c}]}

    s = LayeredSource(
        [
            _layer("orders", impact("verified")),
            _layer("customers", impact("hypothesized")),
            _ov({"metric_impacts": [{"from": "m1", "to": "m2", "use": "customers"}]}),
        ]
    )
    [i] = s.get_metric_impacts()
    assert i.confidence == "hypothesized"


def test_two_layers_resolving_the_same_conflict_rejected():
    with pytest.raises(
        ValueError, match=r"cust\.count.*resolved twice.*'agent'.*'agent2'"
    ):
        LayeredSource(
            [
                A,
                B,
                _ov({"metrics": {"cust.count": {"use": "customers"}}}),
                _layer(
                    "agent2",
                    {"annotations": {"metrics": {"cust.count": {"use": "orders"}}}},
                    overlay=True,
                ),
            ]
        )


def test_use_records_the_chosen_source_as_provenance():
    s = LayeredSource([A, B, _ov({"metrics": {"cust.count": {"use": "customers"}}})])
    assert s._provenance[("metric", "cust.count", "sql_expression")] == "customers"


def test_reverse_direction_use_resolves_a_relationship_conflict():
    s = LayeredSource(
        [
            _layer(
                "orders",
                {
                    "relationships": [
                        {"from": "s.o.cid", "to": "s.c.id", "type": "many_to_one"}
                    ]
                },
            ),
            _layer(
                "customers",
                {
                    "relationships": [
                        {"from": "s.c.id", "to": "s.o.cid", "type": "many_to_one"}
                    ]
                },
            ),
            _ov(
                {
                    "relationships": [
                        {"from": "s.c.id", "to": "s.o.cid", "use": "customers"}
                    ]
                }
            ),
        ]
    )
    # The winner keeps the first source's direction, its type flipped to match.
    [r] = s.get_relationships()
    assert (r.from_, r.to, r.type) == ("s.o.cid", "s.c.id", "one_to_many")
    key = "s.o.cid -> s.c.id"
    assert s._provenance[("relationship", key, "type")] == "customers"


def test_entity_declared_twice_differently_within_one_source_rejected():
    with pytest.raises(
        ValueError,
        match=r"metric 'm'.*declared twice, differently, within source 'a'"
        r".*sql_expression.*cannot",
    ):
        LayeredSource(
            [
                _layer(
                    "a", {"metrics": [_metric("m", "SUM(x)"), _metric("m", "SUM(y)")]}
                ),
                _layer("b", {}),
            ]
        )


def test_identical_duplicates_within_one_source_count_once():
    s = LayeredSource(
        [
            _layer("a", {"metrics": [_metric("m"), _metric("m")]}),
            _layer("b", {"metrics": [_metric("m", "SUM(y)")]}),
            _ov({"metrics": {"m": {"use": "b"}}}),
        ]
    )
    assert [m.sql_expression for m in s.get_metrics()] == ["SUM(y)"]


def test_conflict_message_points_at_use_in_the_last_candidate_or_later():
    # The remedy must agree with the placement rule `_resolve_uses` enforces:
    # a `use` in a source between the candidates would itself be refused.
    with pytest.raises(
        ValueError,
        match=r"'orders', 'customers'.*`use: <source name>`.*in source 'customers'"
        r" or a source listed after it",
    ):
        LayeredSource([A, _ov({}), B])


def test_use_listed_before_a_candidate_rejected():
    # A resolver listed before a candidate never saw that candidate's definition.
    with pytest.raises(
        ValueError,
        match=r"`use` in source 'agent' for metric 'cust\.count' comes before"
        r" candidate source 'customers'",
    ):
        LayeredSource([A, _ov({"metrics": {"cust.count": {"use": "customers"}}}), B])


# --- Validating the merged result -----------------------------------------


def _customers(columns=("customer_id",)):
    return {
        "tables": [
            {
                "schema": "c",
                "table": "customers",
                "columns": [{"name": c, "type": "int"} for c in columns],
            }
        ]
    }


def _ratio(name, *operands):
    return _metric(
        name, decompositions=[{"operator": "ratio", "operands": list(operands)}]
    )


def test_overlay_decomposition_into_product_metrics_loads():
    p = _layer("orders", {"metrics": [_metric("orders.won"), _metric("orders.all")]})
    ov = _layer(
        "agent",
        {"metrics": [_ratio("win_rate", "orders.won", "orders.all")]},
        overlay=True,
    )
    win_rate = LayeredSource([p, ov]).get_metric("win_rate")
    assert win_rate is not None and win_rate.decompositions


def test_decomposition_into_a_renamed_metric_fails_on_the_merge():
    p = _layer("orders", {"metrics": [_metric("orders.won"), _metric("orders.total")]})
    ov = _layer(
        "agent",
        {"metrics": [_ratio("win_rate", "orders.won", "orders.all")]},
        overlay=True,
    )
    with pytest.raises(ValueError, match=r"win_rate.*orders\.all.*'agent'"):
        LayeredSource([p, ov])


def test_overlay_join_to_a_renamed_column_fails_naming_the_source():
    p = _layer("crm", _customers())
    ov = _layer(
        "agent",
        {"relationships": [{"from": "s.o.cid", "to": "c.customers.id"}]},
        overlay=True,
    )
    with pytest.raises(ValueError, match=r"'agent'.*c\.customers\.id.*no column 'id'"):
        LayeredSource([p, ov])


def test_overlay_join_to_an_undeclared_table_is_not_checked():
    p = _layer("crm", _customers())
    ov = _layer(
        "agent",
        {"relationships": [{"from": "s.o.cid", "to": "x.unknown.id"}]},
        overlay=True,
    )
    assert len(LayeredSource([p, ov]).get_relationships()) == 1


def test_overlay_can_declare_the_column_it_joins_on():
    p = _layer("crm", _customers())
    ov = _layer(
        "agent",
        {
            **_customers(("id",)),
            "relationships": [{"from": "s.o.cid", "to": "c.customers.id"}],
        },
        overlay=True,
    )
    s = LayeredSource([p, ov])
    table = s.get_table_schema("c", "customers")
    assert table is not None
    assert [c.name for c in table.columns] == ["customer_id", "id"]


def test_overlay_restating_a_product_edge_is_not_checked():
    edge = {"from": "s.o.cid", "to": "c.customers.id"}
    p = _layer("crm", {**_customers(), "relationships": [edge]})
    ov = _layer("agent", {"relationships": [edge]}, overlay=True)
    assert len(LayeredSource([p, ov]).get_relationships()) == 1


def test_overlay_metric_impact_to_unknown_metric_fails():
    p = _layer("orders", {"metrics": [_metric("orders.revenue")]})
    ov = _layer(
        "agent",
        {"metric_impacts": [{"from": "orders.revenue", "to": "orders.gone"}]},
        overlay=True,
    )
    with pytest.raises(ValueError, match=r"'agent'.*orders\.gone"):
        LayeredSource([p, ov])


def test_drill_by_validated_against_merged_tables():
    p = _layer("crm", {**_customers(), "metrics": [_metric("cust.count")]})
    ov = _ov(
        {
            "metrics": {
                "cust.count": {
                    "drill_by": [{"dimension": "id", "column": "c.customers.id"}]
                }
            }
        }
    )
    with pytest.raises(ValueError, match=r"cust\.count.*c\.customers\.id.*'agent'"):
        LayeredSource([p, ov])


# --- What a `use` drops, and how a conflict is reported --------------------

_PROP = {
    "name": "ignores_test_orders",
    "description": "Test orders never count.",
    "shadow": {"table": "s.o", "sql": "SELECT * FROM s.o WHERE NOT test"},
    "expect": "unchanged",
}
_SENS_A = _layer("A", {"metrics": [_metric("m", "SUM(x)", sensitivity=[_PROP])]})
_SENS_B = _layer("B", {"metrics": [_metric("m", "SUM(y)")]})
_EDGE_A = _layer(
    "A",
    {
        "relationships": [
            {
                "from": "s.o.cid",
                "to": "s.c.id",
                "type": "many_to_one",
                "required_filter": "s.c.active",
            }
        ]
    },
)
# The same edge read from the other end, with a different type and no filter.
_EDGE_B = _layer(
    "B", {"relationships": [{"from": "s.c.id", "to": "s.o.cid", "type": "one_to_one"}]}
)
_LAYERED_LOGGER = "agentic_data_contracts.semantic.layered"


def test_metric_conflict_message_lists_every_differing_field():
    with pytest.raises(
        ValueError, match=r"metric 'm'.*differ on 'sql_expression', 'sensitivity'\."
    ):
        LayeredSource([_SENS_A, _SENS_B])


def test_relationship_conflict_message_lists_every_differing_field():
    with pytest.raises(
        ValueError,
        match=r"relationship 's\.o\.cid -> s\.c\.id'.*differ on 'type',"
        r" 'required_filter'\.",
    ):
        LayeredSource([_EDGE_A, _EDGE_B])


def test_use_that_drops_a_losers_sensitivity_warns(caplog):
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        s = LayeredSource([_SENS_A, _SENS_B, _ov({"metrics": {"m": {"use": "B"}}})])
    m = s.get_metric("m")
    assert m is not None and m.sensitivity == []
    [record] = caplog.records
    msg = record.getMessage()
    assert record.levelno == logging.WARNING
    for part in (
        "metric 'm'",
        "'sensitivity'",
        "source 'A'",
        "use: 'B'",
        "annotate 'sensitivity'",
        "in source 'agent'",
    ):
        assert part in msg, (part, msg)


def test_use_that_drops_a_losers_required_filter_warns(caplog):
    use = {"from": "s.o.cid", "to": "s.c.id", "use": "B"}
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        s = LayeredSource([_EDGE_A, _EDGE_B, _ov({"relationships": [use]})])
    [r] = s.get_relationships()
    assert r.required_filter is None
    [record] = caplog.records
    msg = record.getMessage()
    for part in (
        "relationship 's.o.cid -> s.c.id'",
        "'required_filter'",
        "source 'A'",
        "use: 'B'",
        "annotate 'required_filter'",
        "in source 'agent'",
    ):
        assert part in msg, (part, msg)


def test_annotating_the_dropped_value_onto_the_winner_keeps_it(caplog):
    # The warning's remedy: the winner left the field unset, so the fill-unset
    # rule lets the overlay annotate it, and nothing is dropped any more.
    rel = {
        "from": "s.o.cid",
        "to": "s.c.id",
        "use": "B",
        "required_filter": "s.c.active",
    }
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        m = LayeredSource(
            [
                _SENS_A,
                _SENS_B,
                _ov({"metrics": {"m": {"use": "B", "sensitivity": [_PROP]}}}),
            ]
        ).get_metric("m")
        [r] = LayeredSource(
            [_EDGE_A, _EDGE_B, _ov({"relationships": [rel]})]
        ).get_relationships()
    assert m is not None and [sp.name for sp in m.sensitivity] == [_PROP["name"]]
    assert r.required_filter == "s.c.active"
    assert caplog.records == []


def test_use_choosing_the_source_that_sets_the_field_does_not_warn(caplog):
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        s = LayeredSource([_SENS_A, _SENS_B, _ov({"metrics": {"m": {"use": "A"}}})])
    m = s.get_metric("m")
    assert m is not None and len(m.sensitivity) == 1
    assert caplog.records == []


def _tenant_edge(required_filter, type_):
    rel = {
        "from": "s.a.id",
        "to": "s.b.id",
        "type": type_,
        "required_filter": required_filter,
    }
    return {"relationships": [rel]}


def test_override_that_narrows_a_losers_required_filter_warns(caplog):
    # The overlay's own edge keeps only part of the product's filter. The
    # winner's field is set, so an annotation cannot restore the rest: the
    # remedy is to change the overlay's definition or choose another source.
    product = _layer(
        "product",
        _tenant_edge("b.active AND b.tenant_id = 7", "many_to_one"),
    )
    use = {"from": "s.a.id", "to": "s.b.id", "use": "agent"}
    overlay = _ov({"relationships": [use]}, **_tenant_edge("b.active", "one_to_one"))
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        s = LayeredSource([product, overlay])
    [r] = s.get_relationships()
    assert r.required_filter == "b.active"
    [record] = caplog.records
    msg = record.getMessage()
    for part in (
        "relationship 's.a.id -> s.b.id'",
        "'required_filter'",
        "source 'product'",
        "use: 'agent'",
        "differs",
        "cannot restore it",
        "change 'required_filter' in source 'agent'",
    ):
        assert part in msg, (part, msg)
    assert "annotate 'required_filter'" not in msg


_PROP_2 = {**_PROP, "name": "ignores_refunds", "description": "Refunds never count."}


def test_use_keeping_only_some_of_a_losers_sensitivity_warns(caplog):
    a = _layer("A", {"metrics": [_metric("m", "SUM(x)", sensitivity=[_PROP, _PROP_2])]})
    b = _layer("B", {"metrics": [_metric("m", "SUM(y)", sensitivity=[_PROP])]})
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        s = LayeredSource([a, b, _ov({"metrics": {"m": {"use": "B"}}})])
    m = s.get_metric("m")
    assert m is not None and [p.name for p in m.sensitivity] == [_PROP["name"]]
    [record] = caplog.records
    msg = record.getMessage()
    for part in (
        "metric 'm'",
        "'sensitivity'",
        "source 'A'",
        "use: 'B'",
        "cannot restore it",
        "choose another source",
    ):
        assert part in msg, (part, msg)
    assert "annotate 'sensitivity'" not in msg


def test_use_whose_overlay_annotation_sets_a_different_value_says_to_change_it(
    caplog,
):
    # The winner left `sensitivity` unset but the overlay's own annotation set
    # another value, so "annotate it" is not the remedy: the annotation exists.
    entry = {"use": "B", "sensitivity": [_PROP_2]}
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        s = LayeredSource([_SENS_A, _SENS_B, _ov({"metrics": {"m": entry}})])
    m = s.get_metric("m")
    assert m is not None and [p.name for p in m.sensitivity] == [_PROP_2["name"]]
    [record] = caplog.records
    msg = record.getMessage()
    for part in (
        "source 'A'",
        "use: 'B'",
        "change the value of the 'sensitivity' annotation in source 'agent'",
    ):
        assert part in msg, (part, msg)
    assert "To keep it, annotate" not in msg


def test_winning_sensitivity_containing_every_loser_entry_does_not_warn(caplog):
    a = _layer("A", {"metrics": [_metric("m", "SUM(x)", sensitivity=[_PROP])]})
    b = _layer("B", {"metrics": [_metric("m", "SUM(y)", sensitivity=[_PROP_2, _PROP])]})
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        LayeredSource([a, b, _ov({"metrics": {"m": {"use": "B"}}})])
    assert caplog.records == []


def test_use_whose_winner_has_the_losers_value_does_not_warn(caplog):
    # The edges conflict on `type` only: the filter survives the `use` intact.
    product = _layer("product", _tenant_edge("b.active", "many_to_one"))
    use = {"from": "s.a.id", "to": "s.b.id", "use": "agent"}
    overlay = _ov({"relationships": [use]}, **_tenant_edge("b.active", "one_to_one"))
    with caplog.at_level(logging.WARNING, logger=_LAYERED_LOGGER):
        LayeredSource([product, overlay])
    assert caplog.records == []


# --- Annotation parsing follows the layer's `expected_extras` --------------

_OPERANDS = _layer("P", {"metrics": [_metric(n) for n in ("m", "a", "b")]})
_TYPO_DECOMP = {
    "operator": "product",
    "operands": ["a", "b"],
    "conventon": "fold_into",
}


def _strictness_overlay(expected_extras):
    raw = {"annotations": {"metrics": {"m": {"decompositions": [_TYPO_DECOMP]}}}}
    src = YamlSource.from_raw(raw, expected_extras=expected_extras, _layered=True)
    return Layer("agent", src, annotations=src.layer_annotations, overlay=True)


def test_strict_overlay_refuses_an_unknown_key_inside_an_annotation():
    with pytest.raises(
        ValueError,
        match=r"'agent'.*'conventon'.*annotations\.metrics\['m'\] decompositions\[0\]",
    ):
        LayeredSource([_OPERANDS, _strictness_overlay([])])


def test_non_strict_overlay_warns_locating_the_annotation(caplog):
    with caplog.at_level(logging.WARNING):
        s = LayeredSource([_OPERANDS, _strictness_overlay(None)])
    m = s.get_metric("m")
    assert m is not None and m.decompositions[0].convention is None
    assert "annotations.metrics['m'] decompositions[0]" in caplog.text
    assert "conventon" in caplog.text
    assert "metrics[0]" not in caplog.text


def test_annotation_parse_error_locates_the_annotation():
    bad = {**_PROP, "name": " "}
    with pytest.raises(
        ValueError,
        match=r"'agent'.*annotations\.metrics\['orders\.revenue'\] sensitivity\[\]",
    ):
        LayeredSource(
            [
                _layer("orders", P),
                _ov({"metrics": {"orders.revenue": {"sensitivity": [bad]}}}),
            ]
        )


# --- Message wording ----------------------------------------------------------


def test_claim_message_holds_when_a_later_product_set_the_field():
    later = {"metrics": [_metric("orders.revenue", domains=["finance"])]}
    with pytest.raises(ValueError, match="no other source has set") as exc:
        LayeredSource(
            [
                _layer("orders", P),
                _ov({"metrics": {"orders.revenue": {"domains": ["sales"]}}}),
                _layer("finance", later),
            ]
        )
    assert "no earlier source" not in str(exc.value)


def test_unmatched_annotation_without_a_suggestion_gives_a_remedy():
    with pytest.raises(
        ValueError,
        match=r"'agent' annotates metric 'nowhere'.*no earlier source declares it;"
        r" update or remove the annotation",
    ):
        LayeredSource(
            [_layer("orders", P), _ov({"metrics": {"nowhere": {"domains": ["s"]}}})]
        )


def test_decomposition_cycle_names_the_sources_that_declared_it():
    orders = _layer(
        "orders",
        {
            "metrics": [
                _metric(
                    "a", decompositions=[{"operator": "ratio", "operands": ["b", "c"]}]
                ),
                _metric("b"),
                _metric("c"),
            ]
        },
    )
    back = {"decompositions": [{"operator": "ratio", "operands": ["a", "c"]}]}
    with pytest.raises(
        ValueError, match=r"cycle detected.*declared by sources 'orders', 'agent'"
    ):
        LayeredSource([orders, _ov({"metrics": {"b": back}})])


def test_decomposition_cycle_within_one_overlay_names_it():
    p = _layer("orders", {"metrics": [_metric("a"), _metric("b")]})
    ov = _ov(
        {
            "metrics": {
                "a": {
                    "decompositions": [{"operator": "ratio", "operands": ["b", "b"]}]
                },
                "b": {
                    "decompositions": [{"operator": "ratio", "operands": ["a", "a"]}]
                },
            }
        }
    )
    with pytest.raises(ValueError, match=r"cycle detected.*declared by source 'agent'"):
        LayeredSource([p, ov])


# --- Field classification is complete ----------------------------------------


def test_every_metric_field_is_compared_or_first_wins_exactly_once():
    from dataclasses import fields

    from agentic_data_contracts.semantic.base import MetricDefinition
    from agentic_data_contracts.semantic.layered import (
        METRIC_COMPARED,
        METRIC_FIRST_WINS,
    )

    names = [f.name for f in fields(MetricDefinition) if f.name != "name"]
    classified = [*METRIC_COMPARED, *METRIC_FIRST_WINS]
    assert sorted(classified) == sorted(names), (
        "a MetricDefinition field must be in exactly one of METRIC_COMPARED"
        " and METRIC_FIRST_WINS"
    )


def test_every_metric_impact_field_is_classified():
    from dataclasses import fields

    from agentic_data_contracts.semantic.base import MetricImpact
    from agentic_data_contracts.semantic.layered import (
        IMPACT_COMPARED,
        IMPACT_FIRST_WINS,
        IMPACT_IDENTITY,
    )

    names = [f.name for f in fields(MetricImpact)]
    classified = [*IMPACT_IDENTITY, *IMPACT_COMPARED, *IMPACT_FIRST_WINS]
    assert sorted(classified) == sorted(names), (
        "a MetricImpact field must be part of identity, compared, or first-wins,"
        " exactly once"
    )


def test_every_relationship_field_is_classified():
    from dataclasses import fields

    from agentic_data_contracts.semantic.base import Relationship
    from agentic_data_contracts.semantic.layered import (
        RELATIONSHIP_COMPARED,
        RELATIONSHIP_FIRST_WINS,
        RELATIONSHIP_IDENTITY,
    )

    names = [f.name for f in fields(Relationship)]
    classified = [
        *RELATIONSHIP_IDENTITY,
        *RELATIONSHIP_COMPARED,
        *RELATIONSHIP_FIRST_WINS,
    ]
    assert sorted(classified) == sorted(names), (
        "a Relationship field must be part of identity, compared, or first-wins,"
        " exactly once"
    )
