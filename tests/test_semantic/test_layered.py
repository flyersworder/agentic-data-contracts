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


def test_conflict_message_points_at_use_after_the_first_source():
    with pytest.raises(
        ValueError, match=r"'orders', 'customers'.*`use: <source name>`.*after 'orders'"
    ):
        LayeredSource([A, B])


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
