"""YamlSource's private layered mode: annotations as vocabulary, deferred checks."""

import pytest

from agentic_data_contracts.semantic.yaml_source import YamlSource

ANN = {"metrics": {"orders.revenue": {"domains": ["sales"]}}}


def test_layered_mode_reads_annotations_as_vocabulary_under_strict_extras():
    src = YamlSource.from_raw(
        {"annotations": ANN, "column_hints": {}},
        expected_extras=["column_hints"],
        _layered=True,
    )
    assert src.layer_annotations == ANN
    assert "annotations" not in src.get_extras()


def test_single_source_still_treats_annotations_as_an_extra():
    with pytest.raises(
        ValueError, match=r"unexpected top-level keys \['annotations'\]"
    ):
        YamlSource.from_raw({"annotations": ANN}, expected_extras=[])
    assert YamlSource.from_raw({"annotations": ANN}).get_extras() == {
        "annotations": ANN
    }
    assert YamlSource.from_raw({"annotations": ANN}).layer_annotations is None


def test_layered_mode_defers_decomposition_operand_resolution():
    raw = {
        "metrics": [
            {
                "name": "win_rate",
                "sql_expression": "x",
                "decompositions": [
                    {"operator": "ratio", "operands": ["orders.won", "orders.all"]}
                ],
            }
        ]
    }
    with pytest.raises(ValueError, match="unknown metric"):
        YamlSource.from_raw(raw)
    assert YamlSource.from_raw(raw, _layered=True).get_metric("win_rate") is not None


def test_bare_annotations_header_is_empty():
    assert (
        YamlSource.from_raw({"annotations": None}, _layered=True).layer_annotations
        == {}
    )


def test_unknown_annotation_section_rejected():
    with pytest.raises(
        ValueError, match=r"annotations: unknown section\(s\) \['metric'\]"
    ):
        YamlSource.from_raw({"annotations": {"metric": {}}}, _layered=True)


def test_annotations_must_be_a_mapping():
    with pytest.raises(ValueError, match="annotations must be a mapping"):
        YamlSource.from_raw({"annotations": ["x"]}, _layered=True)
