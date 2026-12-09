"""A repeated mapping key is a load error in every YAML the library reads (#180).

PyYAML keeps the last value of a repeated key and raises nothing, so an
earlier ``required_filter`` or metric vanished before any validation saw it.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from agentic_data_contracts._yaml_load import load_yaml
from agentic_data_contracts.core.contract import (
    DataContract,
    SemanticSourceUnavailableError,
)
from agentic_data_contracts.semantic.cube import CubeSource
from agentic_data_contracts.semantic.ossie import OssieSource
from agentic_data_contracts.semantic.yaml_source import YamlSource

_NESTED = """\
relationships:
  - from: s.a.id
    to: s.b.id
    required_filter: b.is_active
    required_filter: null
"""


def test_a_nested_duplicate_is_rejected_naming_key_and_both_lines() -> None:
    with pytest.raises(yaml.YAMLError) as info:
        load_yaml(_NESTED, name="semantic.yml")
    message = str(info.value)
    assert "duplicate key 'required_filter'" in message
    assert "first at line 4" in message
    assert '"semantic.yml", line 5' in message


def test_a_top_level_duplicate_is_rejected() -> None:
    with pytest.raises(yaml.YAMLError, match="duplicate key 'metrics'"):
        load_yaml("metrics: []\ntables: []\nmetrics: []\n")


def test_a_merge_key_override_is_not_a_duplicate() -> None:
    text = """\
base: &base
  required_filter: a
  preferred: false
edge:
  <<: *base
  required_filter: b
"""
    assert load_yaml(text)["edge"] == {"required_filter": "b", "preferred": False}


def test_keys_that_resolve_to_the_same_value_collide() -> None:
    """``on:`` and ``yes:`` both load as ``True``; one would erase the other."""
    with pytest.raises(yaml.YAMLError, match="duplicate key True"):
        load_yaml("on: 1\nyes: 2\n")


def test_distinct_keys_and_documents_load_as_before() -> None:
    assert load_yaml("a: 1\nb: {a: 2}\n") == {"a": 1, "b": {"a": 2}}
    assert load_yaml("") is None


# --- every loader goes through it ------------------------------------------


def _with_duplicate(tmp_path: Path, fixture: Path, extra: str) -> Path:
    path = tmp_path / fixture.name
    path.write_text(fixture.read_text().rstrip("\n") + "\n" + extra)
    return path


def test_contract_from_yaml(tmp_path: Path, fixtures_dir: Path) -> None:
    path = _with_duplicate(
        tmp_path, fixtures_dir / "minimal_contract.yml", "name: other\n"
    )
    with pytest.raises(yaml.YAMLError, match="duplicate key 'name'") as info:
        DataContract.from_yaml(path)
    assert str(path) in str(info.value)


def test_contract_from_yaml_string() -> None:
    with pytest.raises(yaml.YAMLError, match="duplicate key 'name'"):
        DataContract.from_yaml_string("version: '1.0'\nname: a\nname: b\n")


@pytest.mark.parametrize(
    ("loader", "fixture", "extra", "key"),
    [
        (YamlSource, "semantic_source.yml", "metrics: []\n", "metrics"),
        (CubeSource, "sample_cube_schema.yml", "cubes: []\n", "cubes"),
        (OssieSource, "sample_ossie_model.yml", "version: '0.3.0.dev0'\n", "version"),
    ],
)
def test_each_semantic_source(
    tmp_path: Path,
    fixtures_dir: Path,
    loader: type,
    fixture: str,
    extra: str,
    key: str,
) -> None:
    path = _with_duplicate(tmp_path, fixtures_dir / fixture, extra)
    with pytest.raises(yaml.YAMLError, match=f"duplicate key '{key}'") as info:
        loader(path)
    assert str(path) in str(info.value)


def test_a_contract_fails_closed_on_a_semantic_source_with_a_duplicate(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    source = _with_duplicate(
        tmp_path, fixtures_dir / "semantic_source.yml", "metrics: []\n"
    )
    contract = DataContract.from_yaml_string(
        f"version: '1.0'\nname: c\nsemantic:\n  source:\n"
        f"    type: yaml\n    path: {source}\n"
    )
    with pytest.raises(SemanticSourceUnavailableError, match="duplicate key"):
        contract.load_semantic_source()
