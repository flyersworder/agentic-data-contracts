"""Loaders parse pre-read text and never touch the file at ``path``."""

from pathlib import Path

import pytest

from agentic_data_contracts.semantic.cube import CubeSource
from agentic_data_contracts.semantic.dbt import DbtSource
from agentic_data_contracts.semantic.ossie import OssieSource
from agentic_data_contracts.semantic.yaml_source import YamlSource

CASES = [
    (YamlSource, "semantic_source.yml", "{not: [valid"),
    (OssieSource, "sample_ossie_model.yml", "{not: [valid"),
    (DbtSource, "sample_dbt_manifest.json", "{not json"),
    (CubeSource, "sample_cube_schema.yml", "{not: [valid"),
]


@pytest.mark.parametrize(("cls", "fixture", "bad"), CASES)
def test_text_replaces_file_read(
    cls: type, fixture: str, bad: str, fixtures_dir: Path, tmp_path: Path
) -> None:
    expected = cls(fixtures_dir / fixture).get_metrics()
    assert expected
    decoy = tmp_path / fixture
    decoy.write_text(bad)
    with pytest.raises(Exception):
        cls(decoy)
    loaded = cls(decoy, _text=(fixtures_dir / fixture).read_text())
    assert loaded.get_metrics() == expected
