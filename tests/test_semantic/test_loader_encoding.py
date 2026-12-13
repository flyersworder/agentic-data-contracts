"""Loaders decode their files as UTF-8 whatever the locale (#191)."""

from pathlib import Path

import pytest

from agentic_data_contracts.semantic.cube import CubeSource
from agentic_data_contracts.semantic.dbt import DbtSource
from agentic_data_contracts.semantic.ossie import OssieSource
from agentic_data_contracts.semantic.yaml_source import YamlSource

# "Á" is C3 81 in UTF-8; 0x81 is undefined in cp1252, so a locale decode fails
# loudly instead of producing mojibake the test could miss.
NON_ASCII = "Á"

CASES = [
    (YamlSource, "semantic_source.yml"),
    (OssieSource, "sample_ossie_model.yml"),
    (DbtSource, "sample_dbt_manifest.json"),
    (CubeSource, "sample_cube_schema.yml"),
]


def _with_non_ascii(fixture: Path, dest: Path) -> Path:
    text = fixture.read_text(encoding="utf-8")
    if fixture.suffix == ".json":
        assert text.lstrip().startswith("{")
        text = text.replace("{", '{"_note": "' + NON_ASCII + '", ', 1)
    else:
        text += f"\n# {NON_ASCII}\n"
    dest.write_text(text, encoding="utf-8")
    return dest


@pytest.mark.usefixtures("cp1252_locale")
@pytest.mark.parametrize(("cls", "fixture"), CASES)
def test_loader_reads_utf8_under_a_cp1252_locale(
    cls: type,
    fixture: str,
    fixtures_dir: Path,
    tmp_path: Path,
) -> None:
    expected = cls(fixtures_dir / fixture).get_metrics()
    assert expected
    path = _with_non_ascii(fixtures_dir / fixture, tmp_path / fixture)
    assert cls(path).get_metrics() == expected
