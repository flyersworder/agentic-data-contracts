"""The contract file is decoded as UTF-8 whatever the locale (#191)."""

from pathlib import Path

import pytest

from agentic_data_contracts.core.contract import DataContract


@pytest.mark.usefixtures("cp1252_locale")
def test_from_yaml_reads_utf8_under_a_cp1252_locale(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    text = (fixtures_dir / "minimal_contract.yml").read_text(encoding="utf-8")
    # "Á" is C3 81 in UTF-8; 0x81 is undefined in cp1252, so a locale decode
    # fails instead of producing mojibake.
    path = tmp_path / "contract.yml"
    path.write_text(text + "\n# Á\n", encoding="utf-8")
    assert (
        DataContract.from_yaml(path).schema
        == DataContract.from_yaml_string(text).schema
    )
