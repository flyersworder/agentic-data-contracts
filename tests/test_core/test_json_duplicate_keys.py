"""Duplicate JSON keys in manifests and legacy Ossie extension strings."""

from pathlib import Path

import pytest

from agentic_data_contracts.core.contract import (
    DataContract,
    SemanticSourceUnavailableError,
)
from agentic_data_contracts.semantic.ossie import OssieSource

_PAYLOAD = '{"metrics": {"sales": {}, "sales": {}}}'


def _model(tmp_path: Path, vendor: str) -> Path:
    path = tmp_path / "model.yml"
    path.write_text(
        "name: shop\n"
        "datasets:\n  - name: orders\n    source: sales.orders\n"
        f"custom_extensions:\n  - vendor_name: {vendor}\n    data: '{_PAYLOAD}'\n"
    )
    return path


@pytest.mark.parametrize("kind", ["dbt", "ossie"])
def test_a_duplicate_fails_the_contract_load(tmp_path: Path, kind: str) -> None:
    if kind == "dbt":
        path = tmp_path / "manifest.json"
        path.write_text('{"nodes": {"sales": {}, "sales": {}}}')
    else:
        path = _model(tmp_path, "AGENTIC_DATA_CONTRACTS")

    contract = DataContract.from_yaml_string(
        "version: '1.0'\nname: c\nsemantic:\n  source:\n"
        f"    type: {kind}\n    path: {path}\n"
    )
    with pytest.raises(SemanticSourceUnavailableError, match="duplicate key 'sales'"):
        contract.load_semantic_source()


def test_a_foreign_duplicate_is_named_and_carried_verbatim(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    source = OssieSource(_model(tmp_path, "NEIGHBOUR"))
    assert "duplicate key 'sales'" in caplog.text
    assert "NEIGHBOUR" in caplog.text
    assert (
        source.get_extras()["ossie_custom_extensions"]["shop"]["NEIGHBOUR"] == _PAYLOAD
    )


def test_the_configured_vendor_owns_the_block(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="duplicate key 'sales'"):
        OssieSource(_model(tmp_path, "CUSTOM"), vendor="CUSTOM")
