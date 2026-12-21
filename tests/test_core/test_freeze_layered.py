"""Freezing a layered contract: ``semantic.sources`` collapses into one inline
``semantic.source`` whose digest covers the merged semantics."""

from __future__ import annotations

import shutil
from pathlib import Path

from agentic_data_contracts.ard import contract_canonical_bytes, contract_digest
from agentic_data_contracts.core.contract import DataContract
from agentic_data_contracts.core.schema import DataContractSchema
from agentic_data_contracts.semantic.base import dump_semantic_source
from agentic_data_contracts.semantic.layered import LayeredSource


def test_freeze_writes_one_inline_source(fixtures_dir: Path) -> None:
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    loaded = dc.load_semantic_source()
    assert loaded is not None
    merged = dump_semantic_source(loaded)
    dc.freeze_semantic_source()
    assert dc.schema.semantic.sources is None
    src = dc.schema.semantic.source
    assert src is not None
    assert (src.type, src.path, src.inline) == ("yaml", None, merged)


def test_frozen_expected_extras_lists_merged_keys_and_rehydrates_strictly(
    fixtures_dir: Path,
) -> None:
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    # Read the merged extras before freezing: afterwards the source is a plain
    # inline YamlSource.
    merged = dc.load_semantic_source()
    assert isinstance(merged, LayeredSource)
    dc.freeze_semantic_source()
    src = dc.schema.semantic.source
    assert src is not None
    keys = src.expected_extras
    assert keys == sorted(merged.get_extras())
    assert keys is not None
    assert "column_hints" in keys and any(k.startswith("ossie_") for k in keys)
    rehydrated = DataContract(DataContractSchema.model_validate(dc.schema.model_dump()))
    reloaded = rehydrated.load_semantic_source()
    assert reloaded is not None
    metric = reloaded.get_metric("orders.revenue")
    assert metric is not None


def test_no_entry_declared_expected_extras_freezes_to_none(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    layered = fixtures_dir / "layered"
    shutil.copy(layered / "orders.ossie.yml", tmp_path / "orders.ossie.yml")
    (tmp_path / "contract.yml").write_text(
        "version: '1.0'\n"
        "name: no-extras\n"
        "semantic:\n"
        "  allowed_tables:\n"
        "    - schema: sales\n"
        "      tables: [orders, customers]\n"
        "  sources:\n"
        "    - name: orders\n"
        "      type: ossie\n"
        "      path: orders.ossie.yml\n"
    )
    dc = DataContract.from_yaml(tmp_path / "contract.yml")
    dc.freeze_semantic_source()
    src = dc.schema.semantic.source
    assert src is not None
    assert src.expected_extras is None


def test_freeze_and_digest_are_idempotent(fixtures_dir: Path) -> None:
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    d1 = contract_digest(dc)
    dc.freeze_semantic_source()
    d2 = contract_digest(dc)
    assert d1 == d2


def test_digest_covers_the_merged_semantics(fixtures_dir: Path) -> None:
    # `sources` is excluded from the canonical bytes, so the bytes must carry
    # the semantics through the frozen `source`; otherwise the digest would
    # equal that of the same contract with no semantic source at all.
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    bare = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    bare.schema.semantic.sources = None
    assert bare.schema.semantic.source is None

    payload = contract_canonical_bytes(dc).decode()
    assert "orders.revenue" in payload  # from the orders product
    assert "Excludes refunds." in payload  # overlay annotation
    assert "revenue_per_customer" in payload  # overlay-only metric
    assert contract_digest(dc) != contract_digest(bare)


def test_product_version_bump_changes_the_digest(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    before = tmp_path / "before"
    after = tmp_path / "after"
    shutil.copytree(fixtures_dir / "layered", before)
    shutil.copytree(fixtures_dir / "layered", after)
    product = after / "orders.ossie.yml"
    text = product.read_text()
    assert "SUM(orders.amount)" in text
    product.write_text(text.replace("SUM(orders.amount)", "SUM(orders.amount) * 2"))
    d_before = contract_digest(DataContract.from_yaml(before / "contract.yml"))
    d_after = contract_digest(DataContract.from_yaml(after / "contract.yml"))
    assert d_before != d_after
