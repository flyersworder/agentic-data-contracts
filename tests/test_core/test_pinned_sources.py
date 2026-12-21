"""Schema fields for pinned semantic sources: ``digest`` and ``origin``."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from agentic_data_contracts.core.contract import (
    DataContract,
    SemanticSourceUnavailableError,
)
from agentic_data_contracts.core.pinning import (
    digest_bytes,
    normalize_newlines,
    semantic_source_digest,
)
from agentic_data_contracts.core.schema import (
    DataContractSchema,
    SemanticConfig,
    SemanticSource,
)
from agentic_data_contracts.semantic.yaml_source import YamlSource

HEX = "a" * 64


def test_digest_is_normalized() -> None:
    src = SemanticSource.model_validate(
        {"type": "yaml", "path": "x.yml", "digest": "  SHA256:" + "A" * 64 + "\n"}
    )
    assert src.digest == "sha256:" + "a" * 64


@pytest.mark.parametrize("bad", ["sha256:abc", "sha256:" + "g" * 64, "md5:" + HEX, HEX])
def test_digest_rejects_malformed(bad: str) -> None:
    with pytest.raises(ValidationError, match="sha256:"):
        SemanticSource.model_validate({"type": "yaml", "path": "x.yml", "digest": bad})


def test_digest_requires_path() -> None:
    with pytest.raises(ValidationError, match="inline"):
        SemanticSource.model_validate(
            {"type": "yaml", "inline": {}, "digest": "sha256:" + HEX}
        )


def test_origin_alone_is_accepted() -> None:
    src = SemanticSource.model_validate(
        {
            "type": "yaml",
            "path": "x.yml",
            "origin": "https://gitlab.example/p/-/raw/v1/x.yml",
        }
    )
    assert src.origin == "https://gitlab.example/p/-/raw/v1/x.yml"
    assert src.digest is None


def test_unknown_key_rejected_single() -> None:
    with pytest.raises(ValidationError, match="digets"):
        SemanticSource.model_validate(
            {"type": "ossie", "path": "x", "digets": "sha256:" + HEX}
        )


def test_unknown_key_rejected_layered() -> None:
    with pytest.raises(ValidationError, match="digets"):
        SemanticConfig.model_validate(
            {
                "sources": [
                    {
                        "name": "p",
                        "type": "ossie",
                        "path": "x",
                        "digets": "sha256:" + HEX,
                    }
                ]
            }
        )


def test_inline_payload_extras_survive() -> None:
    src = SemanticSource.model_validate(
        {
            "type": "yaml",
            "inline": {"metrics": [], "column_hints": [{"a": 1}]},
        }
    )
    assert src.inline is not None
    assert src.inline["column_hints"] == [{"a": 1}]


PINNED_LF = b"# pinned\nmetrics: []\nrelationships: []\n"
PINNED_DIGEST = (
    "sha256:f651af753e2ba343bcdd0714dcf0f627adbeefa0cf63edb3fe057f38aa73e4ba"
)
# computed independently: hashlib.sha256(PINNED_LF).hexdigest()


@pytest.mark.parametrize(
    "raw",
    [
        PINNED_LF,
        PINNED_LF.replace(b"\n", b"\r\n"),
        PINNED_LF.replace(b"\n", b"\r"),
        b"# pinned\r\nmetrics: []\rrelationships: []\n",
    ],
)
def test_digest_ignores_line_endings(tmp_path, raw: bytes) -> None:
    f = tmp_path / "s.yml"
    f.write_bytes(raw)
    assert semantic_source_digest(f) == PINNED_DIGEST


def test_normalize_cr_crlf_order() -> None:
    assert normalize_newlines(b"a\r\r\nb") == b"a\n\nb"


def test_digest_bytes_matches_sha256_of_normalized() -> None:
    assert digest_bytes(PINNED_LF) == PINNED_DIGEST


def test_other_bytes_change_the_digest(tmp_path) -> None:
    f = tmp_path / "s.yml"
    f.write_bytes(PINNED_LF + b" ")
    assert semantic_source_digest(f) != PINNED_DIGEST


def test_helper_missing_file_raises_oserror(tmp_path) -> None:
    with pytest.raises(OSError):
        semantic_source_digest(tmp_path / "missing.yml")


def test_helper_exported() -> None:
    from agentic_data_contracts import semantic_source_digest as exported

    assert exported is semantic_source_digest


# ---------------------------------------------------------------------------
# Verification at load
# ---------------------------------------------------------------------------

EMPTY_DIGEST = digest_bytes(b"")
ORIGIN = "https://gitlab.example/p/-/raw/v1/sem.yml"


def pinned_contract(
    tmp_path: Path,
    content: bytes | None,
    *,
    digest: str,
    origin: str | None = None,
    layered: bool = False,
    type: str = "yaml",  # noqa: A002
    **extra: str,
) -> DataContract:
    """Write *content* to ``sem.yml`` and point a contract in *tmp_path* at it."""
    if content is not None:
        (tmp_path / "sem.yml").write_bytes(content)
    entry = [f"type: {type}", "path: sem.yml", f"digest: {digest}"]
    if origin:
        entry.append(f"origin: {origin}")
    entry += [f"{k}: {v}" for k, v in extra.items()]
    if layered:
        body = "  sources:\n    - name: base\n" + "".join(
            f"      {line}\n" for line in entry
        )
    else:
        body = "  source:\n" + "".join(f"    {line}\n" for line in entry)
    (tmp_path / "contract.yml").write_text(
        "name: pinned\nsemantic:\n  allowed_tables:\n    - schema: main\n"
        "      tables: [orders]\n" + body
    )
    return DataContract.from_yaml(tmp_path / "contract.yml")


@pytest.mark.parametrize("layered", [False, True], ids=["single", "layered"])
def test_matching_pin_loads(tmp_path: Path, layered: bool) -> None:
    dc = pinned_contract(tmp_path, PINNED_LF, digest=PINNED_DIGEST, layered=layered)
    assert dc.load_semantic_source() is not None


@pytest.mark.parametrize("layered", [False, True], ids=["single", "layered"])
def test_mismatch_raises(tmp_path: Path, layered: bool) -> None:
    dc = pinned_contract(
        tmp_path, PINNED_LF, digest=PINNED_DIGEST, origin=ORIGIN, layered=layered
    )
    changed = PINNED_LF + b"# edited\n"
    (tmp_path / "sem.yml").write_bytes(changed)
    with pytest.raises(SemanticSourceUnavailableError) as ei:
        dc.load_semantic_source()
    msg = str(ei.value)
    assert "differs from the pinned release" in msg
    assert PINNED_DIGEST in msg
    assert digest_bytes(changed) in msg
    assert ORIGIN in msg
    if layered:
        assert "'base'" in msg


def test_missing_pinned_file_is_unavailable_not_mismatch(tmp_path: Path) -> None:
    dc = pinned_contract(tmp_path, None, digest=PINNED_DIGEST)
    with pytest.raises(SemanticSourceUnavailableError) as ei:
        dc.load_semantic_source()
    assert "could not be loaded" in str(ei.value)
    assert "differs" not in str(ei.value)


@pytest.mark.parametrize("layered", [False, True], ids=["single", "layered"])
def test_non_utf8_pinned_file_fails_closed(tmp_path: Path, layered: bool) -> None:
    raw = b"\xff\xfe"
    dc = pinned_contract(tmp_path, raw, digest=digest_bytes(raw), layered=layered)
    with pytest.raises(SemanticSourceUnavailableError) as ei:
        dc.load_semantic_source()
    assert "could not be loaded" in str(ei.value)
    if layered:
        assert "'base'" in str(ei.value)


def test_loader_parses_the_hashed_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dc = pinned_contract(tmp_path, PINNED_LF, digest=PINNED_DIGEST)
    target = (tmp_path / "sem.yml").resolve()
    (tmp_path / "sem.yml").write_text(
        "metrics:\n  - name: m\n    sql_expression: COUNT(*)\n    description: d\n"
    )
    real_bytes = Path.read_bytes
    real_text = Path.read_text
    reads: list[Path] = []

    def fake_bytes(self: Path) -> bytes:
        if self.resolve() == target:
            reads.append(self)
            return PINNED_LF
        return real_bytes(self)

    def fake_text(
        self: Path, encoding: str | None = None, errors: str | None = None
    ) -> str:
        if self.resolve() == target:
            raise AssertionError("pinned file must not be read as text")
        return real_text(self, encoding, errors)

    monkeypatch.setattr(Path, "read_bytes", fake_bytes)
    monkeypatch.setattr(Path, "read_text", fake_text)
    source = dc.load_semantic_source()
    assert source is not None
    assert source.get_metrics() == []
    assert len(reads) == 1


def test_relative_pin_resolves_against_contract_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dc = pinned_contract(tmp_path, PINNED_LF, digest=PINNED_DIGEST)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    assert dc.load_semantic_source() is not None


def test_default_entry_points_fail_closed(tmp_path: Path) -> None:
    from agentic_data_contracts.tools.factory import create_tools

    dc = pinned_contract(tmp_path, PINNED_LF, digest=PINNED_DIGEST)
    (tmp_path / "sem.yml").write_bytes(PINNED_LF + b"# edited\n")
    with pytest.raises(SemanticSourceUnavailableError):
        create_tools(dc)
    with pytest.raises(SemanticSourceUnavailableError):
        dc.to_system_prompt()


def test_drift_check_reports_unchecked_on_mismatch(tmp_path: Path) -> None:
    from agentic_data_contracts.adapters.duckdb import DuckDBAdapter
    from agentic_data_contracts.validation.drift import check_schema_drift

    db = DuckDBAdapter(":memory:")
    db.connection.execute(
        "CREATE SCHEMA IF NOT EXISTS main;"
        " CREATE TABLE main.orders (id INTEGER, amount DECIMAL(10,2));"
    )
    dc = pinned_contract(tmp_path, PINNED_LF, digest=PINNED_DIGEST)
    (tmp_path / "sem.yml").write_bytes(PINNED_LF + b"# edited\n")
    try:
        report = check_schema_drift(dc, db)
    finally:
        db.close()
    assert report.ok is False
    assert any("differs from the pinned release" in u.reason for u in report.unchecked)


def test_empty_pinned_file_loads(tmp_path: Path) -> None:
    dc = pinned_contract(tmp_path, b"", digest=EMPTY_DIGEST)
    pinned = dc.load_semantic_source()
    assert pinned is not None
    assert pinned.get_metrics() == []
    unpinned = YamlSource(tmp_path / "sem.yml")
    assert unpinned.get_metrics() == []


def test_bom_file_same_semantics_pinned_and_unpinned(tmp_path: Path) -> None:
    raw = (
        b"\xef\xbb\xbf"
        b"metrics:\n  - name: m\n    description: d\n"
        b"    sql_expression: COUNT(*)\nrelationships: []\n"
    )
    dc = pinned_contract(tmp_path, raw, digest=digest_bytes(raw))
    pinned = dc.load_semantic_source()
    assert pinned is not None
    unpinned = YamlSource(tmp_path / "sem.yml")
    assert pinned.get_metrics()
    assert pinned.get_metrics() == unpinned.get_metrics()
    assert pinned.get_relationships() == unpinned.get_relationships()


_OSSIE_DIALECT_MODEL = """\
version: "0.3.0.dev0"
name: shop
datasets:
  - name: orders
    source: db.sales.orders
    fields:
      - name: order_id
        expression: {sql: order_id}
metrics:
  - name: order_count
    expression:
      sql: COUNT(DISTINCT orders.order_id)
      nonportable_dialects:
        - dialect: DUCKDB
          expression: COUNT(DISTINCT order_id)
"""


def test_pinned_ossie_receives_dialect(tmp_path: Path) -> None:
    raw = _OSSIE_DIALECT_MODEL.encode()
    dc = pinned_contract(
        tmp_path, raw, digest=digest_bytes(raw), type="ossie", dialect="DUCKDB"
    )
    source = dc.load_semantic_source()
    assert source is not None
    metric = source.get_metric("order_count")
    assert metric is not None
    assert metric.sql_expression == "COUNT(DISTINCT order_id)"


@pytest.mark.parametrize("layered", [False, True], ids=["single", "layered"])
def test_unpinned_non_utf8_file_fails_closed(tmp_path: Path, layered: bool) -> None:
    (tmp_path / "sem.yml").write_bytes(b"\xff\xfe")
    entry = "type: yaml\npath: sem.yml\n"
    body = (
        "  sources:\n    - name: base\n"
        + "".join(f"      {ln}\n" for ln in entry.splitlines())
        if layered
        else "  source:\n" + "".join(f"    {ln}\n" for ln in entry.splitlines())
    )
    (tmp_path / "contract.yml").write_text(
        "name: u\nsemantic:\n  allowed_tables:\n    - schema: main\n"
        "      tables: [orders]\n" + body
    )
    dc = DataContract.from_yaml(tmp_path / "contract.yml")
    with pytest.raises(SemanticSourceUnavailableError) as ei:
        dc.load_semantic_source()
    assert "could not be loaded" in str(ei.value)
    if layered:
        assert "'base'" in str(ei.value)


# ---------------------------------------------------------------------------
# Freezing consumes the pin
# ---------------------------------------------------------------------------

_METRIC_YAML = (
    b"metrics:\n  - name: m\n    description: d\n"
    b"    sql_expression: COUNT(*)\nrelationships: []\n"
)


def _roundtrip(dc: DataContract, source_dir: Path | None = None) -> DataContract:
    """Dump and revalidate; *source_dir* stands in for where the file was loaded."""
    dumped = dc.schema.model_dump(mode="json", by_alias=True)
    again = DataContract(DataContractSchema.model_validate(dumped))
    again._source_dir = source_dir
    return again


def test_inline_with_digest_rejected_naming_inline() -> None:
    with pytest.raises(ValidationError, match="inline"):
        SemanticSource.model_validate(
            {
                "type": "yaml",
                "path": "x.yml",
                "inline": {},
                "digest": "sha256:" + HEX,
            }
        )


def test_freeze_verifies_and_clears_pin(tmp_path: Path) -> None:
    dc = pinned_contract(tmp_path, _METRIC_YAML, digest=digest_bytes(_METRIC_YAML))
    (tmp_path / "sem.yml").write_bytes(_METRIC_YAML + b"# edited\n")
    with pytest.raises(SemanticSourceUnavailableError):
        dc.freeze_semantic_source()

    (tmp_path / "sem.yml").write_bytes(_METRIC_YAML)
    dc = pinned_contract(
        tmp_path, None, digest=digest_bytes(_METRIC_YAML), origin=ORIGIN
    )
    dc.freeze_semantic_source()
    source = dc.schema.semantic.source
    assert source is not None
    assert source.digest is None
    assert source.origin is None
    assert source.path is None
    loaded = _roundtrip(dc).load_semantic_source()
    assert loaded is not None
    assert [m.name for m in loaded.get_metrics()] == ["m"]


def test_unfrozen_dump_keeps_pin(tmp_path: Path) -> None:
    dc = pinned_contract(tmp_path, _METRIC_YAML, digest=digest_bytes(_METRIC_YAML))
    again = _roundtrip(dc, tmp_path)
    (tmp_path / "sem.yml").write_bytes(_METRIC_YAML + b"# edited\n")
    with pytest.raises(SemanticSourceUnavailableError, match="differs"):
        again.load_semantic_source()


def test_layered_pinned_freeze_roundtrip(tmp_path: Path) -> None:
    dc = pinned_contract(
        tmp_path, _METRIC_YAML, digest=digest_bytes(_METRIC_YAML), layered=True
    )
    dc.freeze_semantic_source()
    assert dc.schema.semantic.sources is None
    loaded = _roundtrip(dc).load_semantic_source()
    assert loaded is not None
    assert [m.name for m in loaded.get_metrics()] == ["m"]


def test_canonical_bytes_fail_closed_on_mismatch(tmp_path: Path) -> None:
    from agentic_data_contracts.ard import contract_canonical_bytes

    dc = pinned_contract(tmp_path, _METRIC_YAML, digest=digest_bytes(_METRIC_YAML))
    (tmp_path / "sem.yml").write_bytes(_METRIC_YAML + b"# edited\n")
    with pytest.raises(SemanticSourceUnavailableError):
        contract_canonical_bytes(dc)


def test_pinned_single_ossie_freeze_roundtrip(tmp_path: Path) -> None:
    raw = (
        Path(__file__).parent.parent / "fixtures" / "sample_ossie_model.yml"
    ).read_bytes()
    dc = pinned_contract(tmp_path, raw, digest=digest_bytes(raw), type="ossie")
    dc.freeze_semantic_source()
    source = dc.schema.semantic.source
    assert source is not None
    assert source.digest is None
    assert _roundtrip(dc).load_semantic_source() is not None


def test_pinned_and_unpinned_frozen_digests_equal(tmp_path: Path) -> None:
    from agentic_data_contracts.ard import contract_digest

    pinned = pinned_contract(
        tmp_path, _METRIC_YAML, digest=digest_bytes(_METRIC_YAML), origin=ORIGIN
    )
    unpinned = pinned_contract(tmp_path, None, digest=digest_bytes(_METRIC_YAML))
    unpinned_source = unpinned.schema.semantic.source
    assert unpinned_source is not None
    unpinned_source.digest = None
    pinned.freeze_semantic_source()
    unpinned.freeze_semantic_source()
    assert contract_digest(pinned) == contract_digest(unpinned)
