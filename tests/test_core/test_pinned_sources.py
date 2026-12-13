"""Schema fields for pinned semantic sources: ``digest`` and ``origin``."""

import pytest
from pydantic import ValidationError

from agentic_data_contracts.core.pinning import (
    digest_bytes,
    normalize_newlines,
    semantic_source_digest,
)
from agentic_data_contracts.core.schema import SemanticConfig, SemanticSource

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
