"""Schema fields for pinned semantic sources: ``digest`` and ``origin``."""

import pytest
from pydantic import ValidationError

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
