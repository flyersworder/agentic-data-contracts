import pytest
from pydantic import ValidationError

from agentic_data_contracts.core.schema import SemanticConfig


def _entry(name, path="p.yml", type_="yaml"):
    return {"name": name, "type": type_, "path": path}


def test_sources_accepts_named_entries():
    cfg = SemanticConfig.model_validate({"sources": [_entry("a"), _entry("b")]})
    assert cfg.sources is not None
    assert [s.name for s in cfg.sources] == ["a", "b"]
    assert cfg.source is None


def test_source_and_sources_together_rejected():
    with pytest.raises(ValidationError, match="both `source` and `sources`"):
        SemanticConfig.model_validate({"source": _entry("a"), "sources": [_entry("b")]})


def test_empty_sources_rejected():
    with pytest.raises(ValidationError, match="`sources` is empty"):
        SemanticConfig.model_validate({"sources": []})


def test_sources_entry_without_name_rejected():
    with pytest.raises(ValidationError, match=r"sources\[1\] needs a `name`"):
        SemanticConfig.model_validate(
            {"sources": [_entry("a"), {"type": "yaml", "path": "p"}]}
        )


def test_duplicate_source_names_rejected():
    with pytest.raises(ValidationError, match="duplicate source name 'a'"):
        SemanticConfig.model_validate({"sources": [_entry("a"), _entry("a", "q.yml")]})


def test_single_source_name_is_ignored():
    cfg = SemanticConfig.model_validate(
        {"source": {"type": "yaml", "path": "p", "name": "x"}}
    )
    assert cfg.source is not None
    assert cfg.source.name == "x"
