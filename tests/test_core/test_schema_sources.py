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


@pytest.mark.parametrize("name", [" product ", "product ", "\tproduct"])
def test_sources_entry_name_with_surrounding_whitespace_rejected(name):
    # `use` values are stripped, so a padded name could never be chosen.
    with pytest.raises(
        ValidationError,
        match=r"sources\[1\] name .*leading or trailing whitespace.*rename",
    ):
        SemanticConfig.model_validate({"sources": [_entry("a"), _entry(name)]})


@pytest.mark.parametrize("name", ["", "   "])
def test_sources_entry_with_a_blank_name_rejected(name):
    with pytest.raises(ValidationError, match=r"sources\[1\] name is blank.*rename"):
        SemanticConfig.model_validate({"sources": [_entry("a"), _entry(name)]})


def test_single_source_padded_name_is_ignored():
    cfg = SemanticConfig.model_validate(
        {"source": {"type": "yaml", "path": "p", "name": " x "}}
    )
    assert cfg.source is not None


def test_single_source_name_is_ignored():
    cfg = SemanticConfig.model_validate(
        {"source": {"type": "yaml", "path": "p", "name": "x"}}
    )
    assert cfg.source is not None
    assert cfg.source.name == "x"


def test_inline_entry_with_a_non_yaml_type_rejected():
    # An inline snapshot is always read as yaml, so `type: ossie` beside it
    # would be ignored without a word; inside `sources` that is refused.
    with pytest.raises(
        ValidationError, match=r"semantic.sources entry 'b'.*type 'ossie'.*inline"
    ):
        SemanticConfig.model_validate(
            {
                "sources": [
                    _entry("a"),
                    {"name": "b", "type": "ossie", "inline": {"metrics": []}},
                ]
            }
        )


def test_inline_entry_type_is_case_insensitive():
    cfg = SemanticConfig.model_validate(
        {"sources": [{"name": "a", "type": "YAML", "inline": {"metrics": []}}]}
    )
    assert cfg.sources is not None


def test_single_inline_source_with_any_type_unchanged():
    cfg = SemanticConfig.model_validate(
        {"source": {"type": "ossie", "inline": {"metrics": []}}}
    )
    assert cfg.source is not None and cfg.source.type == "ossie"


def test_misspelt_semantic_key_rejected():
    # #190: a typo like `soruces` used to be dropped, leaving no semantics at all.
    with pytest.raises(ValidationError, match="soruces"):
        SemanticConfig.model_validate({"soruces": [_entry("a")]})


def test_unknown_semantic_key_rejected_through_the_contract():
    from agentic_data_contracts.core.contract import DataContract

    with pytest.raises(ValidationError, match=r"semantic\.alowed_tables"):
        DataContract.from_yaml_string(
            "name: c\nsemantic:\n  alowed_tables:\n    - schema: s\n      tables: [t]\n"
        )
