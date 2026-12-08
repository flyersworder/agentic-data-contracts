# Layered Semantic Sources Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let one contract declare `semantic.sources`, an ordered list of sources (data-product documents and an agent-team overlay). They are merged at load into one `LayeredSource`, and freezing turns them into one inline `source`.

**Architecture:**
- **The merge.** A new `semantic/layered.py` holds `Layer` and `LayeredSource`. `LayeredSource` merges eagerly in its constructor:
  1. collect additions from every layer;
  2. resolve conflicts with `use`;
  3. apply annotations;
  4. validate the merged result.
- **Wiring.** `DataContract.load_semantic_source()` gains a `sources` branch. That branch loads each entry with the existing loaders, loading `yaml` entries in a private layered mode.
- **Freezing.** `freeze_semantic_source()` dumps the merged result into today's single inline `source`, so the digest machinery is unchanged.

**Tech Stack:** Python ≥3.12, pydantic v2, PyYAML, pytest. Run everything with `uv run`; lint/type-check with `prek run --all-files`.

**Spec:** `docs/superpowers/specs/2026-12-08-layered-semantic-sources-design.md` (merged as abf2a38). Read it before any task; this plan argues from it.

## Global Constraints

- **Digests:** a contract without `sources` produces byte-identical `contract_canonical_bytes`. `_PINNED_ROUNDTRIP_DIGEST` in `tests/test_ard/test_catalog_entry.py` must not change. The DABStep frozen digests stay `e438ecf7…` / `c46a767d…`, checked with `uv run python -c "import dce.frozen as f; print(f.digest(), f.hollow_digest())"` from the DABStep eval environment if it is available. If it is not available, the pinned test is the gate.
- **Existing behaviour is untouched when used alone:**
  - A single `source` keeps its current code path.
  - `annotations` in a single `source` stays an extras key, carried and warned about as today.
- **Errors:** every layered load error is a `ValueError` raised at construction. It names the sources by `name`, the entity (metric name or edge `from -> to`), and the field where there is one.
- **Out of scope:** #176, #177 and #178. Composite joins stay out.
- **Version:** `0.67.0`, in `pyproject.toml` and the CHANGELOG.
- **Process:**
  - TDD: watch every new test fail first.
  - Name symbols, not `file.py:NNN`, in code comments; a pygrep hook enforces this.
  - `git add` new files before `prek run --all-files`, because prek skips untracked files.

## Review Focus

These are the five inputs most likely to hurt a user that the spec doesn't spell out. Each is pinned by a test in the task named:
1. **A bare `annotations:` header** (YAML `None`) or an overlay with only `annotations` loads as empty annotations, without crashing (Task 2).
2. **An annotation keyed by the bare metric name** (`revenue`) when the merged name is `orders.revenue` fails, and the message suggests `orders.revenue` (Task 4).
3. **The same product listed twice** under two names makes every entity identical. That is deduplicated, not reported as a conflict (Task 3).
4. **Relative `path`s in `sources`** resolve against the contract file's directory, as a single `source` does (Task 7).
5. **Freezing a layered contract twice**, or computing its digest twice, gives the same bytes. Freezing the frozen contract again is a no-op (Task 8).

---

### Task 1: Contract schema and digest exclusion

**Files:**
- Modify: `src/agentic_data_contracts/core/schema.py` (`SemanticSource`, `SemanticConfig`)
- Modify: `src/agentic_data_contracts/ard.py` (`_CANONICAL_EXCLUDE` and its comment)
- Test: `tests/test_core/test_schema_sources.py` (new), `tests/test_ard/test_catalog_entry.py`

**Interfaces:**
- Produces:
  - `SemanticSource.name: str | None = None`
  - `SemanticConfig.sources: list[SemanticSource] | None = None`
  - `SemanticConfig` validator `_one_source_form` (mode="after")

- [ ] **Step 1: Write the failing tests** in `tests/test_core/test_schema_sources.py`

```python
def _entry(name, path="p.yml", type_="yaml"):
    return {"name": name, "type": type_, "path": path}


def test_sources_accepts_named_entries():
    cfg = SemanticConfig.model_validate({"sources": [_entry("a"), _entry("b")]})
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
    assert cfg.source.name == "x"
```

Add to `tests/test_ard/test_catalog_entry.py`:

```python
def test_canonical_bytes_omit_sources_and_name(fixtures_dir):
    payload = json.loads(contract_canonical_bytes(_contract(fixtures_dir)))
    assert "sources" not in payload["semantic"]
    assert "name" not in payload["semantic"]["source"]
```

- [ ] **Step 2: Run them to see them fail**

Run: `uv run pytest tests/test_core/test_schema_sources.py tests/test_ard/test_catalog_entry.py -v`
Expected: the new schema tests FAIL (extra field `sources` is ignored or no error is raised). `test_canonical_bytes_omit_sources_and_name` may already pass before the fields exist; it must still pass after Step 3.

- [ ] **Step 3: Implement**
  - Add `name` to `SemanticSource`, with a comment: it is used only inside `sources`, and it is excluded from the digest like `dialect`.
  - Add `sources` to `SemanticConfig`, with a `model_validator(mode="after")` that raises `ValueError` whose text contains the matched fragments above, in this order of checks: both set, empty, missing name (the index in the message), duplicate name.
  - Set `_CANONICAL_EXCLUDE = {"semantic": {"source": {"expected_extras", "dialect", "name"}, "sources": True}}`. Extend its comment: `sources` is always `None` after freezing (Task 8) and `name` is spent there too. Both are excluded so that no `null` moves an existing digest.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_core/test_schema_sources.py tests/test_ard -v`
Expected: PASS, and `_PINNED_ROUNDTRIP_DIGEST` is unchanged.

- [ ] **Step 5: Commit** — `feat(schema): semantic.sources, a named list of semantic sources`

---

### Task 2: `YamlSource` layered mode

**Files:**
- Modify: `src/agentic_data_contracts/semantic/yaml_source.py` (`YamlSource.__init__`, `from_raw`, `_load_from_raw`; new `layer_annotations` property; new constant `ANNOTATION_SECTIONS`)
- Test: `tests/test_semantic/test_yaml_layered_mode.py` (new)

**Interfaces:**
- Produces:
  - `YamlSource(path, *, expected_extras=None, _layered: bool = False)`
  - `YamlSource.from_raw(raw, *, expected_extras=None, _layered: bool = False)`
  - `YamlSource.layer_annotations -> dict[str, Any]`, which is `{}` unless layered mode read a non-empty `annotations`
  - `ANNOTATION_SECTIONS = frozenset({"metrics", "relationships", "metric_impacts"})`

`_layered` is private by name: it is used only by `LayeredSource` wiring (Task 7) and by tests.

- [ ] **Step 1: Write the failing tests**

```python
ANN = {"metrics": {"orders.revenue": {"domains": ["sales"]}}}


def test_layered_mode_reads_annotations_as_vocabulary_under_strict_extras():
    src = YamlSource.from_raw(
        {"annotations": ANN, "column_hints": {}},
        expected_extras=["column_hints"],
        _layered=True,
    )
    assert src.layer_annotations == ANN
    assert "annotations" not in src.get_extras()


def test_single_source_still_treats_annotations_as_an_extra():
    with pytest.raises(
        ValueError, match=r"unexpected top-level keys \['annotations'\]"
    ):
        YamlSource.from_raw({"annotations": ANN}, expected_extras=[])
    assert YamlSource.from_raw({"annotations": ANN}).get_extras() == {
        "annotations": ANN
    }


def test_layered_mode_defers_decomposition_operand_resolution():
    raw = {
        "metrics": [
            {
                "name": "win_rate",
                "sql_expression": "x",
                "decompositions": [
                    {"operator": "ratio", "operands": ["orders.won", "orders.all"]}
                ],
            }
        ]
    }
    with pytest.raises(ValueError, match="unknown metric"):
        YamlSource.from_raw(raw)
    assert YamlSource.from_raw(raw, _layered=True).get_metric("win_rate") is not None


def test_bare_annotations_header_is_empty():  # Review Focus 1
    assert (
        YamlSource.from_raw({"annotations": None}, _layered=True).layer_annotations
        == {}
    )


def test_unknown_annotation_section_rejected():
    with pytest.raises(
        ValueError, match=r"annotations: unknown section\(s\) \['metric'\]"
    ):
        YamlSource.from_raw({"annotations": {"metric": {}}}, _layered=True)


def test_annotations_must_be_a_mapping():
    with pytest.raises(ValueError, match="annotations must be a mapping"):
        YamlSource.from_raw({"annotations": ["x"]}, _layered=True)
```

Before writing the decomposition test, check the operator name and operand arity against `VALID_OPERATORS` in `semantic/base.py`, and use a valid binary operator.

- [ ] **Step 2: Run them to see them fail**
Run: `uv run pytest tests/test_semantic/test_yaml_layered_mode.py -v` — Expected: FAIL (`unexpected keyword argument '_layered'`).

- [ ] **Step 3: Implement**
  - In layered mode, pop `annotations` from the raw mapping before the extras are split off, so `_apply_extras_policy` never sees it. Validate its shape and store it on `self._layer_annotations`; outside layered mode it is `{}`.
  - Skip `validate_decompositions` and `validate_drill_by`. `LayeredSource` runs them on the merged result in Task 6.
  - Keep `validate_sensitivity`, which needs nothing outside the source, and `_apply_convention_default`.
  - Leave the single-source path textually unchanged in behaviour.

- [ ] **Step 4: Run tests**
Run: `uv run pytest tests/test_semantic -q` — Expected: PASS (new tests and the existing YamlSource suite).

- [ ] **Step 5: Commit** — `feat(yaml): private layered mode reading annotations and deferring cross-references`

---

### Task 3: `LayeredSource` — merging additions

**Files:**
- Create: `src/agentic_data_contracts/semantic/layered.py`
- Test: `tests/test_semantic/test_layered.py` (new; Tasks 4–6 append to it)

**Interfaces:**
- Consumes: `YamlSource.from_raw(..., _layered=True)` and `layer_annotations` (Task 2, in tests).
- Produces:
  ```python
  @dataclass(frozen=True)
  class Layer:
      name: str
      source: SemanticSource
      annotations: Mapping[str, Any] = field(default_factory=dict)
      overlay: bool = False  # loaded in layered mode; its references are checked (Task 6)


  class LayeredSource:  # SemanticSource + ExtensibleSemanticSource
      def __init__(self, layers: Sequence[Layer]) -> None: ...

      # get_metrics, get_metric, search_metrics, get_relationships,
      # get_relationships_for_table, get_table_schema, get_table_schemas,
      # get_metric_impacts, get_extras — same signatures as YamlSource
  ```
  - Module constants, used by Tasks 4–5:
    - `METRIC_COMPARED = ("sql_expression", "source_model", "filters", "from_sql", "grain", "untranslated", "sensitivity", "decompositions", "drill_by")`
    - `METRIC_FIRST_WINS = ("description", "tier", "domains", "indicator_kind", "business_owner", "operational_owner", "last_reviewed")`
    - `RELATIONSHIP_COMPARED = ("type", "required_filter", "preferred")`
    - `_FLIP = {"many_to_one": "one_to_many", "one_to_many": "many_to_one"}`; other types map to themselves.
  - Internal shape, which Task 5 needs: the constructor first collects candidates per entity identity, as `list[tuple[str, T]]` (source name, value) in layer order. It then records conflicts as `_Conflict(kind: str, key: str, candidates: list[tuple[str, T]])`, and raises for any conflict still unresolved after Task 5's step. In this task every conflict is unresolved.

Test helper (top of `test_layered.py`):

```python
def _layer(name, raw, *, overlay=False):
    src = YamlSource.from_raw(raw, _layered=True)
    return Layer(name, src, annotations=src.layer_annotations, overlay=overlay)


def _metric(name, sql="SUM(x)", **kw):
    return {"name": name, "sql_expression": sql, **kw}
```

- [ ] **Step 1: Write the failing tests**

```python
def test_union_of_metrics_in_layer_order():
    s = LayeredSource(
        [
            _layer("a", {"metrics": [_metric("m1")]}),
            _layer("b", {"metrics": [_metric("m2")]}),
        ]
    )
    assert [m.name for m in s.get_metrics()] == ["m1", "m2"]
    assert isinstance(s, SemanticSource) and isinstance(s, ExtensibleSemanticSource)


def test_identical_metric_counts_once():
    s = LayeredSource(
        [
            _layer("a", {"metrics": [_metric("m")]}),
            _layer("b", {"metrics": [_metric("m")]}),
        ]
    )
    assert len(s.get_metrics()) == 1


def test_same_product_listed_twice_is_deduplicated():  # Review Focus 3
    raw = {
        "metrics": [_metric("m")],
        "tables": [
            {"schema": "s", "table": "t", "columns": [{"name": "c", "type": "int"}]}
        ],
        "relationships": [{"from": "s.t.c", "to": "s.u.c"}],
        "metric_impacts": [{"from": "m", "to": "m2"}],
    }
    s = LayeredSource([_layer("v1", raw), _layer("v1_again", raw)])
    assert len(s.get_metrics()) == 1 and len(s.get_relationships()) == 1
    assert len(s.get_metric_impacts()) == 1


def test_metric_differing_in_compared_field_conflicts():
    with pytest.raises(ValueError, match=r"metric 'm'.*'a'.*'b'.*sql_expression"):
        LayeredSource(
            [
                _layer("a", {"metrics": [_metric("m", "SUM(x)")]}),
                _layer("b", {"metrics": [_metric("m", "SUM(y)")]}),
            ]
        )


def test_metric_first_wins_on_stewardship_fields():
    s = LayeredSource(
        [
            _layer(
                "a", {"metrics": [_metric("m", description="", business_owner="Sales")]}
            ),
            _layer(
                "b",
                {
                    "metrics": [
                        _metric(
                            "m",
                            description="B text",
                            business_owner="Ops",
                            last_reviewed="2026-01-01",
                        )
                    ]
                },
            ),
        ]
    )
    m = s.get_metric("m")
    assert (m.description, m.business_owner, str(m.last_reviewed)) == (
        "B text",
        "Sales",
        "2026-01-01",
    )


def test_shared_table_takes_union_of_columns_first_wins_on_text():
    t = lambda cols, d="": {
        "tables": [
            {"schema": "crm", "table": "customers", "description": d, "columns": cols}
        ]
    }
    s = LayeredSource(
        [
            _layer("a", t([{"name": "id", "type": "int", "description": ""}], "A")),
            _layer(
                "b",
                t(
                    [
                        {"name": "id", "type": "bigint", "description": "B id"},
                        {"name": "region", "type": "text"},
                    ],
                    "B",
                ),
            ),
        ]
    )
    ts = s.get_table_schema("crm", "customers")
    assert ts.description == "A"
    assert [(c.name, c.type, c.description) for c in ts.columns] == [
        ("id", "int", "B id"),
        ("region", "text", ""),
    ]


def test_relationship_in_opposite_direction_is_the_same_edge():
    s = LayeredSource(
        [
            _layer(
                "a",
                {
                    "relationships": [
                        {"from": "s.o.cid", "to": "s.c.id", "type": "many_to_one"}
                    ]
                },
            ),
            _layer(
                "b",
                {
                    "relationships": [
                        {"from": "s.c.id", "to": "s.o.cid", "type": "one_to_many"}
                    ]
                },
            ),
        ]
    )
    [r] = s.get_relationships()
    assert (r.from_, r.to, r.type) == ("s.o.cid", "s.c.id", "many_to_one")


def test_relationship_type_conflict_after_orienting():
    with pytest.raises(ValueError, match=r"s\.o\.cid -> s\.c\.id.*'a'.*'b'.*type"):
        LayeredSource(
            [
                _layer(
                    "a",
                    {
                        "relationships": [
                            {"from": "s.o.cid", "to": "s.c.id", "type": "many_to_one"}
                        ]
                    },
                ),
                _layer(
                    "b",
                    {
                        "relationships": [
                            {"from": "s.c.id", "to": "s.o.cid", "type": "many_to_one"}
                        ]
                    },
                ),
            ]
        )


def test_relationship_description_first_wins_silently(
    caplog,
): ...  # same edge, descriptions "A" / "B" -> "A", no WARNING records


def test_metric_impact_differing_conflicts(): ...  # same (from, to), confidence differs -> ValueError naming both sources


def test_extras_merge_one_level_first_wins_below():
    s = LayeredSource(
        [
            _layer("a", {"ossie_ai_context": {"orders": {"x": 1}}, "hints": "A"}),
            _layer(
                "b",
                {
                    "ossie_ai_context": {"crm": {"y": 2}, "orders": {"z": 3}},
                    "hints": "B",
                },
            ),
        ]
    )
    assert s.get_extras() == {
        "ossie_ai_context": {"orders": {"x": 1}, "crm": {"y": 2}},
        "hints": "A",
    }


def test_first_layer_with_annotations_rejected():
    with pytest.raises(
        ValueError, match="'a'.*first source.*nothing earlier to annotate"
    ):
        LayeredSource([_layer("a", {"annotations": {"metrics": {}}}), _layer("b", {})])
```

The two `...` bodies follow the pattern of their neighbours: build two layers, assert the stated outcome. Write them out in full.

- [ ] **Step 2: Run them to see them fail**
Run: `uv run pytest tests/test_semantic/test_layered.py -v` — Expected: FAIL (`No module named ...layered`).

- [ ] **Step 3: Implement `LayeredSource.__init__` and the getters**

These rules aren't fixed by the signatures:
- **Metrics:**
  - Identity is `name`.
  - Compare `tuple(getattr(m, f) for f in METRIC_COMPARED)`. The nested dataclasses compare by value, so no dump is needed.
  - The merged metric is `dataclasses.replace(winner, **{f: first non-default across candidates in layer order for f in METRIC_FIRST_WINS})`. Here `winner` is the first candidate, or the `use` choice once Task 5 adds it. "Default" means `""`, `[]` or `None`.
  - Record which source supplied every non-default field in `self._provenance: dict[tuple[str, str, str], str]` (kind, key, field → source name). Task 4 needs it to name both sources.
- **Relationships:**
  - The identity key is `frozenset({from_, to})`.
  - Orient a later candidate to the first candidate's `from_`, flipping `type` via `_FLIP`.
  - Compare `RELATIONSHIP_COMPARED`. `description` is first non-empty.
  - The conflict message names the edge as `"{from_} -> {to}"` in the first candidate's orientation.
- **Metric impacts:** the identity is `(from_metric, to_metric)`, and every field is compared.
- **Tables:**
  - The union of columns is in first-seen order.
  - For a column's `type` and `description`, and the table's `description`, the first non-empty value wins.
  - `nullable` comes from the first-seen column.
- **Extras:** when both values are dicts, merge one level deep with first-wins per second-level key; otherwise first wins. The result goes through `jsonify_extras(..., source="LayeredSource")`.
- **Conflict messages:** include `kind`, the key, every candidate source name in layer order, and the first differing field name.
- **Layer names:** reject an empty `layers` list and duplicate layer names with `ValueError`. This is defensive, since the schema already guards both.
- **Indexes:** build `build_relationship_index` once, after merging.

- [ ] **Step 4: Run tests** — `uv run pytest tests/test_semantic/test_layered.py -v` — Expected: PASS.

- [ ] **Step 5: Commit** — `feat(semantic): LayeredSource merges additions from several sources`

---

### Task 4: Annotations — allowlist, fill-unset, `notes`, unmatched targets

**Files:**
- Modify: `src/agentic_data_contracts/semantic/layered.py`
- Test: `tests/test_semantic/test_layered.py`

**Interfaces:**
- Consumes: `Layer.annotations`, `self._provenance` (Task 3).
- Produces:
  - `METRIC_ANNOTATABLE = ("domains", "tier", "indicator_kind", "decompositions", "drill_by", "sensitivity")`
  - `RELATIONSHIP_ANNOTATABLE = ("required_filter", "preferred")`
  - `METRIC_DEFINITIONAL = ("sql_expression", "source_model", "filters", "from_sql", "grain", "untranslated")`, which gets the "use `use`" hint. `type` gets the same hint on relationships.
  - Reserved keys:
    - Metric and relationship entries take `notes` and `use`. `use` is accepted syntactically here and acted on in Task 5.
    - Relationship entries also take `from` and `to`.
    - A `metric_impacts` entry takes only `from`, `to` and `use`; anything else is a "not annotatable" error.

- [ ] **Step 1: Write the failing tests**

```python
P = {
    "metrics": [_metric("orders.revenue", description="Net revenue.")],
    "relationships": [{"from": "s.o.pid", "to": "s.p.id"}],
}


def _ov(ann, **extra):
    return _layer("agent", {"annotations": ann, **extra}, overlay=True)


def test_annotation_fills_unset_metric_field():
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov({"metrics": {"orders.revenue": {"domains": ["sales"]}}}),
        ]
    )
    assert s.get_metric("orders.revenue").domains == ["sales"]


def test_annotation_on_field_the_product_set_names_both_sources():
    p = {"metrics": [_metric("orders.revenue", domains=["finance"])]}
    with pytest.raises(
        ValueError, match=r"orders\.revenue.*domains.*'orders'.*'agent'"
    ):
        LayeredSource(
            [
                _layer("orders", p),
                _ov({"metrics": {"orders.revenue": {"domains": ["sales"]}}}),
            ]
        )


def test_second_overlay_cannot_refill_what_the_first_filled(): ...  # two overlay layers both set domains -> error naming 'agent' and 'agent2'


def test_notes_append_as_a_paragraph_in_layer_order():
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov({"metrics": {"orders.revenue": {"notes": "Refunds lag."}}}),
            _layer(
                "agent2",
                {"annotations": {"metrics": {"orders.revenue": {"notes": "Use EUR."}}}},
                overlay=True,
            ),
        ]
    )
    assert (
        s.get_metric("orders.revenue").description
        == "Net revenue.\n\nRefunds lag.\n\nUse EUR."
    )


def test_notes_on_empty_description_become_the_description(): ...


def test_definitional_field_rejected_with_use_hint():
    with pytest.raises(ValueError, match=r"'filters' is not annotatable.*`use`"):
        LayeredSource(
            [
                _layer("orders", P),
                _ov({"metrics": {"orders.revenue": {"filters": ["x > 0"]}}}),
            ]
        )


def test_stewardship_field_rejected():
    with pytest.raises(ValueError, match=r"'business_owner' is not annotatable"):
        ...


def test_unmatched_metric_annotation_suggests_dataset_name():  # Review Focus 2
    with pytest.raises(
        ValueError, match=r"'agent'.*'revenue'.*did you mean 'orders\.revenue'"
    ):
        LayeredSource(
            [_layer("orders", P), _ov({"metrics": {"revenue": {"domains": ["sales"]}}})]
        )


def test_annotation_cannot_target_its_own_layer_addition():
    with pytest.raises(ValueError, match="no earlier source declares"):
        LayeredSource(
            [
                _layer("orders", P),
                _ov(
                    {"metrics": {"win_rate": {"domains": ["s"]}}},
                    metrics=[_metric("win_rate")],
                ),
            ]
        )


def test_relationship_annotation_matches_either_direction():
    s = LayeredSource(
        [
            _layer("orders", P),
            _ov(
                {
                    "relationships": [
                        {
                            "from": "s.p.id",
                            "to": "s.o.pid",
                            "required_filter": "s.p.is_current",
                            "preferred": True,
                        }
                    ]
                }
            ),
        ]
    )
    [r] = s.get_relationships()
    assert (r.required_filter, r.preferred) == ("s.p.is_current", True)


def test_relationship_type_not_annotatable(): ...  # message mentions `use`
def test_unmatched_relationship_annotation_rejected(): ...
def test_annotated_sensitivity_is_parsed_like_yaml(): ...  # list of dicts -> SensitivityProperty
```

Write the `...` bodies out in full, following their neighbours.

- [ ] **Step 2: Run them to see them fail** — Expected: FAIL. The annotations are ignored, so values are unchanged and no errors are raised.

- [ ] **Step 3: Implement annotation application** (after Task 3's merge, in layer order)
  - **Parsing values:** parse the annotated metric field values with YamlSource's own parser, so they mean what they would mean in an addition. Build `YamlSource.from_raw({"metrics": [{"name": key, **fields_without_notes_and_use}]}, _layered=True).get_metric(key)`, then read the named fields off the result. For a relationship, read `required_filter` as-is, and `preferred` with `bool(...)` as `YamlSource` does.
  - **Valid targets:** a target must exist among entities contributed by layers *before* the annotating layer. Track the index of the first contributing layer per entity during Task 3's collection.
  - **The miss message:** name the source and the key. When some merged metric name ends with `"." + key`, add `did you mean '<that name>'`.
  - **The "set" rule:** `_provenance` holds the source that supplied a non-default value. If the field is already set, raise, naming that source, the annotating source and the field. Otherwise set the field and record the provenance.
  - **`notes`:** must be non-empty text (`require_text`). Append as `f"{description}\n\n{notes}"`, or use `notes` alone when the description is empty.

- [ ] **Step 4: Run tests** — Expected: PASS for the whole file.

- [ ] **Step 5: Commit** — `feat(semantic): overlay annotations fill unset fields, append notes, fail on misses`

---

### Task 5: `use` — resolving conflicts and explicit override

**Files:**
- Modify: `src/agentic_data_contracts/semantic/layered.py`
- Test: `tests/test_semantic/test_layered.py`

**Interfaces:**
- Consumes: the `_Conflict` list and the candidate lists (Task 3); annotation entries with `use` (Task 4 accepts the key).
- Produces: no new public names.

- [ ] **Step 1: Write the failing tests**

```python
A = _layer("orders", {"metrics": [_metric("cust.count", "COUNT(id)")]})
B = _layer("customers", {"metrics": [_metric("cust.count", "COUNT(DISTINCT id)")]})


def test_use_picks_one_conflicting_definition():
    s = LayeredSource([A, B, _ov({"metrics": {"cust.count": {"use": "customers"}}})])
    assert s.get_metric("cust.count").sql_expression == "COUNT(DISTINCT id)"


def test_use_naming_a_non_candidate_rejected():
    with pytest.raises(
        ValueError, match=r"use: 'crm'.*one of \['orders', 'customers'\]"
    ):
        LayeredSource([A, B, _ov({"metrics": {"cust.count": {"use": "crm"}}})])


def test_stale_use_rejected():
    with pytest.raises(ValueError, match=r"cust\.count.*no conflict.*stale"):
        LayeredSource([A, _ov({"metrics": {"cust.count": {"use": "orders"}}})])


def test_overlay_overrides_a_product_join_with_its_own_use():
    p = {"relationships": [{"from": "s.o.cid", "to": "c.c.id", "type": "many_to_one"}]}
    ov = _layer(
        "agent",
        {
            "relationships": [
                {"from": "s.o.cid", "to": "c.c.id", "type": "many_to_many"}
            ],
            "annotations": {
                "relationships": [{"from": "s.o.cid", "to": "c.c.id", "use": "agent"}]
            },
        },
        overlay=True,
    )
    [r] = LayeredSource([_layer("orders", p), ov]).get_relationships()
    assert r.type == "many_to_many"


def test_override_without_use_is_a_conflict(): ...
def test_use_with_annotation_fields_applies_them_to_the_choice(): ...
def test_use_resolves_a_metric_impact_conflict(): ...
def test_two_layers_resolving_the_same_conflict_rejected(): ...  # "resolved twice"
```

Write the `...` bodies out in full.

- [ ] **Step 2: Run them to see them fail** — Expected: FAIL. A conflict raises even with `use`, and a stale `use` is accepted silently.

- [ ] **Step 3: Implement**
  - Between collecting candidates and raising on conflicts, gather every annotation entry carrying `use`, across all layers after the first.
  - Match each to a conflict by kind and identity. Relationships match in either direction, as in Task 4.
  - Then apply these checks and choices:
    - No conflict for the entity: a stale-`use` error.
    - The chosen name is not among the candidates' sources: an error listing the candidates in layer order.
    - A second `use` for the same conflict: an error naming both resolving layers.
    - Otherwise the chosen candidate becomes `winner` for Task 3's merge, keeping its own orientation for an edge. First-wins fields still merge across all candidates.
    - The provenance for compared fields is the chosen source.
  - Raise for whatever is still unresolved. Then apply the remaining annotation fields of `use` entries under Task 4's rules.

- [ ] **Step 4: Run tests** — Expected: PASS for the whole file.

- [ ] **Step 5: Commit** — `feat(semantic): resolve layered conflicts and explicit overrides with use`

---

### Task 6: Validating the merged result

**Files:**
- Modify: `src/agentic_data_contracts/semantic/layered.py`
- Test: `tests/test_semantic/test_layered.py`

**Interfaces:**
- Consumes: `validate_decompositions`, `validate_drill_by`, `validate_sensitivity` from `semantic/base.py`; `Layer.overlay`.
- Produces: no new names.

- [ ] **Step 1: Write the failing tests**

```python
def test_overlay_decomposition_into_product_metrics_loads():
    p = _layer("orders", {"metrics": [_metric("orders.won"), _metric("orders.all")]})
    ov = _layer(
        "agent",
        {
            "metrics": [
                _metric(
                    "win_rate",
                    decompositions=[
                        {"operator": "ratio", "operands": ["orders.won", "orders.all"]}
                    ],
                )
            ]
        },
        overlay=True,
    )
    assert LayeredSource([p, ov]).get_metric("win_rate").decompositions


def test_decomposition_into_a_renamed_metric_fails_on_the_merge(): ...


def test_overlay_join_to_a_renamed_column_fails_naming_the_source():
    p = _layer(
        "crm",
        {
            "tables": [
                {
                    "schema": "c",
                    "table": "customers",
                    "columns": [{"name": "customer_id", "type": "int"}],
                }
            ]
        },
    )
    ov = _layer(
        "agent",
        {"relationships": [{"from": "s.o.cid", "to": "c.customers.id"}]},
        overlay=True,
    )
    with pytest.raises(ValueError, match=r"'agent'.*c\.customers\.id.*no column 'id'"):
        LayeredSource([p, ov])


def test_overlay_join_to_an_undeclared_table_is_not_checked(): ...
def test_overlay_can_declare_the_column_it_joins_on(): ...  # overlay tables: adds column -> loads
def test_overlay_metric_impact_to_unknown_metric_fails(): ...
def test_drill_by_validated_against_merged_tables(): ...  # annotated drill_by -> unknown column fails
```

Use the same valid binary operator as in Task 2. Write the `...` bodies out in full.

- [ ] **Step 2: Run them to see them fail** — Expected: FAIL. Merged references aren't checked yet, so the bad references load silently.

- [ ] **Step 3: Implement**
  - At the end of the constructor, run `validate_decompositions(merged_metrics)`, `validate_drill_by(merged_metrics, merged_tables)` and `validate_sensitivity(merged_metrics)`.
  - Then run the reference checks, for entities whose *contributing* layer has `overlay=True` (non-`yaml` products validate on their own; spec "Limit"):
    - A relationship endpoint whose `schema.table` is in the merged tables but whose column isn't raises, naming the layer, the endpoint and the missing column.
    - A metric impact whose `from` or `to` is not a merged metric name raises, naming the layer.

- [ ] **Step 4: Run tests** — Expected: PASS.

- [ ] **Step 5: Commit** — `feat(semantic): validate layered references against the merged result`

---

### Task 7: Contract wiring — `load_semantic_source()` for `sources`

**Files:**
- Modify: `src/agentic_data_contracts/core/contract.py` (`load_semantic_source`, `_load_semantic_source_from_file`; new `_load_layered_source`)
- Test: `tests/test_core/test_load_semantic_source.py`; fixtures `tests/fixtures/layered/` (new)

**Interfaces:**
- Consumes: `Layer`, `LayeredSource` (Tasks 3–6); `YamlSource(..., _layered=True)`; `SemanticConfig.sources` (Task 1).
- Produces:
  - `DataContract._load_layered_source(self) -> LayeredSource`
  - `_load_semantic_source_from_file(self, source_config, *, layered: bool = False, label: str | None = None)`. Here `label` is `f"semantic.sources entry {name!r}"` for an entry, and `None` keeps today's messages.

Fixtures, kept small:
- `tests/fixtures/layered/orders.ossie.yml`: Ossie `0.3.0.dev0`, model `orders`. It has datasets `orders` and `customers`, a single-column `orders.customer_id -> customers.customer_id` relationship, and metric `orders.revenue`.
- `tests/fixtures/layered/customers.ossie.yml`: model `customers`. Its dataset `customers` overlaps, with one extra field `region`, and it has metric `customers.customer_count`.
- `tests/fixtures/layered/overlay.yml`:
  - a `required_filter` annotation on the join;
  - `domains` and `notes` on `orders.revenue`;
  - one added metric decomposing into product metrics;
  - `column_hints: {}`.
- `tests/fixtures/layered/contract.yml`: `semantic.sources` with relative paths to the three files above (the overlay with `expected_extras: [column_hints]`), plus minimal `allowed_tables`.

Copy the Ossie document shape from `tests/fixtures/sample_ossie_model.yml`, using the `0.3.0.dev0` keys (`nonportable_dialects` is not needed; use `sql`).

- [ ] **Step 1: Write the failing tests**

```python
def test_sources_load_as_layered_source(fixtures_dir):
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")   # Review Focus 4
    src = dc.load_semantic_source()
    assert isinstance(src, LayeredSource)
    assert src.get_metric("orders.revenue").domains == ["sales"]
    assert {c.name for c in src.get_table_schema(<customers schema>, <table>).columns} >= {"region"}

def test_missing_entry_file_fails_closed_naming_the_entry(tmp_path):
    ...  # sources: [{name: orders, type: yaml, path: missing.yml}]
    with pytest.raises(SemanticSourceUnavailableError, match="entry 'orders'"):
        dc.load_semantic_source()

def test_entry_warnings_name_the_entry(caplog): ...   # dialect on a yaml entry -> warning text has "entry 'agent'"
def test_inline_entry_is_accepted(): ...
def test_single_source_contract_unchanged(fixtures_dir): ...  # still returns YamlSource, not LayeredSource
```

`<customers schema>` and `<table>` are whatever the fixture's `customers` dataset source resolves to; fill them in once the fixture is written. Write the `...` bodies out in full.

- [ ] **Step 2: Run them to see them fail** — Expected: FAIL. `sources` is ignored, so `load_semantic_source()` returns `None`.

- [ ] **Step 3: Implement**
  - `load_semantic_source()`: when `sources` is set, return `_load_layered_source()`. Otherwise the existing code runs unchanged.
  - `_load_layered_source()` builds one `Layer` per entry, in order:
    - An `inline` entry becomes `YamlSource.from_raw(inline, expected_extras=..., _layered=True)`.
    - A `path` entry goes through `_load_semantic_source_from_file(entry, layered=True, label=...)`. That passes `_layered=True` only to `YamlSource`, resolves relative paths against `_source_dir`, and fails closed the same way.
    - `overlay` is set to whether the loaded source is a `YamlSource`.
    - `annotations` is that source's `layer_annotations`, or `{}`.
  - In `_load_semantic_source_from_file`, when `label` is given, use it in the `dialect` and `expected_extras` warnings and in the unavailable error. For an entry, the error's last sentence becomes "Provide the file or remove the entry from `semantic.sources`".

- [ ] **Step 4: Run tests** — `uv run pytest tests/test_core tests/test_semantic -q` — Expected: PASS.

- [ ] **Step 5: Commit** — `feat(contract): load semantic.sources as a LayeredSource`

---

### Task 8: Freezing a layered contract

**Files:**
- Modify: `src/agentic_data_contracts/core/contract.py` (`freeze_semantic_source`)
- Test: `tests/test_core/test_freeze_layered.py` (new), `tests/test_ard/test_catalog_entry.py`

**Interfaces:**
- Consumes: `_load_layered_source()` (Task 7), `dump_semantic_source`.
- Produces: once frozen, a layered contract has `semantic.source = SemanticSource(type="yaml", inline=..., expected_extras=...)` and `semantic.sources = None`.

- [ ] **Step 1: Write the failing tests**

```python
def test_freeze_writes_one_inline_source(fixtures_dir):
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    merged = dump_semantic_source(dc.load_semantic_source())
    dc.freeze_semantic_source()
    assert dc.schema.semantic.sources is None
    src = dc.schema.semantic.source
    assert (src.type, src.path, src.inline) == ("yaml", None, merged)


def test_frozen_expected_extras_lists_merged_keys_and_rehydrates_strictly(fixtures_dir):
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    dc.freeze_semantic_source()
    keys = dc.schema.semantic.source.expected_extras
    assert keys == sorted(dc.load_semantic_source().get_extras())
    assert "column_hints" in keys and any(k.startswith("ossie_") for k in keys)
    rehydrated = DataContract(DataContractSchema.model_validate(dc.schema.model_dump()))
    assert rehydrated.load_semantic_source().get_metric("orders.revenue") is not None


def test_no_entry_declared_expected_extras_freezes_to_none(): ...


def test_freeze_and_digest_are_idempotent(fixtures_dir):  # Review Focus 5
    dc = DataContract.from_yaml(fixtures_dir / "layered" / "contract.yml")
    d1 = contract_digest(dc)
    dc.freeze_semantic_source()
    d2 = contract_digest(dc)
    assert d1 == d2


def test_product_version_bump_changes_the_digest(
    tmp_path,
): ...  # copy fixtures, edit one product's metric sql
```

For `test_frozen_expected_extras_lists_merged_keys_and_rehydrates_strictly`, check that the fixture's Ossie models produce at least one `ossie_*` extras key (e.g. give one dataset an `ai_context`). Write the `...` bodies out in full.

- [ ] **Step 2: Run them to see them fail** — Expected: FAIL, because freeze is a no-op when `source` is `None`.

- [ ] **Step 3: Implement**
  - In `freeze_semantic_source()`, before the existing `source is None` return: if `sources` is set, load the merged source, build the frozen `SemanticSource`, assign it to `semantic.source`, and set `semantic.sources = None`.
  - `expected_extras` is `sorted(merged.get_extras())` when any entry's `expected_extras is not None`, else `None`.
  - `force` has nothing to do here: a layered contract always has paths to load from.
  - Update the docstring.

- [ ] **Step 4: Run tests** — `uv run pytest tests/test_core tests/test_ard -q` — Expected: PASS, `_PINNED_ROUNDTRIP_DIGEST` unchanged.

- [ ] **Step 5: Commit** — `feat(contract): freeze semantic.sources into one inline source`

---

### Task 9: Other readers of `semantic.source`, and the Ossie composite-join warning

**Files:**
- Modify: `src/agentic_data_contracts/core/prompt.py` (the `elif contract.schema.semantic.source:` branch in `_render_available_metrics`-area code, `_render_semantic_source_fallback`)
- Modify: `src/agentic_data_contracts/bridge/compiler.py` (`source_of_truth`)
- Modify: `src/agentic_data_contracts/semantic/ossie.py` (the multi-column relationship skip warning in `_load_relationships`)
- Test: `tests/test_core/test_prompt*.py` (whichever file holds the fallback test), `tests/test_bridge/…`, `tests/test_semantic/test_ossie*.py`

**Interfaces:**
- Produces: `metadata["source_of_truth"]` is a `list[str]` of entry paths, in order, for a `sources` contract. A single `source` keeps its `str`.

- [ ] **Step 1: Write the failing tests**
  - **Prompt:** a `sources` contract with no metrics, rendered with `semantic_source=None`, produces one `<semantic_source>` block per entry, each with its `type` and `path`.
  - **Bridge:** a `sources` contract compiles with `source_of_truth == ["vendor/orders.yml", "overlay.yml"]`. Before writing this assertion, check that the compiled metadata accepts a list. If it requires `str`, use `", ".join(paths)` and assert on that string instead.
  - **Ossie:** the composite-join warning no longer contains `"overlay"`, and it states that no semantic source can express a composite join yet. Assert with `caplog` on the existing composite fixture `sample_ossie_model.yml`.

- [ ] **Step 2: Run them to see them fail.**

- [ ] **Step 3: Implement**
  - **Ossie warning:** the new text is: "…so this edge is skipped rather than split into independently-wrong pairs. No semantic source can express a composite join yet; the agent will not see this one."
  - **Prompt:** extract the per-entry rendering from `_render_semantic_source_fallback` and loop it over `sources`.

- [ ] **Step 4: Run tests** — `uv run pytest -q` (full suite) — Expected: PASS.

- [ ] **Step 5: Commit** — `feat: render and compile semantic.sources; correct the composite-join advice`

---

### Task 10: Docs, CHANGELOG, version

**Files:**
- Modify: `README.md` (a new "Layered sources" subsection under `## Semantic Sources`, after `### Apache Ossie`)
- Modify: `docs/architecture.md` (`## Semantic Layer`: a paragraph on `LayeredSource`)
- Modify: `CHANGELOG.md` (`## [0.67.0]`), `pyproject.toml` (`version = "0.67.0"`), `uv.lock` (via `uv lock`)

- [ ] **Step 1: Write the README subsection**
  - Contents: the contract example from the spec ("Contract schema"), the overlay example, and the rules as short bullets:
    - additions vs `annotations`;
    - the allowlist and `notes`;
    - the conflict rules (compared vs first-wins);
    - `use` and the explicit override;
    - stale `use`;
    - freezing and the digest.
  - Check that the YAML examples load, by pasting them into a throwaway test or a `uv run python -c` against the Task 7 fixtures. The Part A review found a README example that didn't load.

- [ ] **Step 2: Write the architecture paragraph**
  - The merge order: collect, resolve `use`, annotate, validate.
  - Why `sources` and `name` are excluded from the digest.
  - Why reference checks cover only overlay layers.

- [ ] **Step 3: Write the CHANGELOG entry**
  - **Added:** `semantic.sources`, `LayeredSource`, `annotations` in a `yaml` source inside `sources`.
  - **Changed:** the Ossie composite-join warning text.
  - **Note:** no digest changes for contracts without `sources`.
  - Bump the version and run `uv lock`.

- [ ] **Step 4: Verify**

Run: `uv run pytest -q && git add -A && prek run --all-files`
Expected: all tests pass, all hooks pass.

- [ ] **Step 5: Commit** — `docs: layered semantic sources (v0.67.0)`
