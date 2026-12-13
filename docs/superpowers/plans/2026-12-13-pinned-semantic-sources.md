# Pinned Semantic Sources Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A semantic source entry can pin its file with `digest` (and label it with `origin`). Every contract-driven load reads the file once, checks it against the pin and fails closed on a mismatch, without moving any existing contract digest.

**Architecture:** Two new optional fields on the `SemanticSource` config model, with `extra="forbid"`. A small `core/pinning.py` module owns newline normalization and digest computation; it is shared by the public `semantic_source_digest()` helper and by verification. For a pinned entry, `_load_semantic_source_from_file` reads the bytes once, verifies them and passes the decoded text to the loader through a private `_text` keyword. Freezing clears both fields, and `_CANONICAL_EXCLUDE` keeps them out of the digest.

**Tech Stack:** Python ≥3.12, pydantic v2, pytest, uv, prek (ruff + ty).

**Spec:** `docs/superpowers/specs/2026-12-13-pinned-semantic-sources-design.md` (approved 2026-12-13). Read it before starting; this plan doesn't repeat its reasoning.

## Global Constraints

- Release version `0.71.0`.
- Every existing contract digest stays byte-identical. In particular `_PINNED_ROUNDTRIP_DIGEST` in `tests/test_ard/test_catalog_entry.py` must not change, and no task may edit that constant.
- The digest format is `sha256:` plus 64 hex characters. Input is accepted with surrounding whitespace and in any case, and stored stripped and lowercase.
- Newline normalization: replace `b"\r\n"` with `b"\n"`, then any remaining `b"\r"` with `b"\n"`. All other bytes are kept.
- A pinned file is decoded as UTF-8 (`"utf-8"`, not `"utf-8-sig"`, matching what `read_text()` gives on a UTF-8 locale). Unpinned loads keep their current code path, byte for byte.
- A mismatch raises the existing `SemanticSourceUnavailableError`. No new exception class.
- No network access and no new dependencies.
- Lint and type-check through `prek run --all-files`, never bare ruff or ty. `git add` new files before running prek, because prek skips untracked files.
- Work on branch `feat/pinned-semantic-sources`. Don't commit `experiments/dabstep-contract-eval/uv.lock`: it's an unrelated local change.

## Review Focus

These inputs aren't named by the spec's own tests. Each has a test in the task that owns the code.

1. **A pinned file that is empty** loads exactly as the unpinned empty file does, against the empty-content digest `sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` (Task 4).
2. **A UTF-8 file with a BOM** gives the same parsed semantics pinned as unpinned (Task 4).
3. **A pasted digest with stray whitespace or an uppercase `SHA256:` prefix** is accepted and normalized, not rejected (Task 1).
4. **A pinned `dbt` manifest (JSON)** loads through the `_text` path, because it's the one non-YAML loader (Task 3).
5. **A pinned `ossie` source with `dialect` set** still receives `dialect` alongside `_text` (Task 4).

---

### Task 1: Schema fields and strict source entries

**Files:**
- Modify: `src/agentic_data_contracts/core/schema.py:18-66` (`SemanticSource`)
- Test: `tests/test_core/test_pinned_sources.py` (create)

**Interfaces:**
- Produces: `SemanticSource.digest: str | None` (normalized to `sha256:<64 lowercase hex>`), `SemanticSource.origin: str | None`, and `model_config = {"extra": "forbid"}` on `SemanticSource`.

- [ ] **Step 1: Create the branch and commit the spec and plan**

```bash
git switch -c feat/pinned-semantic-sources
git add docs/superpowers/specs/2026-12-13-pinned-semantic-sources-design.md docs/superpowers/plans/2026-12-13-pinned-semantic-sources.md
git commit -m "docs: pinned semantic sources design and plan"
```

- [ ] **Step 2: Write the failing schema tests** in `tests/test_core/test_pinned_sources.py`. Build models with `SemanticSourceConfig.model_validate({...})`, and use `HEX = "a" * 64`.
  - `test_digest_is_normalized`: `"  SHA256:" + "A"*64 + "\n"` → `.digest == "sha256:" + "a"*64`.
  - `test_digest_rejects_malformed`: parametrize over `"sha256:abc"`, `"sha256:" + "g"*64`, `"md5:" + HEX`, `HEX` (no prefix). Each raises `pydantic.ValidationError` whose message contains `sha256:`.
  - `test_digest_requires_path`: `{"type": "yaml", "inline": {}, "digest": "sha256:"+HEX}` raises, and the message names `inline`.
  - `test_origin_alone_is_accepted`: `{"type": "yaml", "path": "x.yml", "origin": "https://gitlab.example/p/-/raw/v1/x.yml"}` validates.
  - `test_unknown_key_rejected_single`: `{"type": "ossie", "path": "x", "digets": "sha256:"+HEX}` raises, and the message contains `digets`.
  - `test_unknown_key_rejected_layered`: a `SemanticConfig.model_validate({"sources": [{"name": "p", "type": "ossie", "path": "x", "digets": "..."}]})` raises, and the message contains `digets`.
  - `test_inline_payload_extras_survive`: an entry with `inline={"metrics": [], "column_hints": [{"a": 1}]}` validates, and `.inline["column_hints"]` is kept.

- [ ] **Step 3: Run them to make sure they fail**

Run: `uv run pytest tests/test_core/test_pinned_sources.py -v`
Expected: FAIL. The unknown-key tests fail with "DID NOT RAISE", and the digest tests fail with attribute errors.

- [ ] **Step 4: Implement.** Add `digest: str | None = None` and `origin: str | None = None`. Add a `field_validator("digest")` that strips the value, lowercases it and matches `^sha256:[0-9a-f]{64}$`. On failure the error message shows the expected form `sha256:<64 hex>` and points to `semantic_source_digest()`. Extend `path_or_inline_required` (or add a sibling `model_validator`) so that `digest` without `path`, or with `inline`, raises: an inline snapshot can't be checked. Set `model_config = {"extra": "forbid"}`. Add one comment block per field in the file's existing style, saying why each is excluded from the digest (Task 5 adds the exclusion).

- [ ] **Step 5: Run the new tests and the existing schema suites**

Run: `uv run pytest tests/test_core/test_pinned_sources.py tests/test_core/test_schema.py tests/test_core/test_schema_sources.py -v`
Expected: PASS

- [ ] **Step 6: Run the full suite** to catch any fixture with a stray entry key.

Run: `uv run pytest -q`
Expected: PASS. The design review found no such fixture; if one fails, stop and report it rather than editing the fixture.

- [ ] **Step 7: Commit**

```bash
git add src/agentic_data_contracts/core/schema.py tests/test_core/test_pinned_sources.py
git commit -m "feat(schema): digest and origin on semantic source entries; reject unknown entry keys"
```

### Task 2: Digest computation and the public helper

**Files:**
- Create: `src/agentic_data_contracts/core/pinning.py`
- Modify: `src/agentic_data_contracts/__init__.py` (import and `__all__`)
- Test: `tests/test_core/test_pinned_sources.py`

**Interfaces:**
- Produces:
  - `normalize_newlines(data: bytes) -> bytes`
  - `digest_bytes(data: bytes) -> str`, which normalizes and returns `"sha256:<lowercase hex>"`
  - `semantic_source_digest(path: str | Path) -> str`, which reads the bytes (a relative path resolves against the working directory, and `OSError` propagates) and returns `digest_bytes(...)`.
  - `semantic_source_digest` is exported from `agentic_data_contracts`.

- [ ] **Step 1: Write the failing tests**

```python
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
def test_digest_ignores_line_endings(tmp_path, raw):
    f = tmp_path / "s.yml"
    f.write_bytes(raw)
    assert semantic_source_digest(f) == PINNED_DIGEST


def test_normalize_cr_crlf_order():
    assert normalize_newlines(b"a\r\r\nb") == b"a\n\nb"


def test_other_bytes_change_the_digest(
    tmp_path,
): ...  # PINNED_LF + b" " → != PINNED_DIGEST
def test_helper_missing_file_raises_oserror(tmp_path): ...  # pytest.raises(OSError)
def test_helper_exported():
    from agentic_data_contracts import semantic_source_digest as exported

    assert exported is semantic_source_digest
```

- [ ] **Step 2: Run them to make sure they fail**

Run: `uv run pytest tests/test_core/test_pinned_sources.py -k "digest or normalize or helper" -v`
Expected: FAIL with ImportError.

- [ ] **Step 3: Implement** the three functions in `core/pinning.py`, with docstrings that state the exact normalization from Global Constraints. Export the helper from the package root and add it to `__all__` in alphabetical order.

- [ ] **Step 4: Run the tests**

Run: `uv run pytest tests/test_core/test_pinned_sources.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/agentic_data_contracts/core/pinning.py src/agentic_data_contracts/__init__.py tests/test_core/test_pinned_sources.py
git commit -m "feat: semantic_source_digest helper with newline-normalized sha256"
```

### Task 3: Loaders accept pre-read text

**Files:**
- Modify:
  - `src/agentic_data_contracts/semantic/yaml_source.py:464-476`
  - `src/agentic_data_contracts/semantic/ossie.py:417-435`
  - `src/agentic_data_contracts/semantic/dbt.py:31-32`
  - `src/agentic_data_contracts/semantic/cube.py:45-46`
- Test: `tests/test_semantic/test_loader_text.py` (create)

**Interfaces:**
- Produces: each of `YamlSource`, `OssieSource`, `DbtSource` and `CubeSource` accepts a keyword-only `_text: str | None = None`. When it's given, the loader parses that text instead of `Path(path).read_text()`. `path` is still used for names in messages. Existing parameters are unchanged.

- [ ] **Step 1: Write the failing tests.** One per loader. Write a file at `path` whose content is *different*, for example a deliberately invalid YAML/JSON body, then construct the loader with `_text=` set to valid content from an existing fixture (`tests/fixtures/semantic_source.yml`, `sample_ossie_model.yml`, the dbt manifest fixture, the cube fixture; use the ones `tests/test_core/test_load_semantic_source.py` already uses). Assert the parsed metrics equal those from loading the fixture by path. This proves the file at `path` was never read. Review Focus 4: the dbt case is the JSON path.

- [ ] **Step 2: Run them to make sure they fail**

Run: `uv run pytest tests/test_semantic/test_loader_text.py -v`
Expected: FAIL with "unexpected keyword argument '_text'".

- [ ] **Step 3: Implement.** In each constructor, replace `Path(path).read_text()` with `_text if _text is not None else Path(path).read_text()`. Nothing else changes.

- [ ] **Step 4: Run the loader tests and the full suite**

Run: `uv run pytest -q`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/agentic_data_contracts/semantic/ tests/test_semantic/test_loader_text.py
git commit -m "refactor(semantic): loaders accept pre-read text via private _text"
```

### Task 4: Verify the pin at load

**Files:**
- Modify: `src/agentic_data_contracts/core/contract.py:255-363` (`_load_semantic_source_from_file`)
- Test: `tests/test_core/test_pinned_sources.py`

**Interfaces:**
- Consumes:
  - `SemanticSource.digest` and `.origin` (Task 1)
  - `digest_bytes` from `agentic_data_contracts.core.pinning` (Task 2)
  - the loaders' `_text` keyword (Task 3)
- Produces: a pinned entry loads only if `digest_bytes(file bytes) == digest`. Otherwise it raises `SemanticSourceUnavailableError`, whose message contains the entry label (the existing `where` string), the expected digest, the actual digest, the `origin` when set, and the phrase `differs from the pinned release`.

- [ ] **Step 1: Write the failing tests.** Add a helper `pinned_contract(tmp_path, content: bytes, *, digest, origin=None, layered=False, type="yaml", **extra)`. It writes `content` to `tmp_path/"sem.yml"` and returns a `DataContract` from YAML in `tmp_path` that points at it with a relative `path`.
  - `test_matching_pin_loads_single` and `test_matching_pin_loads_layered`: use `PINNED_LF` with `PINNED_DIGEST`, and check that `load_semantic_source()` succeeds.
  - `test_mismatch_raises_single` and `test_mismatch_raises_layered`: modify the file after building the contract. Assert `SemanticSourceUnavailableError`, and that the message contains both digests, the origin URL and `differs from the pinned release`. The layered message also contains the entry name.
  - `test_missing_pinned_file_is_unavailable_not_mismatch`: no file. The message contains `could not be loaded` and not `differs`.
  - `test_non_utf8_pinned_file_fails_closed`: content `b"\xff\xfe"` with its own digest raises `SemanticSourceUnavailableError` naming the entry.
  - `test_loader_parses_the_hashed_bytes`: monkeypatch `pathlib.Path.read_bytes` so the pinned path returns `PINNED_LF`, while the file on disk holds different, valid YAML with one metric. The load succeeds with zero metrics, which proves the parse used the hashed bytes and not a second read.
  - `test_relative_pin_resolves_against_contract_dir`: `monkeypatch.chdir` to another directory, then load succeeds.
  - `test_default_entry_points_fail_closed`: on a mismatch, `create_tools(dc)` and `dc.to_system_prompt()` raise `SemanticSourceUnavailableError`.
  - `test_drift_check_reports_unchecked_on_mismatch`: `check_schema_drift(dc, adapter)` returns a report with `ok is False`. It doesn't raise. Reuse the adapter fixture from `tests/test_validation/test_drift.py`.
  - Review Focus 1, `test_empty_pinned_file_loads`: empty content with the empty-content digest from Review Focus loads with no metrics, the same as unpinned.
  - Review Focus 2, `test_bom_file_same_semantics_pinned_and_unpinned`: `b"\xef\xbb\xbf" + PINNED_LF`. The pinned load equals the unpinned load (compare `get_metrics()` and `get_relationships()`).
  - Review Focus 5, `test_pinned_ossie_receives_dialect`: pin a copy of `sample_ossie_model.yml` with `dialect` set, and spy on `OssieSource.__init__` (or assert a dialect-specific expression) to show `dialect` arrived.

- [ ] **Step 2: Run them to make sure they fail**

Run: `uv run pytest tests/test_core/test_pinned_sources.py -v`
Expected: the mismatch, missing-file and read-once tests FAIL. The matching-pin tests may already pass.

- [ ] **Step 3: Implement.** Inside the existing `try` at `contract.py:348`:
  - If `source_config.digest` is set: `data = Path(path).read_bytes()`, then compare `digest_bytes(data)` with the pin and raise on a mismatch. Otherwise decode with `normalize_newlines(data).decode("utf-8")` and call `loader_cls(path, _text=..., **kwargs)`.
  - Add `UnicodeDecodeError` to the caught exceptions, so it fails closed with the existing "could not be loaded" wording.
  - Raise the mismatch error *outside* that `except` clause, so it keeps its own wording.
  - Unpinned entries call `loader_cls(path, **kwargs)` exactly as today.

- [ ] **Step 4: Run the tests and the full suite**

Run: `uv run pytest -q`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/agentic_data_contracts/core/contract.py tests/test_core/test_pinned_sources.py
git commit -m "feat: verify pinned semantic sources on load, reading the file once"
```

### Task 5: Freezing and digest stability

**Files:**
- Modify:
  - `src/agentic_data_contracts/core/contract.py` (`freeze_semantic_source`, the single-source branch near line 420)
  - `src/agentic_data_contracts/ard.py:61-63` (`_CANONICAL_EXCLUDE`)
- Test:
  - `tests/test_core/test_pinned_sources.py`
  - `tests/test_ard/test_catalog_entry.py` (next to `test_dialect_is_not_digest_bearing`)

**Interfaces:**
- Consumes: Tasks 1 and 4.
- Produces:
  - `_CANONICAL_EXCLUDE == {"semantic": {"source": {"expected_extras", "dialect", "name", "digest", "origin"}, "sources": True}}`
  - Freezing a single source sets `digest` and `origin` to `None`.

Use a fresh contract instance for each digest in these tests, because freezing mutates the contract.

- [ ] **Step 1: Write the failing tests**
  - In `test_catalog_entry.py`:
    - `test_digest_and_origin_are_not_digest_bearing`: on `_contract(fixtures_dir)`, set `source.digest = semantic_source_digest(<the fixture's resolved source path>)` and `source.origin = "https://gitlab.example/x"`. Assert `contract_digest(contract) == _PINNED_ROUNDTRIP_DIGEST`, and that neither `b"digest"` nor `b"origin"` appears in `contract_canonical_bytes(...)`. Take the path from `contract.schema.semantic.source.path`, resolved against `fixtures_dir`.
    - `test_pinned_semantics_change_moves_digest`: copy the fixture's source to `tmp_path` and change one metric description. Pin the copy, and assert the digest differs from `_PINNED_ROUNDTRIP_DIGEST`.
  - In `test_pinned_sources.py`:
    - `test_freeze_verifies_and_clears_pin`: on a mismatch, `freeze_semantic_source()` raises. On a match, the frozen `source` has `digest is None` and `origin is None`, and `model_dump(mode="json", by_alias=True)` → `DataContractSchema.model_validate` → `DataContract(...).load_semantic_source()` succeeds.
    - `test_unfrozen_dump_keeps_pin`: dump the unfrozen pinned contract, revalidate it, then change the file. The load raises a mismatch.
    - `test_layered_pinned_freeze_roundtrip`: a layered pinned contract freezes, dumps and loads again.
    - `test_canonical_bytes_fail_closed_on_mismatch`: `contract_canonical_bytes(dc)` raises `SemanticSourceUnavailableError`.
    - `test_pinned_single_ossie_freeze_roundtrip`: a pinned copy of `sample_ossie_model.yml` with no `expected_extras` freezes, round-trips and loads. Don't set `expected_extras`; that case is issue #189.
    - `test_pinned_and_unpinned_frozen_digests_equal`: the same contract with and without the pin gives the same `contract_digest`.

- [ ] **Step 2: Run them to make sure they fail**

Run: `uv run pytest tests/test_core/test_pinned_sources.py tests/test_ard/test_catalog_entry.py -v`
Expected: FAIL. The digest-bearing test moves the digest, and the freeze round-trip fails validation because `digest` was kept beside `inline`.

- [ ] **Step 3: Implement.** Extend `_CANONICAL_EXCLUDE` as specified. In the single-source freeze branch, clear `digest` and `origin` next to `path` and `dialect`, with the existing "spent" comment extended to cover them.

- [ ] **Step 4: Run the full suite**

Run: `uv run pytest -q`
Expected: PASS, with `_PINNED_ROUNDTRIP_DIGEST` untouched.

- [ ] **Step 5: Commit**

```bash
git add src/agentic_data_contracts/core/contract.py src/agentic_data_contracts/ard.py tests/test_core/test_pinned_sources.py tests/test_ard/test_catalog_entry.py
git commit -m "feat: freezing consumes the pin; digest and origin stay out of the content address"
```

### Task 6: Examples load through the contract

**Files:**
- Modify:
  - `examples/growth_agent/agent.py:105` (and the `YamlSource` annotations at `:126` and `:208`)
  - `examples/ops_agent/agent.py:125` (and `:150`, `:234`)
  - `examples/revenue_agent/check_drift.py:54`
  - `examples/revenue_agent/check_sensitivity.py:84`
  - `examples/revenue_agent/verify_examples.py:75`
  - `examples/revenue_agent/evaluate_conformance.py:75`

**Interfaces:**
- Consumes: `DataContract.load_semantic_source() -> SemanticSource | None`.

- [ ] **Step 1: Migrate.** Replace each `YamlSource(<dir>/"semantic.yml")` built beside a contract that declares that same path with `source = dc.load_semantic_source()`, followed by `assert source is not None`. Change annotations from `YamlSource` to the `SemanticSource` protocol (exported from the package root). Remove the now-unused `YamlSource` imports.
  - Leave `YamlSource.from_raw(...)` calls in `check_drift.py` (`:68`, `:104`) as they are: they demonstrate a deliberately altered, in-memory source.
  - Leave the README snippet at README.md:1749 as it is: it documents `YamlSource`'s own `expected_extras` API with no contract involved.

- [ ] **Step 2: Verify the scripts that run offline still run**

Run: `uv run python examples/revenue_agent/check_drift.py && uv run python examples/revenue_agent/check_sensitivity.py && uv run python examples/revenue_agent/verify_examples.py && uv run python examples/revenue_agent/evaluate_conformance.py`
Expected: exit 0 for each, with the same output as on `main` (all four run offline; verified 2026-12-13). The two agent scripts need an API key, so `prek` in Step 3 is their check.

- [ ] **Step 3: Lint and type-check**

Run: `git add -A examples && prek run --all-files`
Expected: all hooks pass.

- [ ] **Step 4: Commit**

```bash
git commit -m "examples: load semantic sources through the contract so pins are checked"
```

### Task 7: Docs, changelog and version

**Files:**
- Modify:
  - `README.md` ("Layered sources", around lines 1015-1080)
  - `CHANGELOG.md`
  - `pyproject.toml:3`
  - `uv.lock` (project version only, via `uv lock`)

- [ ] **Step 1: Update the README.**
  - **New subsection "Pinning a source"** under "Layered sources", with:
    - a pinned Ossie entry example (`origin` set to a GitLab raw URL at a tag, plus `digest`);
    - computing the pin: `uv run python -c "from agentic_data_contracts import semantic_source_digest as d; print(d('products/sales.ossie.yml'))"`;
    - the upgrade workflow: a new tag means a new `origin` and a new `digest` in a reviewed change;
    - line endings are ignored and every other byte counts;
    - the pinned file is decoded as UTF-8;
    - impact analysis: the data product team searches GitLab for its repo URL;
    - the per-entry-point boundary paragraph from the spec's "Boundary" section;
    - that `contract_digest()` on a live contract consumes the pin in memory;
    - a callout: pin `agentic-data-contracts>=0.71.0`, because older versions ignore `digest` without a word.
  - **Existing lists:** add `digest` and `origin` to the settings list at README.md:1034 and to the digest-exclusion sentence at README.md:1078.
  - **Unknown keys:** state that unknown keys on a source entry are a load error from 0.71.0.

- [ ] **Step 2: Add the CHANGELOG entry** `## [0.71.0] - <release date>`, in the existing style (a one-paragraph lead, then `### Added` and `### Changed`).
  - **Added:** `digest` and `origin`, and `semantic_source_digest`.
  - **Changed:** source entries reject unknown keys (bold the behavior change). Migration line: remove or move any extra key on a `semantic.source` or `semantic.sources` entry. Add that none of the repository's 125 source entries has one.
  - **Changed:** the examples now load sources through the contract.
  - Reference the follow-ups #189, #190 and #191 in one line.

- [ ] **Step 3: Bump the version**

Run: `sed -i '' 's/^version = "0.70.0"/version = "0.71.0"/' pyproject.toml && uv lock`
Expected: `git diff uv.lock` shows only the project's version line.

- [ ] **Step 4: Final verification**

Run: `uv run pytest -q && git add -A README.md CHANGELOG.md pyproject.toml uv.lock && prek run --all-files`
Expected: all tests pass and all hooks pass.

- [ ] **Step 5: Commit**

```bash
git commit -m "docs: pinned semantic sources; release 0.71.0"
```
