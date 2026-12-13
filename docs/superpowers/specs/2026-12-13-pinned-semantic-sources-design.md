# Pinned semantic sources: design

Short design (small change). Target release: v0.71.0.

## Intent

At Infineon, a data product team publishes its semantic layer as Ossie documents
in its own GitLab repo, and a division overlays its policy through
`semantic.sources`. The division's agent loads the contract YAML at startup.
Today nothing ties the local Ossie file to the version the division reviewed. A
changed file silently shifts the agent's semantics. The data product team also
can't tell which overlays build on which of its releases.

A pin records which published version a source entry is built on and fails
closed when the local file differs from it. Because the pin is plain text in
the division's YAML, the data product team can find downstream overlays by
searching GitLab for its repo URL. That impact analysis is the first real
consumer of contract provenance (see the ARD notes). Publishing provenance in
ARD format comes later.

## Goals

- A source entry can declare `digest: "sha256:<hex>"`. Every load hashes the
  local file and refuses a mismatch.
- A source entry can declare `origin`: free text, by convention the GitLab URL
  of the file at the release tag. It is informational and searchable, and the
  library never fetches it.
- Upgrading to a new upstream release is a deliberate, reviewed edit of the
  YAML (new `origin` tag and new `digest`).
- Every published contract digest is unchanged. Existing contracts load as
  before, except one with an unknown key in a source entry (see Schema).

## Non-goals

- Fetching from GitLab, or any network access by the library. Putting the file
  on disk stays with the deployer's CI or checkout step.
- A lock file or a CLI to compute or bump pins (Approach C, below; it can be
  layered on later).
- Carrying `origin` and `digest` through `freeze_semantic_source()` as
  provenance, and emitting ai-catalog Provenance Links (`derivedFrom`,
  `sourceId`, `sourceDigest`). Deferred until the division deploys frozen
  artifacts or ARD's format settles (ard-spec#117).
- Signature verification. The digest proves the content is the reviewed
  content, not who published it.

## Anti-goals

- A pin that looks enforced but isn't: a `digest` that some load path skips.
- Moving any existing published contract digest.

## Approaches

- **A. Pin fields on the source entry (chosen).** Add `digest` and `origin` to
  `SemanticSource`, verified wherever a file is loaded. This is the smallest
  change. The library stays offline, and the pin lives in the one file the
  agent reads.
- **B. The library fetches from GitLab.** Rejected: every agent startup would
  need a GitLab token and network access, and a GitLab outage would take the
  agent down.
- **C. A separate lock file written by a command.** Deferred: it only pays off
  with many pinned sources, it adds a second file to keep in sync, and it can
  sit on top of A later.

## Design

**Schema (`core/schema.py`, `SemanticSource`).**
- `digest: str | None`, validated as `sha256:` followed by 64 hex
  characters, in any case, normalized to lowercase. Windows `Get-FileHash`
  prints uppercase. Only sha256 is accepted for now; the prefix leaves room for
  more algorithms and matches `contract_digest` and ai-catalog's
  `sourceDigest`.
- `origin: str | None`, free text.
- `digest` requires `path`, and `digest` together with `inline` is a load
  error, since an inline snapshot wins and the pin could never be checked.
- `origin` alone is allowed: it's a label and claims no pin.
- **Unknown keys are a load error** (`extra="forbid"`, decided by Qing
  2026-12-13). Today a typo like `digets:` is dropped silently and the pin
  vanishes. This is the same treatment three other contract models in
  `schema.py` already get. It applies to the entry's own keys, in both
  `source` and `sources`, inline entries included, and not to keys inside an
  `inline` payload. None of the repo's 125 source entries has an unknown key.
  The CHANGELOG calls out the stricter loading as a behavior change, with a
  migration line: remove or move any extra key on a source entry.

**Verification (`core/contract.py`, `_load_semantic_source_from_file`).** This is
the single place every load the contract drives goes through: a single
`source`, each `semantic.sources` entry, freezing, and the default source of
`create_tools`, `to_system_prompt` and `check_drift`. The review confirmed this,
and confirmed that each loader reads exactly one file with
`Path(path).read_text()`.

- **Read once, hash and parse the same bytes.** For a pinned entry, read the
  file's bytes once, inside the same `try` that wraps `loader_cls(path, ...)`
  (`contract.py:348-363`). Hash those bytes, decode them as UTF-8, and hand the
  text to the loader. Each loader gets a private `_text` keyword (the pattern of
  YamlSource's `_layered`) that replaces its own `Path(path).read_text()`; `path`
  still names the file in messages. Reading twice would let a file replaced
  between the reads, for example by an atomic rename during a deploy, pass the
  check with the old content while the new content is parsed. Unpinned entries
  keep today's code path unchanged.
- **Errors:** a missing, unreadable or directory path keeps the existing
  "unavailable" handling and wording, and is never reported as a mismatch.
  Bytes that are not valid UTF-8 are a load error naming the entry.
- **What is hashed:** the file's bytes with CRLF, then any remaining lone CR,
  replaced by LF; every other byte is kept. This matches what universal-newline
  reading gives the loaders today, so line endings never change what the agent
  sees. Normalizing keeps a Windows checkout with `core.autocrlf=true` from
  failing closed against a digest computed on Linux or from the GitLab blob.
  Any other byte change still fails.
- **On a mismatch:** raise `SemanticSourceUnavailableError` with the entry
  label, the expected and actual digests, and the `origin` when set. The
  message says the file differs from the pinned release, so the reader either
  restores the file or reviews the change and updates the pin.
- **Helper:** a public `semantic_source_digest(path) -> str`, exported from the
  package root, returns the digest exactly as the check computes it
  (normalized, prefixed, lowercase). Verification calls the same function body,
  so the two can't drift. A relative `path` is resolved against the working
  directory, and file errors propagate as the usual `OSError`; it is an
  authoring tool, not a load. Authors use it to write or bump a pin, so there's
  no `shasum`, case or line-ending pitfall. It is the only new public API.

**Boundary: caller-supplied sources are not checked.** `create_tools`,
`Validator`, `to_system_prompt`, `check_drift`, `validate_examples` and the
framework adapters accept a source object built by the caller. The library
can't check a pin on a source it didn't load. The README states that a pinned
contract is loaded with `dc.load_semantic_source()` (or the defaults that call
it), and the result passed on. There's no runtime warning, because passing a
source that came from `load_semantic_source()` is the documented pattern and
would trip a warning falsely.

The README says how each entry point behaves. With its `semantic_source`
argument left out, `create_tools`, `to_system_prompt` and `check_schema_drift`
load from the contract and so check the pin. `to_system_prompt(None)` renders
without semantics. `Validator` and `validate_examples` load nothing unless
given a source. An adapter handed prebuilt tools never loads.

The shipped examples that build their own `YamlSource` move to
`dc.load_semantic_source()`, so users copy the checked pattern:
`examples/growth_agent/agent.py`, `examples/ops_agent/agent.py`, the
revenue_agent scripts (`check_drift`, `check_sensitivity`, `verify_examples`,
`evaluate_conformance`), and the README snippet at README.md:1749.

**Freezing.** It verifies through the same path. Then, for a single source, it
clears `digest` and `origin` along with `path` and `dialect`. This is required,
not tidying: freezing mutates without validation, and a kept `digest` beside
`inline` would fail the new validators when the frozen contract is loaded again.
Layered `sources` are cleared as a whole already. As before, calling
`contract_digest()` on a live contract freezes it in place, which now also
consumes its pin in memory; the README says so where it already describes
freezing.

**Digest stability (`ard.py`, `_CANONICAL_EXCLUDE`).** Add `digest` and
`origin` to the `semantic.source` exclusions. Otherwise their `null` values
would serialize and move every existing digest, the same reason `dialect` and
`name` are excluded.

**Docs.**
- README "Layered sources": a pinned Ossie entry example, computing the digest
  with `semantic_source_digest`, the upgrade workflow, the GitLab-search impact
  analysis, the caller-supplied-source boundary, and a version floor: pin
  `agentic-data-contracts>=0.71.0`. Older versions ignore `digest` without a
  word, the same callout README.md:1080 makes for `sources`.
- Add `digest` and `origin` to the settings list at README.md:1034 and the
  digest-exclusion list at README.md:1078.
- A CHANGELOG entry and the version bump to 0.71.0.

**Calls I made (open to correction).**
- Line endings are normalized before hashing (see Verification), rather than
  hashing exact bytes and documenting `.gitattributes`.
- The mismatch raises the existing `SemanticSourceUnavailableError` rather than
  a new exception type: the message, not the class, tells the reader what to
  do.
- The field name is `digest` (with an algorithm prefix), not `sha256`.
- Pins work on every file-backed source type, not only `ossie`. It costs
  nothing.
- A pinned file is decoded as UTF-8. YAML and JSON are UTF-8 by default, and
  the locale default the loaders use today would make a pin's meaning depend on
  the machine. Unpinned loads keep the locale default; making all loads UTF-8 is
  a follow-up.
- Mutating a validated contract in code, such as setting `inline` on a pinned
  source, isn't guarded at load time. The pin guards against file drift, not
  against the contract's owner editing it in memory, who could equally delete
  the pin.
- No runtime warning when a caller supplies its own source (see Boundary).

## Tests (TDD, `tests/test_core/`)

Use a fresh contract instance for every digest comparison, since freezing
mutates.

- Matching digest loads; mismatch raises and names the entry, both digests and
  `origin`. Cover the single source and a layered entry.
- Schema: a malformed digest, a non-sha256 prefix, `digest` without `path`,
  `digest` with `inline`, and an unknown key (`digets`) on a single source and
  on a layered entry are rejected; `origin` alone is accepted.
- Freezing a pinned source verifies it (mismatch raises), clears both fields,
  and the frozen contract round-trips through `model_dump` and loads again.
- A pinned file replaced between read and parse can't happen by construction.
  Test that the loader is handed the bytes that were hashed: patch the file
  read to return pinned bytes, and assert the parsed semantics come from them
  even if the file on disk changes afterwards.
- Missing file with a `digest` set raises the existing "unavailable" error,
  not a mismatch; non-UTF-8 bytes raise a load error naming the entry.
- One hard-coded expected digest, computed independently, matches LF, CRLF,
  lone-CR and mixed copies of the same file; uppercase hex is accepted;
  `semantic_source_digest` agrees with the check.
- A dump of the unfrozen contract keeps both fields and rehydrates to a
  contract that still rejects changed content.
- A layered pinned contract freezes, dumps and loads again.
- A mismatch surfaces through `contract_canonical_bytes()` (fails closed);
  `check_schema_drift` returns an unchecked report with `ok == False` rather
  than raising; `create_tools()` and `to_system_prompt()` with default
  arguments raise.
- A relative pinned path resolves against the contract's directory when the
  process runs elsewhere.
- A pinned single-Ossie source (no `expected_extras`) freezes and its
  rehydrated contract loads.
- Valid inline extras still survive the `extra="forbid"` change.
- Changing the parsed semantics, with the pin updated to match, still changes
  the ARD digest.
- Digest stability, next to `test_dialect_is_not_digest_bearing`
  (`tests/test_ard/test_catalog_entry.py`): setting a real digest on the
  path-based fixture leaves `_PINNED_ROUNDTRIP_DIGEST` unchanged, and
  a pinned contract's frozen digest equals the same contract's frozen digest
  without the pin.

## Review

The design had two independent reviews on 2026-12-13: a builder check and an
adversarial pass against the code. The adversarial pass confirmed, by running
it, that adding both fields with the exclusion leaves all 123 loadable contract
digests in the repo byte-identical, the frozen DABStep artifacts included. The
full suite passed on the patched copy. Its findings are folded in above.

A third review, by Codex CLI with gpt-6.2-sol, on 2026-12-13 led to read-once
hashing, migrating the examples, the per-API boundary note, and the added tests.
Not taken from it: a load-time recheck for in-memory mutation (see Calls).

## Follow-ups (separate issues, not this release)

- #189. An existing freeze bug, independent of pins: a single `ossie` source with
  `expected_extras: []` is loaded with the policy ignored (with a warning), but
  freezing keeps it, so the frozen YAML enforces it and rejects the
  `ossie_ai_context` / `ossie_custom_extensions` sections. The layered path
  already handles this.
- #190. `SemanticConfig` still drops unknown keys, so a typo like `semantic.soruces`
  loses every layered source silently.
- #191. Loaders decode with the locale default; make all loads UTF-8.

## Left to the builder

- Exact error wording, test fixture layout, and README placement within
  "Layered sources".
