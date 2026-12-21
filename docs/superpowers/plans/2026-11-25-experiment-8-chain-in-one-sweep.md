# Experiment 8 (the chain in one sweep) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the three new arms, the arms at a higher tool-call cap and the analysis for experiment 8, register its predictions, and hand the user three sweeps to start.

**Architecture:** New arms are added to `dce/benchmarks/dabstep.py` beside the existing ones, which keep their prompts byte for byte. An arm can carry its own tool-call cap and request limit on `ArmSetup`, as experiment 6's arms carry a token budget; `run_task` reads them and every row records the limits in force. One analysis script, `analysis/chain.py`, grades the predictions with `dce.inference` and prints nothing unless the planned grid of rows is complete.

**Tech Stack:** Python via `uv run` (with `UV_FROZEN=1` in `experiments/dabstep-contract-eval`), pytest, pydantic-ai's `FunctionModel` for offline agent tests, prek for lint and types.

**Spec:** `docs/superpowers/specs/2026-11-24-experiment-8-chain-in-one-sweep-design.md`

All paths below are relative to `experiments/dabstep-contract-eval/` unless they start with `docs/` or `~`.

## Global Constraints

- Existing arms keep their names and prompts byte for byte. `contract/`, `DATA_NOTE`, `SUM_NOTE`, the scorer and the golds do not change.
- Tests first: each test is run and seen to fail before the code that passes it.
- `encoding="utf-8"` on every file read or write; no f-string without a variable; no emojis or Unicode symbols in scripts or tests.
- Linters through `prek run --files ...`, never a bare `ruff` or `ty`. No `--no-verify`.
- No AI attribution in any commit message, comment or document.
- No host, cluster or namespace name in any committed file. Job manifests live only in `~/data/dce-jobs`.
- Commits stay local. The user pushes tags and creates cluster jobs (`oc create`), always with `--context`.
- Blind rules from the spec: no result line of a sweep is read before its three repeats are archived and checksummed; health from row counts and sizes only; no transcript before the analysis is recorded in FINDINGS. The cap pilot is read for token counts and endings only.
- gpt-6-sol: $250 of actual spend is the ceiling. One job per repeat. The second starts only if three times the first's spend is under $250; the third only if the spend so far plus the dearer repeat is.
- Sweep B runs five arms on the 332 hard tasks; sweeps A and C run the 401 golded tasks.
- Verdicts use the end-to-end view; the official view is printed beside every number.
- A run that errors, overflows or gives no answer is wrong and stays in the denominator.

## Review Focus

- A run that ends with verdict `overflow` or `error`: it must count as zero correct and stay in the denominator of every share and contrast in `analysis/chain.py`.
- A sweep with a missing row, a repeated row or only two repeats: `chain.py` must print the roster problems and no number.
- A criterion with no positive denominator ((62) when `contract` does not beat `schema_only`; (65) when (60) fails): reported as not graded, never a division by zero or a verdict.
- A bound whose 90% upper end lies within `inf.TOLERANCE` of +5 points: it does not hold.
- (70S) when `contract_hollow` abstains on under 20% of hard-task runs, including on none: reported as "earlier figure not reproduced", with the difference and no verdict.

---

### Task 1: The emptied contract without its kept rule

**Files:**
- Modify: `dce/hollow.py`, `dce/frozen.py`, `dce/benchmarks/dabstep.py`
- Create (generated, committed): `contract_hollow_norule/contract.yml`, `contract_hollow_norule/semantic.yml`
- Test: `tests/test_hollow.py`, `tests/test_arms.py`

**Interfaces:**
- Produces: `hollow.KEPT_RULE = "use_declared_fee_definitions"`, `hollow.NORULE_DIR`, `hollow.build_norule(source_dir: Path = SOURCE_DIR, out_dir: Path = NORULE_DIR) -> Path`; `frozen.load_hollow_norule_contract() -> DataContract`, `frozen.hollow_norule_digest() -> str`; arm name `contract_hollow_norule` in `EXTRA_ARMS` and `GOVERNED_ARMS`.

- [ ] **Step 1: Write the failing tests**

In `tests/test_hollow.py`:

```python
def test_the_norule_contract_is_the_hollow_one_minus_exactly_the_kept_rule(tmp_path):
    hollow_dir = hollow.build(REAL, tmp_path / "h")
    norule_dir = hollow.build_norule(REAL, tmp_path / "n")
    h = yaml.safe_load((hollow_dir / "contract.yml").read_text(encoding="utf-8"))
    n = yaml.safe_load((norule_dir / "contract.yml").read_text(encoding="utf-8"))
    rules = h["semantic"]["rules"]
    assert [r["name"] for r in rules].count(hollow.KEPT_RULE) == 1
    h["semantic"]["rules"] = [r for r in rules if r["name"] != hollow.KEPT_RULE]
    assert n == h
    assert (norule_dir / "semantic.yml").read_text(encoding="utf-8") == (
        hollow_dir / "semantic.yml"
    ).read_text(encoding="utf-8")


def test_the_committed_norule_artifact_matches_the_generator(tmp_path):
    fresh = hollow.build_norule(REAL, tmp_path / "fresh")
    for name in ("contract.yml", "semantic.yml"):
        assert (hollow.NORULE_DIR / name).read_text(encoding="utf-8") == (
            fresh / name
        ).read_text(encoding="utf-8")
```

If the rules list sits under another key than `semantic.rules` in `contract_hollow/contract.yml`, use that key in both the test and the builder; the assertion that the name occurs exactly once stays.

In `tests/test_arms.py` (using the file's `db` fixture and `DOCS`):

```python
def test_the_norule_arm_never_shows_the_kept_rule(db):
    from dce.hollow import KEPT_RULE

    hollow_arm = build_arm("contract_hollow", db, DOCS)
    norule = build_arm("contract_hollow_norule", db, DOCS)
    try:
        assert KEPT_RULE in _everything_an_agent_can_read(hollow_arm)
        seen = _everything_an_agent_can_read(norule)
        assert KEPT_RULE not in seen
        assert "ad-hoc formula" not in seen
    finally:
        hollow_arm.close()
        norule.close()


def test_the_norule_arm_is_governed_and_carries_its_own_digest():
    assert "contract_hollow_norule" in GOVERNED_ARMS
    assert arm_digest("contract_hollow_norule") == hollow_norule_digest()
    assert arm_digest("contract_hollow_norule") != arm_digest("contract_hollow")
```

`_everything_an_agent_can_read(setup) -> str` is a test helper: the system prompt, plus the output of every tool of the arm that takes no argument or a domain or metric name, called once for each domain and each of the 14 metric names of the contract. The first assertion (the hollow arm does show the rule) proves the helper looks where the rule appears.

- [ ] **Step 2: Run them and see them fail**

Run: `UV_FROZEN=1 uv run pytest tests/test_hollow.py tests/test_arms.py -q`
Expected: the four new tests fail with `AttributeError` or `ValueError: unknown arm`.

- [ ] **Step 3: Implement**

`build_norule` calls the same two `_hollow_*` functions as `build`, then drops the rule named `KEPT_RULE`; it raises `ValueError` unless exactly one rule has that name. The contract's name stays as `build` writes it, so the two contracts differ only in the rule. The header comment says the file is generated by `dce/hollow.py`. Generate the committed directory with `uv run python -c "from dce import hollow; hollow.build_norule()"`. In `frozen.py` add the path, the cached loader and the digest, as for the hollow contract. In `dabstep.py` add the arm to `EXTRA_ARMS`, `GOVERNED_ARMS`, the loader map in `build_arm` and `arm_digest`, with a comment block in the style of the others.

- [ ] **Step 4: Run the tests and see them pass**

Run: `UV_FROZEN=1 uv run pytest tests/test_hollow.py tests/test_arms.py -q`
Expected: all pass.

- [ ] **Step 5: Commit**

`git add` the three modules, the two generated files and the two test files; message: "experiment 8: the emptied contract without its kept rule (contract_hollow_norule)".

---

### Task 2: The summing note alone, and a note that states nothing new

**Files:**
- Modify: `dce/benchmarks/dabstep.py`, `dce/arms.py` (re-export `NEUTRAL_NOTE`)
- Test: `tests/test_arms.py`

**Interfaces:**
- Produces: `NEUTRAL_NOTE` in `dce.benchmarks.dabstep`; arm names `manual_sum_only`, `manual_neutral` in `EXTRA_ARMS`.

The neutral note, three sentences copied word for word from the manual's account of a rule's fee (239 characters; `SUM_NOTE` has 238). The user sees this text before the run commit:

```python
NEUTRAL_NOTE = (
    "The fee then is provided by `fee = fixed_amount + rate * transaction_value "
    "/ 10000`. Fixed amount and transaction values are given in the same "
    "currency, typically euros. Fixed amount of the fee in euros per "
    "transaction, for the given rule."
)
```

- [ ] **Step 1: Write the failing tests**

```python
def test_manual_sum_only_is_the_manual_with_the_fee_note_and_no_data_note(db):
    manual = build_arm("manual_prompt", db, DOCS).system_prompt
    only = build_arm("manual_sum_only", db, DOCS).system_prompt
    assert only == manual + "\n\n## Fee note\n\n" + SUM_NOTE
    assert "## Data note" not in only


def test_manual_neutral_is_the_manual_with_the_neutral_note_under_the_fee_heading(db):
    manual = build_arm("manual_prompt", db, DOCS).system_prompt
    neutral = build_arm("manual_neutral", db, DOCS).system_prompt
    assert neutral == manual + "\n\n## Fee note\n\n" + NEUTRAL_NOTE


def test_the_neutral_note_matches_the_summing_note_in_length_and_restates_no_null_rule():
    assert abs(len(NEUTRAL_NOTE) - len(SUM_NOTE)) <= 0.1 * len(SUM_NOTE)
    assert "null" not in NEUTRAL_NOTE.lower()


@pytest.mark.skipif(not (CONTEXT_DIR / "manual.md").is_file(), reason="needs the data")
def test_every_sentence_of_the_neutral_note_is_in_the_manual():
    manual = (CONTEXT_DIR / "manual.md").read_text(encoding="utf-8")
    for sentence in (
        "The fee then is provided by `fee = fixed_amount + rate * transaction_value / 10000`.",
        "Fixed amount and transaction values are given in the same currency, typically euros.",
        "Fixed amount of the fee in euros per transaction, for the given rule.",
    ):
        assert sentence in manual
        assert sentence in NEUTRAL_NOTE


def test_the_earlier_manual_arms_are_unchanged(db):
    resolved = build_arm("manual_resolved", db, DOCS).system_prompt
    summed = build_arm("manual_summed", db, DOCS).system_prompt
    manual = build_arm("manual_prompt", db, DOCS).system_prompt
    assert resolved == manual + "\n\n## Data note\n\n" + DATA_NOTE
    assert summed == resolved + "\n\n## Fee note\n\n" + SUM_NOTE
```

Resolve `CONTEXT_DIR` against the experiment directory, as `tests/` does elsewhere for data files.

- [ ] **Step 2: Run and see them fail**

Run: `UV_FROZEN=1 uv run pytest tests/test_arms.py -q`
Expected: the first four fail (`unknown arm`, `ImportError`); the last passes already and guards the refactor.

- [ ] **Step 3: Implement** the two arms in the manual branch of `build_arm`, both over `_ungoverned_tools`, and add them to `EXTRA_ARMS` with a comment block each.

- [ ] **Step 4: Run and see them pass**, same command.

- [ ] **Step 5: Commit**: "experiment 8: manual_sum_only and manual_neutral".

---

### Task 3: A cap an arm carries, and the arms at the higher cap

**Files:**
- Modify: `dce/tools.py` (`ArmSetup`), `dce/agent.py` (`run_task`, the three row builders), `dce/benchmarks/dabstep.py`
- Test: `tests/test_agent.py`, `tests/test_arms.py`

**Interfaces:**
- Produces: `ArmSetup.max_tool_calls: int | None = None`, `ArmSetup.request_limit: int | None = None`; row key `tool_call_cap` on every row shape (beside the existing `request_limit` and `token_cap`); in `dabstep.py`: `HIGH_CAP = 80`, `HIGH_REQUEST_LIMIT = HIGH_CAP + 10`, `QWEN_WINDOW = 262_144`, `CAP_BASES = ("manual_prompt", "manual_resolved", "manual_summed", "contract")`, `CAP_ARMS = tuple(f"{b}_cap{HIGH_CAP}" for b in CAP_BASES)`, `cap_base(arm: str) -> str` (the arm itself when it has no cap suffix).
- The pilot (Task 6) may change `HIGH_CAP` to 60; names and limits follow from the constant.

- [ ] **Step 1: Write the failing tests**

In `tests/test_arms.py`:

```python
def test_a_cap_arm_is_its_base_arm_with_the_higher_limits(db):
    for base in CAP_BASES:
        low = build_arm(base, db, DOCS)
        high = build_arm(f"{base}_cap{HIGH_CAP}", db, DOCS)
        try:
            assert high.system_prompt == low.system_prompt
            assert [t.name for t in high.tools] == [t.name for t in low.tools]
            assert (high.max_tool_calls, high.request_limit) == (
                HIGH_CAP,
                HIGH_CAP + 10,
            )
            assert high.token_budget == (HIGH_CAP + 10) * QWEN_WINDOW
            assert (low.max_tool_calls, low.request_limit, low.token_budget) == (
                None,
            ) * 3
        finally:
            low.close()
            high.close()


def test_the_cap_arm_of_the_contract_is_governed_and_keeps_its_digest():
    arm = f"contract_cap{HIGH_CAP}"
    assert arm in GOVERNED_ARMS
    assert arm_digest(arm) == arm_digest("contract")
    assert cap_base(arm) == "contract" and cap_base("contract") == "contract"
```

In `tests/test_agent.py`, with the file's `_function_agent_factory` and `_bench` helpers and a fake arm whose `ArmSetup` carries the limits:

```python
def test_an_arm_with_its_own_cap_runs_to_that_cap_and_is_asked_once_more(tmp_path):
    # A model that calls a tool on every turn, in an arm allowed 80 calls.
    row = _run_looping_arm(tmp_path, max_tool_calls=80, request_limit=90)
    assert len(row["tool_calls"]) == 80
    assert row["forced_answer"] is True
    assert (row["tool_call_cap"], row["request_limit"]) == (80, 90)


def test_an_arm_without_its_own_cap_keeps_forty(tmp_path):
    row = _run_looping_arm(tmp_path, max_tool_calls=None, request_limit=None)
    assert len(row["tool_calls"]) == MAX_TOOL_CALLS
    assert (row["tool_call_cap"], row["request_limit"]) == (
        MAX_TOOL_CALLS,
        REQUEST_LIMIT,
    )


def test_the_token_guard_of_a_cap_arm_does_not_end_the_run_first(tmp_path):
    # 200,000 input tokens a request: 80 requests exceed TOKEN_BUDGET many
    # times over and stay under 90 windows.
    row = _run_looping_arm(
        tmp_path,
        max_tool_calls=80,
        request_limit=90,
        token_budget=90 * 262_144,
        input_tokens_per_request=200_000,
    )
    assert len(row["tool_calls"]) == 80
    assert row["token_cap"] == 90 * 262_144


def test_a_window_overflow_in_a_cap_arm_is_overflow_and_is_not_asked_again(tmp_path):
    row = _run_overflowing_arm(
        tmp_path, max_tool_calls=80, request_limit=90, at_call=55
    )
    assert row["verdict"] == "overflow"
    assert row["forced_answer"] is False
```

`_run_looping_arm` and `_run_overflowing_arm` are new helpers in the test file. The overflow helper raises, at the given call, the provider error that `agent._is_context_overflow` recognises (reuse the fixture of the existing overflow test).

- [ ] **Step 2: Run and see them fail**

Run: `UV_FROZEN=1 uv run pytest tests/test_agent.py tests/test_arms.py -q`
Expected: the six new tests fail (`unknown arm`, `KeyError: 'tool_call_cap'`, `TypeError` on the new `ArmSetup` fields).

- [ ] **Step 3: Implement**

`run_task`: the cap in force is `setup.max_tool_calls or max_tool_calls`, the request limit `setup.request_limit or REQUEST_LIMIT`; both go into `UsageLimits`, the agent factory's `retries`, and the row. Add `tool_call_cap` to `build_result_row` and to the two fallback row shapes. `build_arm`: an arm in `CAP_ARMS` is `dataclasses.replace(build_arm(cap_base(arm), ...), max_tool_calls=HIGH_CAP, request_limit=HIGH_REQUEST_LIMIT, token_budget=HIGH_REQUEST_LIMIT * QWEN_WINDOW)`. Add `CAP_ARMS` to `EXTRA_ARMS`, the contract's cap arm to `GOVERNED_ARMS`; `arm_digest` resolves through `cap_base`.

- [ ] **Step 4: Run the whole suite** (rows gained a key; older tests may list row keys)

Run: `UV_FROZEN=1 uv run pytest -q 2>&1 | tee /tmp/exp8-task3.log | tail -5`
Expected: all pass.

- [ ] **Step 5: Commit**: "experiment 8: an arm can carry its tool-call cap; four arms at 80 calls".

---

### Task 3b: A level filter, for the sweep on the hard tasks

**Files:**
- Modify: `dce/benchmarks/dabstep.py` (`add_arguments`, `from_args`, `from_files`)
- Test: `tests/test_dabstep.py`

**Interfaces:**
- Produces: the DABStep flag `--level {easy,hard}` (default: every level) and `DABStep.from_files(..., level: str | None = None)`, which keeps the tasks of that level before `select_tasks` applies.

- [ ] **Step 1: Write the failing tests**

```python
def test_a_level_filter_keeps_only_that_levels_tasks(tmp_path):
    bench = _bench_from(
        tmp_path, tasks=[_task("1", "easy"), _task("2", "hard")], level="hard"
    )
    assert [t.task_id for t in bench.tasks()] == ["2"]


def test_without_a_level_every_task_runs(tmp_path):
    bench = _bench_from(
        tmp_path, tasks=[_task("1", "easy"), _task("2", "hard")], level=None
    )
    assert [t.task_id for t in bench.tasks()] == ["1", "2"]


def test_an_unknown_level_is_refused_by_the_parser(): ...
```

Use the test file's existing way of building a `DABStep` from small files; `_bench_from` and `_task` stand for it.

- [ ] **Step 2: Run and see them fail**: `UV_FROZEN=1 uv run pytest tests/test_dabstep.py -q` (unexpected keyword `level`).
- [ ] **Step 3: Implement** the flag and the filter.
- [ ] **Step 4: Run and see them pass**, then check the count on the real files: `--level hard` with the golds selects 332 tasks.
- [ ] **Step 5: Commit**: "experiment 8: a level filter for DABStep sweeps".

---

### Task 4: `analysis/chain.py`, the registered verdicts

**Files:**
- Create: `analysis/chain.py`
- Test: `tests/test_chain.py`

**Interfaces:**
- Consumes: `dce.inference` (`contrast`, `task_differences`, `holm`, `BOUND`, `TOLERANCE`), `hard_split.parts`, `hard_split.abstained`, `exact_match.VIEWS` and `scores_from`, `templates` for shapes, the rule-matching ratings as `hard_split` loads them.
- Produces:
  - `SWEEPS: dict[str, Sweep]` with `Sweep(model, pattern, arms)`: `"A"` (`exp8-luna-r{}.jsonl`, the 12 arms), `"B"` (`exp8-sol-r{}.jsonl`, the 5 arms `schema_only`, `contract_hollow`, `contract_hollow_norule`, `contract_plain_text`, `contract_plain`; `tasks=332`, the others 401), `"C"` (`exp8-qwen-r{}.jsonl`, the 4 bases and their cap arms).
  - `DIRECTIONAL: dict[str, dict[str, tuple[str, str, str]]]`, sweep -> label -> `(a, b, part)`: A holds `"60"`, `"61"`, `"63"`, `"64"`, `"66"`; C holds `"71Q"`, `"72Q"`; parts are `"hard"`, `"rule-matching"`, `"other hard"`.
  - `roster_problems(repeats, *, arms, rated, hard, shapes, tasks) -> list[str]`: every task once per arm per repeat; `tasks` tasks in all (401, or 332 in sweep B, where none may be easy); 199 rule-matching in 25 shapes; 133 other hard in 13 shapes.
  - `directional(score, sweep, parts, shapes) -> dict[str, dict]`: per label the `Contrast`, the unadjusted p, the Holm p over the sweep's family, `holds` (estimate above zero and Holm p below 0.05) and `reading` (`"holds"`, `"not detectable over shapes"`, `"reversed"`).
  - `criterion(score, num: tuple[str, str], den: tuple[str, str], tasks, *, runs=3) -> Fraction | None`: run-count difference of `num` over that of `den`; `None` unless the denominator is positive. (62) holds when it is below 1/2, (65) when above 1/2 and (60) holds.
  - `bound(score, a, b, tasks, shapes) -> dict`: the `Contrast` and `holds = ci90[1] < inf.BOUND - inf.TOLERANCE`.
  - `abstention(repeats, tasks, shapes) -> dict`: the shares of hard-task runs answering "Not Applicable" in `contract_hollow` and `contract_hollow_norule`, the engine's contrast on that indicator (norule minus hollow), `reproduced = hollow share >= 0.20`, and `holds` (`None` when not reproduced; else estimate below zero, p below 0.05 and the norule share at most half the hollow share).

- [ ] **Step 1: Write the failing tests** in `tests/test_chain.py`, on small synthetic scores (two or three shapes of a few tasks), one behaviour each:

```python
def test_a_complete_grid_has_no_roster_problem_and_a_missing_row_is_named(): ...
def test_a_sweep_with_two_repeats_is_a_roster_problem(): ...
def test_sweep_b_expects_the_332_hard_tasks_and_names_an_easy_one(): ...
def test_an_overflow_row_counts_as_wrong_and_stays_in_the_denominator(): ...
def test_a_directional_prediction_holds_only_under_holm():
    ...
    # five contrasts with unadjusted p just under 0.05: none holds after Holm


def test_a_directional_miss_reads_not_detectable_or_reversed_by_its_sign(): ...
def test_a_criterion_is_an_exact_fraction_of_run_counts():
    ...
    # hollow - schema = 3 runs, contract - schema = 12 runs -> Fraction(1, 4)


def test_a_criterion_without_a_positive_denominator_is_not_graded(): ...
def test_sixty_five_is_not_graded_when_sixty_fails(): ...
def test_a_bound_holds_when_the_upper_end_is_below_five_points(): ...
def test_an_upper_end_within_tolerance_of_the_bound_does_not_hold(): ...
def test_abstention_needs_a_fall_a_small_p_and_a_halving(): ...
def test_abstention_under_twenty_percent_in_the_hollow_arm_is_not_reproduced():
    ...
    # also with zero abstentions in both arms: holds is None, nothing raises


def test_the_registered_contrasts_are_the_specs():
    assert ch.DIRECTIONAL["A"] == {
        "60": ("contract", "manual_prompt", "hard"),
        "61": ("contract", "contract_hollow", "hard"),
        "63": ("manual_resolved", "manual_prompt", "other hard"),
        "64": ("manual_summed", "manual_resolved", "rule-matching"),
        "66": ("contract_plain_text", "contract_text", "rule-matching"),
    }
    assert ch.DIRECTIONAL["C"] == {
        "71Q": ("manual_summed_cap80", "manual_resolved_cap80", "rule-matching"),
        "72Q": ("contract_cap80", "manual_prompt_cap80", "hard"),
    }
```

Build the cap arm names in `chain.py` from `dabstep.HIGH_CAP`, and compare against it in the test, so a pilot that lowers the cap moves both.

- [ ] **Step 2: Run and see them fail**

Run: `UV_FROZEN=1 uv run pytest tests/test_chain.py -q`
Expected: collection error, no module `chain`.

- [ ] **Step 3: Implement** the functions above. The module docstring states the predictions, that end-to-end decides and that the script prints nothing for a sweep whose roster is incomplete.

- [ ] **Step 4: Run and see them pass**, same command.

- [ ] **Step 5: Commit**: "experiment 8: the analysis of the registered predictions (chain.py)".

---

### Task 5: `analysis/chain.py`, the estimates without a verdict and the report

**Files:**
- Modify: `analysis/chain.py`
- Test: `tests/test_chain.py`

**Interfaces:**
- Consumes: Task 4's functions.
- Produces:
  - `SIMPLE_EFFECTS`: the four simple effects of the two-by-two design (`manual_resolved` - `manual_prompt`, `manual_summed` - `manual_sum_only`, `manual_sum_only` - `manual_prompt`, `manual_summed` - `manual_resolved`) and `manual_sum_only` - `manual_neutral`, each printed on each part.
  - `interaction(score, part_tasks, shapes) -> inf.Contrast`: task differences of (`manual_summed` - `manual_resolved`) - (`manual_sum_only` - `manual_prompt`).
  - `unread(tasks, shapes) -> set[str]`: the rule-matching tasks outside the question shapes of the failures read before the summing note was written, taken from `analysis/heldout_note.py`; (64) is printed again on them, without a verdict.
  - `own_part(score, note: tuple[str, str], own, other, shapes_own, shapes_other) -> dict`: the note's lift on its part minus its lift on the other, with a percentile interval from resampling shapes within each part (10,000 resamples, seed 2026).
  - `leave_one_shape_out(diffs, shapes) -> dict[str, float]` (shape -> estimate without it) and `per_repeat(repeats, a, b, tasks) -> list[float]`.
  - `cap_effects(score, parts, shapes) -> dict`: each base arm at the higher cap minus at 40; the lead and the second note's lift at the higher cap minus the same at 40; `largely_the_cap(at_high, at_low) = at_low > 0 and at_high < at_low / 2`.
  - `endings(repeats, arms, tasks) -> dict[arm, dict]`: shares of runs with `forced_answer`, `hit_limit`, `overflow`, and answering "Not Applicable".
  - `recovered_from_abstention(repeats, tasks) -> dict`: of the runs `contract_hollow` abstains on, how many `contract_hollow_norule` gets right, abstains on again, or gets wrong some other way (paired by task and repeat).
  - `report(results: Path, sweep: str) -> None` and `main()` with `--sweep A B C` and `--pilot FILE`.
  - `--pilot FILE` prints, per arm, only: runs, counts by ending, and the median and maximum of `turns` and `input_tokens`; and whether more than 10% of the runs overflowed. It prints no answer, verdict or accuracy.

- [ ] **Step 1: Write the failing tests**

```python
def test_the_interaction_is_zero_when_the_notes_add_up(): ...
def test_the_own_part_difference_is_positive_when_a_note_lifts_only_its_part(): ...
def test_leaving_out_the_one_shape_that_moves_gives_zero(): ...
def test_an_effect_is_largely_the_cap_only_under_half_its_size_at_forty():
    ...
    # 0.10 at 80 against 0.30 at 40 -> True; 0.20 against 0.30 -> False; nothing at 40 -> False


def test_endings_are_shares_of_all_runs_of_the_arm(): ...
def test_runs_recovered_from_abstention_are_paired_by_task_and_repeat(): ...
def test_the_report_prints_only_the_problems_for_an_incomplete_sweep(
    tmp_path, capsys
): ...
def test_the_pilot_view_prints_endings_and_tokens_and_no_verdict(tmp_path, capsys):
    ...
    out = capsys.readouterr().out
    assert "overflow" in out and "input_tokens" in out
    assert "correct" not in out and "accuracy" not in out
```

- [ ] **Step 2: Run and see them fail**; **Step 3: Implement**; **Step 4: Run and see them pass**

Run: `UV_FROZEN=1 uv run pytest tests/test_chain.py -q`

The report, per sweep: the roster line; accuracy by arm on the three parts and all 401 in both views; the directional table (estimate, 90% and 95% intervals, shape p, Holm p, verdict, reading), each contrast also per repeat and with each shape left out; criteria; bounds; the estimates listed in the spec for that sweep; endings by arm; and, for each contrast an earlier block of `hard_split.BLOCKS` also has, the earlier estimate beside the new one, labelled descriptive.

- [ ] **Step 5: Run the suite and the linters, then commit**

Run: `UV_FROZEN=1 uv run pytest -q 2>&1 | tail -3` and `prek run --files experiments/dabstep-contract-eval/analysis/chain.py experiments/dabstep-contract-eval/tests/test_chain.py`
Commit: "experiment 8: estimates, the cap panel and the report".

---

### Task 6: Smokes and the cap pilot

No result of a smoke or of the pilot enters a test. Rows go to `results/exp8-smoke-<model>.jsonl` and `results/exp8-pilot-qwen.jsonl`.

- [ ] **Step 1: Smoke gpt-6-luna and gpt-6-sol locally**, six tasks, every arm of the sweep:

```bash
UV_FROZEN=1 uv run python -m dce.runner --n 6 --models gpt-6-luna \
  --arms schema_only contract_hollow contract_hollow_norule manual_prompt \
         manual_resolved manual_sum_only manual_neutral manual_summed \
         contract contract_text contract_plain_text contract_plain \
  --max-spend 30 --out results/exp8-smoke-luna.jsonl
```

and the same for `gpt-6-sol` with sweep B's five arms, `--level hard` and `--max-spend` set from the ledger's reserve for five arms. Expected: 72 and 30 rows, no `error` or `construction_error` verdict, `tool_call_cap` 40 on every row. Read only verdict classes and counts.

- [ ] **Step 2: Choose the pilot tasks.** From `results/exp5-qwen-r{1,2,3}.jsonl`, the rule-matching tasks whose `manual_resolved` run has `forced_answer` in all three repeats, sorted by task id, the first ten. Write them as a tasks file beside the manifest (`~/data/dce-jobs/staging/exp8-pilot-tasks.json`) for the runner's `--tasks`.

- [ ] **Step 3: Qwen smoke and pilot as one cluster job** (manifest `~/data/dce-jobs/job-dabstep-exp8-pilot.yaml`, copied from `job-dabstep-exp5g.yaml`; traces on the PVC, not in the pod's `/tmp`): six tasks on the eight arms of sweep C, then the ten pilot tasks on the four cap arms. The user creates the job.

- [ ] **Step 4: Read the pilot** with `uv run python analysis/chain.py --pilot results/exp8-pilot-qwen.jsonl`. If more than 10% of its 40 runs overflowed, set `HIGH_CAP = 60` in `dabstep.py`, rerun the suite, and commit that change with the pilot's counts in the message. Either way the run commit records the number.

---

### Task 7: The run commit

**Files:**
- Modify: `FINDINGS.md` (a new section "The chain in one sweep: predictions (60)-(72Q)"), `results/README.md` if it lists file patterns

- [ ] **Step 1: Show the user `NEUTRAL_NOTE`** as it stands in the code and wait for their word on it.

- [ ] **Step 2: Write the FINDINGS section**: the three sweeps with arm lists and file patterns; predictions (60) to (72Q) word for word from the spec; the verdict rules; the list of estimates without a verdict; "How the outcomes read" in full; the neutral note's text; the higher cap and the pilot's counts; the known weak spot of (63); the blind rules. No result.

- [ ] **Step 3: Verify, commit, tag**

Run: `UV_FROZEN=1 uv run pytest -q 2>&1 | tail -3`; `prek run --all-files`; a `git grep -n -i -E` for the internal-name pattern over `experiments` and `docs` must print nothing (the pattern is not written here, so that this file does not contain the names).
Commit: "experiment 8 run commit: predictions (60)-(72Q)". Tag locally: `git tag exp8-run`. The user pushes the tag before any job starts.

---

### Task 8: Jobs, order and copy-down

All manifests in `~/data/dce-jobs`, copied from `job-dabstep-exp5g.yaml`, the tree on the PVC checked out at the tag, traces written to the PVC.

- [ ] **Step 1: Sweep A**, `job-dabstep-exp8-luna.yaml`: gpt-6-luna, the 12 arms, repeats 1 to 3 in order, `--retry-pass`, outputs `exp8-luna-r{i}.jsonl`.
- [ ] **Step 2: Sweep B**, three manifests `job-dabstep-exp8-sol-r{1,2,3}.yaml`, one repeat each, the 5 arms, `--level hard`, `--max-spend` sized off the ledger's reserve for five arms at the chosen workers. After repeat 1 is archived, read its spend total (not a result line) and apply the rule in Global Constraints before the user creates repeat 2; the same before repeat 3.
- [ ] **Step 3: Sweep C**, `job-dabstep-exp8-qwen.yaml`: qwen3.8-27b, the four bases and their cap arms together, repeats 1 to 3 in order. Sweeps A and B can run beside it.
- [ ] **Step 4: Each manifest records** the endpoint's reported model build and the reasoning effort in the job log at start.
- [ ] **Step 5: Copy-down** with `~/data/dce-jobs/copydown.sh` extended to the `exp8-*` files, to `~/data/dce-held-results/exp8/`, sha256-verified; PVC copies of traces deleted only after the user's OK. Health checks read row counts and file sizes only.
- [ ] **Step 6: After a sweep's three repeats are archived and checksummed**: copy its rows into `results/`, run `uv run python analysis/chain.py --sweep <A|B|C>`, record the output in FINDINGS under the registration, and only then open any transcript.

The paper changes listed in the spec ("Paper") are a separate piece of work after the results.
