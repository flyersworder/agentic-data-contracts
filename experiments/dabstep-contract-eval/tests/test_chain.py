"""Experiment 8's analysis (`analysis/chain.py`), on synthetic rows."""

import sys
from fractions import Fraction
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "analysis"))

import chain as ch  # noqa: E402
from dce import inference as inf  # noqa: E402
from dce.benchmarks.dabstep import CAP_ARMS, CAP_BASES, HIGH_CAP  # noqa: E402


def _row(
    task: str,
    arm: str,
    *,
    correct: bool = False,
    verdict: str | None = None,
    answer: str | None = None,
    forced: bool = False,
    level: str = "hard",
) -> dict:
    return {
        "task_id": task,
        "arm": arm,
        "model": "m",
        "level": level,
        "verdict": verdict or ("correct" if correct else "incorrect"),
        "answer": answer if answer is not None else ("1" if correct else "2"),
        "gold": "1",
        "forced_answer": forced,
    }


def _parts(shapes_per_part: int) -> tuple[dict[str, set[str]], dict[str, str]]:
    """Rule-matching tasks r0.. and other hard tasks o0.., one task a shape."""
    rm = {f"r{i}" for i in range(shapes_per_part)}
    other = {f"o{i}" for i in range(shapes_per_part)}
    sets = {"rule-matching": rm, "other hard": other, "hard": rm | other}
    return sets, {t: t for t in rm | other}


def _every_step_holds(sets: dict[str, set[str]]) -> dict[str, dict[str, int]]:
    """Scores (correct runs of 3) in which each of sweep A's five directional
    contrasts is a clean sweep on its part."""
    rm, other, hard = sets["rule-matching"], sets["other hard"], sets["hard"]
    zero = dict.fromkeys(hard, 0)
    return {
        "schema_only": dict(zero),
        "contract_hollow": dict(zero),
        "manual_prompt": dict(zero),
        "manual_resolved": {**zero, **dict.fromkeys(other, 3)},
        "manual_summed": dict.fromkeys(hard, 3),
        "contract": dict.fromkeys(hard, 3),
        "contract_text": {**zero, **dict.fromkeys(other, 3)},
        "contract_plain_text": dict.fromkeys(hard, 3),
        "contract_plain": dict.fromkeys(hard, 3),
        "manual_neutral": dict(zero),
        "manual_sum_only": {**zero, **dict.fromkeys(rm, 3)},
        "contract_hollow_norule": dict(zero),
    }


# ── what is registered ───────────────────────────────────────────────────────


def test_the_registered_contrasts_are_the_specs():
    cap = f"_cap{HIGH_CAP}"
    assert ch.DIRECTIONAL["A"] == {
        "60": ("contract", "manual_prompt", "hard"),
        "61": ("contract", "contract_hollow", "hard"),
        "63": ("manual_resolved", "manual_prompt", "other hard"),
        "64": ("manual_summed", "manual_resolved", "rule-matching"),
        "66": ("contract_plain_text", "contract_text", "rule-matching"),
    }
    assert ch.DIRECTIONAL["C"] == {
        "71Q": (f"manual_summed{cap}", f"manual_resolved{cap}", "rule-matching"),
        "72Q": (f"contract{cap}", f"manual_prompt{cap}", "hard"),
    }
    assert "B" not in ch.DIRECTIONAL
    assert ch.BOUNDS == {
        "A": {
            "67": ("contract_plain", "contract_plain_text", "rule-matching"),
            "68": ("manual_neutral", "manual_prompt", "hard"),
        },
        "B": {"69S": ("contract_plain", "contract_plain_text", "rule-matching")},
    }


def test_the_sweeps_are_the_specs():
    a, b, c = ch.SWEEPS["A"], ch.SWEEPS["B"], ch.SWEEPS["C"]
    assert (a.model, a.pattern, a.tasks) == ("gpt-6-luna", "exp8-luna-r{}.jsonl", 401)
    assert set(a.arms) == {
        "schema_only",
        "contract_hollow",
        "contract_hollow_norule",
        "manual_prompt",
        "manual_resolved",
        "manual_sum_only",
        "manual_neutral",
        "manual_summed",
        "contract",
        "contract_text",
        "contract_plain_text",
        "contract_plain",
    }
    assert (b.model, b.pattern, b.tasks) == ("gpt-6-sol", "exp8-sol-r{}.jsonl", 332)
    assert set(b.arms) == {
        "schema_only",
        "contract_hollow",
        "contract_hollow_norule",
        "contract_plain_text",
        "contract_plain",
    }
    assert (c.model, c.pattern, c.tasks) == ("qwen3.8-27b", "exp8-qwen-r{}.jsonl", 401)
    assert c.arms == (*CAP_BASES, *CAP_ARMS)


# ── the roster ───────────────────────────────────────────────────────────────


def _grid(tasks, arms, repeats=3, level=None):
    level = level or {}
    return [
        [
            _row(t, a, correct=True, level=level.get(t, "hard"))
            for t in tasks
            for a in arms
        ]
        for _ in range(repeats)
    ]


def _roster(repeats, *, tasks, n_rated=2, n_other=2):
    return ch.roster_problems(
        repeats,
        arms=("x", "y"),
        rated={"r0", "r1"},
        shapes={"r0": "s0", "r1": "s1", "o0": "s2", "o1": "s3"},
        tasks=tasks,
        expect_rated=(n_rated, 2),
        expect_other=(n_other, 2),
    )


def test_a_complete_grid_has_no_roster_problem_and_a_missing_row_is_named():
    tasks = ("r0", "r1", "o0", "o1", "e0")
    grid = _grid(tasks, ("x", "y"), level={"e0": "easy"})
    assert _roster(grid, tasks=5) == []
    grid[1] = [r for r in grid[1] if not (r["task_id"] == "o1" and r["arm"] == "y")]
    assert _roster(grid, tasks=5) == ["repeat 2, y: 1 tasks missing, 0 more than once"]


def test_a_repeated_row_is_a_roster_problem():
    grid = _grid(("r0", "r1", "o0", "o1"), ("x", "y"))
    grid[0].append(_row("r0", "x"))
    assert _roster(grid, tasks=4) == ["repeat 1, x: 0 tasks missing, 1 more than once"]


def test_a_sweep_with_two_repeats_is_a_roster_problem():
    grid = _grid(("r0", "r1", "o0", "o1"), ("x", "y"), repeats=2)
    assert _roster(grid, tasks=4) == ["2 repeats, expected 3"]


def test_a_sweep_on_the_hard_tasks_names_an_easy_one():
    tasks = ("r0", "r1", "o0", "o1", "e0")
    grid = _grid(tasks, ("x", "y"), level={"e0": "easy"})
    problems = _roster(grid, tasks=4)
    assert "5 tasks, expected 4" in problems
    assert "1 tasks that are not hard, expected 0" in problems


def test_a_wrong_count_of_shapes_is_a_roster_problem():
    grid = _grid(("r0", "r1", "o0", "o1"), ("x", "y"))
    problems = ch.roster_problems(
        grid,
        arms=("x", "y"),
        rated={"r0", "r1"},
        shapes={"r0": "s0", "r1": "s0", "o0": "s2"},
        tasks=4,
        expect_rated=(2, 2),
        expect_other=(2, 2),
    )
    assert problems == [
        "rule-matching: 2 tasks in 1 shapes (0 without a shape), expected 2 in 2",
        "other hard: 2 tasks in 1 shapes (1 without a shape), expected 2 in 2",
    ]


# ── scores ───────────────────────────────────────────────────────────────────


def test_an_overflow_row_counts_as_wrong_and_stays_in_the_denominator():
    repeats = [
        [_row("r0", "x", correct=True), _row("r1", "x", correct=True)],
        [_row("r0", "x", verdict="overflow"), _row("r1", "x", correct=True)],
        [_row("r0", "x", verdict="error"), _row("r1", "x", correct=True)],
    ]
    score = ch.scores(repeats, ("x",), "end-to-end")
    assert ch.right(score["x"], {"r0", "r1"}) == 4
    assert ch.accuracy(score["x"], {"r0", "r1"}) == pytest.approx(4 / 6)


# ── directional predictions ──────────────────────────────────────────────────


def test_every_directional_prediction_holds_on_a_clean_sweep():
    sets, shapes = _parts(8)
    out = ch.directional(_every_step_holds(sets), "A", sets, shapes)
    assert list(out) == ["60", "61", "63", "64", "66"]
    for verdict in out.values():
        assert verdict["holds"] is True
        assert verdict["reading"] == "holds"
        assert verdict["holm"] < 0.05


def test_a_directional_prediction_holds_only_under_holm():
    """Six shapes in a part give an unadjusted p of 2/64; three such tests in
    a family of five do not survive Holm, and the two on twelve shapes do."""
    sets, shapes = _parts(6)
    out = ch.directional(_every_step_holds(sets), "A", sets, shapes)
    for label in ("63", "64", "66"):
        assert out[label]["p"] == pytest.approx(2 / 64)
        assert out[label]["holm"] == pytest.approx(3 * 2 / 64)
        assert out[label]["holds"] is False
        assert out[label]["reading"] == "not detectable over shapes"
    assert out["60"]["holds"] is True and out["61"]["holds"] is True


def test_a_directional_miss_reads_reversed_when_the_sign_is_against_it():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    score["manual_summed"], score["manual_resolved"] = (
        dict.fromkeys(sets["hard"], 0),
        dict.fromkeys(sets["hard"], 3),
    )
    out = ch.directional(score, "A", sets, shapes)
    assert out["64"]["holds"] is False
    assert out["64"]["reading"] == "reversed"


# ── criteria ─────────────────────────────────────────────────────────────────


def test_a_criterion_is_an_exact_fraction_of_run_counts():
    tasks = ["1", "2", "3", "4"]
    score = {
        "schema_only": dict.fromkeys(tasks, 0),
        "contract_hollow": {"1": 3, "2": 0, "3": 0, "4": 0},
        "contract": dict.fromkeys(tasks, 3),
    }
    share = ch.criterion(
        score, ("contract_hollow", "schema_only"), ("contract", "schema_only"), tasks
    )
    assert share == Fraction(1, 4)


def test_a_criterion_without_a_positive_denominator_is_not_graded():
    tasks = ["1", "2"]
    score = {
        "schema_only": dict.fromkeys(tasks, 3),
        "contract_hollow": dict.fromkeys(tasks, 0),
        "contract": dict.fromkeys(tasks, 3),
    }
    share = ch.criterion(
        score, ("contract_hollow", "schema_only"), ("contract", "schema_only"), tasks
    )
    assert share is None


def test_the_criteria_hold_on_a_clean_sweep():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    out = ch.criteria(score, sets, ch.directional(score, "A", sets, shapes))
    assert out["62"] == {"share": Fraction(0), "graded": True, "holds": True}
    assert out["65"] == {"share": Fraction(1), "graded": True, "holds": True}


def test_sixty_two_fails_at_exactly_half_and_sixty_five_too():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    half = sorted(sets["hard"])[: len(sets["hard"]) // 2]
    score["contract_hollow"] = {**score["contract_hollow"], **dict.fromkeys(half, 3)}
    score["manual_summed"] = {
        **dict.fromkeys(sets["hard"], 0),
        **dict.fromkeys(half, 3),
    }
    out = ch.criteria(score, sets, ch.directional(score, "A", sets, shapes))
    assert out["62"]["share"] == Fraction(1, 2) and out["62"]["holds"] is False
    assert out["65"]["share"] == Fraction(1, 2) and out["65"]["holds"] is False


def test_sixty_five_is_not_graded_when_sixty_fails():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    score["contract"] = dict.fromkeys(sets["hard"], 0)
    verdicts = ch.directional(score, "A", sets, shapes)
    assert verdicts["60"]["holds"] is False
    out = ch.criteria(score, sets, verdicts)
    assert out["65"]["graded"] is False and out["65"]["holds"] is None
    assert out["62"]["graded"] is False and out["62"]["holds"] is None


# ── bounds ───────────────────────────────────────────────────────────────────


def test_a_bound_holds_when_the_arms_are_level():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    out = ch.bound(
        score, "contract_plain", "contract_plain_text", sets["rule-matching"], shapes
    )
    assert out["holds"] is True
    assert out["reading"] == "holds"


def test_a_bound_fails_above_the_margin_when_the_lead_is_everywhere():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    score["contract_plain_text"] = dict.fromkeys(sets["hard"], 0)
    out = ch.bound(
        score, "contract_plain", "contract_plain_text", sets["rule-matching"], shapes
    )
    assert out["holds"] is False
    assert out["reading"] == "above the margin"


def test_a_bound_that_straddles_the_margin_is_too_wide_to_tell():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    some = sorted(sets["rule-matching"])[:2]
    score["contract_plain_text"] = {
        **score["contract_plain_text"],
        **dict.fromkeys(some, 0),
    }
    out = ch.bound(
        score, "contract_plain", "contract_plain_text", sets["rule-matching"], shapes
    )
    assert out["holds"] is False
    assert out["reading"] == "too wide to tell"


def test_an_upper_end_within_tolerance_of_the_bound_does_not_hold():
    assert ch.below_bound(0.049) is True
    assert ch.below_bound(inf.BOUND - inf.TOLERANCE / 2) is False
    assert ch.below_bound(inf.BOUND) is False


# ── the kept rule and abstention (70S) ───────────────────────────────────────


def _abstain_grid(tasks, hollow_abstains: int, norule_abstains: int):
    """Three repeats; the first `n` tasks of each arm answer 'Not Applicable'
    in every repeat."""
    tasks = sorted(tasks)
    repeats = []
    for _ in range(3):
        rows = []
        for i, t in enumerate(tasks):
            rows.append(
                _row(
                    t,
                    "contract_hollow",
                    answer="Not Applicable" if i < hollow_abstains else "2",
                )
            )
            rows.append(
                _row(
                    t,
                    "contract_hollow_norule",
                    answer="Not Applicable" if i < norule_abstains else "2",
                )
            )
        repeats.append(rows)
    return repeats


def test_abstention_holds_with_a_fall_a_small_p_and_a_halving():
    sets, shapes = _parts(8)
    out = ch.abstention(_abstain_grid(sets["hard"], 16, 0), sets["hard"], shapes)
    assert out["hollow"] == Fraction(1) and out["norule"] == Fraction(0)
    assert out["reproduced"] is True
    assert out["result"].estimate == pytest.approx(-1.0)
    assert out["holds"] is True


def test_abstention_that_falls_without_halving_does_not_hold():
    sets, shapes = _parts(8)
    out = ch.abstention(_abstain_grid(sets["hard"], 16, 9), sets["hard"], shapes)
    assert out["result"].estimate < 0 and out["result"].p < 0.05
    assert out["holds"] is False


def test_abstention_under_twenty_percent_in_the_hollow_arm_is_not_reproduced():
    sets, shapes = _parts(8)
    low = ch.abstention(_abstain_grid(sets["hard"], 3, 0), sets["hard"], shapes)
    assert low["hollow"] == Fraction(3, 16)
    assert low["reproduced"] is False and low["holds"] is None
    none = ch.abstention(_abstain_grid(sets["hard"], 0, 0), sets["hard"], shapes)
    assert none["reproduced"] is False and none["holds"] is None


# ── estimates without a verdict ──────────────────────────────────────────────


def test_the_interaction_is_zero_when_the_notes_add_up():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    # On the rule-matching tasks the summing note lifts 0 -> 3 with or
    # without the wildcard note.
    c = ch.interaction(score, sets["rule-matching"], shapes)
    assert c.estimate == pytest.approx(0.0)


def test_the_interaction_is_the_difference_of_the_summing_notes_two_lifts():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    score["manual_sum_only"] = dict.fromkeys(sets["hard"], 0)
    c = ch.interaction(score, sets["rule-matching"], shapes)
    assert c.estimate == pytest.approx(1.0)


def test_the_simple_effects_are_the_four_of_the_design_and_the_neutral_control():
    assert ch.SIMPLE_EFFECTS == (
        ("wildcard note, without the summing note", "manual_resolved", "manual_prompt"),
        ("wildcard note, with the summing note", "manual_summed", "manual_sum_only"),
        ("summing note, without the wildcard note", "manual_sum_only", "manual_prompt"),
        ("summing note, with the wildcard note", "manual_summed", "manual_resolved"),
        ("summing note against the neutral note", "manual_sum_only", "manual_neutral"),
        ("wildcard note against the neutral note", "manual_resolved", "manual_neutral"),
    )


def test_the_own_part_difference_is_positive_when_a_note_lifts_only_its_part():
    sets, shapes = _parts(8)
    score = _every_step_holds(sets)
    out = ch.own_part(
        score,
        "manual_resolved",
        "manual_prompt",
        own=sets["other hard"],
        other=sets["rule-matching"],
        shapes=shapes,
    )
    assert out["own"] == pytest.approx(1.0)
    assert out["other"] == pytest.approx(0.0)
    assert out["difference"] == pytest.approx(1.0)
    assert out["interval"] == pytest.approx((1.0, 1.0))


def test_leaving_out_the_one_shape_that_moves_gives_zero():
    diffs = {"a1": 1.0, "a2": 1.0, "b1": 0.0, "c1": 0.0}
    shapes = {"a1": "A", "a2": "A", "b1": "B", "c1": "C"}
    out = ch.leave_one_shape_out(diffs, shapes)
    assert out == {"A": 0.0, "B": pytest.approx(2 / 3), "C": pytest.approx(2 / 3)}


def test_a_contrast_per_repeat_is_one_estimate_a_repeat():
    repeats = [
        [_row("1", "a", correct=True), _row("1", "b")],
        [_row("1", "a", correct=True), _row("1", "b", correct=True)],
        [_row("1", "a"), _row("1", "b", correct=True)],
    ]
    assert ch.per_repeat(repeats, "a", "b", {"1"}, "end-to-end") == [1.0, 0.0, -1.0]


def test_an_effect_is_largely_the_cap_only_under_half_its_size_at_forty():
    assert ch.largely_the_cap(at_high=0.10, at_low=0.30) is True
    assert ch.largely_the_cap(at_high=0.20, at_low=0.30) is False
    assert ch.largely_the_cap(at_high=0.15, at_low=0.30) is False
    assert ch.largely_the_cap(at_high=-0.05, at_low=0.30) is True
    assert ch.largely_the_cap(at_high=0.0, at_low=0.0) is False
    assert ch.largely_the_cap(at_high=-0.1, at_low=-0.2) is False


def test_the_cap_effects_compare_each_arm_and_each_contrast_across_the_caps():
    sets, shapes = _parts(8)
    hard = sets["hard"]
    cap = f"_cap{HIGH_CAP}"
    score = {
        "manual_prompt": dict.fromkeys(hard, 0),
        "manual_resolved": dict.fromkeys(hard, 0),
        "manual_summed": dict.fromkeys(hard, 3),
        "contract": dict.fromkeys(hard, 3),
        f"manual_prompt{cap}": dict.fromkeys(hard, 3),
        f"manual_resolved{cap}": dict.fromkeys(hard, 3),
        f"manual_summed{cap}": dict.fromkeys(hard, 3),
        f"contract{cap}": dict.fromkeys(hard, 3),
    }
    out = ch.cap_effects(score, sets, shapes)
    assert out["manual_prompt, hard"].estimate == pytest.approx(1.0)
    assert out["contract, hard"].estimate == pytest.approx(0.0)
    # The lead was 100 points at 40 calls and is nothing at the higher cap.
    assert out["the lead, hard"].estimate == pytest.approx(-1.0)
    assert out["the second note, rule-matching"].estimate == pytest.approx(-1.0)


def test_endings_are_counts_over_all_runs_of_the_arm():
    rows = [
        _row("1", "x", forced=True),
        _row("2", "x", verdict="overflow"),
        _row("3", "x", verdict="hit_limit"),
        _row("4", "x", answer="Not Applicable"),
        _row("5", "x", correct=True),
        _row("6", "x", verdict="error"),
        _row("7", "x", verdict="post_run_error"),
        _row("9", "x", forced=True),
    ]
    out = ch.endings([rows], ("x",), {"1", "2", "3", "4", "5", "6", "7"})
    assert out["x"] == {
        "runs": 7,
        "forced_answer": 1,
        "hit_limit": 1,
        "overflow": 1,
        "failed": 2,
        "abstained": 1,
    }
    assert ch.failed_verdicts([rows], ("x",), {"6", "7", "9"}) == {
        "x": {"error": 1, "post_run_error": 1}
    }


def test_a_cap_arm_is_a_second_budget_above_ten_percent_ended_or_failed():
    """A run a request timeout ended has no answer either, so it counts with
    the runs a limit ended: the pilot's two failures were both timeouts."""
    none = dict.fromkeys(
        ("forced_answer", "hit_limit", "overflow", "failed", "abstained"), 0
    ) | {"runs": 100}
    assert not ch.second_budget(none | {"forced_answer": 10})
    assert ch.second_budget(none | {"forced_answer": 11})
    assert not ch.second_budget(none | {"failed": 10})
    assert ch.second_budget(none | {"failed": 11})
    assert ch.second_budget(
        none | {"forced_answer": 4, "hit_limit": 3, "overflow": 2, "failed": 2}
    )
    assert not ch.second_budget(none | {"abstained": 50})


def test_runs_recovered_from_abstention_are_paired_by_task_and_repeat():
    na = "Not Applicable"
    repeats = [
        [
            _row("1", "contract_hollow", answer=na),
            _row("1", "contract_hollow_norule", correct=True),
            _row("2", "contract_hollow", answer=na),
            _row("2", "contract_hollow_norule", answer=na),
            _row("3", "contract_hollow", correct=True),
            _row("3", "contract_hollow_norule", correct=True),
        ],
        [
            _row("1", "contract_hollow", answer=na),
            _row("1", "contract_hollow_norule", answer="7"),
            _row("2", "contract_hollow", correct=True),
            _row("2", "contract_hollow_norule", answer=na),
        ],
    ]
    out = ch.recovered_from_abstention(repeats, {"1", "2", "3"}, "end-to-end")
    assert out == {
        "abstained": 3,
        "right": 1,
        "abstained again": 1,
        "wrong otherwise": 1,
    }


def test_the_unread_tasks_are_those_outside_the_shapes_of_the_failures_read():
    shapes = {"1": "A", "2": "A", "3": "B", "4": "C"}
    assert ch.unread({"1", "2", "3", "4"}, {"1"}, shapes) == {"3", "4"}


# ── the pilot view and the report ────────────────────────────────────────────


def _stamp(row: dict, sweep: str, rep: int, **over) -> dict:
    """`row` with what a real row of that sweep's repeat carries besides its
    answer: the model, the limits in force, the golds, the arm's contract
    and where its transcript went."""
    spec = ch.SWEEPS[sweep]
    high = row["arm"] in CAP_ARMS
    stamped = {
        **row,
        "model": spec.model,
        "tool_call_cap": HIGH_CAP if high else 40,
        "request_limit": HIGH_CAP + 10 if high else 50,
        "golds_hash": "g",
        "contract_digest": "d-" + row["arm"].removesuffix(f"_cap{HIGH_CAP}"),
        "trace_path": (
            f"{spec.pattern.format(rep).removesuffix('.jsonl')}/"
            f"{row['task_id']}__{row['arm']}.json.gz"
        ),
        "usd": 0.0,
    }
    return {**stamped, **over}


def _pilot_row(task: str, arm: str, *, turns: int, tokens: int, **kwargs) -> dict:
    return {**_row(task, arm, **kwargs), "turns": turns, "input_tokens": tokens}


def test_the_pilot_view_prints_endings_and_tokens_and_no_verdict():
    arm = CAP_ARMS[0]
    rows = [
        _pilot_row("1", arm, turns=30, tokens=900_000, correct=True),
        _pilot_row("2", arm, turns=82, tokens=9_000_000, forced=True),
        _pilot_row("3", arm, turns=61, tokens=7_000_000, verdict="overflow"),
    ]
    text = "\n".join(ch.pilot_lines(rows, expected=3))
    assert f"{arm}: 3 runs; forced_answer 1, hit_limit 0, overflow 1, failed 0" in text
    assert "turns median 61, max 82" in text
    assert "input_tokens median 7000000, max 9000000" in text
    assert (
        "1 of 3 runs overflowed (33.3%): above 10%, the higher cap becomes 60" in text
    )
    for word in ("correct", "accuracy", "verdict", "answer:"):
        assert word not in text


def test_the_pilot_view_keeps_the_cap_at_ten_percent_or_under():
    arm = CAP_ARMS[1]
    rows = [_pilot_row(str(i), arm, turns=10, tokens=1000) for i in range(9)]
    rows.append(_pilot_row("9", arm, turns=50, tokens=5, verdict="overflow"))
    text = "\n".join(ch.pilot_lines(rows, expected=10))
    assert (
        "1 of 10 runs overflowed (10.0%): at or under 10%, the higher cap stays" in text
    )


def test_the_pilot_view_reads_only_the_cap_arms_and_the_last_row_of_a_unit():
    arm = CAP_ARMS[0]
    rows = [
        _pilot_row("1", "manual_prompt", turns=40, tokens=5, verdict="overflow"),
        _pilot_row("1", arm, turns=40, tokens=5, verdict="error"),
        _pilot_row("1", arm, turns=20, tokens=7, correct=True),
    ]
    text = "\n".join(ch.pilot_lines(rows, expected=1))
    assert f"{arm}: 1 runs; forced_answer 0, hit_limit 0, overflow 0, failed 0" in text
    assert "manual_prompt:" not in text
    assert "0 of 1 runs overflowed" in text


def test_the_pilot_view_says_when_runs_failed_or_are_missing():
    arm = CAP_ARMS[0]
    rows = [
        _pilot_row("1", arm, turns=70, tokens=5, verdict="error"),
        _pilot_row("2", arm, turns=20, tokens=7, correct=True),
    ]
    text = "\n".join(ch.pilot_lines(rows, expected=40))
    assert f"{arm}: 2 runs; forced_answer 0, hit_limit 0, overflow 0, failed 1" in text
    assert "2 runs, expected 40: the pilot is not complete" in text
    assert (
        "1 runs failed some other way (error 1): they are not counted as "
        "overflows; find out why before the cap is fixed" in text
    )


def test_the_report_prints_only_the_problems_for_an_incomplete_sweep(tmp_path):
    import json

    sweep = ch.SWEEPS["B"]
    for i in (1, 2):
        (tmp_path / sweep.pattern.format(i)).write_text(
            json.dumps(_stamp(_row("r0", "schema_only", correct=True), "B", i)) + "\n",
            encoding="utf-8",
        )
    printed: list[str] = []
    ch.report(tmp_path, "B", shapes={}, rated=set(), emit=printed.append)
    assert printed == [
        "== sweep B, gpt-6-sol: not graded, the rows are not the planned grid",
        "   2 repeats, expected 3",
    ]


# ── the whole report, on a synthetic grid of the planned size ────────────────


def _planned_grid(tmp_path, sweep: str):
    """Three files of rows for every task and arm of `sweep`: 199
    rule-matching tasks in 25 shapes, 133 other hard tasks in 13, and the
    easy tasks the sweep runs. An arm's runs are right more often the later
    it stands in the sweep's list, by a fixed rule."""
    import json

    spec = ch.SWEEPS[sweep]
    rm = [f"r{i}" for i in range(199)]
    other = [f"o{i}" for i in range(133)]
    easy = [f"e{i}" for i in range(spec.tasks - 332)]
    shapes = {t: f"R{i % 25}" for i, t in enumerate(rm)}
    shapes |= {t: f"O{i % 13}" for i, t in enumerate(other)}
    for rep in (1, 2, 3):
        lines = []
        for k, arm in enumerate(spec.arms):
            for i, t in enumerate(rm + other + easy):
                na = arm == "contract_hollow" and i % 2 == 0
                row = _row(
                    t,
                    arm,
                    correct=not na and (i + rep) % (len(spec.arms) + 1) <= k,
                    answer="Not Applicable" if na else None,
                    level="easy" if t.startswith("e") else "hard",
                )
                lines.append(json.dumps(_stamp(row, sweep, rep)))
        (tmp_path / spec.pattern.format(rep)).write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )
    return set(rm), shapes


@pytest.mark.parametrize("sweep", ["A", "B", "C"])
def test_the_report_runs_on_a_complete_sweep_and_names_every_prediction(
    tmp_path, sweep
):
    rated, shapes = _planned_grid(tmp_path, sweep)
    printed: list[str] = []
    ch.report(
        tmp_path,
        sweep,
        shapes=shapes,
        rated=rated,
        inspected={"r0", "r1"},
        emit=printed.append,
    )
    text = "\n".join(printed)
    spec = ch.SWEEPS[sweep]
    assert printed[0].startswith(f"== sweep {sweep}, {spec.model}: k=3; tasks: ")
    assert "rule-matching 199, other hard 133, hard 332" in printed[0]
    labels = {
        "A": ("60", "61", "62", "63", "64", "65", "66", "67", "68"),
        "B": ("69S", "70S"),
        "C": ("71Q", "72Q"),
    }[sweep]
    for label in labels:
        assert f"({label})" in text
    assert "not graded, the rows are not the planned grid" not in text
    if sweep == "A":
        assert "interaction of the two notes, rule-matching" in text
        assert "(64) outside the shapes read, 183 tasks" in text
    if sweep == "B":
        assert "'Not Applicable': contract_hollow 50.0%" in text
        assert "of 498 runs the emptied contract abstains on" in text
    if sweep == "C":
        assert "higher cap minus 40 calls: manual_prompt, hard" in text
        assert "the lead, hard, end-to-end:" in text
        assert "the lead, hard, official:" in text
        assert "higher cap minus 40 calls: manual_prompt, hard, official" in text
    # What the design lists beyond the verdicts.
    assert "-- rows replaced by a retry of an errored run, by arm: none" in text
    assert ", failed 0.0%" in text
    if sweep in ("A", "B"):
        start = next(i for i, x in enumerate(printed) if "-- bounds" in x)
        assert "with one shape left out" in "\n".join(printed[start : start + 6])
    if sweep == "A":
        assert "interaction of the two notes, hard, end-to-end" in text
        assert "interaction of the two notes, hard, official" in text
        assert "wildcard note against the neutral note: manual_resolved" in text
        assert "(62) per repeat, runs:" in text
        assert (
            "noted manual against the contract: manual_summed - contract, hard" in text
        )
    if sweep == "B":
        assert "(70S) per repeat" in text
        assert "(70S) with one shape left out" in text


# ── what the review asked for: provenance, replaced rows, omitted estimates ──


def _stamped_grid(sweep: str, tasks=("r0", "o0")):
    spec = ch.SWEEPS[sweep]
    return [
        [_stamp(_row(t, a, correct=True), sweep, rep) for t in tasks for a in spec.arms]
        for rep in (1, 2, 3)
    ]


def _stems(sweep: str) -> list[str]:
    return [
        ch.SWEEPS[sweep].pattern.format(i).removesuffix(".jsonl") for i in (1, 2, 3)
    ]


def test_a_stamped_grid_has_no_provenance_problem():
    for sweep in ("A", "B", "C"):
        assert ch.provenance_problems(_stamped_grid(sweep), sweep, _stems(sweep)) == []


def test_rows_of_another_model_are_a_provenance_problem():
    grid = _stamped_grid("B")
    grid[1][0]["model"] = "gpt-6-luna"
    assert ch.provenance_problems(grid, "B", _stems("B")) == [
        "repeat 2: 1 rows of another model than gpt-6-sol (gpt-6-luna)"
    ]


def test_rows_of_an_arm_outside_the_sweep_are_a_provenance_problem():
    grid = _stamped_grid("B")
    grid[0].append(_stamp(_row("r0", "contract", correct=True), "B", 1))
    assert ch.provenance_problems(grid, "B", _stems("B")) == [
        "repeat 1: 1 rows of arms outside the sweep (contract)"
    ]


def test_a_cap_arm_at_the_shared_limits_is_a_provenance_problem():
    grid = _stamped_grid("C")
    arm = CAP_ARMS[0]
    for row in grid[2]:
        if row["arm"] == arm:
            row["tool_call_cap"], row["request_limit"] = 40, 50
    assert ch.provenance_problems(grid, "C", _stems("C")) == [
        f"repeat 3, {arm}: 2 rows not run at {HIGH_CAP} tool calls and "
        f"{HIGH_CAP + 10} requests"
    ]


def test_a_construction_error_row_is_exempt_from_the_limit_and_digest_checks():
    grid = _stamped_grid("B")
    grid[0][0].update(
        verdict="construction_error",
        tool_call_cap=0,
        request_limit=0,
        contract_digest="unavailable",
        trace_path=None,
    )
    assert ch.provenance_problems(grid, "B", _stems("B")) == []


def test_two_golds_or_two_contracts_for_an_arm_are_provenance_problems():
    grid = _stamped_grid("B")
    grid[0][0]["golds_hash"] = "other"
    grid[1][1]["contract_digest"] = "other"
    arm = grid[1][1]["arm"]
    assert ch.provenance_problems(grid, "B", _stems("B")) == [
        "2 gold sets, expected one",
        f"{arm}: 2 contract digests, expected one",
    ]


def test_a_repeat_copied_from_another_is_a_provenance_problem():
    grid = _stamped_grid("B")
    grid[2] = [dict(r) for r in grid[0]]
    n = len(grid[2])
    assert ch.provenance_problems(grid, "B", _stems("B")) == [
        f"repeat 3: {n} rows whose transcript is not under exp8-sol-r3/"
    ]


def test_a_replaced_error_row_is_counted_and_any_other_replaced_row_is_a_problem():
    first = _row("r0", "x", verdict="error")
    retry = _row("r0", "x", correct=True)
    problems, counts = ch.superseded([[first, retry], [retry], [retry]])
    assert problems == []
    assert counts == {"x": 1}
    graded = _row("r0", "x")
    problems, counts = ch.superseded([[graded, retry], [retry], [retry]])
    assert problems == [
        "repeat 1, x: 1 rows replaced that had not ended in an error (incorrect)"
    ]


def test_the_report_refuses_a_sweep_with_a_replaced_graded_row(tmp_path):
    import json

    rated, shapes = _planned_grid(tmp_path, "B")
    path = tmp_path / ch.SWEEPS["B"].pattern.format(1)
    again = _stamp(_row("r0", "schema_only", correct=True), "B", 1)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(again) + "\n")
    printed: list[str] = []
    ch.report(tmp_path, "B", shapes=shapes, rated=rated, emit=printed.append)
    assert printed[0] == (
        "== sweep B, gpt-6-sol: not graded, the rows are not the planned grid"
    )
    assert len(printed) == 2
    assert printed[1].startswith("   repeat 1, schema_only: 1 rows replaced")


def test_the_criterion_counts_are_the_two_run_count_differences():
    tasks = ["1", "2", "3", "4"]
    score = {
        "schema_only": dict.fromkeys(tasks, 0),
        "contract_hollow": {"1": 3, "2": 0, "3": 0, "4": 0},
        "contract": dict.fromkeys(tasks, 3),
    }
    assert ch.criterion_counts(
        score, ("contract_hollow", "schema_only"), ("contract", "schema_only"), tasks
    ) == (3, 12)


def test_the_failures_read_before_the_summing_note_must_be_the_34():
    ch.check_inspected({str(i) for i in range(34)})
    with pytest.raises(SystemExit, match="34"):
        ch.check_inspected(set())
