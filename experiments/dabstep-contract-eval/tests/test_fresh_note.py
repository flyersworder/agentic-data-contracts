"""Experiment 5f's analysis: predictions (54)-(55Q), read from the rows."""

import sys
from collections import Counter
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "analysis"))

import fresh_note as fn  # noqa: E402

S, R, C = "manual_summed", "manual_resolved", "contract"


def _row(task, arm, verdict="correct"):
    return {"task_id": task, "arm": arm, "verdict": verdict}


def test_scores_count_correct_runs_per_task_over_the_repeats_and_errors_are_wrong():
    repeats = [
        [_row("a", S), _row("a", R, "incorrect"), _row("b", S, "error")],
        [_row("a", S), _row("a", R), _row("b", S, "hit_limit")],
        [_row("a", S), _row("a", R, "incorrect"), _row("b", S)],
    ]
    score = fn.scores(repeats)
    assert score[S] == Counter({"a": 3, "b": 1})
    assert score[R]["a"] == 1 and score[R]["b"] == 0


def test_missing_units_are_named():
    repeats = [[_row("a", S), _row("a", R)], [_row("a", S)]]
    assert fn.missing(repeats, ["a"], (S, R)) == [(2, "a", R)]
    assert fn.missing(repeats[:1], ["a"], (S, R)) == []


def _score(pairs: dict[str, tuple[int, int]]) -> dict[str, Counter]:
    return {
        S: Counter({t: s for t, (s, _) in pairs.items()}),
        R: Counter({t: r for t, (_, r) in pairs.items()}),
    }


def test_the_sign_test_is_one_sided_and_drops_ties():
    score = _score(
        {f"t{i}": (3, 0) for i in range(5)} | {"tie": (2, 2), "lose": (0, 1)}
    )
    up, down, p = fn.sign_test(score, S, R, set(score[S]) | {"lose"})
    assert (up, down) == (5, 1)
    assert p == pytest.approx(7 / 64)  # P(X >= 5), X ~ Bin(6, 1/2)


def test_direction_holds_only_when_pooled_correct_runs_are_strictly_greater():
    score = _score({"m1": (3, 1), "m2": (0, 1), "d1": (2, 2), "w1": (1, 2)})
    shapes = {"month": ["m1", "m2"], "day": ["d1"], "window": ["w1"]}
    assert fn.directions(score, S, R, shapes) == {
        "month": True,
        "day": False,  # a tie does not hold
        "window": False,
    }


def test_a_prediction_holds_with_p_below_005_and_enough_shapes():
    assert fn.holds(0.049, {"a": True, "b": True}, need=2)
    assert not fn.holds(0.05, {"a": True, "b": True}, need=2)
    assert not fn.holds(0.01, {"a": True, "b": False}, need=2)
    assert fn.holds(0.01, {"a": True, "b": True, "c": True, "d": False}, need=3)
    assert not fn.holds(0.01, {"a": True, "b": True, "c": False, "d": False}, need=3)


def test_the_lift_is_in_accuracy_over_three_repeats_and_its_interval_brackets_it():
    score = _score({f"t{i}": (3, 1) for i in range(8)} | {"u": (0, 3), "v": (1, 1)})
    tasks = sorted(score[S])
    assert fn.lift(score, S, R, tasks) == pytest.approx((24 + 0 + 1 - 8 - 3 - 1) / 30)
    lo, hi = fn.bootstrap(score, S, R, tasks, level=0.90, seed=1)
    assert lo < fn.lift(score, S, R, tasks) < hi
    assert (lo, hi) == fn.bootstrap(score, S, R, tasks, level=0.90, seed=1)


def test_predictions_are_fixed_per_model_and_part():
    assert fn.PREDICTIONS == {
        ("gpt-6-luna", "A"): ("(54)", 2),
        ("qwen3.8-27b", "A"): ("(54Q)", 2),
        ("gpt-6-luna", "B"): ("(55)", 3),
        ("qwen3.8-27b", "B"): ("(55Q)", 3),
    }
    assert fn.FILES == {
        "gpt-6-luna": "exp5f-luna-r{}.jsonl",
        "qwen3.8-27b": "exp5f-qwen-r{}.jsonl",
    }


def test_rows_of_another_model_are_named():
    repeats = [
        [{**_row("a", S), "model": "gpt-6-luna"}],
        [{**_row("a", S), "model": "gpt-6-luna"}, {**_row("a", S), "model": "x"}],
    ]
    assert fn.foreign(repeats, "gpt-6-luna") == [(2, "a", S, "x")]


def test_rows_are_regraded_with_the_current_scorer():
    row = {
        **_row("a", S, "incorrect"),
        "model": "gpt-6-luna",
        "benchmark": "dabstep_fresh",
        "answer": "12.50",
        "gold": "12.5",
        "scorer": "old",
    }
    (got,) = fn.prepared([row])
    assert got["verdict"] == "correct"
