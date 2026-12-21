"""Experiment 5g's analysis (`analysis/sol_notes.py`), on synthetic rows."""

import json
import sys
from collections import Counter
from fractions import Fraction
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "analysis"))

import sol_notes as sn  # noqa: E402

TASKS = [str(t) for t in range(1, 101)]
#: 25 shapes of four tasks each.
SHAPES = {t: f"s{int(t) % 25}" for t in TASKS}


def _row(task: str, arm: str, correct: bool) -> dict:
    return {
        "task_id": task,
        "arm": arm,
        "model": "gpt-6-sol",
        "benchmark": "dabstep",
        "level": "hard" if int(task) <= 80 else "easy",
        "verdict": "correct" if correct else "incorrect",
        "answer": "1" if correct else "2",
        "gold": "1",
    }


def _write(path: Path, rows: list[dict]) -> None:
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def _score(right: dict[str, set[str]]) -> dict[str, Counter]:
    """arm -> task -> 3 where the arm is right on the task in every repeat."""
    return {arm: Counter({t: 3 for t in tasks}) for arm, tasks in right.items()}


def test_the_four_arms_run_together_on_one_model():
    assert sn.FILES == "exp5g-sol-r{}.jsonl"
    assert sn.ARMS == ("manual_prompt", "manual_resolved", "manual_summed", "contract")


def test_the_contrasts_are_those_the_run_commit_registers():
    assert sn.CONTRASTS["N2"] == ("manual_summed", "manual_resolved")
    assert sn.CONTRASTS["N1"] == ("manual_resolved", "manual_prompt")
    assert sn.CONTRASTS["H"] == ("manual_summed", "contract")
    assert sn.CONTRASTS["L"] == ("contract", "manual_prompt")
    assert sn.PREDICTIONS == (
        ("(56S)", "N2", "superiority"),
        ("(57S)", "H", "estimate"),
    )


def test_each_rerun_arm_pairs_with_its_earlier_run():
    assert sn.EARLIER == {
        "manual_prompt": "gpt6-panel-r{}.jsonl",
        "contract": "gpt6-panel-r{}.jsonl",
        "manual_resolved": "gpt6-resolved-r{}.jsonl",
    }


def test_56s_holds_when_the_second_note_lifts_most_shapes():
    lifted = set(TASKS[:60])
    score = _score(
        {
            "manual_prompt": set(),
            "manual_resolved": set(),
            "manual_summed": lifted,
            "contract": lifted,
        }
    )
    out = sn.prediction("(56S)", score, TASKS, SHAPES)
    assert out["holds"] is True
    assert out["result"].estimate == pytest.approx(0.6)


def test_56s_fails_when_the_second_note_changes_nothing():
    same = set(TASKS[:50])
    score = _score(
        {
            "manual_prompt": same,
            "manual_resolved": same,
            "manual_summed": same,
            "contract": set(TASKS),
        }
    )
    assert sn.prediction("(56S)", score, TASKS, SHAPES)["holds"] is False


def test_57s_is_an_estimate_with_no_verdict():
    score = _score({arm: set(TASKS[:50]) for arm in sn.ARMS})
    out = sn.prediction("(57S)", score, TASKS, SHAPES)
    assert out["holds"] is None
    assert out["result"].estimate == pytest.approx(0.0)


def test_the_share_recovered_is_the_notes_gain_over_the_contracts_lead():
    score = _score(
        {
            "manual_prompt": set(TASKS[:20]),
            "manual_resolved": set(TASKS[:30]),
            "manual_summed": set(TASKS[:50]),
            "contract": set(TASKS[:60]),
        }
    )
    share = sn.share_recovered(score, TASKS)
    assert share["lead"] == pytest.approx(0.40)
    assert share["first"] == pytest.approx(0.25)
    assert share["both"] == pytest.approx(0.75)


def test_the_share_is_undefined_without_a_lead():
    score = _score({arm: set(TASKS[:50]) for arm in sn.ARMS})
    assert sn.share_recovered(score, TASKS)["both"] is None


def test_the_readings_fixed_in_the_run_commit():
    assert sn.reading(holds=True, both=0.75, level=False).startswith("most of the lead")
    assert "level with the contract" in sn.reading(holds=True, both=0.95, level=True)
    assert sn.reading(holds=True, both=0.4, level=False).startswith(
        "the second note lifts"
    )
    assert sn.reading(holds=False, both=0.9, level=True).startswith("not extended")


def test_a_failed_56s_reads_as_two_of_the_three_repeated_models():
    assert "two of the three repeated models" in sn.reading(
        holds=False, both=0.9, level=True
    )


def test_without_a_lead_the_reading_names_no_share():
    text = sn.reading(holds=True, both=None, level=False)
    assert text.startswith("the second note lifts")
    assert "no lead" in text
    assert "something else" not in text


def test_exactly_half_of_the_lead_is_not_most_of_it():
    # 199 tasks, 597 runs: 100, 80, 125 and 150 right. The notes recover
    # 25 of a lead of 50, which float accuracies round to just over a half.
    tasks = [str(t) for t in range(199)]

    def arm(right: int) -> Counter:
        return Counter({t: 3 if i < right // 3 else 0 for i, t in enumerate(tasks)}) + (
            Counter({tasks[-1]: right % 3})
        )

    score = {
        "manual_prompt": arm(100),
        "manual_resolved": arm(80),
        "manual_summed": arm(125),
        "contract": arm(150),
    }
    share = sn.share_recovered(score, tasks)
    assert share["both"] == Fraction(1, 2)
    assert sn.reading(holds=True, both=share["both"], level=True).startswith(
        "the second note lifts"
    )


def test_level_needs_both_ends_inside_the_bound_by_the_engines_resolution():
    assert sn.level((-0.03, 0.049)) is True
    assert sn.level((-0.03, 0.05 - 5e-8)) is False
    assert sn.level((-0.05 + 5e-8, 0.03)) is False
    assert sn.level((-0.06, 0.03)) is False


def _repeats(drop: tuple[int, str, str] | None = None, twice=None) -> list[list[dict]]:
    out = []
    for i in (1, 2, 3):
        rows = [
            _row(t, arm, True) for t in TASKS for arm in sn.ARMS if (i, t, arm) != drop
        ]
        if twice == i:
            rows.append(_row(TASKS[0], sn.ARMS[0], False))
        out.append(rows)
    return out


EXPECT = (100, 60, 25)


def test_a_complete_roster_has_no_problems():
    assert (
        sn.roster_problems(
            _repeats(), rated=set(TASKS[:60]), shapes=SHAPES, expect=EXPECT
        )
        == []
    )


def test_a_missing_run_is_a_roster_problem():
    got = sn.roster_problems(
        _repeats(drop=(2, "7", "manual_summed")),
        rated=set(TASKS[:60]),
        shapes=SHAPES,
        expect=EXPECT,
    )
    assert got == ["repeat 2, manual_summed: 1 tasks missing, 0 more than once"]


def test_a_run_recorded_twice_is_a_roster_problem():
    got = sn.roster_problems(
        _repeats(twice=3), rated=set(TASKS[:60]), shapes=SHAPES, expect=EXPECT
    )
    assert got == ["repeat 3, manual_prompt: 0 tasks missing, 1 more than once"]


def test_the_wrong_number_of_tasks_or_shapes_is_a_roster_problem():
    got = sn.roster_problems(
        _repeats(),
        rated=set(TASKS[:60]),
        shapes={t: s for t, s in SHAPES.items() if t != "3"},
        expect=(101, 61, 25),
    )
    assert got == [
        "100 tasks, expected 101",
        "60 rule-matching tasks, expected 61",
        "1 rule-matching tasks without a shape; 25 shapes, expected 25",
    ]


def test_the_report_runs_end_to_end_on_synthetic_files(tmp_path: Path, capsys):
    results = tmp_path / "results"
    results.mkdir()
    for i in (1, 2, 3):
        rows = [
            _row(t, arm, (int(t) + i + len(arm)) % 3 != 0)
            for t in TASKS
            for arm in sn.ARMS
        ]
        _write(results / sn.FILES.format(i), rows)
        for arm, pattern in sn.EARLIER.items():
            with (results / pattern.format(i)).open("a", encoding="utf-8") as fh:
                for t in TASKS:
                    fh.write(json.dumps(_row(t, arm, int(t) % 2 == 0)) + "\n")
    sn.report(results, shapes=SHAPES, rated=set(TASKS[:60]), expect=EXPECT)
    out = capsys.readouterr().out
    for label in ("(56S)", "(57S)", "share", "drift", "rule-matching", "hard", "all"):
        assert label in out


def test_the_report_stops_at_an_incomplete_roster(tmp_path: Path, capsys):
    results = tmp_path / "results"
    results.mkdir()
    for i, rows in zip((1, 2, 3), _repeats(drop=(2, "7", "manual_summed"))):
        _write(results / sn.FILES.format(i), rows)
    sn.report(results, shapes=SHAPES, rated=set(TASKS[:60]), expect=EXPECT)
    out = capsys.readouterr().out
    assert "repeat 2, manual_summed: 1 tasks missing" in out
    assert "nothing is reported" in out
    assert "(56S)" not in out
    assert "accuracy" not in out


def test_an_earlier_run_that_lacks_the_arm_gives_no_drift_baseline(
    tmp_path: Path, capsys
):
    results = tmp_path / "results"
    results.mkdir()
    for i, rows in zip((1, 2, 3), _repeats()):
        _write(results / sn.FILES.format(i), rows)
        for pattern in set(sn.EARLIER.values()):
            _write(
                results / pattern.format(i),
                [_row(t, "schema_only", True) for t in TASKS],
            )
    sn.report(results, shapes=SHAPES, rated=set(TASKS[:60]), expect=EXPECT)
    out = capsys.readouterr().out
    assert "manual_prompt: earlier run incomplete" in out
    assert "before 0.0%" not in out


def test_the_report_says_when_there_are_no_results_yet(tmp_path: Path, capsys):
    sn.report(tmp_path, shapes=SHAPES, rated=set(TASKS))
    assert "no experiment 5g results yet" in capsys.readouterr().out
