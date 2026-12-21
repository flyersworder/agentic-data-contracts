"""The hard-split analysis (`analysis/hard_split.py`), on synthetic rows."""

import sys
from collections import Counter
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "analysis"))

import hard_split as hs  # noqa: E402


def _row(
    task: str,
    arm: str,
    *,
    correct: bool = False,
    answer: str | None = None,
    forced: bool = False,
    level: str = "hard",
) -> dict:
    return {
        "task_id": task,
        "arm": arm,
        "model": "m",
        "level": level,
        "verdict": "correct" if correct else "incorrect",
        "answer": answer if answer is not None else ("1" if correct else "2"),
        "gold": "1",
        "forced_answer": forced,
    }


def test_abstained_reads_the_benchmarks_own_phrase():
    assert hs.abstained({"answer": "Not Applicable"})
    assert hs.abstained({"answer": "  not applicable. No fee rule is defined."})
    assert not hs.abstained({"answer": "12.5"})
    assert not hs.abstained({"answer": None})
    assert not hs.abstained({})


def test_forced_is_the_rows_own_flag():
    assert hs.forced({"forced_answer": True})
    assert not hs.forced({"forced_answer": False})
    assert not hs.forced({})


def test_parts_split_the_hard_tasks_in_two():
    tasks = {"1", "2", "3", "4", "5"}
    hard = {"1", "2", "3", "4"}
    rated = {"1", "2", "9"}
    parts = hs.parts(tasks, hard, rated)
    assert list(parts) == ["rule-matching", "other hard", "hard", "all"]
    assert parts["rule-matching"] == {"1", "2"}
    assert parts["other hard"] == {"3", "4"}
    assert parts["hard"] == hard
    assert parts["all"] == tasks


def test_parts_refuse_a_rule_matching_task_that_is_not_hard():
    with pytest.raises(ValueError, match="not hard"):
        hs.parts({"1", "2"}, {"1"}, {"1", "2"})


def test_tally_counts_rows_by_arm_within_a_set_of_tasks():
    rows = [
        _row("1", "a", correct=True),
        _row("1", "a", answer="Not Applicable"),
        _row("2", "a", forced=True),
        _row("3", "a", correct=True),
        _row("1", "b", correct=True),
    ]
    got = hs.tally(rows, {"1", "2"}, correct=lambda r: r["verdict"] == "correct")
    assert got["a"] == hs.Tally(runs=3, right=1, forced=1, abstained=1)
    assert got["b"] == hs.Tally(runs=1, right=1, forced=0, abstained=0)


def test_a_tally_gives_its_rates():
    t = hs.Tally(runs=4, right=1, forced=2, abstained=3)
    assert t.accuracy == 0.25
    assert t.forced_rate == 0.5
    assert t.abstained_rate == 0.75


def test_finished_split_separates_tasks_where_an_arm_ran_out():
    a = Counter({"1": 3, "2": 3, "3": 3})
    b = Counter({"1": 3, "2": 0, "3": 0})
    forced_a = Counter()
    forced_b = Counter({"2": 2})
    got = hs.finished_split(a, b, forced_a, forced_b, ["1", "2", "3"], runs=3)
    assert got["finished"] == (2, 1.0, 0.5)
    assert got["capped"] == (1, 1.0, 0.0)


def test_finished_split_with_no_capped_task_reports_none():
    a = Counter({"1": 3})
    got = hs.finished_split(a, a, Counter(), Counter(), ["1"], runs=3)
    assert got["finished"] == (1, 1.0, 1.0)
    assert got["capped"] is None


def test_lost_runs_pairs_arms_within_a_repeat():
    repeats = [
        [
            _row("1", "schema_only", correct=True),
            _row("1", "contract_hollow", answer="Not Applicable"),
            _row("2", "schema_only", correct=True),
            _row("2", "contract_hollow", answer="7"),
        ],
        [
            _row("1", "schema_only"),
            _row("1", "contract_hollow", answer="Not Applicable"),
            _row("2", "schema_only", correct=True),
            _row("2", "contract_hollow", correct=True),
        ],
    ]
    lost, flagged = hs.lost_runs(
        repeats,
        "schema_only",
        "contract_hollow",
        {"1", "2"},
        correct=lambda r: r["verdict"] == "correct",
        flag=hs.abstained,
    )
    assert (lost, flagged) == (2, 1)


def test_the_contrasts_name_the_arms_the_paper_compares():
    assert hs.CONTRASTS["first note"] == ("manual_resolved", "manual_prompt")
    assert hs.CONTRASTS["second note"] == ("manual_summed", "manual_resolved")
    assert hs.CONTRASTS["noted manual minus contract"] == ("manual_summed", "contract")
    assert hs.CONTRASTS["route, reworded"] == ("contract_plain", "contract_plain_text")
    assert hs.CONTRASTS["route, original"] == ("contract", "contract_text")
    assert hs.CONTRASTS["empty tools"] == ("contract_hollow", "schema_only")
    assert hs.CONTRASTS["knowledge step"] == ("contract", "contract_hollow")
    assert hs.CONTRASTS["contract minus schema"] == ("contract", "schema_only")


def test_every_block_names_its_files():
    for block in hs.BLOCKS:
        assert block.files, block.label
        assert all(name.endswith(".jsonl") for name in block.files)
