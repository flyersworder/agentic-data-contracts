"""The disagreement analysis (`analysis/disagreement.py`), on synthetic rows."""

import json
import sys
from collections import Counter
from pathlib import Path

import duckdb
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "analysis"))

import disagreement as dg  # noqa: E402


def _same(a, b) -> bool:
    return a is not None and a == b


def test_a_task_is_flagged_unless_all_repeats_agree():
    assert not dg.flagged(["7", "7", "7"], _same)
    assert dg.flagged(["7", "7", "8"], _same)
    assert dg.flagged(["7", "8", "9"], _same)


def test_a_missing_value_agrees_with_nothing():
    assert dg.flagged(["7", "7", None], _same)
    assert dg.flagged([None, None, None], dg.dabstep_agree)


def test_dabstep_values_agree_under_the_benchmarks_own_scorer():
    assert dg.dabstep_agree("12.5", "12.50")
    assert not dg.dabstep_agree("12.5", "13")
    assert not dg.dabstep_agree(None, "13")


def test_the_dabstep_value_is_the_final_paragraph():
    assert dg.dabstep_value({"answer": "I matched three rules.\n\n42.10"}) == "42.10"
    assert dg.dabstep_value({"answer": "42.10"}) == "42.10"
    assert dg.dabstep_value({"answer": ""}) is None
    assert dg.dabstep_value({"answer": None}) is None


def test_values_are_kept_per_repeat_and_a_missing_run_is_none():
    r1 = [
        {"task_id": 1, "arm": "a", "answer": "5", "verdict": "incorrect"},
        {"task_id": 2, "arm": "a", "answer": "6", "verdict": "correct"},
    ]
    r2 = [
        {"task_id": 1, "arm": "a", "answer": "5", "verdict": "incorrect"},
        {"task_id": 1, "arm": "b", "answer": "9", "verdict": "incorrect"},
    ]
    got = dg.values([r1, r2], "a", dg.dabstep_value)
    assert got == {"1": ["5", "5"], "2": ["6", None]}


def test_a_task_is_note_fixable_when_the_note_wins_two_more_repeats():
    resolved = Counter({"a": 0, "b": 1, "c": 2, "d": 3})
    summed = Counter({"a": 3, "b": 3, "c": 3, "d": 3})
    assert dg.note_fixable(resolved, summed, ["a", "b", "c", "d"]) == {"a", "b"}


def test_the_locator_reports_recall_precision_and_the_base_rate():
    tasks = {str(i) for i in range(100)}
    target = {str(i) for i in range(20)}
    flag = {str(i) for i in range(10)} | {str(i) for i in range(50, 60)}
    out = dg.locator(flag, target, tasks)
    assert out["flagged"] == pytest.approx(0.20)
    assert out["recall"] == pytest.approx(0.50)
    assert out["precision"] == pytest.approx(0.50)
    assert out["base"] == pytest.approx(0.20)
    assert out["p"] < 0.05
    assert out["holds"] is True
    assert out["usable"] is True


def test_enrichment_that_misses_most_of_the_target_is_not_usable():
    tasks = {str(i) for i in range(100)}
    target = {str(i) for i in range(40)}
    flag = {str(i) for i in range(12)}
    out = dg.locator(flag, target, tasks)
    assert out["holds"] is True
    assert out["recall"] == pytest.approx(0.30)
    assert out["usable"] is False


def test_no_enrichment_does_not_hold():
    tasks = {str(i) for i in range(100)}
    target = {str(i) for i in range(0, 100, 2)}
    flag = {str(i) for i in range(40)}
    out = dg.locator(flag, target, tasks)
    assert out["precision"] == pytest.approx(0.5)
    assert out["holds"] is False


def test_the_repeated_share_counts_tasks_wrong_three_times_with_one_value():
    vals = {
        "a": ["1", "1", "1"],
        "b": ["1", "2", "1"],
        "c": ["3", "3", "3"],
        "d": ["4", "4", "4"],
    }
    right = Counter({"a": 0, "b": 0, "c": 0, "d": 3})
    assert dg.repeated_share(vals, right, {"a", "b", "c", "d"}, _same, runs=3) == (2, 3)


def test_the_reference_is_the_targets_share_among_mostly_wrong_tasks():
    right = Counter({"a": 0, "b": 1, "c": 2, "d": 3})
    assert dg.reference(
        {"a", "c"}, right, ["a", "b", "c", "d"], runs=3
    ) == pytest.approx(0.5)


def _db(path: Path) -> Path:
    con = duckdb.connect(str(path))
    con.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'x'), (2, 'y'), (3, 'z')) v(a, b)"
    )
    con.close()
    return path


def test_the_livesqlbench_value_is_the_result_of_the_graded_sql(tmp_path: Path):
    db = _db(tmp_path / "shop.duckdb")
    row = {"answer": "Here it is.\n```sql\nSELECT a FROM t WHERE a < 3 ORDER BY a\n```"}
    assert dg.lsb_value(row, db) == [(1,), (2,)]
    assert dg.lsb_value({"answer": "no query"}, db) is None
    assert dg.lsb_value({"answer": "```sql\nSELECT nope FROM t\n```"}, db) is None


def test_livesqlbench_values_agree_under_the_graders_table_match():
    agree = dg.lsb_agree(ordered=False)
    assert agree([(1,), (2,)], [(2,), (1,)])
    assert not agree([(1,), (2,)], [(1,), (3,)])
    assert not agree(None, [(1,)])
    assert not dg.lsb_agree(ordered=True)([(1,), (2,)], [(2,), (1,)])


def _dab_row(task: str, arm: str, answer: str, gold: str) -> dict:
    return {
        "task_id": task,
        "arm": arm,
        "model": "m",
        "benchmark": "dabstep",
        "answer": answer,
        "gold": gold,
        "verdict": "correct" if answer == gold else "incorrect",
    }


def test_the_dabstep_report_runs_on_synthetic_files(tmp_path: Path, capsys):
    results = tmp_path
    tasks = [str(i) for i in range(1, 41)]
    for i in (1, 2, 3):
        resolved, summed = [], []
        for t in tasks:
            fixable = int(t) <= 10
            # fixable tasks scatter before the note and are right after it
            before = str(i) if fixable else "5"
            resolved.append(
                _dab_row(t, "manual_resolved", before, "5" if not fixable else "9")
            )
            summed.append(
                _dab_row(
                    t, "manual_summed", "9" if fixable else "5", "9" if fixable else "5"
                )
            )
        for name, rows in (
            ("exp5-luna-r{}.jsonl", resolved),
            ("exp5b-luna-r{}.jsonl", summed),
        ):
            (results / name.format(i)).write_text(
                "".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8"
            )
    dg.report_dabstep(results, total_fee={"1", "2", "3"})
    out = capsys.readouterr().out
    assert "(58) holds" in out
    assert "recall 100%" in out
    assert "total-fee" in out
    assert "qwen" in out and "no files" in out


def test_the_livesqlbench_report_runs_on_synthetic_files(tmp_path: Path, capsys):
    dbs = tmp_path / "duckdb"
    dbs.mkdir()
    _db(dbs / "shop.duckdb")
    results = tmp_path / "results"
    results.mkdir()
    group = {}
    for i in (1, 2, 3):
        rows = []
        for n in range(1, 21):
            t = f"shop_{n}"
            open_task = n <= 10
            group[t] = "undetermined" if open_task else "determined"
            # open tasks return a different row in each repeat
            where = f"a = {i}" if open_task else "a = 1"
            rows.append(
                {
                    "task_id": t,
                    "db": "shop",
                    "order": False,
                    "subset": "primary",
                    "benchmark": "livesqlbench",
                    "arm": "manual_prompt",
                    "model": "m",
                    "answer": f"```sql\nSELECT b FROM t WHERE {where}\n```",
                    "gold": "h",
                    "verdict": "incorrect" if open_task else "correct",
                }
            )
        (results / f"luna-r{i}.jsonl").write_text(
            "".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8"
        )
    dg.report_lsb(results, group=group, db_dir=dbs)
    out = capsys.readouterr().out
    assert "(59) holds: a usable locator" in out
    assert "recall 100%" in out and "precision 100%" in out
    assert "wrong in all three, target: 0 of 10" in out
    assert "qwen: no files" in out


def test_an_unexpected_replay_failure_is_not_turned_into_no_value(
    tmp_path: Path, monkeypatch
):
    db = _db(tmp_path / "shop.duckdb")

    def broken(sqls):
        raise ValueError("cleaning broke")

    monkeypatch.setattr(dg.lsb_grade, "clean", broken)
    with pytest.raises(ValueError):
        dg.lsb_value({"answer": "```sql\nSELECT a FROM t\n```"}, db)


def test_precision_and_recall_are_undefined_on_empty_groups():
    tasks = {str(i) for i in range(10)}
    none_flagged = dg.locator(set(), {"1", "2"}, tasks)
    assert none_flagged["precision"] is None
    assert none_flagged["holds"] is False and none_flagged["usable"] is False
    no_target = dg.locator({"1", "2"}, set(), tasks)
    assert no_target["recall"] is None
    assert no_target["holds"] is False and no_target["usable"] is False
    assert "precision -" in dg._line("x", none_flagged)
    assert "recall -" in dg._line("x", no_target)


def test_the_reference_is_undefined_when_no_task_is_mostly_wrong():
    assert dg.reference({"1"}, {"1": 3, "2": 2}, ["1", "2"], 3) is None


def test_tasks_without_one_run_in_every_repeat_are_counted():
    rows = [{"task_id": "1", "arm": "a"}, {"task_id": "2", "arm": "a"}]
    assert dg.incomplete([rows, rows, rows], "a") == set()
    assert dg.incomplete([rows, rows[:1], rows], "a") == {"2"}
    assert dg.incomplete([rows, rows + rows[:1], rows], "a") == {"1"}


def test_the_dabstep_report_stops_at_an_incomplete_roster(tmp_path: Path, capsys):
    for i in (1, 2, 3):
        tasks = ["1", "2", "3"] if i != 2 else ["1", "2"]
        for name, arm in (
            ("exp5-luna-r{}.jsonl", "manual_resolved"),
            ("exp5b-luna-r{}.jsonl", "manual_summed"),
        ):
            (tmp_path / name.format(i)).write_text(
                "".join(json.dumps(_dab_row(t, arm, "5", "5")) + "\n" for t in tasks),
                encoding="utf-8",
            )
    dg.report_dabstep(tmp_path, total_fee=set())
    out = capsys.readouterr().out
    assert "luna: 1 tasks lack one run in every repeat; not reported" in out
    assert "(58)" not in out


def test_the_replay_runs_on_one_thread_so_tied_rows_come_back_in_one_order(
    tmp_path: Path,
):
    db = _db(tmp_path / "shop.duckdb")
    row = {"answer": "```sql\nSELECT current_setting('threads') AS n\n```"}
    assert dg.lsb_value(row, db) == [(1,)]


def test_a_run_that_ended_at_an_error_or_the_limit_has_no_value():
    rows = [
        {"task_id": "1", "arm": "a", "verdict": "error", "answer": "the call failed"},
        {"task_id": "2", "arm": "a", "verdict": "hit_limit", "answer": "5"},
        {"task_id": "3", "arm": "a", "verdict": "incorrect", "answer": "5"},
    ]
    assert dg.values([rows], "a", dg.dabstep_value) == {
        "1": [None],
        "2": [None],
        "3": ["5"],
    }


def test_two_empty_tables_agree_only_in_the_sensitivity_reading():
    assert not dg.lsb_agree(ordered=False)([], [])
    lenient = dg.lsb_agree(ordered=False, empty_agrees=True)
    assert lenient([], [])
    assert not lenient([], [(1,)])
    assert not lenient(None, [])
    assert lenient([(1,)], [(1,)])
