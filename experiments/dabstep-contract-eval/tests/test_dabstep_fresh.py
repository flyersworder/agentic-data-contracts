"""Experiment 5f's benchmark: DABStep's database, arms, prompts and scorer,
over the fresh tasks of `prep/fresh/tasks.json`."""

import argparse
import hashlib
import json
from pathlib import Path

from dce.benchmark import BENCHMARK_NAMES, Benchmark, Task, benchmark_class
from dce.benchmarks.dabstep import SUM_NOTE
from dce.benchmarks.dabstep_fresh import ARMS, DEFAULT_TASKS, DABStepFresh

DOCS = {"manual": "FEE RULE ALPHA: match on card_scheme.", "payments_readme": "cols"}
RECORD = {
    "task_id": "fresh-B-003",
    "question": "What are the total fees (in euros) that X paid in the 2nd quarter?",
    "guidelines": "A number.",
    "part": "B",
    "shape": "quarter",
    "params": {"merchant": "X", "quarter": 2},
    "gold": "12.50",
    "single_rule": "7.00",
    "convention_matters": True,
}


def _file(tmp: Path, *records: dict) -> Path:
    path = tmp / "tasks.json"
    envelope = {"experiment": "5f", "tasks": list(records) or [RECORD]}
    path.write_text(json.dumps(envelope), encoding="utf-8")
    return path


def _bench(tmp: Path) -> DABStepFresh:
    return DABStepFresh.from_files(
        db=tmp / "d.duckdb", tasks_path=_file(tmp), docs=DOCS
    )


def test_the_registry_knows_dabstep_fresh():
    assert "dabstep_fresh" in BENCHMARK_NAMES
    assert benchmark_class("dabstep_fresh") is DABStepFresh


def test_it_satisfies_the_protocol(tmp_path):
    assert isinstance(_bench(tmp_path), Benchmark)


def test_its_arms_are_the_three_the_spec_runs():
    assert DABStepFresh.name == "dabstep_fresh"
    assert ARMS == DABStepFresh.arms == ("manual_resolved", "manual_summed", "contract")
    assert DABStepFresh.extra_arms == ()
    assert DABStepFresh.primary is None
    assert DABStepFresh.excluded_tasks == frozenset()
    assert DABStepFresh.group_label == "shape"
    assert DEFAULT_TASKS == Path("prep/fresh/tasks.json")


def test_a_task_is_dabsteps_prompt_grouped_by_shape(tmp_path):
    (task,) = _bench(tmp_path).tasks()
    assert task == Task(
        "fresh-B-003",
        f"{RECORD['question']}\n\nAnswer guidelines: A number.",
        "quarter",
        RECORD,
    )


def test_golds_come_from_the_task_file_and_grade_with_dabsteps_scorer(tmp_path):
    bench = _bench(tmp_path)
    (task,) = bench.tasks()
    assert bench.gold_ref(task) == "12.50"
    assert bench.grade(task, "12.5").verdict == "correct"
    assert bench.grade(task, "7.00").verdict == "incorrect"
    assert DABStepFresh.e2e_correct({"answer": "Working...\n\n12.50", "gold": "12.50"})


def test_rows_carry_part_and_shape_and_the_task_files_digest(tmp_path):
    path = _file(tmp_path)
    bench = DABStepFresh.from_files(
        db=tmp_path / "d.duckdb", tasks_path=path, docs=DOCS
    )
    (task,) = bench.tasks()
    assert bench.row_fields(task) == {"part": "B", "shape": "quarter"}
    assert bench.golds_hash() == hashlib.sha256(path.read_bytes()).hexdigest()


def test_the_noted_arm_carries_the_sum_note_and_the_resolved_arm_does_not(tmp_path):
    bench = _bench(tmp_path)
    (task,) = bench.tasks()
    db = tmp_path / "d.duckdb"
    assert SUM_NOTE in bench.build_arm("manual_summed", task, db).system_prompt
    assert SUM_NOTE not in bench.build_arm("manual_resolved", task, db).system_prompt


def test_its_flags_live_beside_every_other_benchmarks(tmp_path):
    parser = argparse.ArgumentParser()
    for name in BENCHMARK_NAMES:
        benchmark_class(name).add_arguments(parser)
    path = _file(tmp_path)
    args = parser.parse_args(
        ["--db", str(tmp_path / "d.duckdb"), "--fresh-tasks", str(path)]
    )
    assert args.fresh_tasks == path
    assert DABStepFresh.from_args(args, docs=DOCS).golds_hash() == (
        hashlib.sha256(path.read_bytes()).hexdigest()
    )


def test_the_committed_task_file_loads():
    root = Path(__file__).resolve().parents[1]
    bench = DABStepFresh.from_files(
        db=root / "data" / "dabstep.duckdb", tasks_path=root / DEFAULT_TASKS, docs=DOCS
    )
    tasks = bench.tasks()
    assert len(tasks) == 120
    assert {t.group for t in tasks} == {
        "total_fees_month", "total_fees_day",
        "quarter", "scheme_month", "credit_month", "window",
    }  # fmt: skip
    assert all(bench.gold_ref(t) for t in tasks)
