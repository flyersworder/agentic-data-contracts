"""Experiment 5f's fresh total-fee questions as a `Benchmark`.

DABStep's database, arms, prompts and scorer, unchanged; only the tasks and
their golds differ. Both come from `prep/fresh/tasks.json`, which
`prep/fresh/make_tasks.py` writes and the repository commits, so the rows'
`golds_hash` is that file's sha256. Spec:
docs/superpowers/specs/2026-11-06-experiment-5f-fresh-instances-design.md.

Flags: DABStep's `--db` names the database; `--fresh-tasks` is this
benchmark's only flag of its own, since the runner adds every benchmark's
flags to one parser.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from dce.benchmark import Task
from dce.benchmarks.dabstep import CONTEXT_DIR, DABStep, load_docs

#: The arms 5f runs: the manual with the first note, with both notes, and the
#: governed contract as a reference.
ARMS: tuple[str, ...] = ("manual_resolved", "manual_summed", "contract")
DEFAULT_TASKS = Path("prep/fresh/tasks.json")


class DABStepFresh(DABStep):
    name = "dabstep_fresh"
    arms = ARMS
    extra_arms: tuple[str, ...] = ()
    roles = {"manual_plus": "manual_resolved", "contract": "contract"}
    primary = None
    group_label = "shape"
    excluded_tasks: frozenset[str] = frozenset()
    task_set_label = "fresh total-fee task set"
    excluded_reason = "(none excluded)"
    excluded_source = "-"

    @classmethod
    def from_files(  # ty: ignore[invalid-method-override]
        cls,
        *,
        db: Path,
        tasks_path: Path = DEFAULT_TASKS,
        docs: dict[str, str] | None = None,
        context_dir: Path = CONTEXT_DIR,
    ) -> DABStepFresh:
        raw = tasks_path.read_bytes()
        records = json.loads(raw.decode("utf-8"))["tasks"]
        return cls(
            db=db,
            golds={r["task_id"]: r["gold"] for r in records},
            golds_hash=hashlib.sha256(raw).hexdigest(),
            docs=load_docs(context_dir) if docs is None else docs,
            records=records,
        )

    @classmethod
    def add_arguments(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--fresh-tasks",
            type=Path,
            default=DEFAULT_TASKS,
            help="(dabstep_fresh) the task file; the database is --db",
        )

    @classmethod
    def from_args(  # ty: ignore[invalid-method-override]
        cls, args: argparse.Namespace, docs: dict[str, str] | None = None
    ) -> DABStepFresh:
        return cls.from_files(db=args.db, tasks_path=args.fresh_tasks, docs=docs)

    @staticmethod
    def task(record: dict) -> Task:
        prompt = f"{record['question']}\n\nAnswer guidelines: {record['guidelines']}"
        return Task(
            task_id=record["task_id"],
            prompt=prompt,
            group=record["shape"],
            meta=record,
        )

    def row_fields(self, task: Task) -> dict:
        return {"part": task.meta["part"], "shape": task.meta["shape"]}
