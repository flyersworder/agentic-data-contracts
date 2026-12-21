"""Experiment 5f: the second note on fresh total-fee questions.

Spec: docs/superpowers/specs/2026-11-06-experiment-5f-fresh-instances-design.md.
Fixed before the run, with the predictions:

- (54) gpt-6-luna and (54Q) qwen3.8-27b, Part A (80 fresh instances of the
  read shapes): `manual_summed` beats `manual_resolved` by a one-sided sign
  test over tasks, each scored 0-3 by its correct runs over the three
  repeats, ties dropped, p < 0.05, AND the direction holds in both shapes.
- (55) and (55Q), Part B (40 tasks in four new shapes): the same test, the
  direction holding in at least three of the four shapes.
- The direction holds in a shape when `manual_summed` has strictly more
  correct runs, pooled over the shape's tasks and repeats, than
  `manual_resolved`; a tie does not hold.
- Estimates, no verdict: the lift `manual_summed` - `manual_resolved`, and
  `manual_summed` - `contract`, in points with a 90% bootstrap interval over
  tasks (10,000 resamples, seed 0).

Primary view end-to-end strict: a run that errors or hits the turn limit is
wrong. The official strict view is printed beside it.

Run:  uv run python analysis/fresh_note.py
"""

from __future__ import annotations

import json
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path

import numpy as np
from scipy.stats import binomtest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from dce.stats import _as_e2e, _graded, load, rescore  # noqa: E402

TASKS = ROOT / "prep" / "fresh" / "tasks.json"
RESULTS = ROOT / "results" / "dabstep_fresh"
FILES = {
    "gpt-6-luna": "exp5f-luna-r{}.jsonl",
    "qwen3.8-27b": "exp5f-qwen-r{}.jsonl",
}
REPEATS = (1, 2, 3)
SUMMED, RESOLVED, CONTRACT = "manual_summed", "manual_resolved", "contract"
ARMS = (RESOLVED, SUMMED, CONTRACT)
#: (model, part) -> (label, shapes in which the direction must hold).
PREDICTIONS = {
    ("gpt-6-luna", "A"): ("(54)", 2),
    ("qwen3.8-27b", "A"): ("(54Q)", 2),
    ("gpt-6-luna", "B"): ("(55)", 3),
    ("qwen3.8-27b", "B"): ("(55Q)", 3),
}
ALPHA = 0.05

Score = Mapping[str, Counter]


def scores(repeats: Iterable[list[dict]]) -> dict[str, Counter]:
    """arm -> task -> correct runs over the repeats. Any verdict but
    `correct` counts as wrong."""
    out: dict[str, Counter] = defaultdict(Counter)
    for rows in repeats:
        for r in rows:
            out[r["arm"]][str(r["task_id"])] += r["verdict"] == "correct"
    return out


def missing(
    repeats: list[list[dict]], task_ids: Iterable[str], arms: Iterable[str]
) -> list[tuple[int, str, str]]:
    """(repeat, task, arm) units with no row."""
    out = []
    for i, rows in enumerate(repeats, start=1):
        have = {(str(r["task_id"]), r["arm"]) for r in rows}
        out += [(i, t, a) for t in task_ids for a in arms if (t, a) not in have]
    return out


def foreign(repeats: list[list[dict]], model: str) -> list[tuple[int, str, str, str]]:
    """(repeat, task, arm, model) of every row whose model is not `model`."""
    return [
        (i, str(r["task_id"]), r["arm"], r["model"])
        for i, rows in enumerate(repeats, start=1)
        for r in rows
        if r["model"] != model
    ]


def prepared(rows: list[dict]) -> list[dict]:
    """Rows as every view reads them: re-graded with the current scorer, as
    `dce.stats` does, and without ungolded tasks."""
    return _graded(rescore(rows))


def sign_test(
    score: Score, a: str, b: str, tasks: Iterable[str]
) -> tuple[int, int, float]:
    """Tasks `a` leads, tasks `b` leads, and the one-sided p that `a` leads."""
    tasks = list(tasks)
    up = sum(score[a][t] > score[b][t] for t in tasks)
    down = sum(score[a][t] < score[b][t] for t in tasks)
    if not up + down:
        return up, down, 1.0
    return up, down, float(binomtest(up, up + down, 0.5, alternative="greater").pvalue)


def directions(
    score: Score, a: str, b: str, shapes: Mapping[str, list[str]]
) -> dict[str, bool]:
    return {
        shape: sum(score[a][t] for t in ids) > sum(score[b][t] for t in ids)
        for shape, ids in shapes.items()
    }


def holds(p: float, direction: Mapping[str, bool], need: int) -> bool:
    return p < ALPHA and sum(direction.values()) >= need


def _diffs(score: Score, a: str, b: str, tasks: Iterable[str]) -> np.ndarray:
    return np.array(
        [(score[a][t] - score[b][t]) / len(REPEATS) for t in tasks], dtype=float
    )


def lift(score: Score, a: str, b: str, tasks: Iterable[str]) -> float:
    """`a` - `b` in accuracy (a fraction) over `tasks` and the repeats."""
    return float(_diffs(score, a, b, tasks).mean())


def bootstrap(
    score: Score,
    a: str,
    b: str,
    tasks: Iterable[str],
    *,
    level: float = 0.90,
    seed: int = 0,
    n: int = 10_000,
) -> tuple[float, float]:
    d = _diffs(score, a, b, tasks)
    rng = np.random.default_rng(seed)
    means = d[rng.integers(0, len(d), size=(n, len(d)))].mean(axis=1)
    tail = 100 * (1 - level) / 2
    lo, hi = np.percentile(means, [tail, 100 - tail])
    return float(lo), float(hi)


def _acc(score: Score, arm: str, tasks: list[str]) -> float:
    return sum(score[arm][t] for t in tasks) / (len(REPEATS) * len(tasks))


def _pts(x: float) -> str:
    return f"{100 * x:+.1f}"


def report(model: str, view: str, score: Score, tasks: list[dict]) -> None:
    for part in "AB":
        mine = [t for t in tasks if t["part"] == part]
        ids = [t["task_id"] for t in mine]
        shapes: dict[str, list[str]] = defaultdict(list)
        for t in mine:
            shapes[t["shape"]].append(t["task_id"])
        label, need = PREDICTIONS[(model, part)]
        up, down, p = sign_test(score, SUMMED, RESOLVED, ids)
        direction = directions(score, SUMMED, RESOLVED, shapes)
        verdict = "holds" if holds(p, direction, need) else "fails"
        accs = ", ".join(f"{a} {_acc(score, a, ids):.1%}" for a in ARMS)
        print(f"   Part {part} ({len(ids)} tasks): {accs}")
        print(
            f"   {label} summed vs resolved: tasks {up} / {down}, one-sided "
            f"p = {p:.2g}; direction in {sum(direction.values())} of "
            f"{len(direction)} shapes (need {need}): {verdict}"
            + ("" if view == "end-to-end strict" else " [secondary view]")
        )
        for a, b in ((SUMMED, RESOLVED), (SUMMED, CONTRACT)):
            lo, hi = bootstrap(score, a, b, ids)
            print(
                f"     {a} - {b}: {_pts(lift(score, a, b, ids))} points, "
                f"90% bootstrap [{_pts(lo)}, {_pts(hi)}]"
            )
        for shape, sids in shapes.items():
            accs = "  ".join(f"{a} {_acc(score, a, sids):.1%}" for a in ARMS)
            mark = "holds" if direction[shape] else "does not hold"
            print(f"     {shape:17s} ({len(sids)}): {accs}  direction {mark}")


def main() -> None:
    tasks = json.loads(TASKS.read_text(encoding="utf-8"))["tasks"]
    ids = [t["task_id"] for t in tasks]
    for part in "AB":
        mine = [t for t in tasks if t["part"] == part]
        moved = sum(t["convention_matters"] for t in mine)
        print(
            f"Part {part}: the summing convention moves the answer by more "
            f"than 0.5% on {moved} of {len(mine)} tasks"
        )
    views: dict[str, Callable[[list[dict]], list[dict]]] = {
        "end-to-end strict": _as_e2e,
        "official strict": lambda rows: rows,
    }
    for model, pattern in FILES.items():
        paths = [RESULTS / pattern.format(i) for i in REPEATS]
        absent = [p.name for p in paths if not p.is_file()]
        if absent:
            print(f"== {model}: not run yet ({', '.join(absent)} missing)")
            continue
        repeats = [prepared(load(p)) for p in paths]
        others = foreign(repeats, model)
        if others:
            raise SystemExit(
                f"{model}: {len(others)} rows of another model, e.g. {others[:3]}"
            )
        gaps = missing(repeats, ids, ARMS)
        if gaps:
            raise SystemExit(f"{model}: {len(gaps)} units have no row, e.g. {gaps[:3]}")
        for view, as_view in views.items():
            print(f"== {model}, {view}")
            report(model, view, scores(as_view(rows) for rows in repeats), tasks)


if __name__ == "__main__":
    main()
