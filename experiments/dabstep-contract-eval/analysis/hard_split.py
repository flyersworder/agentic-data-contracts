"""The hard tasks in two parts, and what an arm did when it was not right.

Exploratory. Written on 2026-11-24 from existing rows, after internal
reviews of the paper asked for it; no prediction covers anything printed
here and no run was made for it.

The paper reports DABStep on the 199 rule-matching tasks, on the 332 hard
tasks and on all 401. Every rule-matching task is hard, so the hard tasks
are those 199 and 133 others, which no table showed. This script prints,
for every block of runs the paper draws on:

- accuracy on the 199, on the other 133 hard tasks, on the 332 and on all
  401, end-to-end and, where the two differ, on the official view;
- how often each arm exceeded a usage cap and was made to answer
  (`forced_answer`); in all but a handful of runs the cap is the 40 tool
  calls of `dce.agent.MAX_TOOL_CALLS`, not the 50 model requests;
- how often each arm answered "Not Applicable", which DABStep's answer
  guidelines allow; it is the gold of three easy tasks and of no hard one.

and, for the blocks with three repeats, the paper's contrasts on each part
with the shape-level engine (`dce.inference`), the second note's lift split
by whether either arm ran out of tool calls, and how many of the runs the
emptied contract lost to the bare schema were abstentions.

Prints aggregates only; the rule-matching ratings are public
(`ratings/procedural-load`).

Run:  uv run python analysis/hard_split.py
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from dce import inference as inf  # noqa: E402
from dce.stats import _graded, load  # noqa: E402
from exact_match import VIEWS, scores_from  # noqa: E402

ARM_ORDER = (
    "schema_only",
    "contract_hollow",
    "manual_prompt",
    "manual_resolved",
    "manual_summed",
    "contract_text",
    "contract_text_noted",
    "contract_plain_text",
    "contract",
    "contract_noted",
    "contract_plain",
)

#: name -> (a, b): a's task mean minus b's.
CONTRASTS: dict[str, tuple[str, str]] = {
    "empty tools": ("contract_hollow", "schema_only"),
    "knowledge step": ("contract", "contract_hollow"),
    "contract minus schema": ("contract", "schema_only"),
    "contract minus manual": ("contract", "manual_prompt"),
    "first note": ("manual_resolved", "manual_prompt"),
    "second note": ("manual_summed", "manual_resolved"),
    "noted manual minus contract": ("manual_summed", "contract"),
    "route, original": ("contract", "contract_text"),
    "route, reworded": ("contract_plain", "contract_plain_text"),
}


@dataclass(frozen=True)
class Block:
    """Arms run together: one file per repeat."""

    label: str
    files: tuple[str, ...]


def _three(pattern: str) -> tuple[str, ...]:
    return tuple(pattern.format(i) for i in (1, 2, 3))


BLOCKS: tuple[Block, ...] = (
    Block("gpt-6-sol, ablation", _three("gpt6-panel-r{}.jsonl")),
    Block("qwen3.8, ablation", _three("qwen38-panel-r{}.jsonl")),
    Block("gpt-5.6-sol, ablation (one run)", ("sol-full.jsonl",)),
    Block("sonnet 5, ablation (one run)", ("sonnet5-full.jsonl",)),
    Block("glm, ablation (one run)", ("glm-full.jsonl",)),
    Block("deepseek, ablation (one run)", ("dsflash-full.jsonl",)),
    Block("gpt-6-luna, first note", _three("luna-resolved-r{}.jsonl")),
    Block("qwen3.8, first note", _three("qwen38-resolved-r{}.jsonl")),
    Block("gpt-6-luna, original contract by two routes", _three("exp5-luna-r{}.jsonl")),
    Block("qwen3.8, second note and two routes", _three("exp5-qwen-r{}.jsonl")),
    Block("gpt-6-luna, second note", _three("exp5b-luna-r{}.jsonl")),
    Block("gpt-6-luna, reworded contract", _three("exp5e-luna-r{}.jsonl")),
    Block("qwen3.8, reworded contract", _three("exp5e-qwen-r{}.jsonl")),
    Block("gpt-6-sol, both notes", _three("exp5g-sol-r{}.jsonl")),
)


def abstained(row: Mapping) -> bool:
    """The answer opens with DABStep's "Not Applicable"."""
    return str(row.get("answer") or "").strip().lower().startswith("not applicable")


def forced(row: Mapping) -> bool:
    """The run exceeded a usage cap (nearly always the tool-call cap) and
    was made to answer."""
    return bool(row.get("forced_answer"))


def parts(tasks: set[str], hard: set[str], rated: set[str]) -> dict[str, set[str]]:
    """The task sets the tables use, in print order. The rule-matching tasks
    are a part of the hard ones; a rule-matching task that is not hard would
    make "other hard" something else, so it is refused."""
    rm = rated & tasks
    stray = rm - hard
    if stray:
        raise ValueError(f"{len(stray)} rule-matching tasks are not hard")
    return {
        "rule-matching": rm,
        "other hard": hard - rm,
        "hard": set(hard),
        "all": set(tasks),
    }


@dataclass(frozen=True)
class Tally:
    """Rows of one arm within a set of tasks."""

    runs: int
    right: int
    forced: int
    abstained: int

    @property
    def accuracy(self) -> float:
        return self.right / self.runs

    @property
    def forced_rate(self) -> float:
        return self.forced / self.runs

    @property
    def abstained_rate(self) -> float:
        return self.abstained / self.runs


def tally(
    rows: Iterable[Mapping], among: set[str], *, correct: Callable[[dict], bool]
) -> dict[str, Tally]:
    """arm -> its rows on the tasks `among`, counted."""
    count: dict[str, list[int]] = {}
    for r in rows:
        if str(r["task_id"]) not in among:
            continue
        c = count.setdefault(r["arm"], [0, 0, 0, 0])
        c[0] += 1
        c[1] += bool(correct(dict(r)))
        c[2] += forced(r)
        c[3] += abstained(r)
    return {arm: Tally(*c) for arm, c in count.items()}


def finished_split(
    a: Mapping[str, int],
    b: Mapping[str, int],
    forced_a: Mapping[str, int],
    forced_b: Mapping[str, int],
    tasks: Iterable[str],
    *,
    runs: int,
) -> dict[str, tuple[int, float, float] | None]:
    """Arms a and b on the tasks where neither had a forced run ("finished")
    and on the rest ("capped"): task count, a's accuracy, b's accuracy.
    None for a part with no task."""
    groups: dict[str, list[str]] = {"finished": [], "capped": []}
    for t in tasks:
        capped = forced_a.get(t, 0) or forced_b.get(t, 0)
        groups["capped" if capped else "finished"].append(t)

    def read(among: list[str]) -> tuple[int, float, float] | None:
        if not among:
            return None
        n = runs * len(among)
        return (
            len(among),
            sum(a.get(t, 0) for t in among) / n,
            sum(b.get(t, 0) for t in among) / n,
        )

    return {name: read(among) for name, among in groups.items()}


def lost_runs(
    repeats: Iterable[list[dict]],
    a: str,
    b: str,
    among: set[str],
    *,
    correct: Callable[[dict], bool],
    flag: Callable[[Mapping], bool],
) -> tuple[int, int]:
    """Runs where arm a was right and arm b, in the same repeat on the same
    task, was not; and how many of b's rows among them `flag` marks."""
    lost = flagged = 0
    for rows in repeats:
        by_arm: dict[str, dict[str, dict]] = {a: {}, b: {}}
        for r in rows:
            task = str(r["task_id"])
            if r["arm"] in by_arm and task in among:
                by_arm[r["arm"]][task] = r
        for task, row_a in by_arm[a].items():
            row_b = by_arm[b].get(task)
            if row_b is None or not correct(row_a) or correct(row_b):
                continue
            lost += 1
            flagged += bool(flag(row_b))
    return lost, flagged


def _ordered(arms: Iterable[str]) -> list[str]:
    arms = set(arms)
    return [a for a in ARM_ORDER if a in arms] + sorted(arms - set(ARM_ORDER))


def _table(
    rows: list[dict], sets: Mapping[str, set[str]], view: str, *, rates: bool
) -> None:
    correct = VIEWS[view]
    by_set = {name: tally(rows, among, correct=correct) for name, among in sets.items()}
    for arm in _ordered(by_set["all"]):
        cells = []
        for name in sets:
            t = by_set[name].get(arm)
            if t is None:
                cells.append(f"{name} -")
            elif rates:
                cells.append(
                    f"{name} {t.accuracy:.1%} "
                    f"(capped {t.forced_rate:.1%}, n/a {t.abstained_rate:.1%})"
                )
            else:
                cells.append(f"{name} {t.accuracy:.1%}")
        print(f"   {arm:20s} " + "  ".join(cells))


def report(results: Path, *, shapes: Mapping[str, str], rated: set[str]) -> None:
    e2e, official = VIEWS["end-to-end"], VIEWS["official"]
    for block in BLOCKS:
        paths = [results / name for name in block.files]
        if not all(p.is_file() for p in paths):
            print(f"== {block.label}: files missing, skipped")
            continue
        repeats = [_graded(load(p)) for p in paths]
        rows = [r for rep in repeats for r in rep]
        runs = len(repeats)
        tasks = {str(r["task_id"]) for r in rows}
        hard = {str(r["task_id"]) for r in rows if r.get("level") == "hard"}
        sets = parts(tasks, hard, rated)
        sizes = ", ".join(f"{name} {len(among)}" for name, among in sets.items())
        print(f"== {block.label}; k={runs}; tasks: {sizes}")
        print("   end-to-end, strict (share of runs capped, share 'Not Applicable')")
        _table(rows, sets, "end-to-end", rates=True)
        if any(e2e(r) != official(r) for r in rows):
            print("   official view")
            _table(rows, sets, "official", rates=False)
        if runs < 3:
            continue
        arms = tuple(_ordered({r["arm"] for r in rows}))
        views = ("end-to-end", "official")
        score = {v: scores_from(repeats, arms, VIEWS[v]) for v in views}
        differ = score["end-to-end"] != score["official"]
        for name, (a, b) in CONTRASTS.items():
            if a not in arms or b not in arms:
                continue
            for view in views if differ else ("end-to-end",):
                for part in ("rule-matching", "other hard", "hard"):
                    d = inf.task_differences(
                        score[view][a], score[view][b], sorted(sets[part]), runs=runs
                    )
                    c = inf.contrast(d, shapes)
                    print("   " + inf.line(f"{name}, {part}, {view}", c))
        flagged = scores_from(repeats, arms, forced)
        for a, b in (CONTRASTS["second note"], CONTRASTS["contract minus manual"]):
            if a not in arms or b not in arms:
                continue
            split = finished_split(
                score["end-to-end"][a],
                score["end-to-end"][b],
                flagged[a],
                flagged[b],
                sorted(sets["rule-matching"]),
                runs=runs,
            )
            for part, got in split.items():
                if got is None:
                    continue
                n, acc_a, acc_b = got
                print(
                    f"   {a} against {b}, rule-matching, {part}: {n} tasks, "
                    f"{acc_a:.1%} against {acc_b:.1%}, {inf.points(acc_a - acc_b)} pts"
                )
        if {"schema_only", "contract_hollow"} <= set(arms):
            for part in ("rule-matching", "other hard"):
                lost, na = lost_runs(
                    repeats,
                    "schema_only",
                    "contract_hollow",
                    sets[part],
                    correct=e2e,
                    flag=abstained,
                )
                print(
                    f"   runs the bare schema got right and the emptied contract "
                    f"did not, {part}: {lost}, of which 'Not Applicable': {na}"
                )


def main() -> None:
    import procedural_load as pl
    from contract_text import rule_matching
    from templates import shape_of

    first = pl.read_ratings(pl.PUBLIC_RATINGS, "r1")["dabstep"]
    second = pl.read_ratings(pl.PUBLIC_RATINGS, "r2")["dabstep"]
    report(ROOT / "results", shapes=shape_of(), rated=rule_matching(first, second))


if __name__ == "__main__":
    main()
