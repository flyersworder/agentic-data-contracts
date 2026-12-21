"""Experiment 5g: both notes on gpt-6-sol, run together with the contract.

Four arms together in each repeat, k=3, gpt-6-sol, the 401 golded DABStep
tasks: `manual_prompt` (the manual), `manual_resolved` (plus the wildcard
note), `manual_summed` (plus the summing note as well) and `contract`.
gpt-6-sol was the one repeated model never given the second note; its
`manual_resolved` and `contract` scores came from separate runs.

Contrasts, each on the 199 rule-matching tasks end-to-end (primary), and on
the hard tasks and all 401 beside; the official and exact views are
exploratory:
- N2, the second note: `manual_summed` - `manual_resolved`;
- N1, the first note: `manual_resolved` - `manual_prompt`;
- H, the headline: `manual_summed` - `contract`;
- L, the contract's lead: `contract` - `manual_prompt`.

Every contrast is read with the registered engine (`dce.inference`): the
task-weighted mean difference, the shape-level sign-flip p, 90% and 95%
intervals by test inversion, the shape bootstrap and task signs beside.

Registered, on the rule-matching tasks, end-to-end:
  (56S) N2: `manual_summed` beats `manual_resolved`, shape-level p < 0.05
        and a positive estimate. The one confirmatory test, so no
        multiplicity correction.
  (57S) H: an estimate with its intervals, no verdict.
  The share of the contract's lead the notes recover, in point estimate:
  (`manual_resolved` - `manual_prompt`) / L for the first note, and
  (`manual_summed` - `manual_prompt`) / L for both.

Readings, fixed in the run commit (`reading`):
- (56S) fails: the two-fact attribution is not extended to gpt-6-sol.
- (56S) holds and both notes recover more than half of L: most of the
  contract's lead on these tasks is the two facts, on this model too.
- "Level with the contract" is said only if, besides, H's 90% interval lies
  within -5 and +5 points; otherwise H is reported as an estimate.
- (56S) holds and the notes recover half of L or less: the second note
  lifts the manual, and most of the lead is something else.

Drift check: each rerun arm within 3 points of its earlier run on every
subset (`manual_prompt` and `contract` against the panel, `manual_resolved`
against its own run); a larger drift is flagged, and that arm's cross-run
comparisons are not made.

Amended before any row was read (see FINDINGS, the amendment under this
experiment's plan): nothing is reported unless every repeat holds each of
the 401 tasks once in each arm, with 199 rule-matching tasks in 25 shapes;
the shares are exact fractions of run counts, so exactly half is "half or
less"; without a positive lead no share is named; an interval end within
the engine's resolution of the bound is not inside it; and an earlier run
that lacks an arm gives no drift baseline.

Files (results/): `exp5g-sol-r{1,2,3}.jsonl`. Prints aggregates only; the
rule-matching ratings are public (`ratings/procedural-load`).

Run:  uv run python analysis/sol_notes.py [--views all]
"""

from __future__ import annotations

import sys
from collections import Counter
from collections.abc import Iterable, Mapping
from fractions import Fraction
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from dce import inference as inf  # noqa: E402
from dce.stats import _graded, load  # noqa: E402
from exact_match import VIEWS, scores_from  # noqa: E402

FILES = "exp5g-sol-r{}.jsonl"
REPEATS = (1, 2, 3)
RUNS = len(REPEATS)
ARMS = ("manual_prompt", "manual_resolved", "manual_summed", "contract")
#: name -> (a, b): a's task mean minus b's.
CONTRASTS: dict[str, tuple[str, str]] = {
    "N2": ("manual_summed", "manual_resolved"),
    "N1": ("manual_resolved", "manual_prompt"),
    "H": ("manual_summed", "contract"),
    "L": ("contract", "manual_prompt"),
}
#: label, contrast, kind.
PREDICTIONS: tuple[tuple[str, str, str], ...] = (
    ("(56S)", "N2", "superiority"),
    ("(57S)", "H", "estimate"),
)
#: Where each rerun arm ran before, for the drift check.
EARLIER = {
    "manual_prompt": "gpt6-panel-r{}.jsonl",
    "contract": "gpt6-panel-r{}.jsonl",
    "manual_resolved": "gpt6-resolved-r{}.jsonl",
}
DRIFT_POINTS = 0.03
#: Golded tasks, rule-matching tasks among them, and their shapes.
EXPECT = (401, 199, 25)
#: The end-to-end view first: it is the primary one.
VIEW_ORDER = ("end-to-end", "official", "exact, full message", "exact, final paragraph")

Score = Mapping[str, Mapping[str, int]]


def differences(
    score: Score, name: str, tasks: Iterable[str], runs: int = RUNS
) -> dict[str, float]:
    """Task differences of contrast `name` over `tasks`."""
    a, b = CONTRASTS[name]
    return inf.task_differences(score[a], score[b], list(tasks), runs=runs)


def prediction(
    label: str, score: Score, tasks: Iterable[str], shapes: Mapping[str, str]
) -> dict:
    """One registered prediction: the contrast and the verdict (None for an
    estimate)."""
    name, kind = next((n, k) for lab, n, k in PREDICTIONS if lab == label)
    c = inf.contrast(differences(score, name, sorted(tasks)), shapes)
    holds = (c.p < 0.05 and c.estimate > 0) if kind == "superiority" else None
    return {"label": label, "contrast": name, "kind": kind, "result": c, "holds": holds}


def _right(score: Mapping[str, int], among: Iterable[str]) -> int:
    return sum(score.get(t, 0) for t in among)


def _acc(score: Mapping[str, int], among: Iterable[str]) -> float:
    among = list(among)
    return _right(score, among) / (RUNS * len(among))


def share_recovered(score: Score, tasks: Iterable[str]) -> dict:
    """The contract's lead over the manual on `tasks`, and the share of it
    the first note and both notes recover: exact fractions of run counts
    (None without a positive lead)."""
    tasks = list(tasks)
    base = _right(score["manual_prompt"], tasks)
    gap = _right(score["contract"], tasks) - base
    lead = gap / (RUNS * len(tasks))
    if gap <= 0:
        return {"lead": lead, "first": None, "both": None}
    return {
        "lead": lead,
        "first": Fraction(_right(score["manual_resolved"], tasks) - base, gap),
        "both": Fraction(_right(score["manual_summed"], tasks) - base, gap),
    }


def level(ci90: tuple[float, float]) -> bool:
    """Both ends of the 90% interval inside the bound. The engine finds an
    end to `inf.TOLERANCE`, from the inside, so an end that close to the
    bound is not counted as inside it."""
    return bool(
        -inf.BOUND + inf.TOLERANCE < ci90[0] and ci90[1] < inf.BOUND - inf.TOLERANCE
    )


def reading(*, holds: bool, both: Fraction | float | None, level: bool) -> str:
    """How the outcome reads, as fixed in the run commit."""
    if not holds:
        return (
            "not extended: the two-fact attribution is not shown on gpt-6-sol; "
            "it holds on two of the three repeated models"
        )
    if both is None:
        return (
            "the second note lifts the manual; the contract has no lead over "
            "the manual on these tasks, so no share is named"
        )
    if both <= Fraction(1, 2):
        return "the second note lifts the manual; most of the lead is something else"
    if level:
        return "most of the lead is the two facts, and level with the contract within 5"
    return "most of the lead is the two facts; the residual is an estimate"


def roster_problems(
    repeats: Iterable[list[dict]],
    *,
    rated: set[str],
    shapes: Mapping[str, str],
    expect: tuple[int, int, int] = EXPECT,
    arms: tuple[str, ...] = ARMS,
) -> list[str]:
    """What keeps the rows from being the planned grid: every task once in
    each arm of each repeat, and the expected number of tasks, rule-matching
    tasks and shapes. Empty when the grid is complete."""
    n_tasks, n_rated, n_shapes = expect
    seen = [
        Counter((str(r["task_id"]), r["arm"]) for r in rows if r["arm"] in arms)
        for rows in repeats
    ]
    tasks = {t for count in seen for t, _ in count}
    out = []
    if len(tasks) != n_tasks:
        out.append(f"{len(tasks)} tasks, expected {n_tasks}")
    for i, count in enumerate(seen, start=1):
        for arm in arms:
            missing = sum((t, arm) not in count for t in tasks)
            twice = sum(n > 1 for (_, a), n in count.items() if a == arm)
            if missing or twice:
                out.append(
                    f"repeat {i}, {arm}: {missing} tasks missing, "
                    f"{twice} more than once"
                )
    rm = rated & tasks
    if len(rm) != n_rated:
        out.append(f"{len(rm)} rule-matching tasks, expected {n_rated}")
    unshaped = sum(t not in shapes for t in rm)
    kinds = len({shapes[t] for t in rm if t in shapes})
    if unshaped or kinds != n_shapes:
        out.append(
            f"{unshaped} rule-matching tasks without a shape; "
            f"{kinds} shapes, expected {n_shapes}"
        )
    return out


def drift(now: Mapping[str, int], before: Mapping[str, int], among: set[str]) -> dict:
    """A rerun arm against its earlier run on `among`."""
    gap = _acc(now, among) - _acc(before, among)
    return {
        "now": _acc(now, among),
        "before": _acc(before, among),
        "gap": gap,
        "flagged": round(abs(gap), 9) > DRIFT_POINTS,
    }


def _repeats(results: Path, pattern: str) -> list[list[dict]] | None:
    paths = [results / pattern.format(i) for i in REPEATS]
    if not all(p.is_file() for p in paths):
        return None
    return [_graded(load(p)) for p in paths]


def report(
    results: Path,
    *,
    shapes: Mapping[str, str],
    rated: set[str],
    views: tuple[str, ...] = VIEW_ORDER,
    expect: tuple[int, int, int] = EXPECT,
) -> None:
    got = _repeats(results, FILES)
    if got is None:
        print("no experiment 5g results yet")
        return
    problems = roster_problems(got, rated=rated, shapes=shapes, expect=expect)
    if problems:
        print("the rows are not the planned grid; nothing is reported:")
        for problem in problems:
            print("   " + problem)
        return
    tasks = {str(r["task_id"]) for rows in got for r in rows}
    hard = {str(r["task_id"]) for rows in got for r in rows if r.get("level") == "hard"}
    rm = rated & tasks
    subsets = (("rule-matching", rm), ("hard", hard), ("all", tasks))
    score = {view: scores_from(got, ARMS, VIEWS[view]) for view in views}
    e2e = score["end-to-end"]
    print(f"== gpt-6-sol: accuracy, end-to-end strict, k={RUNS}")
    for label, among in subsets:
        print(
            f"   {label:14s} {len(among):4d} tasks  "
            + "  ".join(f"{a} {_acc(e2e[a], among):.1%}" for a in ARMS)
        )
    for view in views:
        tag = "primary" if view == "end-to-end" else "exploratory"
        print(f"== contrasts, {view} ({tag})")
        for label, among in subsets:
            for name in CONTRASTS:
                d = differences(score[view], name, sorted(among))
                print("   " + inf.line(f"{name}, {label}", inf.contrast(d, shapes)))
    print("== share of the contract's lead recovered (end-to-end, point estimates)")
    for label, among in subsets:
        s = share_recovered(e2e, among)
        if s["both"] is None:
            print(f"   {label}: no lead ({inf.points(s['lead'])} pts)")
        else:
            print(
                f"   {label}: lead {inf.points(s['lead'])} pts; first note "
                f"{float(s['first']):.0%}, both notes {float(s['both']):.0%}"
            )
    print("== drift, each rerun arm against its earlier run (end-to-end)")
    for arm, pattern in EARLIER.items():
        earlier = _repeats(results, pattern)
        if earlier is None:
            print(f"   {arm}: no earlier files ({pattern.format('*')})")
            continue
        if roster_problems(
            earlier, rated=rated, shapes=shapes, expect=expect, arms=(arm,)
        ):
            print(f"   {arm}: earlier run incomplete; no drift baseline")
            continue
        before = scores_from(earlier, (arm,), VIEWS["end-to-end"])[arm]
        for label, among in subsets:
            r = drift(e2e[arm], before, among)
            flag = "  DRIFT: cross-run comparisons not made" if r["flagged"] else ""
            print(
                f"   {arm} {label}: now {r['now']:.1%}, before {r['before']:.1%}, "
                f"{inf.points(r['gap'])} pts{flag}"
            )
    print(f"== registered, rule-matching ({len(rm)} tasks), end-to-end")
    outcomes = {
        o["label"]: o
        for o in (prediction(lab, e2e, rm, shapes) for lab, _, _ in PREDICTIONS)
    }
    for o in outcomes.values():
        c = o["result"]
        verdict = {True: "holds", False: "fails", None: "estimate"}[o["holds"]]
        print(
            f"{o['label']} {verdict} ({o['kind']}, {o['contrast']}): "
            f"{inf.points(c.estimate)} pts, 90% {inf.interval(c.ci90)}, "
            f"95% {inf.interval(c.ci95)}, shape p = {inf.p_text(c.p)}"
        )
    both = share_recovered(e2e, rm)["both"]
    print(
        "reading: "
        + reading(
            holds=bool(outcomes["(56S)"]["holds"]),
            both=both,
            level=level(outcomes["(57S)"]["result"].ci90),
        )
    )


def main() -> None:
    import argparse

    import procedural_load as pl
    from contract_text import rule_matching
    from templates import shape_of

    parser = argparse.ArgumentParser()
    parser.add_argument("--views", choices=("primary", "all"), default="all")
    args = parser.parse_args()
    first = pl.read_ratings(pl.PUBLIC_RATINGS, "r1")["dabstep"]
    second = pl.read_ratings(pl.PUBLIC_RATINGS, "r2")["dabstep"]
    report(
        ROOT / "results",
        shapes=shape_of(),
        rated=rule_matching(first, second),
        views=VIEW_ORDER if args.views == "all" else ("end-to-end",),
    )


if __name__ == "__main__":
    main()
