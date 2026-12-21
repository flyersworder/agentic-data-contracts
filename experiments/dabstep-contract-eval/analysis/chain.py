"""Experiment 8, the chain in one sweep: predictions (60) to (72Q).

Three sweeps on DABStep, three repeats each, every arm of a sweep run
together in each repeat:

- A, gpt-6-luna, twelve arms on the 401 golded tasks: every step of the
  chain in one sweep, the two notes as a two-by-two design, and a note that
  states nothing new.
- B, gpt-6-sol, five arms on the 332 hard tasks: the reworded contract by
  two routes, and the emptied contract with and without the rule it keeps.
- C, qwen3.8-27b, four arms at 40 tool calls and the same four at the
  higher cap, on the 401 tasks.

Registered, as fixed in the run commit (FINDINGS, "The chain in one sweep"):

- directional, Holm within a sweep: A (60) (61) (63) (64) (66); C (71Q)
  (72Q). One holds when its estimate has the predicted sign and its
  Holm-adjusted two-sided shape-level p is below 0.05;
- criteria in exact run counts on the hard tasks: A (62), (65);
- bounds, the upper end of the 90% interval below +5 points: A (67), (68);
  B (69S);
- B (70S): the share of hard-task runs answering "Not Applicable" falls
  from the emptied contract to the one without its rule (the engine on that
  indicator, p below 0.05) and at least halves.

The end-to-end view decides every verdict; the official view is printed
beside. A run that errors, overflows or gives no answer is wrong and stays
in the denominator. The script prints nothing about a sweep whose grid of
rows is not complete: every task once per arm in each of three repeats, 199
rule-matching tasks in 25 shapes, 133 other hard tasks in 13.

Run:  uv run python analysis/chain.py [--sweep A B C] [--pilot FILE]
"""

from __future__ import annotations

import sys
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from dce import inference as inf  # noqa: E402
from dce.benchmarks.dabstep import CAP_ARMS, CAP_BASES, CAP_SUFFIX  # noqa: E402
from exact_match import VIEWS, scores_from  # noqa: E402
from hard_split import abstained  # noqa: E402

RUNS = 3
#: (tasks, shapes) the two parts of the hard tasks must have.
EXPECT_RATED = (199, 25)
EXPECT_OTHER = (133, 13)
#: Below this share of hard-task runs abstaining under the emptied contract,
#: the earlier figure (42%) was not reproduced and (70S) is not graded.
ABSTENTION_FLOOR = Fraction(1, 5)

Score = Mapping[str, Mapping[str, int]]


@dataclass(frozen=True)
class Sweep:
    """One model's arms, run together: a file per repeat."""

    model: str
    pattern: str
    arms: tuple[str, ...]
    tasks: int


SWEEPS: dict[str, Sweep] = {
    "A": Sweep(
        "gpt-6-luna",
        "exp8-luna-r{}.jsonl",
        (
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
        ),
        401,
    ),
    "B": Sweep(
        "gpt-6-sol",
        "exp8-sol-r{}.jsonl",
        (
            "schema_only",
            "contract_hollow",
            "contract_hollow_norule",
            "contract_plain_text",
            "contract_plain",
        ),
        332,
    ),
    "C": Sweep("qwen3.8-27b", "exp8-qwen-r{}.jsonl", (*CAP_BASES, *CAP_ARMS), 401),
}

#: sweep -> label -> (a, b, part): a beats b on that part.
DIRECTIONAL: dict[str, dict[str, tuple[str, str, str]]] = {
    "A": {
        "60": ("contract", "manual_prompt", "hard"),
        "61": ("contract", "contract_hollow", "hard"),
        "63": ("manual_resolved", "manual_prompt", "other hard"),
        "64": ("manual_summed", "manual_resolved", "rule-matching"),
        "66": ("contract_plain_text", "contract_text", "rule-matching"),
    },
    "C": {
        "71Q": (
            f"manual_summed{CAP_SUFFIX}",
            f"manual_resolved{CAP_SUFFIX}",
            "rule-matching",
        ),
        "72Q": (f"contract{CAP_SUFFIX}", f"manual_prompt{CAP_SUFFIX}", "hard"),
    },
}

#: sweep -> label -> (a, b, part): a does not lead b by 5 points or more.
BOUNDS: dict[str, dict[str, tuple[str, str, str]]] = {
    "A": {
        "67": ("contract_plain", "contract_plain_text", "rule-matching"),
        "68": ("manual_neutral", "manual_prompt", "hard"),
    },
    "B": {"69S": ("contract_plain", "contract_plain_text", "rule-matching")},
}

#: label -> (numerator, denominator), each (a, b) as run counts of a minus b
#: on the hard tasks. (62) holds below one half, (65) above it.
CRITERIA: dict[str, tuple[tuple[str, str], tuple[str, str]]] = {
    "62": (("contract_hollow", "schema_only"), ("contract", "schema_only")),
    "65": (("manual_summed", "manual_prompt"), ("contract", "manual_prompt")),
}


# ── The roster ──────────────────────────────────────────────────────────────


def roster_problems(
    repeats: list[list[dict]],
    *,
    arms: tuple[str, ...],
    rated: set[str],
    shapes: Mapping[str, str],
    tasks: int,
    expect_rated: tuple[int, int] = EXPECT_RATED,
    expect_other: tuple[int, int] = EXPECT_OTHER,
) -> list[str]:
    """What keeps the rows from being the planned grid; empty when it is
    complete. Three repeats; every task once in each arm of each repeat;
    `tasks` tasks in all, of which the hard ones are the expected
    rule-matching and other hard tasks in the expected numbers of shapes."""
    if len(repeats) != RUNS:
        return [f"{len(repeats)} repeats, expected {RUNS}"]
    seen = [
        Counter((str(r["task_id"]), r["arm"]) for r in rows if r["arm"] in arms)
        for rows in repeats
    ]
    ran = {t for count in seen for t, _ in count}
    hard = {
        str(r["task_id"])
        for rows in repeats
        for r in rows
        if r["arm"] in arms and r.get("level") == "hard"
    }
    out = []
    if len(ran) != tasks:
        out.append(f"{len(ran)} tasks, expected {tasks}")
    for i, count in enumerate(seen, start=1):
        for arm in arms:
            missing = sum((t, arm) not in count for t in ran)
            twice = sum(n > 1 for (_, a), n in count.items() if a == arm)
            if missing or twice:
                out.append(
                    f"repeat {i}, {arm}: {missing} tasks missing, "
                    f"{twice} more than once"
                )
    easy = tasks - expect_rated[0] - expect_other[0]
    if len(ran - hard) != easy:
        out.append(f"{len(ran - hard)} tasks that are not hard, expected {easy}")
    for name, among, (n_tasks, n_shapes) in (
        ("rule-matching", hard & rated, expect_rated),
        ("other hard", hard - rated, expect_other),
    ):
        unshaped = sum(t not in shapes for t in among)
        kinds = len({shapes[t] for t in among if t in shapes})
        if len(among) != n_tasks or unshaped or kinds != n_shapes:
            out.append(
                f"{name}: {len(among)} tasks in {kinds} shapes "
                f"({unshaped} without a shape), expected {n_tasks} in {n_shapes}"
            )
    return out


# ── Scores ──────────────────────────────────────────────────────────────────


def scores(
    repeats: Iterable[list[dict]], arms: tuple[str, ...], view: str
) -> dict[str, Counter[str]]:
    """Per arm, per task: the repeats `view` counts as right. A row with any
    other verdict (an error, an overflow, no answer) counts as wrong."""
    return scores_from(repeats, arms, VIEWS[view])


def right(score: Mapping[str, int], among: Iterable[str]) -> int:
    return sum(score.get(t, 0) for t in among)


def accuracy(score: Mapping[str, int], among: Iterable[str], runs: int = RUNS) -> float:
    among = list(among)
    return right(score, among) / (runs * len(among))


def differences(
    score: Score, a: str, b: str, tasks: Iterable[str], runs: int = RUNS
) -> dict[str, float]:
    """Task differences of a minus b, in fractions of the repeats."""
    return inf.task_differences(score[a], score[b], sorted(tasks), runs=runs)


# ── Directional predictions ─────────────────────────────────────────────────


def directional(
    score: Score, sweep: str, sets: Mapping[str, set[str]], shapes: Mapping[str, str]
) -> dict[str, dict]:
    """The sweep's directional predictions: per label the contrast, its
    two-sided shape-level p, the Holm-adjusted p over the sweep's family, and
    the verdict. A miss reads "not detectable over shapes" when the estimate
    is not negative and "reversed" when it is."""
    family = DIRECTIONAL[sweep]
    results = {
        label: inf.contrast(differences(score, a, b, sets[part]), shapes)
        for label, (a, b, part) in family.items()
    }
    adjusted = inf.holm({label: c.p for label, c in results.items()})
    out = {}
    for label, c in results.items():
        holds = bool(c.estimate > 0 and adjusted[label] < 0.05)
        if holds:
            reading = "holds"
        elif c.estimate < 0:
            reading = "reversed"
        else:
            reading = "not detectable over shapes"
        out[label] = {
            "result": c,
            "p": c.p,
            "holm": adjusted[label],
            "holds": holds,
            "reading": reading,
        }
    return out


# ── Criteria ────────────────────────────────────────────────────────────────


def criterion(
    score: Score, num: tuple[str, str], den: tuple[str, str], tasks: Iterable[str]
) -> Fraction | None:
    """The run-count difference of `num` over that of `den`, exactly; None
    unless the denominator is positive."""
    tasks = list(tasks)
    below = right(score[den[0]], tasks) - right(score[den[1]], tasks)
    if below <= 0:
        return None
    above = right(score[num[0]], tasks) - right(score[num[1]], tasks)
    return Fraction(above, below)


def criterion_counts(
    score: Score, num: tuple[str, str], den: tuple[str, str], tasks: Iterable[str]
) -> tuple[int, int]:
    """The two run-count differences a criterion divides, as they are."""
    tasks = list(tasks)
    return (
        right(score[num[0]], tasks) - right(score[num[1]], tasks),
        right(score[den[0]], tasks) - right(score[den[1]], tasks),
    )


def criteria(
    score: Score, sets: Mapping[str, set[str]], verdicts: Mapping[str, dict]
) -> dict[str, dict]:
    """(62) and (65) on the hard tasks. (62) is graded when the contract is
    above the bare schema and holds when the emptied contract's step is less
    than half of the contract's. (65) is graded when (60) holds and holds
    when both notes recover more than half of the lead."""
    hard = sorted(sets["hard"])
    half = Fraction(1, 2)
    out = {}
    for label, (num, den) in CRITERIA.items():
        share = criterion(score, num, den, hard)
        graded = share is not None
        if label == "65":
            graded = graded and bool(verdicts["60"]["holds"])
        if not graded or share is None:
            holds = None
        elif label == "62":
            holds = share < half
        else:
            holds = share > half
        out[label] = {"share": share, "graded": graded, "holds": holds}
    return out


# ── Bounds ──────────────────────────────────────────────────────────────────


def below_bound(upper: float) -> bool:
    """The upper end of a 90% interval is below the 5-point bound. The engine
    locates an end to `inf.TOLERANCE`, so an end that close to the bound is
    not counted as below it."""
    return bool(upper < inf.BOUND - inf.TOLERANCE)


def bound(
    score: Score, a: str, b: str, tasks: Iterable[str], shapes: Mapping[str, str]
) -> dict:
    """a does not lead b by 5 points or more. A failure reads "above the
    margin" when the whole 90% interval is at or above it, else "too wide to
    tell"."""
    c = inf.contrast(differences(score, a, b, tasks), shapes)
    holds = below_bound(c.ci90[1])
    if holds:
        reading = "holds"
    elif c.ci90[0] >= inf.BOUND:
        reading = "above the margin"
    else:
        reading = "too wide to tell"
    return {"result": c, "holds": holds, "reading": reading}


# ── The kept rule and abstention ────────────────────────────────────────────


def abstention(
    repeats: list[list[dict]],
    tasks: Iterable[str],
    shapes: Mapping[str, str],
    *,
    hollow: str = "contract_hollow",
    norule: str = "contract_hollow_norule",
) -> dict:
    """(70S). The share of runs on `tasks` answering "Not Applicable" in each
    arm, and the engine's contrast on that indicator, `norule` minus
    `hollow`. Not graded (`holds` None) when the emptied contract abstains on
    under a fifth of the runs: the earlier figure was not reproduced. Else it
    holds when the share falls with p below 0.05 and at least halves."""
    tasks = sorted(tasks)
    count = scores_from(repeats, (hollow, norule), abstained)
    total = len(repeats) * len(tasks)
    n_hollow, n_norule = right(count[hollow], tasks), right(count[norule], tasks)
    c = inf.contrast(
        inf.task_differences(count[norule], count[hollow], tasks, runs=len(repeats)),
        shapes,
    )
    reproduced = Fraction(n_hollow, total) >= ABSTENTION_FLOOR
    holds = None
    if reproduced:
        holds = bool(c.estimate < 0 and c.p < 0.05 and 2 * n_norule <= n_hollow)
    return {
        "hollow": Fraction(n_hollow, total),
        "norule": Fraction(n_norule, total),
        "result": c,
        "reproduced": reproduced,
        "holds": holds,
    }


# ── Estimates without a verdict ─────────────────────────────────────────────

#: The four simple effects of the two notes' two-by-two design, and the
#: summing note against a note of its length that states nothing new.
SIMPLE_EFFECTS: tuple[tuple[str, str, str], ...] = (
    ("wildcard note, without the summing note", "manual_resolved", "manual_prompt"),
    ("wildcard note, with the summing note", "manual_summed", "manual_sum_only"),
    ("summing note, without the wildcard note", "manual_sum_only", "manual_prompt"),
    ("summing note, with the wildcard note", "manual_summed", "manual_resolved"),
    ("summing note against the neutral note", "manual_sum_only", "manual_neutral"),
    ("wildcard note against the neutral note", "manual_resolved", "manual_neutral"),
)
BOOT_RESAMPLES = 10_000
BOOT_SEED = 2026


def difference_of_differences(
    score: Score,
    first: tuple[str, str],
    second: tuple[str, str],
    tasks: Iterable[str],
    shapes: Mapping[str, str],
) -> inf.Contrast:
    """(a - b) - (c - d) per task, read with the engine."""
    tasks = sorted(tasks)
    one = differences(score, *first, tasks)
    two = differences(score, *second, tasks)
    return inf.contrast({t: one[t] - two[t] for t in tasks}, shapes)


def interaction(
    score: Score, tasks: Iterable[str], shapes: Mapping[str, str]
) -> inf.Contrast:
    """The summing note's lift with the wildcard note minus its lift without
    it. Zero when the two notes add up; a zero that is not detectable does
    not show that they do."""
    return difference_of_differences(
        score,
        ("manual_summed", "manual_resolved"),
        ("manual_sum_only", "manual_prompt"),
        tasks,
        shapes,
    )


def own_part(
    score: Score,
    a: str,
    b: str,
    *,
    own: Iterable[str],
    other: Iterable[str],
    shapes: Mapping[str, str],
) -> dict:
    """A note's lift (a minus b) on its own part minus its lift on the other
    part, with a 95% percentile interval from resampling whole shapes within
    each part."""
    import numpy as np

    rng = np.random.default_rng(BOOT_SEED)
    estimate, draws = [], []
    for tasks in (own, other):
        sums, sizes = inf.shape_sums(differences(score, a, b, tasks), shapes)
        estimate.append(float(sums.sum() / sizes.sum()))
        pick = rng.integers(0, len(sums), (BOOT_RESAMPLES, len(sums)))
        draws.append(sums[pick].sum(axis=1) / sizes[pick].sum(axis=1))
    lo, hi = np.percentile(draws[0] - draws[1], [2.5, 97.5])
    return {
        "own": estimate[0],
        "other": estimate[1],
        "difference": estimate[0] - estimate[1],
        "interval": (float(lo), float(hi)),
    }


def leave_one_shape_out(
    diffs: Mapping[str, float], shapes: Mapping[str, str]
) -> dict[str, float]:
    """shape -> the mean task difference without that shape's tasks. A task
    without a shape is a shape of its own, as in the engine."""
    key = {t: shapes.get(t, f"solo:{t}") for t in diffs}
    out = {}
    for shape in sorted(set(key.values())):
        rest = [v for t, v in diffs.items() if key[t] != shape]
        out[shape] = sum(rest) / len(rest) if rest else 0.0
    return out


def per_repeat(
    repeats: Iterable[list[dict]], a: str, b: str, tasks: Iterable[str], view: str
) -> list[float]:
    """a's accuracy minus b's on `tasks`, one figure a repeat."""
    tasks = sorted(tasks)
    out = []
    for rows in repeats:
        score = scores([rows], (a, b), view)
        out.append(
            accuracy(score[a], tasks, runs=1) - accuracy(score[b], tasks, runs=1)
        )
    return out


def unread(rated: set[str], inspected: set[str], shapes: Mapping[str, str]) -> set[str]:
    """The rule-matching tasks outside every question shape of the failures
    read before the summing note was written."""
    read = {shapes[t] for t in inspected if t in shapes}
    return {t for t in rated if t not in inspected and shapes.get(t) not in read}


def largely_the_cap(*, at_high: float, at_low: float) -> bool:
    """An effect is called largely the cap only if it was positive at 40
    calls and its estimate at the higher cap is under half of that."""
    return bool(at_low > 0 and at_high < at_low / 2)


def cap_effects(
    score: Score, sets: Mapping[str, set[str]], shapes: Mapping[str, str]
) -> dict[str, inf.Contrast]:
    """Sweep C: each arm at the higher cap minus the same arm at 40 calls on
    each part, and the lead and the second note's lift at the higher cap
    minus the same at 40."""
    out = {}
    for base in CAP_BASES:
        for part in ("rule-matching", "other hard", "hard"):
            out[f"{base}, {part}"] = inf.contrast(
                differences(score, f"{base}{CAP_SUFFIX}", base, sets[part]), shapes
            )
    a, b, part = DIRECTIONAL["C"]["72Q"]
    out[f"the lead, {part}"] = difference_of_differences(
        score,
        (a, b),
        (a.removesuffix(CAP_SUFFIX), b.removesuffix(CAP_SUFFIX)),
        sets[part],
        shapes,
    )
    a, b, part = DIRECTIONAL["C"]["71Q"]
    out[f"the second note, {part}"] = difference_of_differences(
        score,
        (a, b),
        (a.removesuffix(CAP_SUFFIX), b.removesuffix(CAP_SUFFIX)),
        sets[part],
        shapes,
    )
    return out


#: Verdicts of a run that neither answered nor ended at one of the three
#: limits: it failed some other way, counts as wrong and must be seen.
FAILED_VERDICTS = frozenset(
    {"error", "post_run_error", "construction_error", "scoring_error", "truncated"}
)


def endings(
    repeats: Iterable[list[dict]], arms: tuple[str, ...], tasks: set[str]
) -> dict[str, dict[str, int]]:
    """arm -> how its runs on `tasks` ended: made to answer at a cap, no
    answer at a cap, the context window, a failure of another kind
    (`FAILED_VERDICTS`), and answers of "Not Applicable"."""
    keys = ("runs", "forced_answer", "hit_limit", "overflow", "failed", "abstained")
    out = {arm: dict.fromkeys(keys, 0) for arm in arms}
    for rows in repeats:
        for r in rows:
            if r["arm"] not in out or str(r["task_id"]) not in tasks:
                continue
            count = out[r["arm"]]
            count["runs"] += 1
            count["forced_answer"] += bool(r.get("forced_answer"))
            count["hit_limit"] += r.get("verdict") == "hit_limit"
            count["overflow"] += r.get("verdict") == "overflow"
            count["failed"] += r.get("verdict") in FAILED_VERDICTS
            count["abstained"] += abstained(r)
    return out


def second_budget(count: Mapping[str, int]) -> bool:
    """More than a tenth of an arm's runs had no answer of their own: a limit
    ended them, or they failed (a request that timed out twice, mostly)."""
    ended = sum(count[k] for k in ("forced_answer", "hit_limit", "overflow", "failed"))
    return 10 * ended > count["runs"]


def failed_verdicts(
    repeats: Iterable[list[dict]], arms: tuple[str, ...], tasks: set[str]
) -> dict[str, dict[str, int]]:
    """arm -> verdict -> runs on `tasks` that failed that way; arms without a
    failure are left out."""
    out: dict[str, Counter[str]] = {}
    for rows in repeats:
        for r in rows:
            if (
                r["arm"] in arms
                and str(r["task_id"]) in tasks
                and r.get("verdict") in FAILED_VERDICTS
            ):
                out.setdefault(r["arm"], Counter())[str(r["verdict"])] += 1
    return {arm: dict(kinds) for arm, kinds in out.items()}


def recovered_from_abstention(
    repeats: Iterable[list[dict]],
    tasks: set[str],
    view: str,
    *,
    hollow: str = "contract_hollow",
    norule: str = "contract_hollow_norule",
) -> dict[str, int]:
    """Of the runs the emptied contract abstains on, what the contract
    without its rule does on the same task in the same repeat."""
    correct = VIEWS[view]
    out = {"abstained": 0, "right": 0, "abstained again": 0, "wrong otherwise": 0}
    for rows in repeats:
        by_arm: dict[str, dict[str, dict]] = {hollow: {}, norule: {}}
        for r in rows:
            if r["arm"] in by_arm and str(r["task_id"]) in tasks:
                by_arm[r["arm"]][str(r["task_id"])] = r
        for task, row in by_arm[hollow].items():
            twin = by_arm[norule].get(task)
            if not abstained(row) or twin is None:
                continue
            out["abstained"] += 1
            if correct(twin):
                out["right"] += 1
            elif abstained(twin):
                out["abstained again"] += 1
            else:
                out["wrong otherwise"] += 1
    return out


# ── The cap pilot ───────────────────────────────────────────────────────────

#: The pilot's planned size: ten tasks in the four cap arms.
PILOT_RUNS = 10 * len(CAP_ARMS)


def pilot_lines(rows: Iterable[Mapping], *, expected: int = PILOT_RUNS) -> list[str]:
    """What may be read of the cap pilot: per cap arm how the runs ended and
    how long they grew, and whether more than a tenth overflowed. Nothing of
    what a run answered or how it was graded. Rows of other arms are left
    out, and the last row of a (task, arm) is the one read."""
    from statistics import median

    last: dict[tuple[str, str], Mapping] = {}
    for r in rows:
        if r["arm"] in CAP_ARMS:
            last[(str(r["task_id"]), r["arm"])] = r
    by_arm: dict[str, list[Mapping]] = {}
    for (_, arm), r in last.items():
        by_arm.setdefault(arm, []).append(r)
    lines, total, overflowed = [], 0, 0
    failed: Counter[str] = Counter()
    for arm in sorted(by_arm):
        runs = by_arm[arm]
        forced = sum(bool(r.get("forced_answer")) for r in runs)
        limit = sum(r.get("verdict") == "hit_limit" for r in runs)
        over = sum(r.get("verdict") == "overflow" for r in runs)
        other = Counter(
            str(r.get("verdict")) for r in runs if r.get("verdict") in FAILED_VERDICTS
        )
        failed += other
        total += len(runs)
        overflowed += over
        lines.append(
            f"{arm}: {len(runs)} runs; forced_answer {forced}, "
            f"hit_limit {limit}, overflow {over}, failed {sum(other.values())}"
        )
        sizes = []
        for field in ("turns", "input_tokens"):
            values = [int(r.get(field) or 0) for r in runs]
            sizes.append(f"{field} median {int(median(values))}, max {max(values)}")
        lines.append("   " + "; ".join(sizes))
    if total != expected:
        lines.append(f"{total} runs, expected {expected}: the pilot is not complete")
    if failed:
        kinds = ", ".join(f"{k} {n}" for k, n in sorted(failed.items()))
        lines.append(
            f"{sum(failed.values())} runs failed some other way ({kinds}): they "
            "are not counted as overflows; find out why before the cap is fixed"
        )
    if total:
        share = overflowed / total
        ruling = (
            "above 10%, the higher cap becomes 60"
            if 10 * overflowed > total
            else "at or under 10%, the higher cap stays"
        )
        lines.append(f"{overflowed} of {total} runs overflowed ({share:.1%}): {ruling}")
    return lines


# ── Provenance and replaced rows ────────────────────────────────────────────

#: A row with one of these verdicts never reached a model with its arm's
#: limits and contract, so it carries none of them.
UNBUILT_VERDICTS = frozenset({"construction_error"})
#: The verdicts a retry may replace: `--retry-pass` gives a run that ended in
#: an error one more attempt at the end of the sweep, and a construction
#: failure is retried before anything is billed.
RETRIED_VERDICTS = frozenset({"error", "construction_error"})


def provenance_problems(
    repeats: list[list[dict]], sweep: str, stems: list[str] | None = None
) -> list[str]:
    """What shows the rows are not this sweep's: an arm outside it, another
    model, limits that are not the arm's, more than one set of golds, more
    than one contract for an arm, or (given each repeat's file stem) a
    transcript filed under another repeat, as a copied file's would be."""
    from dce.agent import MAX_TOOL_CALLS, REQUEST_LIMIT
    from dce.benchmarks.dabstep import HIGH_CAP, HIGH_REQUEST_LIMIT

    spec = SWEEPS[sweep]
    out: list[str] = []
    golds: set[str] = set()
    digests: dict[str, set[str]] = {}
    for i, rows in enumerate(repeats, start=1):
        outside = Counter(r["arm"] for r in rows if r["arm"] not in spec.arms)
        if outside:
            out.append(
                f"repeat {i}: {sum(outside.values())} rows of arms outside the "
                f"sweep ({', '.join(sorted(outside))})"
            )
        mine = [r for r in rows if r["arm"] in spec.arms]
        models = Counter(
            str(r.get("model")) for r in mine if r.get("model") != spec.model
        )
        if models:
            out.append(
                f"repeat {i}: {sum(models.values())} rows of another model than "
                f"{spec.model} ({', '.join(sorted(models))})"
            )
        for arm in spec.arms:
            want = (
                (HIGH_CAP, HIGH_REQUEST_LIMIT)
                if arm in CAP_ARMS
                else (MAX_TOOL_CALLS, REQUEST_LIMIT)
            )
            off = sum(
                (r.get("tool_call_cap"), r.get("request_limit")) != want
                for r in mine
                if r["arm"] == arm and r.get("verdict") not in UNBUILT_VERDICTS
            )
            if off:
                out.append(
                    f"repeat {i}, {arm}: {off} rows not run at {want[0]} tool "
                    f"calls and {want[1]} requests"
                )
        if stems is not None:
            astray = sum(
                not str(r["trace_path"]).startswith(f"{stems[i - 1]}/")
                for r in mine
                if r.get("trace_path")
            )
            if astray:
                out.append(
                    f"repeat {i}: {astray} rows whose transcript is not under "
                    f"{stems[i - 1]}/"
                )
        for r in mine:
            golds.add(str(r.get("golds_hash")))
            if r.get("verdict") not in UNBUILT_VERDICTS:
                digests.setdefault(r["arm"], set()).add(str(r.get("contract_digest")))
    if len(golds) > 1:
        out.append(f"{len(golds)} gold sets, expected one")
    for arm in spec.arms:
        if len(digests.get(arm, ())) > 1:
            out.append(f"{arm}: {len(digests[arm])} contract digests, expected one")
    return out


def superseded(raw_repeats: list[list[dict]]) -> tuple[list[str], dict[str, int]]:
    """Rows a later row of the same task, arm and model replaced, from each
    repeat's rows in file order. A replaced row must have ended in an error
    (`RETRIED_VERDICTS`); any other is a problem. Returns the problems and,
    per arm, how many rows were replaced."""
    problems: list[str] = []
    counts: Counter[str] = Counter()
    for i, rows in enumerate(raw_repeats, start=1):
        seen: dict[tuple[str, str, str], dict] = {}
        bad: dict[str, Counter[str]] = {}
        for r in rows:
            key = (str(r["task_id"]), r["arm"], str(r.get("model")))
            before = seen.get(key)
            if before is not None:
                counts[r["arm"]] += 1
                if before.get("verdict") not in RETRIED_VERDICTS:
                    bad.setdefault(r["arm"], Counter())[str(before.get("verdict"))] += 1
            seen[key] = r
        for arm, kinds in sorted(bad.items()):
            problems.append(
                f"repeat {i}, {arm}: {sum(kinds.values())} rows replaced that had "
                f"not ended in an error ({', '.join(sorted(kinds))})"
            )
    return problems, dict(counts)


#: How many failures were read before the summing note was written
#: (`heldout_note`); (64) is printed again outside their question shapes.
INSPECTED = 34


def check_inspected(inspected: set[str]) -> None:
    """Refuse to go on if the rows that define the failures read are not
    there: the line "(64) outside the shapes read" would silently become
    (64) itself."""
    if len(inspected) != INSPECTED:
        raise SystemExit(
            f"{len(inspected)} failures read before the summing note, expected "
            f"{INSPECTED}: are exp5-luna and exp5b-luna in results/?"
        )


# ── The report ──────────────────────────────────────────────────────────────

PARTS = ("rule-matching", "other hard", "hard")
VIEW_ORDER = ("end-to-end", "official")


def _share(x: Fraction | None, counts: tuple[int, int]) -> str:
    runs = f"{counts[0]} / {counts[1]} runs"
    return f"{runs}, not graded" if x is None else f"{runs} = {float(x):.3f}"


def _verdict(holds: bool | None) -> str:
    return {True: "HOLDS", False: "FAILS", None: "NOT GRADED"}[holds]


def _spread(values: Iterable[float]) -> str:
    values = list(values)
    return f"{inf.points(min(values))} to {inf.points(max(values))}"


def report(
    results: Path,
    sweep: str,
    *,
    shapes: Mapping[str, str],
    rated: set[str],
    inspected: set[str] | None = None,
    emit=print,
) -> None:
    """Print one sweep: nothing but the problems unless its rows are the
    planned grid, run as planned."""
    from dce.stats import _graded, _raw_rows, load
    from hard_split import parts

    spec = SWEEPS[sweep]
    paths = [results / spec.pattern.format(i) for i in range(1, RUNS + 1)]
    paths = [p for p in paths if p.is_file()]
    repeats = [_graded(load(p)) for p in paths]
    if not repeats:
        emit(f"== sweep {sweep}, {spec.model}: no rows yet")
        return
    replaced_problems, replaced = superseded([_graded(_raw_rows(p)) for p in paths])
    problems = (
        roster_problems(
            repeats, arms=spec.arms, rated=rated, shapes=shapes, tasks=spec.tasks
        )
        + provenance_problems(repeats, sweep, [p.stem for p in paths])
        + replaced_problems
    )
    if problems:
        emit(
            f"== sweep {sweep}, {spec.model}: not graded, the rows are not "
            "the planned grid"
        )
        for problem in problems:
            emit(f"   {problem}")
        return

    rows = [r for rep in repeats for r in rep if r["arm"] in spec.arms]
    ran = {str(r["task_id"]) for r in rows}
    hard = {str(r["task_id"]) for r in rows if r.get("level") == "hard"}
    sets = parts(ran, hard, rated)
    score = {view: scores(repeats, spec.arms, view) for view in VIEW_ORDER}
    e2e = score["end-to-end"]
    sizes = ", ".join(f"{name} {len(among)}" for name, among in sets.items())
    emit(f"== sweep {sweep}, {spec.model}: k={RUNS}; tasks: {sizes}")
    emit(
        "-- rows replaced by a retry of an errored run, by arm: "
        + (", ".join(f"{a} {n}" for a, n in sorted(replaced.items())) or "none")
    )

    for view in VIEW_ORDER:
        emit(f"-- accuracy, {view} (%): " + ", ".join(sets))
        for arm in spec.arms:
            cells = "  ".join(
                f"{100 * accuracy(score[view][arm], among):5.1f}"
                for among in sets.values()
            )
            emit(f"   {arm:28s} {cells}")

    emit("-- how runs ended, hard tasks (share of runs)")
    kinds = failed_verdicts(repeats, spec.arms, sets["hard"])
    for arm, count in endings(repeats, spec.arms, sets["hard"]).items():
        n = count["runs"]
        emit(
            f"   {arm:28s} forced_answer {count['forced_answer'] / n:.1%}, "
            f"hit_limit {count['hit_limit'] / n:.1%}, "
            f"overflow {count['overflow'] / n:.1%}, "
            f"failed {count['failed'] / n:.1%}, "
            f"'Not Applicable' {count['abstained'] / n:.1%}"
        )
        if kinds.get(arm):
            emit(
                "      failed: "
                + ", ".join(f"{k} {v}" for k, v in sorted(kinds[arm].items()))
            )

    def both(label: str, read) -> None:
        """`read(score of a view)` -> a contrast, printed in both views."""
        for view in VIEW_ORDER:
            emit("   " + inf.line(f"{label}, {view}", read(score[view])))

    def estimate(label: str, a: str, b: str, part: str) -> None:
        both(
            f"{label}: {a} - {b}, {part}",
            lambda s: inf.contrast(differences(s, a, b, sets[part]), shapes),
        )

    def left_out(a: str, b: str, part: str) -> str:
        left = leave_one_shape_out(differences(e2e, a, b, sets[part]), shapes)
        return f"with one shape left out {_spread(left.values())}"

    verdicts: dict[str, dict] = {}
    if sweep in DIRECTIONAL:
        verdicts = directional(e2e, sweep, sets, shapes)
        official = directional(score["official"], sweep, sets, shapes)
        emit("-- directional predictions, Holm within the sweep; end-to-end decides")
        for label, v in verdicts.items():
            a, b, part = DIRECTIONAL[sweep][label]
            emit(
                "   "
                + inf.line(f"({label}) {a} - {b}, {part}", v["result"])
                + f"; Holm p = {inf.p_text(v['holm'])}: {_verdict(v['holds'])}"
                + f" ({v['reading']})"
            )
            other = official[label]
            flag = "" if other["holds"] == v["holds"] else " -- THE OTHER VERDICT"
            emit(
                f"      official view: {inf.points(other['result'].estimate)} pts, "
                f"Holm p = {inf.p_text(other['holm'])}: "
                f"{_verdict(other['holds'])}{flag}"
            )
            each = per_repeat(repeats, a, b, sets[part], "end-to-end")
            emit(
                "      per repeat "
                + ", ".join(inf.points(x) for x in each)
                + f"; {left_out(a, b, part)}"
            )

    if sweep == "A":
        hard_tasks = sorted(sets["hard"])
        emit("-- criteria, exact run counts on the hard tasks")
        for label, got in criteria(e2e, sets, verdicts).items():
            num, den = CRITERIA[label]
            emit(
                f"   ({label}) ({num[0]} - {num[1]}) / ({den[0]} - {den[1]}): "
                f"{_share(got['share'], criterion_counts(e2e, num, den, hard_tasks))}"
                f": {_verdict(got['holds'])}"
            )
            other = criteria(
                score["official"],
                sets,
                directional(score["official"], sweep, sets, shapes),
            )[label]
            counts = criterion_counts(score["official"], num, den, hard_tasks)
            flag = "" if other["holds"] == got["holds"] else " -- THE OTHER VERDICT"
            emit(
                f"      official view: {_share(other['share'], counts)}: "
                f"{_verdict(other['holds'])}{flag}"
            )
            each = [
                criterion_counts(
                    scores([rows], spec.arms, "end-to-end"), num, den, hard_tasks
                )
                for rows in repeats
            ]
            emit(
                f"      ({label}) per repeat, runs: "
                + ", ".join(f"{x} / {y}" for x, y in each)
            )

    if sweep in BOUNDS:
        emit("-- bounds: the upper end of the 90% interval below +5 points")
        for label, (a, b, part) in BOUNDS[sweep].items():
            got = bound(e2e, a, b, sets[part], shapes)
            emit(
                "   "
                + inf.line(f"({label}) {a} - {b}, {part}", got["result"])
                + f": {_verdict(got['holds'])} ({got['reading']})"
            )
            other = bound(score["official"], a, b, sets[part], shapes)
            flag = "" if other["holds"] == got["holds"] else " -- THE OTHER VERDICT"
            emit(
                "      official view: "
                f"90% {inf.interval(other['result'].ci90)}: "
                f"{_verdict(other['holds'])}{flag}"
            )
            each = per_repeat(repeats, a, b, sets[part], "end-to-end")
            emit(
                "      per repeat "
                + ", ".join(inf.points(x) for x in each)
                + f"; {left_out(a, b, part)}"
            )

    if sweep == "B":
        got = abstention(repeats, sets["hard"], shapes)
        emit("-- (70S) the kept rule and abstention, hard tasks")
        emit(
            f"   'Not Applicable': contract_hollow {float(got['hollow']):.1%}, "
            f"contract_hollow_norule {float(got['norule']):.1%}"
        )
        emit("   " + inf.line("norule - hollow, share abstaining", got["result"]))
        if not got["reproduced"]:
            emit(
                "   the emptied contract abstains on under 20% of runs: the "
                "earlier figure is not reproduced; NOT GRADED"
            )
        else:
            emit(f"   (70S): {_verdict(got['holds'])}")
        pair = ("contract_hollow_norule", "contract_hollow")
        count = scores_from(repeats, pair, abstained)
        each = [
            abstention([rows], sets["hard"], shapes)["result"].estimate
            for rows in repeats
        ]
        emit("   (70S) per repeat: " + ", ".join(inf.points(x) for x in each))
        left = leave_one_shape_out(differences(count, *pair, sets["hard"]), shapes)
        emit(f"   (70S) with one shape left out: {_spread(left.values())}")
        back = recovered_from_abstention(repeats, sets["hard"], "end-to-end")
        emit(
            f"   of {back['abstained']} runs the emptied contract abstains on, "
            f"without the rule: right {back['right']}, abstains again "
            f"{back['abstained again']}, wrong some other way "
            f"{back['wrong otherwise']}"
        )

    emit("-- estimates, no verdict")
    if sweep == "A":
        for part in PARTS:
            for label, a, b in SIMPLE_EFFECTS:
                estimate(label, a, b, part)
            both(
                f"interaction of the two notes, {part}",
                lambda s, part=part: interaction(s, sets[part], shapes),
            )
        for label, a, b, own, other in (
            (
                "wildcard note",
                "manual_resolved",
                "manual_prompt",
                "other hard",
                "rule-matching",
            ),
            (
                "summing note",
                "manual_summed",
                "manual_resolved",
                "rule-matching",
                "other hard",
            ),
        ):
            for view in VIEW_ORDER:
                got = own_part(
                    score[view], a, b, own=sets[own], other=sets[other], shapes=shapes
                )
                emit(
                    f"   {label}, its own part ({own}) minus the other, {view}: "
                    f"{inf.points(got['own'])} - {inf.points(got['other'])} = "
                    f"{inf.points(got['difference'])} pts, "
                    f"95% {inf.interval(got['interval'])}"
                )
        if inspected is not None:
            a, b, part = DIRECTIONAL["A"]["64"]
            among = unread(sets[part], inspected, shapes)
            both(
                f"(64) outside the shapes read, {len(among)} tasks",
                lambda s: inf.contrast(differences(s, a, b, among), shapes),
            )
    if sweep in ("A", "B"):
        full = "contract" if sweep == "A" else "contract_plain"
        estimate(
            "the emptied contract's step", "contract_hollow", "schema_only", "hard"
        )
        estimate(
            "the same without the rule", "contract_hollow_norule", "schema_only", "hard"
        )
        estimate("the full contract over it", full, "contract_hollow_norule", "hard")
        estimate(
            "route, reworded", "contract_plain", "contract_plain_text", "other hard"
        )
    if sweep == "A":
        estimate("route, original", "contract", "contract_text", "rule-matching")
        estimate("route, original", "contract", "contract_text", "other hard")
    if sweep in ("A", "C"):
        for part in PARTS:
            estimate(
                "noted manual against the contract", "manual_summed", "contract", part
            )
    if sweep == "C":
        for part in PARTS:
            a, b = f"manual_summed{CAP_SUFFIX}", f"contract{CAP_SUFFIX}"
            estimate("noted manual against the contract", a, b, part)
        for suffix in ("", CAP_SUFFIX):
            estimate(
                "first note",
                f"manual_resolved{suffix}",
                f"manual_prompt{suffix}",
                "other hard",
            )
        for view in VIEW_ORDER:
            for label, c in cap_effects(score[view], sets, shapes).items():
                emit("   " + inf.line(f"higher cap minus 40 calls: {label}, {view}", c))
        for label, key in (
            ("72Q", "the lead, hard"),
            ("71Q", "the second note, rule-matching"),
        ):
            a, b, part = DIRECTIONAL["C"][label]
            for view in VIEW_ORDER:
                high = inf.contrast(
                    differences(score[view], a, b, sets[part]), shapes
                ).estimate
                low = inf.contrast(
                    differences(
                        score[view],
                        a.removesuffix(CAP_SUFFIX),
                        b.removesuffix(CAP_SUFFIX),
                        sets[part],
                    ),
                    shapes,
                ).estimate
                said = largely_the_cap(at_high=high, at_low=low)
                emit(
                    f"   {key}, {view}: {inf.points(low)} pts at 40 calls, "
                    f"{inf.points(high)} at the higher cap: "
                    + ("largely the cap" if said else "not largely the cap")
                )
        for arm, count in endings(repeats, CAP_ARMS, sets["rule-matching"]).items():
            if second_budget(count):
                ended = sum(
                    count[k]
                    for k in ("forced_answer", "hit_limit", "overflow", "failed")
                )
                emit(
                    f"   {arm}: {ended / count['runs']:.1%} of rule-matching runs "
                    "were ended by a limit or failed: the higher cap is a second "
                    "budget, not no budget"
                )

    _earlier(results, sweep, sets, shapes, emit)


#: Contrasts that carry no verdict here and that an earlier block also has.
EARLIER_ESTIMATES: tuple[tuple[str, str, str, str], ...] = (
    ("the emptied contract's step", "contract_hollow", "schema_only", "hard"),
    ("the knowledge step", "contract", "contract_hollow", "hard"),
)


def _earlier(
    results: Path,
    sweep: str,
    sets: Mapping[str, set[str]],
    shapes: Mapping[str, str],
    emit,
) -> None:
    """Descriptive: each registered contrast an earlier block of three
    repeats also has, as it stood there, with the emptied contract's step and
    its share of abstentions."""
    from dce.stats import _graded, load
    from hard_split import BLOCKS

    family: dict[str, tuple[str, str, str]] = {
        **{f"({k})": v for k, v in DIRECTIONAL.get(sweep, {}).items()},
        **{f"({k})": v for k, v in BOUNDS.get(sweep, {}).items()},
    }
    if sweep in ("A", "B"):
        family |= {label: (a, b, part) for label, a, b, part in EARLIER_ESTIMATES}
    model = {"A": "gpt-6-luna", "B": "gpt-6-sol", "C": "qwen3.8"}[sweep]
    lines = []
    for block in BLOCKS:
        paths = [results / name for name in block.files]
        if (
            not block.label.startswith(model)
            or len(paths) != RUNS
            or not all(p.is_file() for p in paths)
        ):
            continue
        repeats = [_graded(load(p)) for p in paths]
        arms = tuple(sorted({r["arm"] for rows in repeats for r in rows}))
        score = scores(repeats, arms, "end-to-end")
        for label, (a, b, part) in family.items():
            a, b = a.removesuffix(CAP_SUFFIX), b.removesuffix(CAP_SUFFIX)
            if a in arms and b in arms:
                c = inf.contrast(differences(score, a, b, sets[part]), shapes)
                lines.append(
                    "   "
                    + inf.line(f"{label} in '{block.label}': {a} - {b}, {part}", c)
                )
        if sweep == "B" and "contract_hollow" in arms:
            count = endings(repeats, ("contract_hollow",), sets["hard"])
            got = count["contract_hollow"]
            lines.append(
                f"   'Not Applicable' in '{block.label}': contract_hollow "
                f"{got['abstained'] / got['runs']:.1%} of hard-task runs"
            )
    if lines:
        emit(
            "-- the same contrasts in earlier runs (descriptive; no claim "
            "rests on a difference)"
        )
        for line in lines:
            emit(line)


def main() -> None:
    import argparse
    import json

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument(
        "--sweep", nargs="*", choices=tuple(SWEEPS), default=list(SWEEPS)
    )
    parser.add_argument(
        "--pilot",
        type=Path,
        default=None,
        help="print only how the cap pilot's runs ended and how long they grew",
    )
    args = parser.parse_args()
    if args.pilot is not None:
        rows = [
            json.loads(line)
            for line in args.pilot.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        for line in pilot_lines(rows):
            print(line)
        return

    import heldout_note as hn
    import procedural_load as pl
    from contract_text import rule_matching
    from templates import shape_of

    first = pl.read_ratings(pl.PUBLIC_RATINGS, "r1")["dabstep"]
    second = pl.read_ratings(pl.PUBLIC_RATINGS, "r2")["dabstep"]
    rated = rule_matching(first, second)
    luna5 = hn.RUNS["gpt-6-luna"]["exp5"]
    inspected = hn.inspected(hn._rows(luna5, 1), hn._rows(luna5, 2), among=rated)
    check_inspected(inspected)
    for sweep in args.sweep:
        report(
            ROOT / "results",
            sweep,
            shapes=shape_of(),
            rated=rated,
            inspected=inspected,
        )


if __name__ == "__main__":
    main()
