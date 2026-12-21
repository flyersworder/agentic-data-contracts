"""Does disagreement between repeats point to the missing fact?

A signal that needs no reference answer: the agent disagreeing with itself
across the three repeats of a task. The plan, its definitions, the four
predictions and how each outcome reads were committed before anything was
computed (FINDINGS.md, *Does disagreement between repeats point to the
missing fact?*). Existing rows only; no new run.

  value    what a run submitted. DABStep: the final paragraph of its answer.
           LiveSQLBench: the result table of its graded SQL, run read-only
           under the grader's own cleaning. None when there is none.
  agree    both runs have a value and the benchmark's own scorer accepts one
           against the other, in either order.
  flagged  the three repeats do not all agree with each other.
  target   DABStep: the note-fixable tasks (`manual_summed` right in at
           least two more repeats than `manual_resolved`, end-to-end), and
           beside it the 45 total-fee tasks, which use no gold.
           LiveSQLBench: the tasks both Opus raters call undetermined,
           against those both call determined.

Per benchmark and model: the share flagged, recall, precision, the base
rate, the reference (the target's share among tasks wrong in at least two
repeats), and a one-sided Fisher exact test of enrichment. Estimates beside:
among tasks wrong in all three repeats, the share where the repeats agree.

Registered: (58) gpt-6-luna and (58Q) Qwen 3.8 on DABStep, (59) and (59Q)
on LiveSQLBench: precision above the base rate, p < 0.05. Disagreement is
called a usable locator only at recall of 0.5 or more and precision of at
least twice the base rate.

LiveSQLBench needs the private databases (`$LSB_PRIVATE`, default
~/data/livesqlbench) to re-run the stored SQL. Prints aggregates only.

Run:  uv run python analysis/disagreement.py [--skip-lsb] [--empty-agrees]
"""

from __future__ import annotations

import os
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from itertools import combinations
from pathlib import Path

import duckdb
from scipy.stats import fisher_exact

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from dce.benchmarks import lsb_grade  # noqa: E402
from dce.grade import final_paragraph, score  # noqa: E402
from dce.stats import ANSWER_VERDICTS, _as_e2e, _graded, load  # noqa: E402

REPEATS = (1, 2, 3)
RUNS = len(REPEATS)
#: label -> model, the file with `manual_resolved`, the file with `manual_summed`.
DABSTEP = {
    "(58)": ("luna", "exp5-luna-r{}.jsonl", "exp5b-luna-r{}.jsonl"),
    "(58Q)": ("qwen", "exp5-qwen-r{}.jsonl", "exp5-qwen-r{}.jsonl"),
}
#: Not a prediction: added when experiment 5g is in.
DABSTEP_LATER = {"sol": ("exp5g-sol-r{}.jsonl", "exp5g-sol-r{}.jsonl")}
LSB = {"(59)": ("luna", "luna-r{}.jsonl"), "(59Q)": ("qwen", "qwen38-r{}.jsonl")}
BEFORE, AFTER, LSB_ARM = "manual_resolved", "manual_summed", "manual_prompt"
TOTAL_FEE = ("total_fees_day", "total_fees_month", "total_fees_year")
PRIVATE = Path(os.environ.get("LSB_PRIVATE", Path.home() / "data/livesqlbench"))

Agree = Callable[[object, object], bool]


def flagged(vals: Iterable[object], agree: Agree) -> bool:
    """True unless every pair of repeats agrees."""
    return not all(agree(a, b) for a, b in combinations(list(vals), 2))


def values(
    repeats: Iterable[list[dict]], arm: str, value: Callable[[dict], object]
) -> dict[str, list]:
    """task -> its value in each repeat. None where the run is missing or
    ended at an error or the turn limit: such a run gave no answer, whatever
    text its row carries."""
    repeats = list(repeats)
    out: dict[str, list] = {}
    for i, rows in enumerate(repeats):
        for r in rows:
            if r["arm"] == arm:
                answered = r.get("verdict") in ANSWER_VERDICTS
                out.setdefault(str(r["task_id"]), [None] * len(repeats))[i] = (
                    value(r) if answered else None
                )
    return out


def incomplete(repeats: Iterable[list[dict]], arm: str) -> set[str]:
    """Tasks that do not have exactly one `arm` run in every repeat."""
    seen = [
        Counter(str(r["task_id"]) for r in rows if r["arm"] == arm) for rows in repeats
    ]
    tasks = set().union(*seen) if seen else set()
    return {t for t in tasks if any(count[t] != 1 for count in seen)}


def right_counts(repeats: Iterable[list[dict]], arm: str) -> Counter:
    """task -> repeats in which `arm` is right (the rows' own verdicts)."""
    count: Counter = Counter()
    for rows in repeats:
        for r in rows:
            if r["arm"] == arm:
                count[str(r["task_id"])] += r["verdict"] == "correct"
    return count


def locator(flag: set[str], target: set[str], tasks: set[str]) -> dict:
    """How well `flag` locates `target` within `tasks`."""
    flag, target = flag & tasks, target & tasks
    both = len(flag & target)
    table = [
        [both, len(flag) - both],
        [len(target) - both, len(tasks) - len(flag) - len(target) + both],
    ]
    base = len(target) / len(tasks)
    precision = both / len(flag) if flag else None
    recall = both / len(target) if target else None
    p = float(fisher_exact(table, alternative="greater")[1])
    defined = precision is not None and recall is not None
    return {
        "flagged": len(flag) / len(tasks),
        "recall": recall,
        "precision": precision,
        "base": base,
        "p": p,
        "holds": defined and precision > base and p < 0.05,
        "usable": defined and recall >= 0.5 and precision >= 2 * base,
    }


def reference(
    target: set[str], right: Mapping[str, int], tasks: Iterable[str], runs: int
) -> float | None:
    """The target's share among tasks wrong in at least two repeats: what a
    team with reference answers would be reading (None without such tasks)."""
    wrong = [t for t in tasks if runs - right.get(t, 0) >= 2]
    return sum(t in target for t in wrong) / len(wrong) if wrong else None


def repeated_share(
    vals: Mapping[str, list],
    right: Mapping[str, int],
    among: Iterable[str],
    agree: Agree | Mapping[str, Agree],
    runs: int,
) -> tuple[int, int]:
    """Of the tasks in `among` wrong in every repeat, how many give one
    repeated value: (repeated, wrong in all)."""
    wrong = [t for t in among if t in vals and right.get(t, 0) == 0]
    same = 0
    for t in wrong:
        fn = agree[t] if isinstance(agree, Mapping) else agree
        same += len(vals[t]) == runs and not flagged(vals[t], fn)
    return same, len(wrong)


# ── DABStep ─────────────────────────────────────────────────────────────────


def dabstep_value(row: dict) -> str | None:
    return final_paragraph(row.get("answer")) or None


def dabstep_agree(a, b) -> bool:
    return a is not None and b is not None and (score(a, b) or score(b, a))


def note_fixable(
    resolved: Mapping[str, int], summed: Mapping[str, int], tasks: Iterable[str]
) -> set[str]:
    return {t for t in tasks if summed.get(t, 0) - resolved.get(t, 0) >= 2}


def _repeats(results: Path, pattern: str, *, e2e: bool) -> list[list[dict]] | None:
    paths = [results / pattern.format(i) for i in REPEATS]
    if not all(p.is_file() for p in paths):
        return None
    rows = [_graded(load(p)) for p in paths]
    return [_as_e2e(r) for r in rows] if e2e else rows


def _share(x: float | None) -> str:
    return "-" if x is None else f"{x:.0%}"


def _line(label: str, o: dict) -> str:
    return (
        f"   {label}: flagged {o['flagged']:.0%}, recall {_share(o['recall'])}, "
        f"precision {_share(o['precision'])}, base rate {o['base']:.0%}, "
        f"Fisher p = {o['p']:.2g}"
    )


def _verdict(label: str, o: dict) -> str:
    holds = "holds" if o["holds"] else "fails"
    if not o["holds"]:
        use = "no enrichment"
    elif o["usable"]:
        use = "a usable locator"
    else:
        use = "enrichment that misses most of the target or is too imprecise"
    return f"{label} {holds}: {use}"


def _repeated_lines(vals, right, target: set[str], tasks: set[str], agree) -> list[str]:
    out = []
    for name, among in (("target", target & tasks), ("other", tasks - target)):
        same, n = repeated_share(vals, right, sorted(among), agree, RUNS)
        share = f"{same / n:.0%}" if n else "-"
        out.append(
            f"   wrong in all three, {name}: {same} of {n} give one repeated "
            f"value ({share})"
        )
    return out


def _dabstep_model(label, model, before, after, results, total_fee) -> None:
    got = _repeats(results, before, e2e=True)
    noted = _repeats(results, after, e2e=True)
    if got is None or noted is None:
        print(f"== DABStep, {model}: no files")
        return
    gaps = incomplete(got, BEFORE) | incomplete(noted, AFTER)
    if gaps:
        print(
            f"== DABStep, {model}: {len(gaps)} tasks lack one run in every repeat; "
            "not reported"
        )
        return
    vals = values(got, BEFORE, dabstep_value)
    tasks = set(vals)
    right = right_counts(got, BEFORE)
    fixable = note_fixable(right, right_counts(noted, AFTER), tasks)
    flag = {t for t in tasks if flagged(vals[t], dabstep_agree)}
    print(
        f"== DABStep, {model}: {len(tasks)} tasks, {BEFORE}, "
        f"{len(fixable)} note-fixable"
    )
    o = locator(flag, fixable, tasks)
    print(_line("note-fixable", o))
    print(
        "   reference (among tasks wrong at least twice): "
        f"{_share(reference(fixable, right, tasks, RUNS))}"
    )
    if label:
        print(_verdict(label, o))
    for line in _repeated_lines(vals, right, fixable, tasks, dabstep_agree):
        print(line)
    fee = total_fee & tasks
    print(
        _line(f"total-fee ({len(fee)} tasks, no gold used)", locator(flag, fee, tasks))
    )


def report_dabstep(results: Path, *, total_fee: set[str]) -> None:
    for label, (model, before, after) in DABSTEP.items():
        _dabstep_model(label, model, before, after, results, total_fee)
    for model, (before, after) in DABSTEP_LATER.items():
        if all((results / before.format(i)).is_file() for i in REPEATS):
            _dabstep_model(None, model, before, after, results, total_fee)


# ── LiveSQLBench ────────────────────────────────────────────────────────────


def lsb_value(row: dict, db_path: Path) -> list[tuple] | None:
    """The result of the run's graded SQL, as the grader computes it."""
    sql = lsb_grade.extract_sql(row.get("answer"))
    if sql is None:
        return None
    con = lsb_grade.connect_readonly(db_path)
    try:
        # One thread: with more, rows tied in the sort order (or not sorted)
        # come back in a different order from one replay to the next, and an
        # ordered result then disagrees with itself.
        con.execute("SET threads = 1")
        return lsb_grade.run_sql(
            con, lsb_grade.clean([sql]), seconds=lsb_grade.GRADE_SECONDS
        )
    except (lsb_grade.GradeTimeout, lsb_grade.GradeTooLarge, duckdb.Error):
        # The failures the grader itself grades wrong; anything else is a
        # fault of this replay and must not pass for a disagreement.
        return None
    finally:
        con.close()


def lsb_agree(*, ordered: bool, empty_agrees: bool = False) -> Agree:
    """The grader's table match, either way round. It never accepts an empty
    table, so two empty results do not agree; `empty_agrees` lets them, for
    the sensitivity reading only."""

    def agree(a, b) -> bool:
        if empty_agrees and a == [] and b == []:
            return True
        if not a or not b:
            return False
        left, right = [tuple(r) for r in a], [tuple(r) for r in b]
        return lsb_grade.matches(left, right, ordered) or lsb_grade.matches(
            right, left, ordered
        )

    return agree


def report_lsb(
    results: Path,
    *,
    group: Mapping[str, str],
    db_dir: Path,
    empty_agrees: bool = False,
) -> None:
    for label, (model, pattern) in LSB.items():
        got = _repeats(results, pattern, e2e=False)
        if got is None:
            print(f"== LiveSQLBench, {model}: no files")
            continue
        got = [
            [r for r in rows if r["subset"] == "primary" and r["arm"] == LSB_ARM]
            for rows in got
        ]
        gaps = incomplete(got, LSB_ARM)
        if gaps:
            print(
                f"== LiveSQLBench, {model}: {len(gaps)} tasks lack one run in every "
                "repeat; not reported"
            )
            continue
        meta = {str(r["task_id"]): r for rows in got for r in rows}
        vals = values(
            got, LSB_ARM, lambda r: lsb_value(r, db_dir / f"{r['db']}.duckdb")
        )
        agree = {
            t: lsb_agree(ordered=bool(meta[t]["order"]), empty_agrees=empty_agrees)
            for t in vals
        }
        tasks = {t for t in vals if group.get(t) in ("determined", "undetermined")}
        target = {t for t in tasks if group[t] == "undetermined"}
        right = right_counts(got, LSB_ARM)
        flag = {t for t in tasks if flagged(vals[t], agree[t])}
        print(
            f"== LiveSQLBench, {model}: {len(tasks)} tasks, {LSB_ARM}, "
            f"{len(target)} undetermined"
        )
        o = locator(flag, target, tasks)
        print(_line("undetermined", o))
        print(
            "   reference (among tasks wrong at least twice): "
            f"{_share(reference(target, right, tasks, RUNS))}"
        )
        print(_verdict(label, o))
        for line in _repeated_lines(vals, right, target, tasks, agree):
            print(line)


def _total_fee_tasks() -> set[str]:
    import re

    import coverage as cv

    golded, _ = cv.load_golded()
    rx = [r for k, _, r in cv.FAMILIES if k in TOTAL_FEE]
    return {
        str(t["task_id"])
        for t in golded
        if any(re.match(r, t["question"].strip()) for r in rx)
    }


def main() -> None:
    report_dabstep(ROOT / "results", total_fee=_total_fee_tasks())
    if "--skip-lsb" in sys.argv[1:]:
        return
    import lsb_kb_clarity as kb

    first, second = kb.all_ratings()
    group = {t: kb.consensus(first[t], second[t]) for t in first if t in second}
    report_lsb(
        ROOT / "results/livesqlbench",
        group=group,
        db_dir=PRIVATE / "duckdb",
        empty_agrees="--empty-agrees" in sys.argv[1:],
    )


if __name__ == "__main__":
    main()
