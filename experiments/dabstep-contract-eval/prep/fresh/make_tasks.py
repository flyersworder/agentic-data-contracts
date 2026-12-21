"""Experiment 5f's tasks: total-fee questions DABStep does not ask, over its
database, with golds from the views compiled from the frozen contract.

Spec: docs/superpowers/specs/2026-11-06-experiment-5f-fresh-instances-design.md.

Part A, fresh instances of the read shapes (80):
- `total_fees_month`: every merchant-month no DABStep `total_fees_month`
  task names (40 of 60);
- `total_fees_day`: 8 merchant-days per merchant, drawn with seed 5 from the
  days no DABStep task of any family names for that merchant.
Part B, four new shapes, 10 each, 2 per merchant, drawn with the same seed:
a quarter, one card scheme in a month, credit cards in a month, and a 7-day
window. An instance whose filter leaves no fee to sum is redrawn.

Golds go through `analysis/coverage.py`'s `FEE_SUM` over `analysis/macro.sql`,
as the covered DABStep golds do. Before anything is generated, the same code
must reproduce DABStep's gold on every covered total-fee task, exactly to
the cent, or nothing is written. Each task also carries the single-rule
answer (each transaction charged by its lowest-id matching rule only) and
whether the summing convention moves the answer by more than 0.5%: reported,
never filtered on.

Run:  uv run python prep/fresh/make_tasks.py
"""

from __future__ import annotations

import json
import random
import re
import sys
from collections import Counter
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "analysis"))

import coverage as cv  # noqa: E402
from dce.data import DATASET_REVISION  # noqa: E402

OUT = Path(__file__).resolve().parent / "tasks.json"
SEED = 5
YEAR = 2023
MONTHS = list(cv.MONTHS)
SCHEMES = ("GlobalCard", "NexPay", "SwiftCharge", "TransactPlus")
TOTAL_FEES = ("total_fees_day", "total_fees_month", "total_fees_year")
PART_B = ("quarter", "scheme_month", "credit_month", "window")
WINDOW = 7
#: Attempts per Part B instance before the draw gives up.
MAX_DRAWS = 1000

_QUESTIONS = {
    "total_fees_month": (
        "What are the total fees (in euros) that {merchant} paid in {month} 2023?"
    ),
    "total_fees_day": (
        "For the {day} of the year 2023, what is the total fees (in euros) "
        "that {merchant} should pay?"
    ),
    "quarter": (
        "What are the total fees (in euros) that {merchant} paid in the {quarter} "
        "quarter of 2023?"
    ),
    "scheme_month": (
        "What are the total fees (in euros) that {merchant} paid on {scheme} "
        "transactions in {month} 2023?"
    ),
    "credit_month": (
        "What are the total fees (in euros) that {merchant} paid on credit card "
        "transactions in {month} 2023?"
    ),
    "window": (
        "What are the total fees (in euros) that {merchant} paid between the "
        "{start} and the {end} day of the year 2023, both included?"
    ),
}

#: Any DABStep question that names a day of 2023 and a merchant: the two
#: forms are "...total fees (in euros) that M should pay?" and "...the Fee
#: IDs applicable to M?".
_DAY_QUESTION = re.compile(
    r"^For the (\d+)(?:st|nd|rd|th) of the year 2023, .*?"
    r"(?:that|applicable to) (\w+)\b"
)
SINGLE_RULE = (
    "SELECT SUM(fee) FROM (SELECT arg_min(fee, fee_id) AS fee "
    "FROM transaction_fee_matches WHERE {w} GROUP BY psp_reference)"
)


def ordinal(n: int) -> str:
    suffix = (
        "th" if 10 <= n % 100 <= 20 else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    )
    return f"{n}{suffix}"


def question(shape: str, params: dict) -> str:
    p = dict(params)
    if "day" in p:
        p["day"] = ordinal(p["day"])
    if "quarter" in p:
        p["quarter"] = ordinal(p["quarter"])
    if "start" in p:
        p["start"], p["end"] = ordinal(p["start"]), ordinal(p["start"] + WINDOW - 1)
    return _QUESTIONS[shape].format(**p)


def condition(shape: str, p: dict) -> str:
    """The `WHERE` on `transaction_fee_matches` that answers `shape`."""
    where = f"merchant = '{p['merchant']}' AND year = {YEAR}"
    if "month" in p:
        where += " AND " + cv.month_bounds(p["month"], YEAR)[0]
    if shape == "total_fees_day":
        where += f" AND day_of_year = {p['day']}"
    elif shape == "quarter":
        where += f" AND quarter(month) = {p['quarter']}"
    elif shape == "window":
        where += f" AND day_of_year BETWEEN {p['start']} AND {p['start'] + WINDOW - 1}"
    elif shape == "scheme_month":
        where += (
            " AND psp_reference IN (SELECT psp_reference FROM payments "
            f"WHERE card_scheme = '{p['scheme']}')"
        )
    elif shape == "credit_month":
        where += (
            " AND psp_reference IN (SELECT psp_reference FROM payments WHERE is_credit)"
        )
    elif shape != "total_fees_month":
        raise KeyError(shape)
    return where


def fee_total(con, where: str) -> float | None:
    v = con.execute(cv.FEE_SUM.format(w=where)).fetchone()[0]
    return None if v is None else float(v)


def single_rule_total(con, where: str) -> float | None:
    v = con.execute(SINGLE_RULE.format(w=where)).fetchone()[0]
    return None if v is None else float(v)


def used_months(tasks: list[dict]) -> set[tuple[str, str]]:
    """(merchant, month) of every DABStep `total_fees_month` task."""
    rx = dict((k, r) for k, _, r in cv.FAMILIES)["total_fees_month"]
    return {
        (m[1], m[2])
        for t in tasks
        if (m := re.match(rx, t["question"].strip())) and int(m[3]) == YEAR
    }


def used_days(tasks: list[dict]) -> set[tuple[str, int]]:
    """(merchant, day) of every DABStep task, of any family, naming both."""
    return {
        (m[2], int(m[1]))
        for t in tasks
        if (m := _DAY_QUESTION.match(t["question"].strip()))
    }


def fresh_months(
    merchants: list[str], used: set[tuple[str, str]]
) -> list[tuple[str, str]]:
    return [
        (m, mon) for m in sorted(merchants) for mon in MONTHS if (m, mon) not in used
    ]


def draw_days(
    merchants: list[str],
    used: set[tuple[str, int]],
    rng: random.Random,
    per_merchant: int = 8,
    active: dict[str, list[int]] | None = None,
) -> list[tuple[str, int]]:
    """`per_merchant` days per merchant, from the days in `active` (the
    days on which it has transactions; every day of the year if not given)
    that `used` does not hold."""
    out = []
    for m in sorted(merchants):
        days = range(1, 366) if active is None else sorted(active[m])
        pool = [d for d in days if (m, d) not in used]
        out += [(m, d) for d in sorted(rng.sample(pool, per_merchant))]
    return out


def _draw_one(shape: str, rng: random.Random) -> dict:
    if shape == "quarter":
        return {"quarter": rng.randint(1, 4)}
    if shape == "scheme_month":
        return {"scheme": rng.choice(SCHEMES), "month": rng.choice(MONTHS)}
    if shape == "credit_month":
        return {"month": rng.choice(MONTHS)}
    if shape == "window":
        return {"start": rng.randint(1, 365 - WINDOW + 1)}
    raise KeyError(shape)


def draw_part_b(
    merchants: list[str],
    rng: random.Random,
    nonempty: Callable[[str, dict], bool],
    per_merchant: int = 2,
) -> list[dict]:
    """Part B's parameters, shape by shape, `per_merchant` distinct
    instances per merchant; a draw `nonempty` rejects is redrawn."""
    out = []
    for shape in PART_B:
        for m in sorted(merchants):
            picks: list[dict] = []
            for _ in range(MAX_DRAWS):
                p = {"shape": shape, "merchant": m, **_draw_one(shape, rng)}
                if p not in picks and nonempty(shape, p):
                    picks.append(p)
                if len(picks) == per_merchant:
                    break
            if len(picks) < per_merchant:
                raise RuntimeError(f"cannot draw {per_merchant} {shape} for {m}")
            out += picks
    return out


def _fmt(v: float | None) -> str:
    return "Not Applicable" if v is None else f"{v:.2f}"


def record(con, task_id: str, part: str, params: dict, guidelines: str) -> dict:
    shape = params["shape"]
    p = {k: v for k, v in params.items() if k != "shape"}
    where = condition(shape, p)
    gold, single = fee_total(con, where), single_rule_total(con, where)
    matters = (
        gold is not None
        and single is not None
        and abs(gold - single) > 0.005 * abs(gold)
    )
    return {
        "task_id": task_id,
        "question": question(shape, p),
        "guidelines": guidelines,
        "part": part,
        "shape": shape,
        "params": p,
        "gold": _fmt(gold),
        "single_rule": _fmt(single),
        "convention_matters": matters,
    }


def precondition(con, tasks: list[dict], golds: dict) -> tuple[int, int]:
    """(reproduced, covered): DABStep's golded total-fee tasks, and how many
    of their golds the compiled views reproduce exactly, as the same
    2-decimal string; the scorer's tolerance is not used."""
    fam = {k: rx for k, _, rx in cv.FAMILIES}
    ok = n = 0
    for t in tasks:
        gold = golds.get(str(t["task_id"]))
        if gold is None:
            continue
        for key in TOTAL_FEES:
            if m := re.match(fam[key], t["question"].strip()):
                n += 1
                ok += cv.answer(con, key, m) == str(gold)
    return ok, n


def check_precondition(ok: int, n: int) -> None:
    """Stop unless every covered gold is reproduced, and some are covered."""
    if n == 0 or ok != n:
        raise SystemExit(
            f"the compiled views reproduce {ok} of {n} covered total-fee golds; "
            "experiment 5f stops here (spec, Golds)"
        )


def build(con) -> dict:
    tasks = json.loads(cv.TASKS.read_text(encoding="utf-8"))
    golds = json.loads(cv.GOLDS.read_text(encoding="utf-8"))["golds"]
    ok, n = precondition(con, tasks, golds)
    check_precondition(ok, n)
    fam = {k: rx for k, _, rx in cv.FAMILIES}
    guides = {
        t["guidelines"]
        for t in tasks
        if any(re.match(fam[k], t["question"].strip()) for k in TOTAL_FEES)
    }
    if len(guides) != 1:
        raise SystemExit(f"expected one total-fee guideline, found {len(guides)}")
    (guide,) = guides
    merchants = [
        r[0] for r in con.execute("SELECT DISTINCT merchant FROM payments").fetchall()
    ]
    active = dict(
        con.execute(
            "SELECT merchant, list(DISTINCT day_of_year) FROM payments "
            f"WHERE year = {YEAR} GROUP BY merchant"
        ).fetchall()
    )
    rng = random.Random(SEED)
    part_a = [
        {"shape": "total_fees_month", "merchant": m, "month": mon}
        for m, mon in fresh_months(merchants, used_months(tasks))
    ] + [
        {"shape": "total_fees_day", "merchant": m, "day": d}
        for m, d in draw_days(merchants, used_days(tasks), rng, active=active)
    ]
    part_b = draw_part_b(
        merchants,
        rng,
        nonempty=lambda s, p: fee_total(con, condition(s, p)) is not None,
    )
    out = [
        record(con, f"fresh-A-{i:03d}", "A", p, guide)
        for i, p in enumerate(part_a, start=1)
    ] + [
        record(con, f"fresh-B-{i:03d}", "B", p, guide)
        for i, p in enumerate(part_b, start=1)
    ]
    empty = [t["task_id"] for t in out if t["gold"] == "Not Applicable"]
    if empty:
        raise SystemExit(f"tasks with nothing to sum: {empty}")
    return {
        "experiment": "5f",
        "dabstep_revision": DATASET_REVISION,
        "seed": SEED,
        "precondition": {"reproduced": ok, "covered": n},
        "tasks": out,
    }


def main() -> None:
    built = build(cv.connect())
    OUT.write_text(json.dumps(built, indent=1) + "\n", encoding="utf-8")
    tasks = built["tasks"]
    pre = built["precondition"]
    print(f"precondition: {pre['reproduced']} of {pre['covered']} golds reproduced")
    print(f"wrote {len(tasks)} tasks to {OUT.relative_to(ROOT)}")
    for shape, n in Counter(t["shape"] for t in tasks).items():
        moved = sum(t["convention_matters"] for t in tasks if t["shape"] == shape)
        print(f"  {shape:17s} {n:3d} tasks, the convention moves {moved}")


if __name__ == "__main__":
    main()
