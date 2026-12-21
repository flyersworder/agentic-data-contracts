"""Experiment 5f's task generator: fresh total-fee questions over DABStep's
database, their golds from the compiled views, and the single-rule answers."""

import json
import random
import re
import sys
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "prep" / "fresh"))
sys.path.insert(0, str(ROOT / "analysis"))

import make_tasks as mt  # noqa: E402

MERCHANTS = ["Alpha", "Beta", "Gamma", "Delta", "Epsilon"]
GUIDE = "Answer must be just a number rounded to 2 decimals."


def test_ordinals_follow_english_suffixes():
    ns = (1, 2, 3, 4, 11, 12, 13, 21, 22, 23, 101, 111, 365)
    assert [mt.ordinal(n) for n in ns] == [
        "1st", "2nd", "3rd", "4th", "11th", "12th", "13th",
        "21st", "22nd", "23rd", "101st", "111th", "365th",
    ]  # fmt: skip


def test_questions_read_in_dabsteps_wording():
    q = mt.question
    assert q("total_fees_month", {"merchant": "Rafa_AI", "month": "March"}) == (
        "What are the total fees (in euros) that Rafa_AI paid in March 2023?"
    )
    assert q("total_fees_day", {"merchant": "Rafa_AI", "day": 12}) == (
        "For the 12th of the year 2023, what is the total fees (in euros) "
        "that Rafa_AI should pay?"
    )
    assert q("quarter", {"merchant": "Rafa_AI", "quarter": 2}) == (
        "What are the total fees (in euros) that Rafa_AI paid in the 2nd "
        "quarter of 2023?"
    )
    scheme = {"merchant": "Rafa_AI", "scheme": "NexPay", "month": "May"}
    assert q("scheme_month", scheme) == (
        "What are the total fees (in euros) that Rafa_AI paid on NexPay "
        "transactions in May 2023?"
    )  # fmt: skip
    assert q("credit_month", {"merchant": "Rafa_AI", "month": "May"}) == (
        "What are the total fees (in euros) that Rafa_AI paid on credit card "
        "transactions in May 2023?"
    )
    assert q("window", {"merchant": "Rafa_AI", "start": 30}) == (
        "What are the total fees (in euros) that Rafa_AI paid between the "
        "30th and the 36th day of the year 2023, both included?"
    )


def _dab(*questions: str) -> list[dict]:
    return [
        {"task_id": str(i), "question": q, "guidelines": GUIDE, "level": "hard"}
        for i, q in enumerate(questions, start=1)
    ]


def test_used_merchant_months_and_days_come_from_every_family():
    tasks = _dab(
        "What are the total fees (in euros) that Alpha paid in March 2023?",
        "For the 12th of the year 2023, what is the total fees (in euros) "
        "that Beta should pay?",
        "For the 200th of the year 2023, what are the Fee IDs applicable to Gamma?",
        "What were the applicable Fee IDs for Delta in May 2023?",
    )
    assert mt.used_months(tasks) == {("Alpha", "March")}
    assert mt.used_days(tasks) == {("Beta", 12), ("Gamma", 200)}


def test_fresh_months_are_every_merchant_month_not_used():
    fresh = mt.fresh_months(MERCHANTS, {("Alpha", "March"), ("Beta", "June")})
    assert len(fresh) == 5 * 12 - 2
    assert ("Alpha", "March") not in fresh and ("Alpha", "April") in fresh
    assert fresh == sorted(fresh, key=lambda mm: (mm[0], mt.MONTHS.index(mm[1])))


def test_day_draw_is_seeded_stratified_and_fresh():
    used = {("Alpha", d) for d in range(1, 300)}
    days = mt.draw_days(MERCHANTS, used, random.Random(5), per_merchant=8)
    assert days == mt.draw_days(MERCHANTS, used, random.Random(5), per_merchant=8)
    assert len(days) == 40 and len(set(days)) == 40
    assert all(sum(m == x for m, _ in days) == 8 for x in MERCHANTS)
    assert not set(days) & used
    assert all(1 <= d <= 365 for _, d in days)


def test_part_b_draw_is_two_distinct_instances_per_merchant_per_shape():
    params = mt.draw_part_b(MERCHANTS, random.Random(5), nonempty=lambda s, p: True)
    assert [p["shape"] for p in params] == [s for s in mt.PART_B for _ in range(10)]
    for shape in mt.PART_B:
        mine = [p for p in params if p["shape"] == shape]
        assert all(sum(p["merchant"] == m for p in mine) == 2 for m in MERCHANTS)
        assert len({json.dumps(p, sort_keys=True) for p in mine}) == 10
    windows = [p for p in params if p["shape"] == "window"]
    assert all(1 <= p["start"] <= 359 for p in windows)


def test_part_b_draw_redraws_an_instance_that_selects_nothing():
    rejected = []

    def nonempty(shape, p):
        if shape == "quarter" and p["quarter"] == 1:
            rejected.append(p)
            return False
        return True

    params = mt.draw_part_b(MERCHANTS, random.Random(5), nonempty=nonempty)
    quarters = [p for p in params if p["shape"] == "quarter"]
    assert len(quarters) == 10 and all(p["quarter"] != 1 for p in quarters)
    assert rejected  # with seed 5 a first quarter is drawn at least once


@pytest.fixture
def matches():
    """A stand-in for the compiled views: `transaction_fee_matches` and the
    `payments` columns Part B's filters read. Transaction t1 matches two
    rules (fees 1.0 and 3.0); t2 matches one; t3 none."""
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE payments (psp_reference INT, card_scheme TEXT, is_credit BOOL)"
    )
    con.execute(
        "INSERT INTO payments VALUES (1, 'NexPay', true), (2, 'GlobalCard', false), "
        "(3, 'NexPay', false)"
    )
    con.execute(
        "CREATE TABLE transaction_fee_matches (psp_reference INT, merchant TEXT, "
        "year INT, day_of_year INT, month DATE, fee_id INT, fee DOUBLE)"
    )
    con.execute(
        "INSERT INTO transaction_fee_matches VALUES "
        "(1, 'Alpha', 2023, 40, DATE '2023-02-01', 7, 1.0), "
        "(1, 'Alpha', 2023, 40, DATE '2023-02-01', 3, 3.0), "
        "(2, 'Alpha', 2023, 100, DATE '2023-04-01', 5, 2.5)"
    )
    return con


def test_the_gold_sums_every_matched_pair_and_the_single_rule_keeps_the_lowest_id(
    matches,
):
    where = mt.condition("total_fees_month", {"merchant": "Alpha", "month": "February"})
    assert mt.fee_total(matches, where) == pytest.approx(4.0)
    assert mt.single_rule_total(matches, where) == pytest.approx(3.0)


def test_conditions_select_the_intended_transactions(matches):
    def total(shape, **p):
        return mt.fee_total(matches, mt.condition(shape, {"merchant": "Alpha", **p}))

    assert total("total_fees_day", day=40) == pytest.approx(4.0)
    assert total("total_fees_day", day=41) is None
    assert total("quarter", quarter=1) == pytest.approx(4.0)
    assert total("quarter", quarter=2) == pytest.approx(2.5)
    assert total("scheme_month", scheme="NexPay", month="February") == pytest.approx(
        4.0
    )
    assert total("scheme_month", scheme="GlobalCard", month="February") is None
    assert total("credit_month", month="February") == pytest.approx(4.0)
    assert total("credit_month", month="April") is None
    assert total("window", start=34) == pytest.approx(4.0)  # 34..40
    assert total("window", start=41) is None  # 41..47
    assert total("window", start=94) == pytest.approx(2.5)  # 94..100


def test_a_record_carries_gold_single_rule_and_whether_the_convention_matters(matches):
    rec = mt.record(
        matches,
        "fresh-A-001",
        "A",
        {"shape": "total_fees_month", "merchant": "Alpha", "month": "February"},
        GUIDE,
    )
    assert rec["gold"] == "4.00" and rec["single_rule"] == "3.00"
    assert rec["convention_matters"] is True
    assert rec["question"].startswith("What are the total fees")
    assert rec["guidelines"] == GUIDE and rec["part"] == "A"
    assert rec["shape"] == "total_fees_month"
    same = mt.record(
        matches,
        "fresh-B-001",
        "B",
        {"shape": "quarter", "merchant": "Alpha", "quarter": 2},
        GUIDE,
    )
    assert same["gold"] == same["single_rule"] == "2.50"
    assert same["convention_matters"] is False


DATA = ROOT / "data"
needs_data = pytest.mark.skipif(
    not (DATA / "dabstep.duckdb").is_file() or not (DATA / "golds.json").is_file(),
    reason="DABStep data not prepared (python -m dce.prepare)",
)


@needs_data
def test_the_compiled_views_reproduce_every_covered_total_fee_gold():
    import coverage as cv

    tasks = json.loads((DATA / "tasks.json").read_text(encoding="utf-8"))
    golds = json.loads((DATA / "golds.json").read_text(encoding="utf-8"))["golds"]
    ok, n = mt.precondition(cv.connect(), tasks, golds)
    assert n == 45 and ok == n


@needs_data
def test_the_committed_task_file_is_what_the_generator_builds():
    import coverage as cv
    import templates

    built = mt.build(cv.connect())
    assert built == json.loads(mt.OUT.read_text(encoding="utf-8"))
    tasks = built["tasks"]
    assert [t["part"] for t in tasks] == ["A"] * 80 + ["B"] * 40
    assert len({t["task_id"] for t in tasks}) == 120
    assert all(re.fullmatch(r"fresh-[AB]-\d{3}", t["task_id"]) for t in tasks)
    # Part A repeats DABStep's shapes, Part B's shapes are absent from its 450,
    # and no question is one of DABStep's own.
    # `templates.normalise` leaves ordinals ("17th") alone, so they are folded
    # here; changing it would move the shape counts the clustered analyses use.
    merchants, descriptions = templates._entities()

    def shape_of(q: str) -> str:
        n = templates.normalise(q, merchants, descriptions)
        return re.sub(r"\b\d+(st|nd|rd|th)\b", "N", n)

    dab = json.loads((DATA / "tasks.json").read_text(encoding="utf-8"))
    dab_shapes = {shape_of(t["question"]) for t in dab}
    for t in tasks:
        assert (shape_of(t["question"]) in dab_shapes) == (t["part"] == "A")
    assert not {t["question"] for t in tasks} & {t["question"] for t in dab}
    # Part A's golds agree with coverage.py's own family handlers.
    con = cv.connect()
    fam = {k: rx for k, _, rx in cv.FAMILIES}
    for t in tasks[:80]:
        m = re.match(fam[t["shape"]], t["question"])
        assert m and cv.answer(con, t["shape"], m) == t["gold"]
    assert all(t["gold"] != "Not Applicable" for t in tasks)
    assert built["precondition"] == {"reproduced": 45, "covered": 45}


def test_the_precondition_stops_on_any_miss_and_on_nothing_covered():
    mt.check_precondition(45, 45)
    for ok, n in ((44, 45), (0, 0)):
        with pytest.raises(SystemExit):
            mt.check_precondition(ok, n)


def test_the_precondition_asks_for_the_gold_exactly(monkeypatch):
    tasks = _dab(
        "For the 12th of the year 2023, what is the total fees (in euros) "
        "that Beta should pay?"
    )
    monkeypatch.setattr(mt.cv, "answer", lambda con, key, m: "12.910")
    assert mt.precondition(None, tasks, {"1": "12.91"}) == (0, 1)
    monkeypatch.setattr(mt.cv, "answer", lambda con, key, m: "12.91")
    assert mt.precondition(None, tasks, {"1": "12.91"}) == (1, 1)


def test_days_are_drawn_only_from_days_with_transactions():
    active = {m: [10, 20, 30, 40] for m in MERCHANTS}
    days = mt.draw_days(
        MERCHANTS, {("Alpha", 10)}, random.Random(5), per_merchant=3, active=active
    )
    assert {d for _, d in days} <= {10, 20, 30, 40}
    assert sorted(d for m, d in days if m == "Alpha") == [20, 30, 40]


def test_a_draw_that_succeeds_on_its_last_attempt_is_kept(monkeypatch):
    # Two windows from 359 starts, so the second pick lands on the last try.
    monkeypatch.setattr(mt, "MAX_DRAWS", 2)
    monkeypatch.setattr(mt, "PART_B", ("window",))
    params = mt.draw_part_b(["Alpha"], random.Random(5), nonempty=lambda s, p: True)
    assert len(params) == 2
