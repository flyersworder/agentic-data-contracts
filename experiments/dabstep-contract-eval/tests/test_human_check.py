"""The human check of the determinacy labels (appendix K, "A human check")."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "analysis"))

import human_check as hc  # noqa: E402


def _r(clarity, decisive=True):
    return {"kb_clarity": clarity, "decisive": decisive}


def test_agreement_with_one_rater_counts_settled_or_not():
    human = {"a": _r("clear", False), "b": _r("ambiguous"), "c": _r("ambiguous", False)}
    other = {"a": _r("ambiguous", False), "b": _r("absent"), "c": _r("misleading")}
    same, n, kappa = hc.against(human, other)
    assert (same, n) == (2, 3)
    assert kappa == pytest.approx(0.4)


def test_agreement_with_the_pair_drops_the_tasks_it_splits_on():
    human = {"a": _r("clear", False), "b": _r("clear", False), "c": _r("clear", False)}
    first = {"a": _r("clear", False), "b": _r("absent"), "c": _r("clear", False)}
    second = {"a": _r("clear", False), "b": _r("absent"), "c": _r("ambiguous")}
    out = hc.against_pair(human, first, second)
    assert out["determined"] == (1, 1)
    assert out["undetermined"] == (0, 1)
    assert out["split_settled"] == (1, 1)


def test_the_released_human_labels_give_the_papers_numbers():
    human = hc.human_ratings()
    first, second = hc.kb.all_ratings()
    assert len(human) == 20
    out = hc.against_pair(human, first, second)
    assert out["determined"] == (8, 8)
    assert out["undetermined"] == (6, 8)
    assert out["split_settled"] == (4, 4)
    assert round(out["kappa"], 2) == 0.75
    assert hc.against(human, first)[:2] == (17, 20)
    assert hc.against(human, second)[:2] == (15, 20)
