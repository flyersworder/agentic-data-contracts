"""One human rater against the model raters' determinacy labels.

A person who is not an author, blind to every label, rated 20 of the 302
LiveSQLBench tasks from the raters' packets: 8 the two Opus raters both call
settled, 8 they both call open and 4 they split on, drawn at random within
each group. The comparison uses the labels' own rule (`settled`: clear, or
nothing open changes the result) and was not registered.

Inputs: `ratings/lsb-determinacy/human-rater.jsonl` and `human-key.json`
(`export_ratings.py` writes them from the returned answer sheet, labels
only), the Opus labels beside them and the cross-family labels
(`$CROSS_FAMILY`). Prints aggregates only.

Run:  uv run python analysis/human_check.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from scipy.stats import binomtest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import lsb_kb_clarity as kb  # noqa: E402


def human_ratings() -> dict[str, dict]:
    """task -> the human's rating."""
    key = json.loads((kb.AUDIT / "human-key.json").read_text(encoding="utf-8"))
    lines = (kb.AUDIT / "human-rater.jsonl").read_text(encoding="utf-8").splitlines()
    return {key[r["id"]]: r for r in map(json.loads, lines)}


def against(human: dict[str, dict], other: dict[str, dict]) -> tuple[int, int, float]:
    """Tasks on which the two agree on settled or not, of how many, and kappa."""
    tasks = sorted(human)
    h = [kb.settled(human[t]) for t in tasks]
    o = [kb.settled(other[t]) for t in tasks]
    same = sum(x == y for x, y in zip(h, o, strict=True))
    return same, len(tasks), kb.kappa(h, o)


def against_pair(human: dict[str, dict], first: dict, second: dict) -> dict:
    """Agreement with the pair's consensus where it has one, by group, and
    how many of the tasks it splits on the human calls settled."""
    group = {t: kb.consensus(first[t], second[t]) for t in human}
    out: dict = {}
    for g in ("determined", "undetermined"):
        ts = [t for t in human if group[t] == g]
        hit = sum(kb.settled(human[t]) == (g == "determined") for t in ts)
        out[g] = (hit, len(ts))
    split = [t for t in human if group[t] == "split"]
    out["split_settled"] = (sum(kb.settled(human[t]) for t in split), len(split))
    agreed = sorted(t for t in human if group[t] != "split")
    out["kappa"] = kb.kappa(
        [kb.settled(human[t]) for t in agreed],
        [group[t] == "determined" for t in agreed],
    )
    return out


def main() -> None:
    import cross_family as cf

    human = human_ratings()
    first, second = kb.all_ratings()
    pair = against_pair(human, first, second)
    hit = pair["determined"][0] + pair["undetermined"][0]
    n = pair["determined"][1] + pair["undetermined"][1]
    ci = binomtest(hit, n).proportion_ci(method="exact")
    print(f"== {len(human)} tasks, one human rater")
    print(
        f"Opus pair, where it agrees: {hit}/{n}, kappa {pair['kappa']:.2f}, "
        f"exact 95% interval {ci.low:.0%} to {ci.high:.0%}"
    )
    print(
        "  settled {}/{}, open {}/{}; split tasks the human settles {}/{}".format(
            *pair["determined"], *pair["undetermined"], *pair["split_settled"]
        )
    )
    others = {"Opus first": first, "Opus second": second}
    others.update({name: cf.new_det(fam) for fam, name in cf.FAMILIES.items()})
    for name, other in others.items():
        same, n, k = against(human, other)
        settles = sum(kb.settled(other[t]) for t in human)
        print(f"{name:14s} {same}/{n}, kappa {k:.2f}; settles {settles}")
    same, n, k = against({t: first[t] for t in human}, second)
    print(f"the Opus raters with each other on these: {same}/{n}, kappa {k:.2f}")
    print(f"the human settles {sum(kb.settled(r) for r in human.values())}")


if __name__ == "__main__":
    main()
