"""The public copy of the blind ratings, and what it may not carry.

`analysis/export_ratings.py` writes `ratings/` from the private rating folders.
The DABStep side is released whole; the LiveSQLBench side keeps only the
labels, since the raters' notes quote the private gold and the load key
encodes the private task-to-KB mapping.
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "analysis"))

import export_ratings as ex  # noqa: E402

RATINGS = Path(__file__).resolve().parents[1] / "ratings"


def _write(path: Path, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".jsonl":
        path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    else:
        path.write_text(json.dumps(rows), encoding="utf-8")


def test_the_load_export_keeps_dabstep_items_whole_and_drops_livesqlbench(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _write(
        src / "key.json",
        {
            "P001": {"bench": "dabstep", "task": "1857"},
            "P002": {"bench": "livesqlbench", "task": "shop_1"},
        },
    )
    dab = {"id": "P001", "rule_matching": True, "steps": 4, "notes": "fee rules"}
    lsb = {"id": "P002", "rule_matching": False, "notes": "KB entry 12"}
    _write(src / "rater-r1-c01.jsonl", [dab, lsb])
    (src / "RUBRIC.md").write_text("rubric", encoding="utf-8")

    ex.export_load(src, dst)

    assert json.loads((dst / "key.json").read_text(encoding="utf-8")) == {
        "P001": {"bench": "dabstep", "task": "1857"}
    }
    rows = (dst / "rater-r1-c01.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(r) for r in rows] == [dab]
    assert (dst / "RUBRIC.md").read_text(encoding="utf-8") == "rubric"


def test_the_determinacy_export_keeps_only_the_labels(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    rating = {
        "id": "B01",
        "kb_clarity": "ambiguous",
        "decisive": True,
        "undetermined": ["join path"],
        "notes": "the gold weights Critical 4",
    }
    _write(src / "blind-rater-A.jsonl", [rating])
    _write(src / "blind302-r1-c1.jsonl", [dict(rating, id="C001")])
    _write(src / "blind-key.json", {"B01": "cross_border_1"})
    _write(src / "blind302-key.json", {"C001": "cross_border_1"})
    _write(src / "dossiers" / "index.json", [["cross_border_1", "cross_border", {}]])

    ex.export_determinacy(src, dst)

    label = {"id": "B01", "kb_clarity": "ambiguous", "decisive": True}
    out = (dst / "blind-rater-A.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(r) for r in out] == [label]
    out = (dst / "blind302-r1-c1.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(r) for r in out] == [dict(label, id="C001")]
    assert json.loads((dst / "blind-key.json").read_text(encoding="utf-8")) == {
        "B01": "cross_border_1"
    }
    index = json.loads((dst / "dossiers" / "index.json").read_text(encoding="utf-8"))
    assert index == [["cross_border_1"]]


def test_the_released_load_ratings_rebuild_the_199_rule_matching_tasks():
    import procedural_load as pl
    from contract_text import rule_matching

    first = pl.read_ratings(RATINGS / "procedural-load", "r1")
    second = pl.read_ratings(RATINGS / "procedural-load", "r2")
    assert set(first) == set(second) == {"dabstep"}
    assert len(first["dabstep"]) == len(second["dabstep"]) == 401
    assert len(rule_matching(first["dabstep"], second["dabstep"])) == 199


def test_no_released_determinacy_file_carries_a_note():
    files = list((RATINGS / "lsb-determinacy").rglob("*.jsonl"))
    assert files
    for path in files:
        for line in path.read_text(encoding="utf-8").splitlines():
            assert set(json.loads(line)) == {"id", "kb_clarity", "decisive"}


def test_the_cross_family_export_follows_the_same_cut(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    key = {
        "P001": {"bench": "dabstep", "task": "1857"},
        "P002": {"bench": "livesqlbench", "task": "shop_1"},
    }
    dab = {"id": "P001", "rule_matching": True, "notes": "fee rules"}
    _write(src / "gpt" / "c01.jsonl", [dab, {"id": "P002", "notes": "KB 12"}])
    _write(src / "gpt" / "c01.a1.jsonl", [dab])  # attempts are not exported
    det = {"id": "C001", "kb_clarity": "clear", "decisive": False, "notes": "gold"}
    _write(src / "gpt" / "det-c1.jsonl", [det])

    ex.export_cross_family(src, dst, key)

    rows = (dst / "gpt" / "c01.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(r) for r in rows] == [dab]
    rows = (dst / "gpt" / "det-c1.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(r) for r in rows] == [
        {"id": "C001", "kb_clarity": "clear", "decisive": False}
    ]
    assert sorted(p.name for p in (dst / "gpt").iterdir()) == [
        "c01.jsonl",
        "det-c1.jsonl",
    ]


def test_the_human_export_reads_the_returned_sheet_and_keeps_only_labels(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    (src / "colleague-answers.csv").write_text(
        "id,kb_clarity,decisive,what_is_open,,\r\r\n"
        "K01,clear,FALSE,,,\r\r\n"
        'K02,ambiguos,TRUE,"the gold drops NULL rows, unasked",,\r\r\n'
        "K03, Misleading ,true,,,\r\r\n"
        "K04,,,,,\r\r\n",
        encoding="utf-8",
    )
    _write(
        src / "clarity-key.json",
        {"K01": "shop_1", "K02": "shop_2", "K03": "shop_3", "K04": "shop_4"},
    )

    ex.export_human(src, dst)

    rows = (dst / "human-rater.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(r) for r in rows] == [
        {"id": "K01", "kb_clarity": "clear", "decisive": False},
        {"id": "K02", "kb_clarity": "ambiguous", "decisive": True},
        {"id": "K03", "kb_clarity": "misleading", "decisive": True},
    ]
    assert json.loads((dst / "human-key.json").read_text(encoding="utf-8")) == {
        "K01": "shop_1",
        "K02": "shop_2",
        "K03": "shop_3",
    }


def test_the_human_export_rejects_a_label_it_cannot_read(tmp_path):
    import pytest

    src = tmp_path / "src"
    src.mkdir()
    (src / "colleague-answers.csv").write_text(
        "id,kb_clarity,decisive\nK01,unsure,TRUE\n", encoding="utf-8"
    )
    _write(src / "clarity-key.json", {"K01": "shop_1"})
    with pytest.raises(ValueError):
        ex.export_human(src, tmp_path / "dst")


def test_the_human_export_rejects_a_sheet_that_would_lose_or_replace_a_rating(tmp_path):
    import pytest

    src = tmp_path / "src"
    src.mkdir()
    _write(src / "clarity-key.json", {"K01": "shop_1", "K02": "shop_2"})
    bad_sheets = (
        "K01,clear\n",  # a label with no decisive column
        "K01,,TRUE\n",  # decisive with no label
        "K09,clear,TRUE\n",  # a rating under an id the key lacks
        "K01,clear,TRUE\nK01,ambiguous,TRUE\n",  # one task rated twice
    )
    for body in bad_sheets:
        (src / "colleague-answers.csv").write_text(
            "id,kb_clarity,decisive\n" + body, encoding="utf-8"
        )
        with pytest.raises(ValueError):
            ex.export_human(src, tmp_path / "dst")


def test_a_typed_label_must_be_close_to_one_label_not_share_a_prefix():
    import pytest

    assert ex._clarity("ambiguos") == "ambiguous"
    assert ex._clarity(" Misleading ") == "misleading"
    for text in ("missing", "clearly ambiguous", "abs", ""):
        with pytest.raises(ValueError):
            ex._clarity(text)
