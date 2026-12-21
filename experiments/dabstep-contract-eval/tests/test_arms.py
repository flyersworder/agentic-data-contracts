import asyncio
import json
import multiprocessing
import os
import signal
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
from dce.arms import (
    ALL_ARMS,
    ARMS,
    DATA_NOTE,
    EXTRA_ARMS,
    SUM_NOTE,
    build_arm,
    check_and_restore,
    make_working_copy,
)
from pydantic_ai import ToolFailed

DOCS = {"manual": "FEE RULE ALPHA: match on card_scheme.", "payments_readme": "cols"}

# A stand-in `RunContext`: the pydantic-ai wrapper around governed tools only
# reads `ctx.usage.total_tokens` (to observe spend) and `ctx.run_id` (to scope
# that observation) before dispatching, so a duck-typed object with just those
# two attributes is enough to call a governed tool's `.function` directly in a
# test, without an `Agent` run around it.
_CTX = SimpleNamespace(usage=SimpleNamespace(total_tokens=0), run_id=None)


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / "t.duckdb"
    con = duckdb.connect(str(path))
    con.execute("CREATE TABLE payments AS SELECT 1 AS psp_reference")
    con.close()
    return path


def _tool(setup, name: str):
    return next(t for t in setup.tools if t.name == name)


def test_three_arms_with_the_spec_names():
    assert ARMS == (
        "schema_only",
        "manual_prompt",
        "contract",
        "contract_hollow",
    )


def test_the_fifth_arm_is_extra_not_part_of_the_default_ablation():
    """`contract_uninterpreted` is run on purpose, one model at a time. Adding
    it to `ARMS` would silently make every default sweep a five-arm sweep and
    add a fifth arm to every existing report's comparisons."""
    from dce.benchmarks.dabstep import CAP_ARMS

    assert EXTRA_ARMS == (
        "contract_uninterpreted",
        "manual_resolved",
        "contract_compiled",
        "contract_compiled_opus",
        "contract_compiled_opus_joins",
        "contract_text",
        "manual_summed",
        "contract_text_noted",
        "contract_noted",
        "contract_plain",
        "contract_plain_text",
        "contract_hollow_norule",
        "manual_sum_only",
        "manual_neutral",
        *CAP_ARMS,
    )
    assert ALL_ARMS == ARMS + EXTRA_ARMS
    assert not set(EXTRA_ARMS) & set(ARMS)


def test_manual_resolved_is_the_manual_prompt_plus_the_data_note(db):
    """The one difference from `manual_prompt` is the fact the contract's
    author took from the data. Anything else would be a second treatment."""
    manual = build_arm("manual_prompt", db, DOCS)
    resolved = build_arm("manual_resolved", db, DOCS)
    assert resolved.system_prompt == (
        f"{manual.system_prompt}\n\n## Data note\n\n{DATA_NOTE}"
    )
    assert [t.name for t in resolved.tools] == [t.name for t in manual.tools]
    assert resolved.session is None


def test_manual_summed_is_manual_resolved_plus_the_sum_note(db):
    """The second fact the contract carries and the manual lacks: how the
    fees of overlapping rules combine. Nothing else may differ."""
    resolved = build_arm("manual_resolved", db, DOCS)
    summed = build_arm("manual_summed", db, DOCS)
    assert summed.system_prompt == (
        f"{resolved.system_prompt}\n\n## Fee note\n\n{SUM_NOTE}"
    )
    assert [t.name for t in summed.tools] == [t.name for t in resolved.tools]
    assert summed.session is None


def test_the_sum_note_states_the_convention_and_no_sql():
    note = " ".join(SUM_NOTE.split())
    assert "each of them applies" in note
    assert "every matching (transaction, rule) pair" in note
    assert "adds nothing" in note
    assert "SUM(" not in note.upper()
    assert "SELECT" not in note.upper()


def test_contract_text_is_the_whole_contract_in_the_prompt_over_plain_tools(db):
    """Experiment 5: the contract's files verbatim, delivered as text, with
    the ungoverned tools `manual_resolved` has. Only the route differs from
    `contract`."""
    from dce.frozen import CONTRACT_PATH

    text = build_arm("contract_text", db, DOCS)
    manual = build_arm("manual_resolved", db, DOCS)
    for name in ("contract.yml", "semantic.yml"):
        body = (CONTRACT_PATH.parent / name).read_text(encoding="utf-8").strip()
        assert body in text.system_prompt
    assert [t.name for t in text.tools] == [t.name for t in manual.tools]
    assert text.session is None
    assert DOCS["manual"] not in text.system_prompt


def test_contract_text_noted_is_contract_text_plus_both_notes(db):
    """The two facts manual_summed states as notes, in the same words, under
    the same headings, in the same order: the facts are then as plain in the
    contract's text as in the prose, and only the form differs."""
    text = build_arm("contract_text", db, DOCS)
    noted = build_arm("contract_text_noted", db, DOCS)
    assert noted.system_prompt == (
        f"{text.system_prompt}\n\n## Data note\n\n{DATA_NOTE}"
        f"\n\n## Fee note\n\n{SUM_NOTE}"
    )
    assert [t.name for t in noted.tools] == [t.name for t in text.tools]
    assert noted.session is None


def test_contract_text_noted_and_manual_summed_end_alike(db):
    summed = build_arm("manual_summed", db, DOCS).system_prompt
    noted = build_arm("contract_text_noted", db, DOCS).system_prompt
    tail = f"\n\n## Data note\n\n{DATA_NOTE}\n\n## Fee note\n\n{SUM_NOTE}"
    assert summed.endswith(tail)
    assert noted.endswith(tail)


def test_contract_noted_is_the_governed_contract_plus_both_notes(db):
    """Experiment 5d: the notes contract_text_noted adds, in the same words,
    under the same headings, after the governed contract's prompt. Against
    contract_text_noted only the contract's route differs: the same facts,
    stated alike, looked up or pasted."""
    governed = build_arm("contract", db, DOCS)
    noted = build_arm("contract_noted", db, DOCS)
    assert noted.system_prompt == (
        f"{governed.system_prompt}\n\n## Data note\n\n{DATA_NOTE}"
        f"\n\n## Fee note\n\n{SUM_NOTE}"
    )
    assert [t.name for t in noted.tools] == [t.name for t in governed.tools]
    assert noted.session is not None


def test_contract_noted_ends_like_the_other_noted_arms(db):
    tail = f"\n\n## Data note\n\n{DATA_NOTE}\n\n## Fee note\n\n{SUM_NOTE}"
    for arm in ("contract_noted", "contract_text_noted", "manual_summed"):
        assert build_arm(arm, db, DOCS).system_prompt.endswith(tail)


def test_contract_noted_is_governed_and_carries_the_contract_digest():
    from dce.benchmarks.dabstep import GOVERNED_ARMS, arm_digest
    from dce.frozen import digest

    assert "contract_noted" in GOVERNED_ARMS
    assert arm_digest("contract_noted") == digest()


def test_contract_text_carries_the_contract_digest():
    from dce.benchmarks.dabstep import arm_digest
    from dce.frozen import digest

    assert arm_digest("contract_text") == digest()
    assert arm_digest("contract_text_noted") == digest()


def test_contract_plain_text_is_contract_text_with_the_plain_files(db):
    """Experiment 5e: the derived contract's two files, verbatim, in the
    prompt over the plain tools. Against contract_text only the two edits
    differ; nothing is appended."""
    from dce.frozen import CONTRACT_PATH
    from dce.plain import PLAIN_DIR

    text = build_arm("contract_text", db, DOCS)
    plain = build_arm("contract_plain_text", db, DOCS)
    expected = text.system_prompt
    for name in ("contract.yml", "semantic.yml"):
        real = (CONTRACT_PATH.parent / name).read_text(encoding="utf-8").strip()
        derived = (PLAIN_DIR / name).read_text(encoding="utf-8").strip()
        assert real in expected
        expected = expected.replace(real, derived)
    assert plain.system_prompt == expected
    assert plain.system_prompt != text.system_prompt
    assert [t.name for t in plain.tools] == [t.name for t in text.tools]
    assert plain.session is None


def test_contract_plain_text_states_both_notes_once_and_appends_none(db):
    prompt = build_arm("contract_plain_text", db, DOCS).system_prompt
    for note in (DATA_NOTE, SUM_NOTE):
        assert " ".join(prompt.split()).count(" ".join(note.split())) == 1
    assert "## Data note" not in prompt
    assert "## Fee note" not in prompt


def test_contract_plain_has_the_governed_prompt_of_contract(db):
    """The governed prompt is the index (tables, domain summaries,
    constraints): no domain text and no metric description, so it is the
    same as contract's and the facts are reachable only by lookup."""
    governed = build_arm("contract", db, DOCS)
    plain = build_arm("contract_plain", db, DOCS)
    assert plain.system_prompt == governed.system_prompt
    for note in (DATA_NOTE, SUM_NOTE):
        assert " ".join(note.split()) not in " ".join(plain.system_prompt.split())
    assert [t.name for t in plain.tools] == [t.name for t in governed.tools]
    assert plain.session is not None


def test_contract_plain_returns_both_edits_from_one_domain_lookup(db):
    plain = build_arm("contract_plain", db, DOCS)
    out = asyncio.run(_tool(plain, "lookup_domain").function(_CTX, name="fees"))
    flat = " ".join(str(out).split())
    for note in (DATA_NOTE, SUM_NOTE):
        assert " ".join(note.split()) in flat
    governed = build_arm("contract", db, DOCS)
    before = asyncio.run(_tool(governed, "lookup_domain").function(_CTX, name="fees"))
    for note in (DATA_NOTE, SUM_NOTE):
        assert " ".join(note.split()) not in " ".join(str(before).split())


def test_the_plain_arms_carry_the_plain_digest():
    from dce.benchmarks.dabstep import GOVERNED_ARMS, arm_digest
    from dce.frozen import digest
    from dce.plain import plain_digest

    assert "contract_plain" in GOVERNED_ARMS
    assert "contract_plain_text" not in GOVERNED_ARMS
    assert arm_digest("contract_plain") == plain_digest()
    assert arm_digest("contract_plain_text") == plain_digest()
    assert plain_digest() != digest()


def test_the_data_note_states_the_fact_and_no_sql():
    """The fact is what the contract knows and the manual does not. SQL for
    it is part of what the contract delivers, so the note carries none."""
    note = " ".join(DATA_NOTE.split())
    for field in ("account_type", "aci", "merchant_category_code"):
        assert f"`{field}`" in note
    assert "never null" in note
    assert "empty list" in note
    assert "applies to all values" in note
    assert "len(" not in note
    assert "SELECT" not in note.upper()


def test_the_fifth_arm_differs_from_the_contract_arm_only_in_its_contract(db):
    """Same tools, same procedural instruction; the prompt differs only where
    the contract's rendering does."""
    from dce.frozen import load_contract, load_uninterpreted_contract

    real = build_arm("contract", db, DOCS)
    fifth = build_arm("contract_uninterpreted", db, DOCS)
    assert [t.name for t in fifth.tools] == [t.name for t in real.tools]
    assert fifth.session is not None
    shared = real.system_prompt.replace(
        load_contract().to_system_prompt(semantic_source=None), ""
    )
    fifth_shared = fifth.system_prompt.replace(
        load_uninterpreted_contract().to_system_prompt(semantic_source=None), ""
    )
    assert shared == fifth_shared
    assert "INTERPRETATION" not in fifth.system_prompt


def test_max_rows_stays_small_enough_not_to_poison_the_context():
    """Pins `MAX_ROWS` (N2, then F5 after the first smoke run).

    A tool return is not paid for once: it stays in the conversation and is
    resent as input on every subsequent turn, so its cost compounds with turn
    count. N2 cut this 10,000 -> 1,000 after a 10,000-row return serialized to
    ~429k tokens. F5 cut it again, 1,000 -> 50, after arm C averaged 45,977
    input tokens per request against arm A's 5,807 on one hard task — an 8x
    gap that made the token guard, not the tool-call cap, the binding
    iteration control for the arm carrying the most context.

    DABStep answers are aggregates; 1,000 raw rows were never what an arm
    needed, only what it could ask for. A future edit creeping this back up
    should fail here, loudly, rather than surface as an unexplained cost spike
    in a live sweep.
    """
    import dce.arms as arms_mod

    assert arms_mod.MAX_ROWS == 50


def test_schema_only_prompt_contains_no_manual_text(db):
    setup = build_arm("schema_only", db, DOCS)
    assert "FEE RULE ALPHA" not in setup.system_prompt


def test_manual_prompt_contains_the_manual_verbatim(db):
    setup = build_arm("manual_prompt", db, DOCS)
    assert "FEE RULE ALPHA: match on card_scheme." in setup.system_prompt


def test_contract_arm_prompt_contains_no_verbatim_manual_text(db):
    # Arm C must carry the manual's knowledge as structure, not as prose.
    setup = build_arm("contract", db, DOCS)
    assert "FEE RULE ALPHA" not in setup.system_prompt


def test_only_the_contract_arm_gets_the_governed_tools(db):
    names = {t.name for t in build_arm("contract", db, DOCS).tools}
    assert {"inspect_query", "run_query", "lookup_metric"} <= names

    for arm in ("schema_only", "manual_prompt"):
        ungoverned = {t.name for t in build_arm(arm, db, DOCS).tools}
        assert "inspect_query" not in ungoverned
        assert "lookup_metric" not in ungoverned


def test_ungoverned_arms_still_execute_sql(db):
    setup = build_arm("schema_only", db, DOCS)
    assert "execute_sql" in {t.name for t in setup.tools}


def test_only_the_contract_arm_carries_a_session(db):
    assert build_arm("contract", db, DOCS).session is not None
    assert build_arm("schema_only", db, DOCS).session is None


def test_unknown_arm_raises(db):
    with pytest.raises(ValueError):
        build_arm("some_other_arm", db, DOCS)


def test_all_three_arms_share_one_process_without_connection_conflict(db):
    """C1 regression guard.

    Arm `contract`'s `DuckDBAdapter` opens a persistent read-write connection
    and never closes it until `.close()` is called. Task 7's runner builds
    the arm map up front, in one process, so arms A and B must still be able
    to open and use `db` afterward — previously they opened `read_only=True`,
    which DuckDB refuses once a differently-configured connection to the same
    file exists, crashing every A/B tool call rather than returning a
    recoverable error.
    """
    setups = [build_arm(arm, db, DOCS) for arm in ARMS]
    try:
        out_a = _tool(setups[0], "list_tables").function()
        assert "payments" in out_a

        out_b = _tool(setups[1], "list_tables").function()
        assert "payments" in out_b

        out_c = asyncio.run(
            _tool(setups[2], "describe_table").function(
                _CTX, schema="main", table="payments"
            )
        )
        assert "psp_reference" in out_c
    finally:
        for setup in setups:
            setup.close()


def test_row_cap_parity_between_ungoverned_and_governed_arms(db, monkeypatch):
    import dce.tools as arms_mod

    monkeypatch.setattr(arms_mod, "MAX_ROWS", 5)

    con = duckdb.connect(str(db))
    con.execute(
        "CREATE OR REPLACE TABLE payments AS "
        "SELECT range AS psp_reference FROM range(20)"
    )
    con.close()

    setup_a = build_arm("schema_only", db, DOCS)
    out_a = _tool(setup_a, "execute_sql").function(
        "SELECT psp_reference FROM payments ORDER BY psp_reference"
    )
    rows_a = [
        line
        for line in out_a.splitlines()[1:]  # drop the CSV header row
        if not line.startswith("-- truncated")
    ]

    setup_c = build_arm("contract", db, DOCS)
    out_c = asyncio.run(
        _tool(setup_c, "run_query").function(
            _CTX, sql="SELECT psp_reference FROM main.payments ORDER BY psp_reference"
        )
    )
    blob = out_c[out_c.index("{") :].split("\n-- truncated")[0]
    data = json.loads(blob)

    assert len(rows_a) == 5
    assert len(data["rows"]) == 5

    setup_a.close()
    setup_c.close()


def test_bad_query_returns_something_the_model_can_act_on_every_arm(db):
    setup_a = build_arm("schema_only", db, DOCS)
    out_a = _tool(setup_a, "execute_sql").function("SELECT * FROM nonexistent_table")
    assert out_a.startswith("ERROR:")

    setup_c = build_arm("contract", db, DOCS)
    # `SELECT *` is blocked by `no_select_star` before execution, surfaced as
    # `ToolFailed` (not a bare exception): the model reads the block as a
    # failed tool result and rewrites its query. (`ModelRetry` up to
    # agentic-data-contracts 0.60.x.)
    with pytest.raises(ToolFailed):
        asyncio.run(
            _tool(setup_c, "run_query").function(
                _CTX, sql="SELECT * FROM main.payments"
            )
        )

    setup_a.close()
    setup_c.close()


def test_csv_rendering_survives_a_comma_bearing_cell(db):
    con = duckdb.connect(str(db))
    con.execute(
        "CREATE OR REPLACE TABLE payments AS SELECT 'Restaurants, cafes' AS description"
    )
    con.close()

    setup = build_arm("schema_only", db, DOCS)
    out = _tool(setup, "execute_sql").function("SELECT description FROM payments")

    import csv
    import io

    rows = list(csv.reader(io.StringIO(out)))
    assert rows[0] == ["description"]
    assert rows[1] == ["Restaurants, cafes"]

    setup.close()


def test_truncation_marker_present_when_a_result_is_cut(db, monkeypatch):
    import dce.tools as arms_mod

    monkeypatch.setattr(arms_mod, "MAX_ROWS", 3)

    con = duckdb.connect(str(db))
    con.execute(
        "CREATE OR REPLACE TABLE payments AS "
        "SELECT range AS psp_reference FROM range(10)"
    )
    con.close()

    setup_a = build_arm("schema_only", db, DOCS)
    out_a = _tool(setup_a, "execute_sql").function("SELECT psp_reference FROM payments")
    # Every arm reads the same marker, and none of them counts the rest: the
    # count would cost as much as the query it protects against.
    assert "-- truncated at 3 rows (more rows not shown)" in out_a

    setup_c = build_arm("contract", db, DOCS)
    out_c = asyncio.run(
        _tool(setup_c, "run_query").function(
            _CTX, sql="SELECT psp_reference FROM main.payments"
        )
    )
    assert "-- truncated at 3 rows (more rows not shown)" in out_c

    setup_a.close()
    setup_c.close()


def test_every_arm_gets_the_same_marker(db, monkeypatch):
    import dce.tools as arms_mod

    monkeypatch.setattr(arms_mod, "MAX_ROWS", 3)
    con = duckdb.connect(str(db))
    con.execute(
        "CREATE OR REPLACE TABLE payments AS "
        "SELECT range AS psp_reference FROM range(10)"
    )
    con.close()

    markers = []
    for arm in ARMS:
        setup = build_arm(arm, db, DOCS)
        if setup.session is None:
            out = _tool(setup, "execute_sql").function(
                "SELECT psp_reference FROM payments"
            )
        else:
            out = asyncio.run(
                _tool(setup, "run_query").function(
                    _CTX, sql="SELECT psp_reference FROM main.payments"
                )
            )
        markers.append(out.splitlines()[-1])
        setup.close()
    assert set(markers) == {"-- truncated at 3 rows (more rows not shown)"}


def test_execute_sql_is_bounded_in_time(db, monkeypatch):
    import time

    import dce.tools as arms_mod

    monkeypatch.setattr(arms_mod, "HARNESS_QUERY_SECONDS", 0.3)
    setup = build_arm("schema_only", db, DOCS)
    start = time.monotonic()
    out = _tool(setup, "execute_sql").function(
        "SELECT sum(hash(a.range * b.range)) FROM range(100000) a, range(100000) b"
    )
    assert time.monotonic() - start < 5
    assert out == "ERROR: query exceeded 0.3s"
    setup.close()


def test_governed_arms_share_the_harness_bounds(db):
    import dce.arms as arms_mod

    setup = build_arm("contract", db, DOCS)
    assert isinstance(setup.adapter, arms_mod._BoundedDuckDBAdapter)
    limit = setup.adapter.connection.execute(
        "SELECT current_setting('memory_limit')"
    ).fetchone()[0]
    assert limit == "488.2 MiB"  # DuckDB's rendering of 512MB
    setup.close()


def test_check_and_restore_detects_a_mutation_made_while_a_governed_arm_is_open(
    tmp_path,
):
    """C1b regression test.

    Reproduces the reported sequence: arm `contract`'s connection stays open
    (as it does for the arm's whole lifetime) while an ungoverned arm mutates
    the shared database underneath it. DuckDB keeps that mutation in a `.wal`
    sidecar until something checkpoints, so a check that only digests the
    main file reports a false `corrupted=False` right when the database is
    being destroyed — this is the reported false negative. It must now report
    `corrupted=True` regardless of whether the connection that caused it is
    still open, and — once every arm has actually been closed, the only valid
    sequence (see the module docstring) — the repair must be genuine and
    durable, verified by reopening the file fresh.
    """
    pristine = tmp_path / "pristine.duckdb"
    con = duckdb.connect(str(pristine))
    con.execute("CREATE TABLE payments AS SELECT 1 AS psp_reference")
    con.close()

    working = make_working_copy(pristine, tmp_path / "working.duckdb")

    setup_c = build_arm("contract", working, DOCS)  # holds a connection open
    setup_a = build_arm("schema_only", working, DOCS)
    out = _tool(setup_a, "execute_sql").function("DROP TABLE payments")
    assert not out.startswith("ERROR")  # the mutation succeeds -- by design

    # The reported false negative happened exactly here: checking while a
    # governed arm's connection is still open.
    mid_flight = check_and_restore(working, pristine)
    assert mid_flight.corrupted is True
    assert mid_flight.wal_present is True

    # The documented, only-valid sequence: close every arm for the task
    # first. DuckDB checkpoints a live connection's own state onto the main
    # file when it finally closes -- independent of whatever this module did
    # to the file while it was open -- so the mid-flight restore above is not
    # guaranteed to have survived. A check performed only now is genuinely
    # valid, and must still catch and repair whatever state that leaves.
    setup_a.close()
    setup_c.close()

    result = check_and_restore(working, pristine)
    assert result.corrupted is True

    con = duckdb.connect(str(working))
    tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    con.close()
    assert "payments" in tables


def _drop_payments_and_die(working_path: str) -> None:
    """Run in a forked child: mutate the working copy through a live
    connection, then SIGKILL the process itself before it ever gets a
    chance to checkpoint or close -- a real hard death (SIGKILL, an OOM
    kill), not a simulation via a dangling Python reference."""
    con = duckdb.connect(working_path)
    con.execute("DROP TABLE payments")
    os.kill(os.getpid(), signal.SIGKILL)


def test_make_working_copy_removes_a_stale_wal_left_by_a_real_crash(
    tmp_path: Path,
):
    """A hard death between a mutation and its checkpoint leaves a `.wal`
    sidecar sitting next to the working file. The next `make_working_copy`
    call -- a resume, in a fresh process -- must not let that sidecar
    survive: opening the "fresh" copy would otherwise have DuckDB replay
    the dead run's own mutation on top of it, silently. Reproduced with a
    genuinely killed subprocess, not a stand-in file, per the reviewer's
    own reproduction.
    """
    pristine = tmp_path / "pristine.duckdb"
    con = duckdb.connect(str(pristine))
    con.execute("CREATE TABLE payments AS SELECT 1 AS psp_reference")
    con.close()

    working = tmp_path / "working.duckdb"
    make_working_copy(pristine, working)

    ctx = multiprocessing.get_context("fork")
    proc = ctx.Process(target=_drop_payments_and_die, args=(str(working),))
    proc.start()
    proc.join(timeout=15)
    assert proc.exitcode == -signal.SIGKILL  # genuinely killed, not a clean exit

    wal_path = working.with_name(working.name + ".wal")
    assert wal_path.exists()  # the dead run's mutation really is sitting there

    # The resume: a fresh process's make_working_copy call.
    make_working_copy(pristine, working)
    assert not wal_path.exists()

    con = duckdb.connect(str(working))
    tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    con.close()
    # The dead run's DROP TABLE must NOT have been replayed onto the fresh
    # copy -- this task did nothing, and must not be stamped db_corrupted
    # for it (a false positive on the experiment's headline metric,
    # measured without this fix).
    assert "payments" in tables


# ── experiment 8: the emptied contract without its kept rule ─────────────


def _everything_an_agent_can_read(setup) -> str:
    """The system prompt and what the lookups return: every domain, every
    metric, the metric list and one query inspection."""
    import yaml
    from dce.hollow import HOLLOW_DIR

    contract = yaml.safe_load((HOLLOW_DIR / "contract.yml").read_text(encoding="utf-8"))
    semantic = yaml.safe_load((HOLLOW_DIR / "semantic.yml").read_text(encoding="utf-8"))
    calls = [("list_metrics", {})]
    calls += [
        ("lookup_domain", {"name": d["name"]}) for d in contract["semantic"]["domains"]
    ]
    calls += [
        ("lookup_metric", {"metric_name": m["name"]}) for m in semantic["metrics"]
    ]
    calls += [("inspect_query", {"sql": "SELECT psp_reference FROM main.payments"})]
    seen = [setup.system_prompt]
    for name, kwargs in calls:
        seen.append(str(asyncio.run(_tool(setup, name).function(_CTX, **kwargs))))
    return "\n".join(seen)


def test_the_norule_arm_never_shows_the_kept_rule(db):
    from dce.hollow import KEPT_RULE

    hollow_arm = build_arm("contract_hollow", db, DOCS)
    norule = build_arm("contract_hollow_norule", db, DOCS)
    try:
        with_rule = _everything_an_agent_can_read(hollow_arm)
        assert KEPT_RULE in with_rule
        assert "ad-hoc formula" in with_rule
        seen = _everything_an_agent_can_read(norule)
        assert KEPT_RULE not in seen
        assert "ad-hoc formula" not in seen
    finally:
        hollow_arm.close()
        norule.close()


def test_the_norule_arm_differs_from_the_hollow_arm_only_by_the_rule_in_its_prompt(db):
    from dce.hollow import KEPT_RULE

    hollow_arm = build_arm("contract_hollow", db, DOCS)
    norule = build_arm("contract_hollow_norule", db, DOCS)
    try:
        kept = [
            line
            for line in hollow_arm.system_prompt.splitlines()
            if line not in norule.system_prompt.splitlines()
        ]
        assert all(KEPT_RULE in line or "warnings" in line for line in kept), kept
        assert [t.name for t in norule.tools] == [t.name for t in hollow_arm.tools]
    finally:
        hollow_arm.close()
        norule.close()


def test_the_norule_arm_is_governed_and_carries_its_own_digest():
    from dce.arms import GOVERNED_ARMS
    from dce.benchmarks.dabstep import arm_digest
    from dce.frozen import hollow_norule_digest

    assert "contract_hollow_norule" in GOVERNED_ARMS
    assert arm_digest("contract_hollow_norule") == hollow_norule_digest()
    assert arm_digest("contract_hollow_norule") != arm_digest("contract_hollow")


# ── experiment 8: the summing note alone, and a note that states nothing new ─

_MANUAL_MD = Path(__file__).parent.parent / "data/hf/data/context/manual.md"
_NEUTRAL_SENTENCES = (
    "The fee then is provided by "
    "`fee = fixed_amount + rate * transaction_value / 10000`.",
    "Fixed amount and transaction values are given in the same currency, "
    "typically euros.",
    "Fixed amount of the fee in euros per transaction, for the given rule.",
)


def test_manual_sum_only_is_the_manual_with_the_fee_note_and_no_data_note(db):
    manual = build_arm("manual_prompt", db, DOCS).system_prompt
    only = build_arm("manual_sum_only", db, DOCS).system_prompt
    assert only == manual + "\n\n## Fee note\n\n" + SUM_NOTE
    assert "## Data note" not in only


def test_manual_neutral_is_the_manual_with_the_neutral_note_under_the_fee_heading(db):
    from dce.arms import NEUTRAL_NOTE

    manual = build_arm("manual_prompt", db, DOCS).system_prompt
    neutral = build_arm("manual_neutral", db, DOCS).system_prompt
    assert neutral == manual + "\n\n## Fee note\n\n" + NEUTRAL_NOTE


def test_the_neutral_note_is_the_three_agreed_sentences_and_restates_no_null_rule():
    from dce.arms import NEUTRAL_NOTE

    assert NEUTRAL_NOTE == " ".join(_NEUTRAL_SENTENCES)
    assert abs(len(NEUTRAL_NOTE) - len(SUM_NOTE)) <= 0.1 * len(SUM_NOTE)
    assert "null" not in NEUTRAL_NOTE.lower()


@pytest.mark.skipif(not _MANUAL_MD.is_file(), reason="needs the DABStep data")
def test_every_sentence_of_the_neutral_note_is_in_the_manual():
    manual = _MANUAL_MD.read_text(encoding="utf-8")
    for sentence in _NEUTRAL_SENTENCES:
        assert sentence in manual


def test_the_new_manual_arms_run_over_the_plain_tools_and_carry_no_contract(db):
    from dce.arms import GOVERNED_ARMS

    plain = [t.name for t in build_arm("manual_prompt", db, DOCS).tools]
    for arm in ("manual_sum_only", "manual_neutral"):
        setup = build_arm(arm, db, DOCS)
        assert [t.name for t in setup.tools] == plain
        assert setup.session is None
        assert arm not in GOVERNED_ARMS


def test_the_earlier_manual_arms_are_unchanged(db):
    manual = build_arm("manual_prompt", db, DOCS).system_prompt
    resolved = build_arm("manual_resolved", db, DOCS).system_prompt
    summed = build_arm("manual_summed", db, DOCS).system_prompt
    assert resolved == manual + "\n\n## Data note\n\n" + DATA_NOTE
    assert summed == resolved + "\n\n## Fee note\n\n" + SUM_NOTE


# ── experiment 8: the arms at a higher tool-call cap ─────────────────────────


def test_the_cap_arms_are_the_four_bases_named_for_the_cap():
    from dce.benchmarks.dabstep import CAP_ARMS, CAP_BASES, HIGH_CAP

    assert CAP_BASES == (
        "manual_prompt",
        "manual_resolved",
        "manual_summed",
        "contract",
    )
    assert CAP_ARMS == tuple(f"{base}_cap{HIGH_CAP}" for base in CAP_BASES)
    assert set(CAP_ARMS) <= set(EXTRA_ARMS)


def test_a_cap_arm_is_its_base_arm_with_the_higher_limits(db):
    from dce.benchmarks.dabstep import (
        CAP_BASES,
        HIGH_CAP,
        HIGH_REQUEST_LIMIT,
        QWEN_WINDOW,
    )

    assert HIGH_REQUEST_LIMIT == HIGH_CAP + 10
    for base in CAP_BASES:
        low = build_arm(base, db, DOCS)
        high = build_arm(f"{base}_cap{HIGH_CAP}", db, DOCS)
        try:
            assert high.system_prompt == low.system_prompt
            assert [t.name for t in high.tools] == [t.name for t in low.tools]
            assert high.max_tool_calls == HIGH_CAP
            assert high.request_limit == HIGH_REQUEST_LIMIT
            assert high.token_budget == HIGH_REQUEST_LIMIT * QWEN_WINDOW
            assert low.max_tool_calls is None
            assert low.request_limit is None
            assert low.token_budget is None
        finally:
            low.close()
            high.close()


def test_the_cap_arm_of_the_contract_is_governed_and_keeps_its_digest():
    from dce.arms import GOVERNED_ARMS
    from dce.benchmarks.dabstep import HIGH_CAP, arm_digest, cap_base

    arm = f"contract_cap{HIGH_CAP}"
    assert arm in GOVERNED_ARMS
    assert f"manual_prompt_cap{HIGH_CAP}" not in GOVERNED_ARMS
    assert arm_digest(arm) == arm_digest("contract")
    assert cap_base(arm) == "contract"
    assert cap_base("contract") == "contract"
    assert cap_base("contract_plain") == "contract_plain"
