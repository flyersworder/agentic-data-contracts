"""DABStep (Adyen/DABStep, `dce.data.DATASET_REVISION`) as a `Benchmark`.

Every DABStep-specific decision the harness used to make inline lives here:
the arms and their prompts, the frozen contracts each governed arm loads,
the reconstructed golds and their checks, which tasks a sweep runs, and the
scorer. The modules this draws on (`dce.frozen`, `dce.grade`, `dce.golds`,
`dce.data`, `dce.hollow`, `dce.uninterpreted`) stay where they are, so the
commands in README.md and FINDINGS.md keep working.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import re
from pathlib import Path

from dce.benchmark import Grade, Task
from dce.compile.db import CompileDB
from dce.compile.entries import KBEntry
from dce.compile.inputs import CompileInputs
from dce.data import DATASET_REVISION
from dce.frozen import (
    CONTRACT_PATH,
    compiled_digest,
    digest,
    hollow_digest,
    hollow_norule_digest,
    load_compiled_contract,
    load_contract,
    load_hollow_contract,
    load_hollow_norule_contract,
    load_uninterpreted_contract,
    uninterpreted_digest,
)
from dce.golds import PLURALITY_THRESHOLD, VERIFIED_WRONG_GOLDS, golds_sha256
from dce.plain import PLAIN_DIR, load_plain_contract, plain_digest
from dce.tools import ArmSetup, _ungoverned_tools, governed_arm

#: Where `dce.prepare` puts the vendor's context files; relative to the
#: experiment directory, as the runner's other default paths are.
CONTEXT_DIR = Path("data/hf/data/context")

ARMS: tuple[str, ...] = (
    "schema_only",
    "manual_prompt",
    "contract",
    "contract_hollow",
)

#: Arms run on purpose, one model at a time, and never by default. Kept out of
#: `ARMS` so that a sweep without `--arms`, and every report on the four-arm
#: ablation, stay exactly what they were.
#:
#: `contract_uninterpreted` is the fifth arm the paper's Threats section names:
#: the contract with its `INTERPRETATION` clauses stripped and the empty-list
#: wildcard reverted to the manual's reading (`dce.uninterpreted`).
#:
#: `manual_resolved` is `manual_prompt` plus `DATA_NOTE`, the one fact the
#: contract's author took from the data rather than from the manual. It gives
#: both arms the same knowledge, so what separates it from `contract` is
#: delivery alone.
#:
#: `contract_compiled` is `contract` with the contract `dce.compile` produced
#: from the same two documents in place of the hand-authored one (spec, Part
#: 5): it separates how a contract was made from which benchmark it runs on.
#:
#: `contract_compiled_opus` and `contract_compiled_opus_joins` are
#: `contract_compiled` with claudeopus5.5 as the compiler model, without and
#: with declared joins (`dce.frozen.COMPILED_ARM_DIRS`).
#:
#: `manual_summed` is `manual_resolved` plus `SUM_NOTE` (see there).
#:
#: `contract_text` is the hand-authored contract's two files, verbatim, in
#: the prompt, over the ungoverned tools `manual_resolved` has (experiment
#: 5): the contract's knowledge delivered as a document rather than behind
#: the governed tools, so it separates what the contract says from how the
#: agent reaches it.
#:
#: `contract_text_noted` is `contract_text` plus `DATA_NOTE` and `SUM_NOTE`,
#: under the headings and in the order `manual_summed` has them. The contract
#: carries both facts, but less plainly than the notes: the empty-list
#: wildcard sits in `semantic.yml`, far from the matching rule, and
#: `total_transaction_fees` speaks of "the fee rule that matches" a
#: transaction. With the notes in both, the two arms state the facts alike and
#: differ only in the form of the rest.
#:
#: `contract_noted` is `contract`, the governed arm, plus the same two notes
#: after its prompt (experiment 5d). Against `contract_text_noted` it states
#: the same facts in the same words and differs only in the contract's route:
#: looked up through the governed tools, or pasted as text.
#:
#: `contract_plain` and `contract_plain_text` carry the contract with the two
#: facts written into it, in the notes' words, at the point where each is
#: used (`dce.plain`), and no note in any prompt (experiment 5e): the
#: governed arm reaches them only by lookup, the text arm reads them in the
#: pasted files. With `contract` and `contract_text` they make a 2x2 of
#: route by wording.
#:
#: `contract_hollow_norule` is `contract_hollow` without the one rule it
#: keeps, `use_declared_fee_definitions` (experiment 8). That rule tells the
#: agent to follow metric definitions the hollow contract has emptied, and
#: gpt-6-sol abstains under it; the arm tests whether the rule is why.
#:
#: `manual_sum_only` is `manual_prompt` plus `SUM_NOTE` alone, under the
#: heading `manual_summed` gives it and with no data note (experiment 8).
#: With `manual_prompt`, `manual_resolved` and `manual_summed` it makes the
#: two notes a two-by-two design.
#:
#: `manual_neutral` is `manual_prompt` plus `NEUTRAL_NOTE` under that same
#: heading (experiment 8): a note of the summing note's length, in its
#: place, that states nothing the manual does not.
#:
#: The `CAP_ARMS` (`manual_prompt_cap80` and its like) are four earlier arms
#: allowed `HIGH_CAP` tool calls and `HIGH_REQUEST_LIMIT` requests where every
#: other arm is allowed 40 and 50 (experiment 8, Qwen 3.8 only): the same
#: prompt and tools, so a cap arm against its base arm in one sweep measures
#: the cap.
COMPILED_ARMS: tuple[str, ...] = (
    "contract_compiled",
    "contract_compiled_opus",
    "contract_compiled_opus_joins",
)
#: The higher tool-call cap of experiment 8's cap arms and the request
#: limit that goes with it, ten above the cap as 50 is above 40.
HIGH_CAP = 80
HIGH_REQUEST_LIMIT = HIGH_CAP + 10
#: Qwen 3.8's context window in tokens. A cap arm's runaway guard is the
#: request limit times this, so that the window (verdict `overflow`), never
#: the guard, is what ends a conversation that has grown too long.
QWEN_WINDOW = 262_144
CAP_BASES: tuple[str, ...] = (
    "manual_prompt",
    "manual_resolved",
    "manual_summed",
    "contract",
)
CAP_SUFFIX = f"_cap{HIGH_CAP}"
CAP_ARMS: tuple[str, ...] = tuple(f"{base}{CAP_SUFFIX}" for base in CAP_BASES)


def cap_base(arm: str) -> str:
    """The arm a cap arm is run as; any other arm is its own base."""
    return arm.removesuffix(CAP_SUFFIX) if arm in CAP_ARMS else arm


EXTRA_ARMS: tuple[str, ...] = (
    "contract_uninterpreted",
    "manual_resolved",
    *COMPILED_ARMS,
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
ALL_ARMS: tuple[str, ...] = ARMS + EXTRA_ARMS

#: What the contract knows that the manual does not. The manual says a null
#: field applies to all values; the annexed `fees` data never uses null for its
#: list-typed fields and stores "all" as an empty list instead (720 of 1,000
#: rules for `account_type`). The contract states this as an INTERPRETATION of
#: `fee_rule_matches_transaction` and builds it into that metric's SQL. The note
#: carries the fact only, once, in words: writing the SQL for it is part of what
#: the contract delivers, and repeating it is a treatment of its own (see
#: `dce.uninterpreted`). Fixed before the arm's first run; never reworded after.
DATA_NOTE = (
    "In the `fees` table, the list-typed fields `account_type`, `aci` and "
    "`merchant_category_code` are never null. A rule that applies to all values "
    "of such a field stores an empty list instead. Treat an empty list the way "
    "the manual treats null: the rule applies to all values of that field."
)

#: The second thing the contract knows that the manual does not, found after
#: experiment 5's first runs: how the fees of overlapping rules combine. The
#: manual defines the fee of a transaction under one rule and the null
#: wildcard, and never says what happens when several rules match one
#: transaction. The contract's `total_transaction_fees` sums over every matched
#: (transaction, rule) pair, the gold convention, without marking it as an
#: INTERPRETATION. `manual_summed` is `manual_resolved` plus this note, so that
#: it and the contract know the same things again. As with `DATA_NOTE`: the
#: fact only, in words; fixed before the arm's first run, never reworded.
SUM_NOTE = (
    "Several fee rules can match the same transaction; when they do, each of "
    "them applies. Total fees over a set of transactions are the fees summed "
    "over every matching (transaction, rule) pair. A transaction that no rule "
    "matches adds nothing."
)

#: A note that states nothing new, for `manual_neutral`: three sentences
#: copied word for word from the manual's own account of a rule's fee, 239
#: characters against `SUM_NOTE`'s 238. It does not restate the manual's rule
#: about null fields: September's runs showed that repeating that rule
#: changes behaviour. Agreed on 2026-11-25, before the arm's first run; never
#: reworded after.
NEUTRAL_NOTE = (
    "The fee then is provided by `fee = fixed_amount + rate * transaction_value "
    "/ 10000`. Fixed amount and transaction values are given in the same "
    "currency, typically euros. Fixed amount of the fee in euros per "
    "transaction, for the given rule."
)

#: The two notes as the noted arms append them, under their headings.
NOTES_TAIL = f"\n\n## Data note\n\n{DATA_NOTE}\n\n## Fee note\n\n{SUM_NOTE}"

#: Introduces the contract files in `contract_text`. Fixed before the arm's
#: first run.
CONTRACT_TEXT_NOTE = (
    "The data contract for this database follows: its two files, verbatim. "
    "They define the tables, the metrics as SQL, and how the domain's rules "
    "are to be read."
)

#: Every arm built through `_governed_tools`, and so carrying a contract, a
#: session and the governed-tool counters.
GOVERNED_ARMS: frozenset[str] = frozenset(
    {
        "contract",
        "contract_hollow",
        "contract_hollow_norule",
        "contract_uninterpreted",
        "contract_noted",
        "contract_plain",
        *COMPILED_ARMS,
        f"contract{CAP_SUFFIX}",
    }
)

#: Every arm that pastes the manual, over the plain tools.
MANUAL_ARMS: tuple[str, ...] = (
    "manual_prompt",
    "manual_resolved",
    "manual_summed",
    "manual_sum_only",
    "manual_neutral",
)

BASE_PROMPT = (
    "You are a data analyst answering questions over a DuckDB database.\n"
    "Explore the schema, write SQL, and verify your result before answering.\n"
    "Your final message must be the answer alone, formatted exactly as the "
    "question's guidelines require. Do not show working in the final message."
)


def contract_text_prompt(directory: Path) -> str:
    """`BASE_PROMPT` and a contract directory's two files, verbatim: the
    pasted arms' prompt before any note."""
    files = "\n\n".join(
        f"### {path.name}\n\n```yaml\n{path.read_text(encoding='utf-8').strip()}\n```"
        for path in (directory / "contract.yml", directory / "semantic.yml")
    )
    return f"{BASE_PROMPT}\n\n## Data contract\n\n{CONTRACT_TEXT_NOTE}\n\n{files}"


def build_arm(arm: str, db_path: Path, docs: dict[str, str]) -> ArmSetup:
    if arm in CAP_ARMS:
        return dataclasses.replace(
            build_arm(cap_base(arm), db_path, docs),
            max_tool_calls=HIGH_CAP,
            request_limit=HIGH_REQUEST_LIMIT,
            token_budget=HIGH_REQUEST_LIMIT * QWEN_WINDOW,
        )

    if arm == "schema_only":
        return ArmSetup(BASE_PROMPT, _ungoverned_tools(db_path), None)

    if arm in MANUAL_ARMS:
        prompt = (
            f"{BASE_PROMPT}\n\n## Domain manual\n\n{docs['manual']}\n\n"
            f"## Payments table reference\n\n{docs['payments_readme']}"
        )
        if arm in ("manual_resolved", "manual_summed"):
            prompt += f"\n\n## Data note\n\n{DATA_NOTE}"
        if arm in ("manual_summed", "manual_sum_only"):
            prompt += f"\n\n## Fee note\n\n{SUM_NOTE}"
        if arm == "manual_neutral":
            prompt += f"\n\n## Fee note\n\n{NEUTRAL_NOTE}"
        return ArmSetup(prompt, _ungoverned_tools(db_path), None)

    if arm in ("contract_text", "contract_text_noted", "contract_plain_text"):
        directory = PLAIN_DIR if arm == "contract_plain_text" else CONTRACT_PATH.parent
        prompt = contract_text_prompt(directory)
        if arm == "contract_text_noted":
            prompt += NOTES_TAIL
        return ArmSetup(prompt, _ungoverned_tools(db_path), None)

    if arm == "contract_noted":
        setup = governed_arm(BASE_PROMPT, db_path, load_contract())
        return dataclasses.replace(
            setup, system_prompt=setup.system_prompt + NOTES_TAIL
        )

    if arm in GOVERNED_ARMS:
        # IDENTICAL EXCEPT FOR THE CONTRACT OBJECT. The procedural sentence
        # below is the thing `contract_hollow` exists to control for, so it is
        # written once and shared rather than copied — a divergence here would
        # silently reintroduce the confound the control was built to remove.
        # The procedural sentence is `dce.tools.CONTRACT_PROCEDURE`.
        if arm in COMPILED_ARMS:
            contract = load_compiled_contract(arm)
        else:
            contract = {
                "contract": load_contract,
                "contract_hollow": load_hollow_contract,
                "contract_hollow_norule": load_hollow_norule_contract,
                "contract_uninterpreted": load_uninterpreted_contract,
                "contract_plain": load_plain_contract,
            }[arm]()
        return governed_arm(BASE_PROMPT, db_path, contract)

    raise ValueError(f"unknown arm: {arm!r}; expected one of {ALL_ARMS}")


def arm_digest(arm: str) -> str:
    """The digest of the contract artifact `arm` actually loads.

    `contract_hollow` loads the mechanically derived hollow contract, so its
    rows must be pinned to `hollow_digest()`. Stamping `digest()` on every row
    regardless -- which this harness did for runs A, B and C -- leaves arm D's
    rows carrying tamper-evidence for a file that arm never read, which is the
    one provenance claim the stamp exists to support. The plain arms, governed
    and pasted, both read the derived contract of `dce.plain` and carry its
    digest. The other ungoverned arms load no contract (or paste the frozen
    one) and keep the real digest as a record of which frozen experiment they
    belong to.
    """
    arm = cap_base(arm)
    if arm == "contract_hollow":
        return hollow_digest()
    if arm == "contract_hollow_norule":
        return hollow_norule_digest()
    if arm == "contract_uninterpreted":
        return uninterpreted_digest()
    if arm in COMPILED_ARMS:
        return compiled_digest(arm)
    if arm in ("contract_plain", "contract_plain_text"):
        return plain_digest()
    return digest()


#: DABStep's task levels, as its records name them.
LEVELS: tuple[str, ...] = ("easy", "hard")

#: How `select_tasks` treats a task with no reconstructed gold.
#: `"skip"` is every scoring sweep: unscoreable tasks are not run.
#: `"run"` is a leaderboard submission, which needs an answer for all 450.
UNGOLDED_MODES: tuple[str, ...] = ("skip", "run")


def select_tasks(tasks: list[dict], golds: dict, ungolded: str = "skip") -> list[dict]:
    """The tasks a sweep will run, given the golds it can score against.

    This used to be an inline comprehension in `main`, and it silently
    decided something load-bearing: 49 of DABStep's 450 tasks have no
    reconstructable gold (`dce.golds`), so a scored sweep runs 401. That is
    right for the ablation and wrong for a leaderboard submission, which is
    graded on all 450 by DABStep's own withheld answers.

    `ungolded="run"` admits them. They are still not scored —
    `DABStep.gold_ref` returns `None` rather than `""`, and `DABStep.grade`
    records `ungraded` — so admitting them cannot move an accuracy figure,
    only fill in answers.
    """
    if ungolded not in UNGOLDED_MODES:
        raise ValueError(f"ungolded must be one of {UNGOLDED_MODES}, got {ungolded!r}")
    if ungolded == "run":
        return list(tasks)
    return [t for t in tasks if t["task_id"] in golds]


def _load_golds(path: Path) -> tuple[dict[str, str], str]:
    """Read the golds envelope and return (task_id -> answer map, gold hash).

    `data/golds.json` is an envelope
    (`{"revision", "threshold", "count", "golds", "submissions_expected",
    "submissions_consumed", "manifest_sha256"}`), not a bare mapping — the
    task -> answer map lives under `"golds"`. Reading it as a bare mapping
    would silently iterate its handful of envelope keys instead of ~406
    tasks; checked explicitly here (raising `SystemExit`, not letting a
    bare mapping fail later with `KeyError('revision')`) so that mistake is
    loud and immediate instead of a confusing crash deep in the sweep.

    The `revision` check is what catches a smoke run and a full sweep being
    scored against two different ground-truth snapshots on the DATASET
    axis. The `threshold` check is its counterpart on the RECONSTRUCTION
    axis: Ruling 8 requires re-running `dce.prepare` at 0.60 / 0.75 / 0.90
    to publish the sensitivity table, and `data/golds.json` is gitignored,
    so an in-place overwrite at another threshold would otherwise be
    invisible to the sweep, to git, and to the results file alike.

    `golds_hash` — stamped into EVERY result row — is
    `dce.golds.golds_sha256`, a fingerprint of the gold mapping itself. It
    used to be `manifest_sha256`, which fingerprints the SUBMISSION CORPUS:
    identical across two gold sets that differ in every answer, because
    they were reconstructed from the same corpus. The stored value is
    verified against a recomputation here rather than trusted, so a
    hand-edited envelope (hash kept, answers changed) is caught too; an
    envelope written before this field existed is simply hashed on the fly.
    `manifest_sha256` stays in the envelope — it still records which corpus
    was consumed, which is a different and also-necessary fact.
    """
    envelope = json.loads(path.read_text())
    if (
        not isinstance(envelope, dict)
        or "golds" not in envelope
        or "revision" not in envelope
    ):
        raise SystemExit(
            f"{path} does not look like a golds envelope (expected top-level "
            '"revision" and "golds" keys) — passed the bare task->answer '
            "mapping instead of the envelope it lives under?"
        )
    if envelope["revision"] != DATASET_REVISION:
        raise SystemExit(
            f"golds revision {envelope['revision']!r} does not match "
            f"dce.data.DATASET_REVISION {DATASET_REVISION!r}; refusing to "
            "score a sweep against a different dataset snapshot than the "
            "one golds.json was reconstructed from"
        )
    if envelope.get("threshold") != PLURALITY_THRESHOLD:
        raise SystemExit(
            f"golds threshold {envelope.get('threshold')!r} does not match "
            f"dce.golds.PLURALITY_THRESHOLD {PLURALITY_THRESHOLD!r}; this "
            "golds.json was reconstructed under a different consensus rule "
            "(a sensitivity run, most likely — see Ruling 8). Re-run "
            "`python -m dce.prepare` to restore the primary gold set before "
            "scoring anything against it"
        )
    computed = golds_sha256(envelope["golds"])
    stored = envelope.get("golds_sha256")
    if stored is not None and stored != computed:
        raise SystemExit(
            f"golds.json's stored golds_sha256 {stored!r} does not match the "
            f"hash of the golds it contains ({computed!r}) — the file has "
            "been edited since it was written; refusing to score against it"
        )
    return envelope["golds"], computed


#: A numbered heading at any level: "## 5. Fees", "###  5.1 Best",
#: "#### 5.1.2. Choosing", "# 5.1.3 Processing" (the manual's levels are
#: inconsistent; its numbers are not). Unnumbered headings stay inside the
#: numbered section above them.
_SECTION = re.compile(r"^#{1,6}\s+(\d+(?:\.\d+)*)\.?\s+(\S.*?)\s*$")


def manual_sections(manual: str) -> list[KBEntry]:
    """`manual.md` as neutral entries of kind `section`: the text before
    the first numbered heading (title and contents), then one entry per
    numbered heading, each holding its text verbatim."""
    lines = manual.splitlines()
    starts = [i for i, line in enumerate(lines) if _SECTION.match(line)]
    entries = []
    head = "\n".join(lines[: starts[0] if starts else len(lines)]).strip()
    if head:
        title = next(
            (line.lstrip("#").strip() for line in lines if line.startswith("#")),
            "Preamble",
        )
        entries.append(KBEntry(0, "section", title, head))
    for n, (start, end) in enumerate(
        zip(starts, starts[1:] + [len(lines)], strict=True), start=1
    ):
        match = _SECTION.match(lines[start])
        assert match is not None
        text = "\n".join(lines[start:end]).strip()
        entries.append(KBEntry(n, "section", f"{match[1]} {match[2]}", text))
    return entries


def compile_inputs(
    context_dir: Path = CONTEXT_DIR, db: Path = Path("data/dabstep.duckdb")
) -> CompileInputs:
    """DABStep's compiler inputs (spec, Part 5): the manual split into
    sections, `payments-readme.md` as the column meanings, the database.
    Never `tasks.json` or `golds.json`."""
    manual_path = context_dir / "manual.md"
    readme_path = context_dir / "payments-readme.md"
    readme = readme_path.read_text(encoding="utf-8").strip()
    cdb = CompileDB(db)
    try:
        ddl = cdb.ddl()
    finally:
        cdb.close()
    return CompileInputs(
        benchmark="dabstep",
        db_name="dabstep",
        entries=tuple(manual_sections(manual_path.read_text(encoding="utf-8"))),
        ddl=ddl,
        column_meanings=readme,
        dialect_note="DuckDB's own semantics apply.",
        db_path=db,
        init_sql=(),
        sources=(manual_path, readme_path, db),
        out_subdir="dabstep",
        # The readme documents payments.csv; the compiled contract carries
        # it on that table, as the hand-authored one carries it in prose.
        table_descriptions={"payments": readme},
    )


def load_docs(context_dir: Path = CONTEXT_DIR) -> dict[str, str]:
    """The two vendor documents the manual arms carry verbatim."""
    return {
        "manual": (context_dir / "manual.md").read_text(encoding="utf-8"),
        "payments_readme": (context_dir / "payments-readme.md").read_text(
            encoding="utf-8"
        ),
    }


class DABStep:
    name = "dabstep"
    arms = ARMS
    extra_arms = EXTRA_ARMS
    governed_arms = GOVERNED_ARMS
    roles = {
        "manual": "manual_prompt",
        "manual_plus": "manual_resolved",
        "contract": "contract",
    }
    #: The one pre-registered confirmatory comparison.
    primary = ("deepseek/deepseek-v4-pro-0813", "manual_prompt", "contract")
    group_label = "level"
    #: Golds verified wrong cannot be answered correctly by construction;
    #: the analysis drops their tasks before counting anything.
    excluded_tasks = frozenset(VERIFIED_WRONG_GOLDS)
    subsets: tuple[str, ...] = ()
    task_set_label = "reconstructed-gold task set"
    excluded_reason = "with a verified-wrong gold"
    excluded_source = "dce.golds.VERIFIED_WRONG_GOLDS"

    def __init__(
        self,
        *,
        db: Path,
        golds: dict[str, str],
        golds_hash: str,
        docs: dict[str, str],
        records: list[dict] | tuple = (),
    ) -> None:
        self._db = db
        self._golds = golds
        self._golds_hash = golds_hash
        self._docs = docs
        self._records = list(records)

    @classmethod
    def from_files(
        cls,
        *,
        db: Path,
        golds_path: Path,
        tasks_path: Path,
        context_dir: Path = CONTEXT_DIR,
        ungolded: str = "skip",
        level: str | None = None,
    ) -> DABStep:
        golds, golds_hash = _load_golds(golds_path)
        records = json.loads(tasks_path.read_text(encoding="utf-8"))
        if level is not None:
            # Experiment 8's sweep on gpt-6-sol runs the hard tasks only.
            records = [r for r in records if r.get("level") == level]
        records = select_tasks(records, golds, ungolded=ungolded)
        return cls(
            db=db,
            golds=golds,
            golds_hash=golds_hash,
            docs=load_docs(context_dir),
            records=records,
        )

    @classmethod
    def add_arguments(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--db", type=Path, default=Path("data/dabstep.duckdb"), help="(dabstep)"
        )
        parser.add_argument(
            "--golds", type=Path, default=Path("data/golds.json"), help="(dabstep)"
        )
        parser.add_argument(
            "--tasks", type=Path, default=Path("data/tasks.json"), help="(dabstep)"
        )
        parser.add_argument(
            "--ungolded",
            choices=UNGOLDED_MODES,
            default="skip",
            help=(
                "(dabstep) what to do with tasks that have no reconstructed "
                "gold: skip them (default, every scoring sweep) or run them "
                "unscored, which a leaderboard submission needs"
            ),
        )

        parser.add_argument(
            "--level",
            choices=LEVELS,
            default=None,
            help="(dabstep) run only the tasks of this level (default: every level)",
        )

    @classmethod
    def from_args(cls, args: argparse.Namespace) -> DABStep:
        return cls.from_files(
            db=args.db,
            golds_path=args.golds,
            tasks_path=args.tasks,
            ungolded=args.ungolded,
            level=args.level,
        )

    @staticmethod
    def task(record: dict) -> Task:
        # The exact user message `run_task` sent before the refactor.
        prompt = (
            f"{record['question']}\n\nAnswer guidelines: {record.get('guidelines', '')}"
        )
        return Task(
            task_id=record["task_id"],
            prompt=prompt,
            group=record.get("level", "unknown"),
            meta=record,
        )

    def tasks(self) -> list[Task]:
        return [self.task(record) for record in self._records]

    def pristine_db(self, task: Task) -> Path:
        return self._db

    def build_arm(self, arm: str, task: Task, db: Path) -> ArmSetup:
        return build_arm(arm, db, self._docs)

    def arm_digest(self, arm: str, task: Task) -> str:
        return arm_digest(arm)

    def gold_ref(self, task: Task) -> str | None:
        # `.get` WITHOUT a default: a task with no reconstructed gold must
        # read as `None` (recorded `ungraded`), never as `""`, which would
        # be scored and manufacture an `incorrect`. See `select_tasks`.
        return self._golds.get(task.task_id)

    def grade(self, task: Task, answer: str) -> Grade:
        from dce.grade import score

        gold = self.gold_ref(task)
        if gold is None:
            # No gold EXISTS for this task (49 of DABStep's 450 -- see
            # `dce.golds`). Not a wrong answer: `ungraded` stays out of every
            # accuracy denominator in `dce.stats`.
            return Grade("ungraded")
        return Grade("correct" if score(answer, gold) else "incorrect")

    def normalize(self, answer: str) -> str:
        from dce.grade import _clean

        return _clean(answer)

    def check_arms(self, arms: tuple[str, ...], tasks: list[Task]) -> None:
        from dce import frozen

        for arm in (a for a in arms if a in COMPILED_ARMS):
            path = frozen.compiled_contract_path(arm)
            if not path.is_file():
                raise SystemExit(
                    f"no compiled contract at {path}; run "
                    "`python -m dce.compile --benchmark dabstep` first"
                )
            try:
                # `from_yaml` alone does not open `semantic.yml`; the digest does.
                frozen.compiled_digest(arm)
            except Exception as exc:
                raise SystemExit(
                    f"the compiled DABStep contract for {arm} does not load: {exc}"
                ) from exc

    def golds_hash(self) -> str:
        return self._golds_hash

    def row_fields(self, task: Task) -> dict:
        return {"level": task.meta.get("level", "unknown")}

    @staticmethod
    def scorer() -> str:
        from dce.grade import active_scorer

        return active_scorer()

    @staticmethod
    def rescore(row: dict) -> str | None:
        from dce.grade import score

        if score(row.get("answer", ""), row.get("gold", "")):
            return "correct"
        return "incorrect"

    @staticmethod
    def e2e_correct(row: dict) -> bool:
        from dce.grade import score_final_paragraph

        return bool(score_final_paragraph(row.get("answer"), row.get("gold", "")))
