# DABStep Contract-Context Eval

The harness behind [*Two Missing Facts*](https://arxiv.org/abs/2609.22259)
(arXiv 2609.22259, version 2). It began as a four-arm ablation on
[DABStep](https://huggingface.co/datasets/adyen/DABstep), measuring whether a
contract beats the benchmark's manual in the prompt, and grew to test why, on
DABStep and [LiveSQLBench](#livesqlbench). [`FINDINGS.md`](FINDINGS.md) records
every experiment.

The design specs and implementation plans were process scaffolding under
`docs/superpowers/`, removed once the work shipped. Code and FINDINGS still
cite them by path. Each is in git at the tag below; for an experiment that is
its run commit, so the copy there is the design as registered before the run
(`git show <tag>:docs/superpowers/<path>`). Two changed after their tag:
experiment 6's spec gained the mid-run amendment that FINDINGS reports, and
the paper v3 spec gained later review decisions. The last state of every file
is in the parent of the commit that removed it
(`git log --diff-filter=D -- docs/superpowers`).

| `docs/superpowers/` path | Tag |
|---|---|
| `specs/2026-08-30-dabstep-contract-eval-design.md` | `dabstep-eval-2026-09` |
| `specs/2026-08-30-dabstep-smoke-findings.md` | `dabstep-eval-2026-09` |
| `plans/2026-08-30-dabstep-contract-eval.md` | `dabstep-eval-2026-09` |
| `specs/2026-10-06-livesqlbench-harness-design.md` | `lsb-exp2-run` |
| `plans/2026-10-06-benchmark-refactor.md` | `lsb-exp2-run` |
| `plans/2026-10-06-livesqlbench-benchmark.md` | `lsb-exp2-run` |
| `plans/2026-10-06-livesqlbench-compiler.md` | `lsb-exp2-run` |
| `specs/2026-10-19-experiment-4b-design.md` | `exp4b-run` |
| `specs/2026-10-20-experiment-6-disclosure-scale-design.md` | `exp6-run` |
| `specs/2026-10-21-paper-v2-design.md` | `dabstep-eval-2026-10` |
| `specs/2026-10-23-paper-v3-restructure-design.md` | `dabstep-eval-2026-11` |
| `specs/2026-11-01-experiment-7-dataagentbench-design.md` | `exp7-run` |
| `specs/2026-11-03-experiment-5e-facts-in-the-contract-design.md` | `exp5e-run` |
| `specs/2026-11-06-experiment-5f-fresh-instances-design.md` | `exp5f-run` |
| `specs/2026-11-24-experiment-8-chain-in-one-sweep-design.md` | `exp8-run` |
| `plans/2026-11-25-experiment-8-chain-in-one-sweep.md` | `exp8-run` |

Results and conclusions: **[`FINDINGS.md`](FINDINGS.md)** — glm-5.3-flash,
401 tasks, **four arms, 1,604 runs**, complete. The fourth arm
(`contract_hollow`) is the ablation that separates contract *content*
from contract *tooling*.

**Read the [Money](#money-read-this-before-the-first-paid-run) section before
the first paid run.** The reservation arithmetic is the single most surprising
thing about this harness: a `--max-spend` that looks generous can write zero
rows and exit 2.

## Setup

```bash
cd experiments/dabstep-contract-eval
uv sync
uv run pytest -q                     # 387 tests, deterministic and offline
uv run python -m dce.prepare         # downloads DABStep, builds the DuckDB, reconstructs golds
```

`dce.prepare` is the only step that touches the network. It writes everything
under `data/`, which is gitignored — nothing it produces is committed, so it
has to be re-run in a fresh checkout.

```
python -m dce.prepare [--threshold 0.75]
```

`--threshold` is the plurality share required to accept a reconstructed gold.
The default, `0.75`, is the pre-registered value. Any other value is a
**sensitivity run**: it writes `data/golds_threshold_<t>.json` instead of
`data/golds.json`, and the runner refuses to score against it. Run it at
`0.60` and `0.90` to produce the sensitivity table FINDINGS requires; the
per-`level` gold coverage FINDINGS also requires is printed on every run.

## The API key

The runner reads `OPENROUTER_API_KEY` from the environment. Keep the key in a
`.env` that lives **outside this repo** and point `LENS_ENV_FILE` at it:

```bash
set -a; . "$LENS_ENV_FILE"; set +a
```

Never commit a key, and never write one into a file under the repo — the
sweep also refuses to start on a dirty working tree (see below), so a stray
`.env` here would block the run as well as leak the key.

### `claudesonnet5` — the LiteLLM proxy route

One pinned model is not an OpenRouter model. `claudesonnet5` is Anthropic
Claude Sonnet 5 reached through a LiteLLM proxy ("the gateway" below), which
fronts Bedrock EU. It reads three variables instead of `OPENROUTER_API_KEY`,
and the same rule applies — keep them outside the repo:

```
LITELLM_BASE_URL=https://<your-litellm-gateway>
LITELLM_MASTER_KEY=<your gateway key>
SSL_CERT_FILE=<certifi bundle + a private root CA, concatenated>
```

`SSL_CERT_FILE` is not optional. The gateway's host is behind
a private CA, which is not in certifi's store, so without it every request
fails with `unable to get local issuer certificate`. Build the bundle by
concatenating `python -c "import certifi; print(certifi.where())"` with
`<your-root-ca>.pem`.

**This model is less reproducible than the other four, and the results say
so.** Bedrock rejects `temperature` at anything but 1 and rejects `seed`
outright (both HTTP 400), so *both* of this harness's determinism controls are
unavailable for it. That is a caveat on this model's rows specifically; it is
uniform across arms, so it weakens reproducibility rather than biasing the arm
contrast.

**Reasoning effort IS pinned, at the same `medium` as the other four.**
Anthropic has no `reasoning_effort` — the gateway rejects OpenRouter's nested
`reasoning` body — but `anthropic_effort` takes the same scale, so the pin is a
translation rather than an invented number, and it is sent alongside
`anthropic_thinking={"type": "adaptive"}`. Both matter: measured *without*
them, the model reasoned anyway, at whatever default Anthropic ships that day
(645 thinking tokens on one three-request run), which is precisely the
invisible drift `REASONING_EFFORT`'s comment exists to prevent.

Note that Anthropic reports these as `thinking_tokens`, not `reasoning_tokens`.
`_reasoning_tokens` reads both spellings; reading only the first recorded a
confident `0` on every row of this model while it reasoned and billed for it.

**`thinking.display` must stay set to `"summarized"`, or the traces lose the
reasoning.** On Sonnet 5 and the Opus 5 generation, `display` defaults to
`"omitted"` — `thinking` blocks come back with empty text and a signature only,
while the reasoning still happens and is still billed. On Sonnet 4.6 and
earlier the default was `"summarized"`, so a trace from an older model carries
reasoning and one from this model would not, with nothing in the data to say
why. Measured on the same prompt and model: 0 characters at the default, 456
with `"summarized"`; billing is identical, since `display` controls visibility
only. What you get is a summary — no current model exposes its raw chain of
thought.

It runs on Anthropic's Messages API rather than the OpenAI-compatible route,
which is a deliberate choice and not a stylistic one. The gateway's
OpenAI-compatible route works but injects no `cache_control`, so it returns
zero cache reads — and billing every input token fresh costs a *different*
multiple per arm (1.86x on `schema_only`, 3.40x on `manual_prompt`, replaying
`results/sol-full.jsonl` at the same $2/$10 rates). That is the caching
confound the smoke-run checklist below exists to catch, and taking the
one-line route would have written it into the data. See
`dce.agent._litellm_anthropic_agent`.

### `qwen3.6-27b` — the same gateway, the other route

A second pinned model is not an OpenRouter model either, and it is **not on
the same route as `claudesonnet5`**. `qwen3.6-27b` is Qwen3.6-27B self-hosted
on vLLM, reached through the same LiteLLM gateway
over its **OpenAI-compatible `/v1/chat/completions`** route. It reads the same
three variables as `claudesonnet5` — `LITELLM_BASE_URL`,
`LITELLM_MASTER_KEY`, `SSL_CERT_FILE` — and `SSL_CERT_FILE` is load-bearing
for the same reason.

It is here to answer a question the other five cannot. Every model measured so
far is a commercial frontier or near-frontier model, so "the contract arm wins
on every model" has only ever been tested where the model was strong. A 27B
open-weights model on our own hardware is the case that matters operationally.

**Both determinism controls are available here**, which makes this the *more*
reproducible of the two gateway models: vLLM accepts `temperature=0` and
`seed=0` (verified live, HTTP 200 on each), where `claudesonnet5`'s Bedrock
backend rejects both.

**But the endpoint pin is the weakest of any model in this harness.** The
gateway alias fans out across **three vLLM replicas running two different
builds** — three consecutive requests on 2026-09-04 reported
`system_fingerprint` of `vllm-0.22.1-tp4-efbb389f`, `vllm-0.26.0-tp4-41646db4`
and `vllm-0.26.0-tp4-34e424af`. That is the same per-request fan-out this
README describes for OpenRouter, except OpenRouter gives us `provider.order` +
`allow_fallbacks: false` to pin it and fail loudly, and this route gives us
nothing. `system_fingerprint` comes back on every response, so which replica
served a row is *knowable*; it is not *controllable*. Uniform across arms, so
it weakens reproducibility rather than biasing the arm contrast.

**Reasoning is a BOOLEAN here, not an effort level**, and the rows say so
rather than claiming `medium`. vLLM's knob is
`chat_template_kwargs.enable_thinking`; there is no graded scale to translate
`REASONING_EFFORT` into, so these rows stamp `on:enable_thinking` (or `off:`)
and an analysis grouping by `reasoning_effort` sees this model as its own
group. The gateway's own model config pins the knob **false**, so thinking is
OFF unless we send it — measured, three requests with no `chat_template_kwargs`
returned 0 characters of reasoning, and three with `true` returned 450/327/329
characters. `dce.agent.QWEN_ENABLE_THINKING` is the switch, defaulted `True` so
this model reasons like the other five. The known risk is qwen-specific and is
settled by the smoke run rather than by argument: Qwen3 has a documented
failure mode where tool calls are dropped in thinking mode (QwenLM/Qwen3#1817).

**Whether `reasoning_tokens` is reported depends on the deployment, not the
route, and `reasoning_chars` covers the case where it is not.** For
`qwen3.6-27b` it is 0 on every row: that deployment's non-streaming response
carries `reasoning_content` in full but a usage block of exactly three
integers, so there is no provider token count to read. `qwen3.8-27b`'s
deployment (`vllm-0.28.0`) does report it, on every panel row, so for that
model the column is the provider's own count. The rest of this section
describes the `qwen3.6-27b` case. Three other routes were tried and
none help: `/v1/messages` returns no reasoning at all, `stream_options` is
rejected outright without `stream=True` (*"Stream options can only be defined
when `stream=True`"*), and the count appears **only** on the streaming usage
chunk — verified, 471 characters of reasoning against
`completion_tokens_details.reasoning_tokens: 173`.

Switching this route to streaming to collect it was rejected, and not on
style: the one documented qwen tool-call failure mode is specifically the vLLM
**streaming** tool-call parser degrading under large generations, which is
exactly the failure the non-streaming smoke run showed to be absent. Trading a
descriptive column for a risk to the experiment itself is the wrong trade.

So the harness measures the text instead. pydantic-ai maps `reasoning_content`
onto a `ThinkingPart`, and every row now carries **`reasoning_chars`** — exact,
free, and independent of whether the provider reports a token count. The
conversion is measured per model, since it belongs to the tokenizer
(`REASONING_CHARS_PER_TOKEN`): **3.73 characters per reasoning token** for
`qwen3.6-27b` and **3.87** for `qwen3.8-27b`, pooled over four streaming
requests each on DABStep-style prompts. An earlier single-request value of
2.72 was 27% low. The "wrong answers involve 4–10x more reasoning tokens than right ones"
finding is therefore computable for this model after all. The `qwen3.8-27b`
ratio has since been checked against that model's reported counts: panel
repeat 1 recorded 13.4M reasoning tokens for 53.5M characters, 4.00
characters per token, within 3% of the 3.87 measured beforehand.

For scale: one 41-turn smoke run produced 22,759 characters of reasoning —
~6,100 tokens, roughly 41% of that run's 14,708 output tokens, all of it billed
and all of it previously invisible.

**Input is metered at $0.00/MTok** and there is no cache tier at all
(`cache_read_input_token_cost: null`), so `cached_tokens` is an honest 0 on
every row and the caching confound that forced `claudesonnet5` onto the
Messages API cannot arise here — there is no discount for a route to forfeit.
Output is $0.13205/MTok, which makes a full four-arm sweep of this model cost
single-digit dollars. See `dce.agent._litellm_openai_agent`.

**It is served on hardware shared with production.** Unlike every other model
here, a sweep against this one is load on an internal inference cluster that
other internal workloads depend on. Keep `--workers` modest.

## Run

```bash
set -a; . "$LENS_ENV_FILE"; set +a
uv run python -m dce.runner --n 12 --max-spend 2.00 --models z-ai/glm-5.3-flash \
  --out results/smoke12.jsonl
uv run python -m dce.stats results/smoke12.jsonl
```

| Flag | Default | Meaning |
|---|---|---|
| `--benchmark` | `dabstep` | Which benchmark to run: `dabstep`, `livesqlbench` (see [LiveSQLBench](#livesqlbench)) or `dataagentbench` (see [DataAgentBench](#dataagentbench)). `--db`, `--golds`, `--tasks` and `--ungolded` are DABStep's; `--lsb-data`, `--lsb-dbs` and `--lsb-contracts` (the contracts root, one folder per database) are LiveSQLBench's; `--dab-data`, `--dab-datasets` and `--dab-contracts` are DataAgentBench's. |
| `--max-spend` | **required** | Cap in USD on the *guard ledger* across every resume of this results file. See [Money](#money-read-this-before-the-first-paid-run). |
| `--n` | `0` (all) | Stratified sample of exactly `n` tasks, proportional across the benchmark's groups (DABStep's `level`, LiveSQLBench's database) by largest remainder. |
| `--arms` | the benchmark's arms | DABStep: the four in `ARMS`; `contract_uninterpreted`, `manual_resolved`, the `contract_compiled*` arms and `contract_text` run only when named. LiveSQLBench: `schema_only manual_prompt manual_compiled contract`. |
| `--models` | `z-ai/glm-5.3-flash` | Any subset of the pinned ids in `dce/pricing.py`. An unpinned id is rejected. |
| `--out` | `results/results.jsonl` (DABStep), `results/<benchmark>/results.jsonl` otherwise | One JSON row per `(task, arm, model)`. Appended to, never rewritten. A file holds one benchmark's rows; pointing a sweep at another benchmark's file is refused. |
| `--db` | `data/dabstep.duckdb` | The pristine warehouse. Each process runs against a working *copy*. |
| `--golds` | `data/golds.json` | The gold envelope. Its `revision`, `threshold` and content hash are all checked. |
| `--tasks` | `data/tasks.json` | Task list; filtered by `--ungolded`. |
| `--ungolded` | `skip` | What to do with the 49 tasks that have no reconstructed gold. `skip` is every scoring sweep. `run` answers them **unscored** (`verdict: ungraded`) — only a [leaderboard submission](#leaderboard-submission) needs it. |
| `--workers` | `1` | Task groups to run concurrently, each on its own working copy. See [Unattended runs](deploy/README.md) before raising it. |
| `--retry` | none | `error` or `post_run_error` — also re-run rows with that verdict on resume. Both already cost money, which is why neither is retried by default. `construction_error` rows are retried automatically (twice, then given up on loudly). |

The harness talks to a benchmark only through the protocol in
`dce/benchmark.py`. The arm machinery every benchmark shares (the bounded
adapter, the tool sets, the working-copy discipline) is in `dce/tools.py`,
and everything DABStep-specific (arms, prompts, golds, grading) is in
`dce/benchmarks/dabstep.py`; `dce/arms.py` re-exports both for older
imports.

**Runs are resumable and resumption is automatic**: re-run the identical
command and every completed `(task, arm, model)` is skipped. `--max-spend` is
a budget for the whole results file, not for one invocation, so a resume of a
`--max-spend 40.00` run stops at $40 total, not at $80.

Verified, not assumed: a `SIGKILL` at 142/180 rows, and separately a
hand-torn tail plus a crash loop, both resumed to exactly 180 rows with
nothing missing and nothing re-run. Every row is `fsync`ed before the next is
written, and the file is snapshotted every 25 rows to
`<out>.jsonl.snapshot`. **Only one sweep at a time may hold a results
file** — a second is refused, because two would duplicate paid work and share
`<db>.working`, corrupting `db_corrupted` for both. For running this
unattended on a VPS, see [`deploy/README.md`](deploy/README.md).

**The sweep refuses to start on a dirty working tree.** Every result row
stamps `commit_sha`, and with an editable path dependency the library under
test *is* the working tree — an uncommitted change makes that stamp a lie and
nothing in the results would show it. The output file itself is exempt.

**Commit `results/smoke12.jsonl` after the smoke run, before launching the
full sweep.** `assert_clean_tree` exempts only the exact `--out` file passed
to *that* invocation — `results/` itself is deliberately not gitignored (the
tamper-evidence claim depends on results being readable in git history), so
an uncommitted `results/smoke12.jsonl` left over from the smoke run is just
another dirty file as far as the *next* invocation (writing to a different
`--out`) is concerned, and it will refuse to start. This fires on the very
first paid session:

```bash
git add results/smoke12.jsonl
git commit -m "smoke run"
```

## LiveSQLBench

The second benchmark is LiveSQLBench Base-Full-v1, ported to DuckDB. Its
private data lives outside the repository, in `LSB_DATA` (default
`~/data/livesqlbench`): the 22 DuckDB files, the gold SQL, the frozen gold
results and the frozen task set. None of it is ever committed, and a result
row carries `gold`, the sha256 of the gold result, never the gold itself.
The public task file and each database's KB, column meanings and DDL sit
under `LSB_DATA/hf-full-v1/`. [`prep/livesqlbench/README.md`](prep/livesqlbench/README.md)
says how each file is built and checked.

```bash
set -a; . "$LENS_ENV_FILE"; set +a
uv run python -m dce.runner --benchmark livesqlbench --n 12 \
  --arms schema_only manual_prompt --models gpt-6-luna --max-spend 15 \
  --out results/livesqlbench/smoke.jsonl
uv run python -m dce.stats results/livesqlbench/smoke.jsonl
```

Results and traces default to `results/livesqlbench/` and
`traces/livesqlbench/`. The agent ends its answer with its final SQL in a
```` ```sql ```` block. The grader runs that last block on a read-only copy of
the database, with PostgreSQL's NULL ordering and integer division, and
compares the result with the frozen PostgreSQL gold by the official Soft-EX
rules ([`dce/benchmarks/lsb_grade.py`](dce/benchmarks/lsb_grade.py)).

The task set has 302 `primary` tasks and 73 `order_only` tasks, whose gold
reproduces in DuckDB only as a set. `dce.stats` reports the two subsets in
separate sections, and `primary` is the pre-registered measure. Every arm
carries the database's DDL and column meanings: `schema_only` nothing more,
`manual_prompt` the KB as a prose manual, `manual_compiled` the manual and
then "Compiled definitions" (each compiled metric's SQL and every compiler
note), and `contract` the compiled contract behind the governed tools, with
no manual. A sweep asking for either compiled arm stops before any spend if
a database in its task set has no compiled contract, or one that does not
load.

### Compiling the contracts

```bash
set -a; . "$LENS_ENV_FILE"; set +a
uv run python -m dce.compile --benchmark livesqlbench --all --max-spend 60
uv run python -m dce.compile --benchmark dabstep --max-spend 10   # Part 5
uv run python -m dce.compile.audit --benchmark livesqlbench > contracts/livesqlbench/AUDIT.md
```

The compiler (`dce/compile/`, model `claudesonnet5`) reads each database's
KB, column meanings and DDL, and queries the database over a read-only
connection with no file access, at most 50 rows a query. It never opens a
task, gold or test-case file; a test enforces it. Each KB entry, children
first, becomes a metric whose SQL must run before it is accepted (3
attempts; one that never runs is kept, with `untranslated` set) or prose on
its table, column or domain. A predicate must be BOOLEAN and read a column,
and no metric may use `random()`; an entry the database cannot answer is
submitted as `cannot_encode` and kept, `untranslated` with the reason. DABStep's manual is split at its numbered
headings, one entry per section.

Output goes to `contracts/<benchmark>/<db>/`: `contract.yml`,
`semantic.yml` and `compile-log.jsonl.gz`, every model turn and query.
Every finished entry is logged at once, so after a crash or the
`--max-spend` cap, rerunning the same command resumes: a finished database
is skipped, and the cap counts what every log already records.
`--db NAME --recompile ID...` compiles those entries of a finished database
again, with every entry built on them; the log keeps what the first try
cost and records the redo. The audit
drafts per-database counts and a seeded sample of metrics; the verdicts
are filled in by hand.

## DataAgentBench

Experiment 7's benchmark
([spec at `exp7-run`](https://github.com/flyersworder/agentic-data-contracts/blob/exp7-run/docs/superpowers/specs/2026-11-01-experiment-7-dataagentbench-design.md)):
DataAgentBench at commit `bcc2e1b`, the 40 queries of its nine phase-1
datasets. Everything DAB ships (descriptions, hints, queries, golds,
validators, data) lives in `DAB_DATA` (default `~/data/dataagentbench`) and is
never committed. One command fetches the pinned files, checks every LFS file
against DAB's `dataset_manifest.tsv`, builds one DuckDB file per dataset (a
schema per logical database, values and types as in the SQLite, DuckDB and
PostgreSQL sources), checks each table's rows and each column's values
against its source, and checks each dataset's content digest against
[`prep/dataagentbench/build-manifest.json`](prep/dataagentbench/build-manifest.json):

```bash
UV_FROZEN=1 uv run python -m dce.benchmarks.dab_data --out ~/data/dataagentbench
uv run python -m dce.runner --benchmark dataagentbench --arms dab_desc dab_hints \
  --models gpt-6-luna --max-spend 1 --out results/dataagentbench/pilot.jsonl
```

The arms are `dab_desc`, `dab_hints`, `dab_contract`, `dab_contract_text` and
`dab_hints_contract` ([`dce/benchmarks/dataagentbench.py`](dce/benchmarks/dataagentbench.py)).
The contract arms read `contracts-dataagentbench/<draw>/<dataset>/`, and a
sweep asking for one stops before any spend while a contract is missing.
Each answer is graded by its query's own `validate.py` in an isolated
subprocess; a row carries `overlong` (a pass more than 200 characters longer
than the gold) and `gold`, the gold string's sha256.

## Arms

| Arm | Context reaching the model | Tools |
|---|---|---|
| `schema_only` | Table and column names only, discovered through the tools. The floor. | `list_tables`, `describe_table`, `execute_sql` (ungoverned) |
| `manual_prompt` | The above, plus all 22k characters of DABStep's `manual.md` verbatim in the system prompt. The baseline to beat. | same three, ungoverned |
| `contract` | The library's nine governed tools over a frozen, digest-pinned contract. No manual text. | `lookup_metric`, `lookup_domain`, `inspect_query`, `run_query`, … |

`contract_compiled` is DABStep's extra arm: `contract` with the contract
`dce.compile` produced from the same two documents (spec, Part 5).

The arms share one row cap (50 rows per tool result, applied identically),
one token budget, one working copy of the warehouse, and one task order.

**The arms are not a clean context-only contrast**, and any writeup has to say
so: arm C additionally receives 3,042 characters of *procedural* tool
descriptions from the library (`inspect_query` tells the model it "MUST call
lookup_metric first"; as of adc ≤ 0.64, which the published runs used — the
library rewrote these descriptions after that, #139), an arm-C-only workflow sentence, and a `SELECT *`
prohibition. The system-prompt size ratio between arms B and C is 9.77x, but
**4.41x** once tool schemas are counted — and tool schemas are always-on
context, so 4.41x is the honest number. See the spec's "What this comparison
is, and is not" section.

## Money (read this before the first paid run)

### Worst case per task, per model

Measured, including a single-request overshoot of the token guard:

| Model | Worst case, one task, one arm |
|---|---|
| `deepseek/deepseek-v4-flash-0731` | $0.14 |
| `deepseek/deepseek-v4-pro-0813` | $1.58 |
| `z-ai/glm-5.3-flash` | $0.20 |
| `openai/gpt-5.6-sol` | **$7.73** |

### Reservation headroom — the number that surprises people

The sweep reserves the **worst case for a whole task group** before starting
that group, and a task group is *every arm × every model for one task*. The
reservation is the permanent ceiling, tightened only by observations from
tasks that have already run — so a sweep needs

> `--max-spend` **strictly greater than one task-group reserve** to run even
> one task.

| Configuration | One task-group reserve |
|---|---|
| 3 arms, `z-ai/glm-5.3-flash` | $0.55 |
| 3 arms, `deepseek/deepseek-v4-pro-0813` (**the primary model**) | **$4.35** |
| 2 arms, `openai/gpt-5.6-sol` | **$14.64** |

Concretely, and reproduced:

* `--n 12 --max-spend 2.00` on **glm** completes all 12 tasks and really
  spends about $0.22.
* `--n 12 --max-spend 2.00` on **deepseek-pro** writes **zero rows and exits
  2**, because $2.00 < $4.35. Nothing is wrong; the cap simply cannot admit a
  single task group.
* **`--arms` defaults to all THREE arms**, not two. The $14.64 figure above
  is for 2 arms only (`manual_prompt` + `contract`, the design's own Sol
  comparison) — the default 3-arm invocation reserves 3 x $7.32 =
  **$21.96/task-group**, so `--max-spend 15.00` with the default arms writes
  **zero rows and exits 2**. To actually get the $14.64 ceiling, name the
  arms explicitly:

  ```bash
  uv run python -m dce.runner --arms manual_prompt contract \
    --models openai/gpt-5.6-sol --max-spend 15.00 --out results/sol.jsonl
  ```

  Even then, **$15.00 admits only one task group** before the next one's
  reservation would exceed it (`admits up to 1`) — the design calls for
  ~60 Sol tasks x 2 arms, so budget accordingly (roughly `60 * $14.64` =
  **$878.40** worst case, tightening as real observations come in) rather
  than treating $15.00 as sufficient for the whole Sol run.

Budget a sweep as `--max-spend` **plus one group's overshoot**: the cap is
checked before a group starts, not while it runs.

The runner prints the reserve on startup — read that line before walking away
from a run:

```
reserve ceiling $4.35/task-group (3 arms x ['deepseek/deepseek-v4-pro-0813']);
$2.00 cap admits up to 0 worst-case task-group(s) before the first observation tightens it
```

`admits up to 0` means no task will run.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Completed cleanly — every pending unit ran. |
| `1` | An uncaught exception (Python's own default). A traceback is the last thing printed; no `spent` line. |
| `2` | **Truncated**: stopped because the next task group's reservation exceeded `--max-spend`. |
| `3` | Circuit broken: 5 consecutive construction failures — systemic (a missing key, a bad model id), not bad luck. |
| `4` | Connection leaked: an arm's DuckDB session failed to close, so no later integrity check in this process can be trusted. Resume in a fresh process. |

**A budget-capped sweep is *expected* to exit 2.** Exit 2 is the normal,
successful end of a run that was deliberately capped — the rows it wrote are
good, and the next resume picks up where it stopped. This breaks the usual
shell idiom:

```bash
# WRONG: `analyze` never runs on a capped sweep, which is the normal case
uv run python -m dce.runner --max-spend 40.00 ... && uv run python -m dce.stats results/full.jsonl

# Right: treat 0 and 2 as success
uv run python -m dce.runner --max-spend 40.00 ...; code=$?
[ $code -eq 0 ] || [ $code -eq 2 ] || exit $code
uv run python -m dce.stats results/full.jsonl
```

Exit 3 and exit 4 both mean *stop and look*, not *resume harder*.

## Analysis

```bash
uv run python -m dce.stats results/full.jsonl
```

Prints the pre-registered primary comparison (arm B vs arm C on
`deepseek/deepseek-v4-pro-0813`, paired McNemar) first and labelled, then
everything else under a SECONDARY / EXPLORATORY heading. Each slice reports
SCORED and STRICT accuracy with Wilson intervals, the harness-failure
breakdown, `db_corrupted` counts, both cost figures, mean input/output/cached
tokens and turns, and — for arm `contract` only — the governed-tool counters,
which are descriptive instrumentation and not a governance claim.

Two things to check at the **smoke** run, not after the sweep:

1. **`cached total` on `manual_prompt`.** Arm B carries the whole manual in
   its prompt. If OpenRouter prompt-caches that arm and not the others, the
   cost comparison measures the provider's caching policy rather than the
   arms — and because `dce.pricing` bills cache reads at the full input rate,
   it is invisible in the dollar figures. This line is the only place it shows.
2. **`did NOT see the same task set`.** A sweep that stopped mid task-group
   leaves the arms with different denominators.

## Leaderboard submission

DABStep is 450 tasks; the ablation runs the **401** with a reconstructed gold
(`dce.golds`). A submission has to answer all 450, so it needs both halves of
this:

```bash
# 1. answer every task, including the 49 that cannot be scored locally
uv run python -m dce.runner --ungolded run --arms contract \
    --models z-ai/glm-5.3-flash --max-spend 2.00 --out results/glm-all450.jsonl

# 2. build the file the Space wants
uv run python -m dce.submit --results results/glm-all450.jsonl \
    --arm contract --model z-ai/glm-5.3-flash --out submission.jsonl
```

The sweep's output lives in `results/` and stays **tracked** — the
tamper-evidence claim depends on result rows being readable in git history.
Only the built `submission*.jsonl` at the experiment root is gitignored, and
that rule is anchored precisely so it cannot swallow a results file.

`--ungolded run` does **not** score the extra tasks. They reach `run_task` as
`gold=None`; a clean run records `verdict: "ungraded"`, and one that trips a
cap or errors keeps its harness verdict with `gold: null`. `dce.stats` cuts on
**the missing gold, not the verdict** — a verdict-keyed cut would let a capped
ungolded task into the accuracy denominator — so no accuracy figure and no
harness-failure rate can reach any of them. They are reported on their own
line (`ungolded: N row(s) …; M harness failure(s) among them`), because
dropping rows silently is a claim that they did not exist, and because a cap
trip across those 49 must be counted rather than hidden by its exclusion from
the rate.

`dce.submit` emits `{"task_id", "agent_answer"}` per line, reading through
`latest_rows` so a retried unit contributes its final answer rather than a
stale `error` row's empty string. It **refuses to write at all** — leaving no
partial file behind — if any task has no row, has a verdict carrying no reply
(`hit_limit`, `error`, `post_run_error`, `construction_error`), or has a blank
answer, and names them. `scoring_error` *is* submittable: it means a real
answer came back and our local scorer raised on it, which is the leaderboard's
call to make. A submission is effectively one-shot
per agent name and the Space scores a missing task as wrong, so a short file
is worse than no file. `--results` takes several files, so a fresh all-450
sweep and a spliced 401 + 49 both work. `--out` may not name one of the
`--results` files, and an empty submission is refused rather than written as a
blank line. Spliced rows are checked for provenance: a disagreement on
`contract_digest` is refused outright (two contracts is two agents), while
`commit_sha`, `scorer` and `golds_hash` differences are printed — a splice
spans two commits by construction, so refusing on that would ban this flow.

Uploading is manual and deliberately not automated here: the Space wants a
browser and metadata (agent name, model family, whether the code is open) that
should be entered by a person. Read `docs/paper-plan.md`'s *leaderboard
submission* section first — it records the conditions the submission is
committed to, including submitting one arm only.

### The submission that was made

Submitted **2026-09-04** as agent `agentic-data-contracts`, organisation
`flyersworder`, model family `GLM-5.3-Flash`, from
`results/glm-all450.jsonl` (contract arm, `z-ai/glm-5.3-flash`, all 450
tasks). It landed in the `adyen/DABstep` dataset as
`data/submissions/v1__flyersworder-agentic-data-contracts__04-09-2026.jsonl`,
with per-task results alongside it under `data/task_scores/`.

| split | n | correct | accuracy |
|---|---:|---:|---:|
| hard | 378 | 196 | 51.9% |
| easy | 72 | 51 | 70.8% |
| all | 450 | 247 | 54.9% |

Those per-task scores are also the only external check on this experiment's
reconstructed golds, and they found a real one-sided bias in them. See
[`FINDINGS.md`](FINDINGS.md#the-leaderboard-submission-an-external-check-on-the-reconstructed-golds).

## What is released, and what is not

* **Result rows**, `results/`: every run the paper uses. Each row records its
  commit, contract digest, gold-set hash, scorer, model, endpoint, tokens,
  cost and the post-run integrity check of its database copy.
* **DABStep golds are in those rows in plain text.** DABStep withholds its
  test answers; ours are rebuilt by `dce.prepare` from the leaderboard's
  public submissions, so anyone can recompute them. The validated leaderboard
  is closed to new entries ahead of DABStep-v2. Do not use the rows to tune a
  leaderboard submission.
* **LiveSQLBench rows carry only a hash of the gold result.** Its gold SQL,
  gold results, test cases and task-to-KB mapping are the benchmark's private
  material and are not here; the analyses that need them read
  `~/data/livesqlbench` and print aggregates only.
* **Blind ratings**, `ratings/` (written by `analysis/export_ratings.py`): the
  DABStep procedural-load ratings whole, which define the 199 rule-matching
  tasks and the held-out set, and the LiveSQLBench determinacy ratings cut to
  their labels. The raters' notes, the failure audits and the metric reviews
  quote the LiveSQLBench gold and stay private.
* **Transcripts** are release assets, not tracked: one archive per run with
  SHA-256 digests (`dce.trace.read_trace` reads them). 208 rows of the
  `dabstep-eval-2026-10` runs have none (a pod restart lost them;
  `traces/README.md`); every row of the `dabstep-eval-2026-11` runs
  (experiments 5d, 5e and 7) and the `dabstep-eval-2026-12` runs (experiments
  5f, 5g and 8) has one. The DataAgentBench transcripts
  (`traces-exp7-*`) are derived material outside the Zenodo record's
  CC BY 4.0; see `contracts-dataagentbench/NOTICE.md`. LiveSQLBench
  transcripts are withheld: a transcript graded correct is a working solution
  to a task whose solution the benchmark keeps private.

## Accepted gaps

Known, deliberate, and disclosed rather than fixed:

* **`KeyboardInterrupt` during a live model call escapes with no row.** Ctrl-C
  while a request is in flight loses that one unit's result *and* its spend:
  the money was billed, no row was written, and the guard ledger never sees
  it. Every other failure path between "the call returned" and "the row is on
  disk" writes the row first.
* **`fsync` does not reach the drive's cache on macOS.** Every row write is
  now followed by `os.fsync` (this entry previously said otherwise, and was
  stale — see `dce.runner`'s module docstring), so a row survives the machine
  dying on Linux, which is where sweeps actually run. On macOS `fsync` does
  not force the drive's own cache — `F_FULLFSYNC` would — so a laptop run
  keeps the weaker "survives process death" guarantee.
* A torn final line (a full disk, a killed write) is skipped by every reader
  with a warning, costing that one row. A corrupt line anywhere else still
  raises loudly.
* Answers are graded by **DABStep's own scorer**, vendored verbatim at a
  pinned revision in `vendor/dabstep_scorer.py` (`dabstep_benchmark` is not on
  PyPI — it exists only inside the leaderboard Space). The local fallback
  normalizer now runs only if upstream's scorer raises. Each row records which
  graded it in its `scorer` field.

  This is load-bearing, not housekeeping. The fallback was *stricter* than the
  benchmark, and on the 12-task smoke run that manufactured a significant
  result in this library's favour which the official rules do not support
  (p=0.0156 against p=0.0703). See `vendor/README.md`.
