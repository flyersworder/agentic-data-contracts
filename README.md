# agentic-data-contracts

[![PyPI version](https://img.shields.io/pypi/v/agentic-data-contracts.svg)](https://pypi.org/project/agentic-data-contracts/)
[![PyPI downloads](https://img.shields.io/pepy/dt/agentic-data-contracts)](https://pypistats.org/packages/agentic-data-contracts)
[![CI](https://github.com/flyersworder/agentic-data-contracts/actions/workflows/ci.yml/badge.svg)](https://github.com/flyersworder/agentic-data-contracts/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

**YAML-first, domain-driven data governance for AI agents.**

You teach agents your business domains, metrics, and governance rules upfront — in YAML — instead of letting them reverse-engineer your data landscape by trial and error. The agent learns *what* a domain means, discovers *which* metrics to use, then writes queries that are validated against your rules at query time (via [sqlglot](https://github.com/tobymao/sqlglot)) before anything reaches the database.

### Highlights

- **Governed, not guessed** — the agent uses *your* metric definitions (`SUM(amount) FILTER (WHERE status = 'completed')`), not an ad-hoc query it invented.
- **Bad SQL blocked before execution** — forbidden operations, disallowed tables, missing tenant filters, `SELECT *`, unbounded scans — caught by static analysis plus an optional EXPLAIN dry-run.
- **Validate a whole corpus, not just live queries** — re-check a verified-examples database against the contract *and* its certified answers in CI (or a metric's arithmetic identity), catching drift when the contract or warehouse schema changes and a compliant query that quietly returns the wrong number.
- **Business context first** — domain descriptions, metric ownership, freshness, and a metric graph (causal *and* arithmetic) guide the agent before it writes a line of SQL.
- **Resource governance built in** — per-session cost, retry, row, and token budgets, and wall-clock limits.
- **Per-caller row/column security** — allow/deny tables and filter values by principal, for multi-user bots.
- **Framework-agnostic** — plain-function tools for the Claude Agent SDK, LangChain/deepagents, Pydantic AI, or no framework at all.
- **Bring your own semantics** — read metrics from dbt, Cube, Apache Ossie, or inline YAML.
- **Measured, not asserted** — a four-arm ablation on [DABStep](https://huggingface.co/datasets/adyen/DABstep) separates what the contract *knows* from how it is *delivered*, across four model families, with the contract arm externally scored on the public leaderboard. [Results below.](#measured-not-asserted)

### Without a contract vs. with one

| A raw agent on your warehouse | With `agentic-data-contracts` |
|---|---|
| Invents `revenue = SUM(amount)` — silently wrong (counts refunds, cancelled orders) | Uses the governed definition: `SUM(amount) FILTER (WHERE status = 'completed')` |
| `SELECT *`, cross-tenant reads, unbounded scans | Blocked at query time — explicit columns, required `tenant_id`, row caps enforced |
| Loops on retries with no cost ceiling | Per-session retry / cost / token budgets |
| "Why did revenue drop?" → guesses | Walks the metric graph: arithmetic decomposition first, then causal drivers |

### Measured, not asserted

That table is the claim; [`experiments/dabstep-contract-eval/`](experiments/dabstep-contract-eval/) is the test of it. A four-arm ablation on [DABStep](https://huggingface.co/datasets/adyen/DABstep): 401 tasks × 4 arms × 4 model families = **6,416 graded runs**, scored by DABStep's own scorer. Accuracy on the hard split; every contrast is a paired McNemar on the same tasks.

| arm | agent sees | glm-5.3-flash | deepseek-v4-flash | gpt-5.6-sol | Claude Sonnet 5 |
|---|---|---:|---:|---:|---:|
| **contract** | this library's tools + the contract | **55.1%** | **56.6%** | **77.4%** | **68.4%** |
| `contract_hollow` | the same tools, domain content stripped | 19.3% | 22.6% | 51.2% | 38.0% |
| `manual_prompt` | the vendor manual verbatim in the prompt | 22.9% | 42.9% | 50.3% | 23.8% |
| `schema_only` | table and column names only | 13.9% | 22.6% | 37.0% | 22.9% |

- **The gain is the content, not the scaffolding.** `contract_hollow` runs identical tooling with the domain knowledge stripped out. That is the only difference between the two arms, and on every model tested it explains more of the contract's lead than the tooling does. Repeated three times on two more models, emptying the contract costs 26-50 hard-task points; the tools alone are worth -9 to +15.
- **Most of the lead over the manual was knowledge the manual lacks.** Follow-up experiments found two facts the vendor manual never states (an empty list means "all", and the fees of overlapping rules add up). Stated as two notes in the prompt, they recover most of the contract's lead; with the facts stated alike, the contract's format adds about 4-6 points on the fee tasks. Write the conventions down; that is where the accuracy is.
- **Delivery buys cost and an audit trail, not much accuracy.** For one database the contract in a cached prompt is as cheap or cheaper than looking it up. From about twice that size, lookup is cheaper (1.7-2.4x at four databases' worth, 6.4x at 22) and keeps working past the context window, and the lookup log names the definition behind each answer.
- **Stated rules deterred writes.** Across the ungoverned arms of the single runs the models submitted 166 mutating SQL statements on 26 tasks; the governed arms submitted none. Across every later DABStep run, no run whose prompt stated the forbidden operations corrupted its database copy, whether the rules came through the tools or the contract's text. Serve the agent through a read-only role regardless.
- **Frozen before scoring.** The contract was written in one interactive session, a model drafting under the author's direction, from the vendor's manual, the dataset README and the data, and frozen, digest-pinned, before any benchmark score existed; the paper gives the full timeline and what it cannot prove.
- **Externally scored.** The contract arm answered all 450 tasks and was submitted to the [DABStep leaderboard](https://huggingface.co/spaces/adyen/DABstep), where Adyen graded it against the official golds: **51.9% on the hard split** for `glm-5.3-flash`, against a published band of ~20–26% hard for manual-in-prompt baselines running stronger models.

Scope, stated plainly. The effect concentrates in the domain-specific task bucket; the non-fee bucket shows no contract advantage on any model. The table's golds are reconstructed for 401 of 450 tasks, and the leaderboard check shows that scoring runs ~6 points optimistic on hard tasks, one-sidedly; correcting for it moves the arm gaps by under 3 points, in both directions. Only the contract arm was submitted, so the gap above is not graded the same way on both sides. And this is one benchmark at k=1, where a replicate finds 23% of task verdicts flip at temperature 0. Full results, every caveat, and all 6,416 transcripts: **[`FINDINGS.md`](experiments/dabstep-contract-eval/FINDINGS.md)**.

Archived on Zenodo for the paper: the code at release `dabstep-eval-2026-12`, [10.5281/zenodo.25505266](https://doi.org/10.5281/zenodo.25505266), and the transcripts of releases `dabstep-eval-2026-10`, `dabstep-eval-2026-11` and `dabstep-eval-2026-12`, [10.5281/zenodo.25518936](https://doi.org/10.5281/zenodo.25518936). Two earlier drafts, which some release titles call paper v2 and v3 and which were not posted to arXiv, used the `dabstep-eval-2026-10` versions (code [10.5281/zenodo.23598672](https://doi.org/10.5281/zenodo.23598672), transcripts [10.5281/zenodo.23598750](https://doi.org/10.5281/zenodo.23598750)) and the `dabstep-eval-2026-11` versions (code [10.5281/zenodo.24015265](https://doi.org/10.5281/zenodo.24015265), transcripts [10.5281/zenodo.24015263](https://doi.org/10.5281/zenodo.24015263)).

**Works with:** any Python agent framework — first-class helpers for the [Claude Agent SDK](https://github.com/anthropics/claude-agent-sdk-python), [LangChain](https://github.com/langchain-ai/langchain) / [deepagents](https://github.com/langchain-ai/deepagents), and [Pydantic AI](https://github.com/pydantic/pydantic-ai), plus a framework-free path (the tools are plain async functions). Optionally integrates with [ai-agent-contracts](https://pypi.org/project/ai-agent-contracts/) for formal resource governance.

> **See it running:** [three example agents](#examples) — `revenue_agent` (finance), `growth_agent` (experimentation), `ops_agent` (SRE) — each runs end-to-end in demo mode with no API key.

## Table of Contents

- [How It Works](#how-it-works)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [The 9 Tools](#the-9-tools)
- [Domain-Driven Agent Workflow](#domain-driven-agent-workflow)
- [Contract Rules](#contract-rules)
- [Semantic Sources](#semantic-sources)
- [Table Relationships](#table-relationships)
- [Metric Impacts](#metric-impacts) (incl. [decomposition & drill dimensions](#metric-decomposition-and-drill-dimensions))
- [Checking declarations against the live schema](#checking-declarations-against-the-live-schema)
- [Validating a verified-examples corpus](#validating-a-verified-examples-corpus)
- [Checking that a query derives what it depends on](#checking-that-a-query-derives-what-it-depends-on)
- [Custom Prompt Rendering](#custom-prompt-rendering)
- [Consumer-authored sections (extras)](#consumer-authored-sections-extras)
- [Scaling to Large Organizations](#scaling-to-large-organizations)
- [Resource Limits](#resource-limits)
- [Optional Dependencies](#optional-dependencies)
- [Formal Governance with ai-agent-contracts](#optional-formal-governance-with-ai-agent-contracts)
- [Examples](#examples)
- [FAQ](#faq)
- [Architecture](#architecture)

## How It Works

The agent follows a domain-driven workflow — understanding business context before writing SQL:

```
1. Agent receives: "How is revenue trending?"
2. lookup_domain("revenue")     → "Revenue is recognized at fulfillment, not booking"
3. lookup_metric("total_revenue") → SUM(amount) FILTER (WHERE status = 'completed')
4. Agent writes SQL using the metric definition
5. run_query(sql)               → validated against the contract, then executed
```

`inspect_query(sql)` runs the same checks without executing, for when the agent
wants a cost estimate or to check an expensive query first. It is optional:
`run_query` never runs a query the contract blocks.

Governance rules are enforced automatically at query time:

```
Agent: "SELECT * FROM analytics.orders"
  -> BLOCKED (no SELECT * — specify explicit columns)

Agent: "SELECT order_id, amount FROM analytics.orders"
  -> BLOCKED (missing required filter: tenant_id)

Agent: "SELECT order_id, amount FROM analytics.orders WHERE tenant_id = 'acme'"
  -> PASSED + WARN (consider using semantic revenue definition)
```

**Two files, two responsibilities.** The **contract** (`contract.yml`) defines *governance* — allowed tables, rules, resource limits, and domain *catalog metadata* (what a domain means, who owns it, when it was last reviewed). The **semantic source** (`semantic.yml`, or dbt/Cube) defines the *metrics themselves* — their SQL, source tables, and which domain each belongs to.

Domain membership is **metric-first**: a metric declares the domains it belongs to (`domains: [...]`), and the contract's `Domain` block never lists its metrics. The grain that matters — the metric — owns the relationship; the domain is just a label it points at. `lookup_domain` reconstructs a domain's members at query time by reverse-looking-up the metrics that declare it, so the two files never drift. The library enforces all of this — before the query ever reaches the database.

## Installation

```bash
uv add agentic-data-contracts
# or
pip install agentic-data-contracts
```

With optional database adapters:

```bash
uv add "agentic-data-contracts[duckdb]"      # DuckDB
uv add "agentic-data-contracts[bigquery]"    # BigQuery
uv add "agentic-data-contracts[snowflake]"   # Snowflake
uv add "agentic-data-contracts[postgres]"    # PostgreSQL
uv add "agentic-data-contracts[agent-sdk]"   # Claude Agent SDK integration
uv add "agentic-data-contracts[langchain]"   # LangChain / deepagents integration
uv add "agentic-data-contracts[pydantic-ai]" # Pydantic AI integration
```

## Quick Start

### 1. Write a YAML contract

```yaml
# contract.yml
version: "1.0"
name: revenue-analysis

semantic:
  source:
    type: yaml
    path: "./semantic.yml"
  allowed_tables:
    - schema: analytics
      description: "Curated analytics tables — prefer for reporting"
      preferred: true
      tables: ["*"]          # all tables in schema (discovered from database)
    - schema: marketing
      tables: [campaigns]    # or list specific tables
      allowed_principals: [alice@co.com, bob@co.com]  # only these may query marketing.campaigns
  forbidden_operations:
    [DELETE, DROP, TRUNCATE, UPDATE, INSERT, CREATE, ALTER, MERGE, GRANT, REVOKE, COPY]
  domains:
    - name: revenue
      summary: "Financial metrics from completed orders"
      description: >
        Revenue is recognized at fulfillment, not at booking.
        Excludes refunds and chargebacks unless stated.
      # Membership is metric-first: metrics declare their domains in the
      # semantic source (see "Semantic Sources"), so no metric list here.
  rules:
    - name: tenant_isolation
      description: "All queries must filter by tenant_id"
      enforcement: block
      query_check:
        required_filter: tenant_id
    - name: no_select_star
      description: "Must specify explicit columns"
      enforcement: block
      query_check:
        no_select_star: true
    - name: pii_columns_redacted_for_juniors
      description: "Junior analysts may not select PII columns from analytics.users"
      enforcement: block
      table: analytics.users
      blocked_principals: [security_admin@co.com]   # everyone except security_admin
      query_check:
        blocked_columns: [ssn, dob, email]

resources:
  cost_limit_usd: 5.00
  max_retries: 3
  token_budget: 50000

temporal:
  max_duration_seconds: 300
```

### 2. Load the contract and create tools

```python
from agentic_data_contracts import DataContract, create_tools
from agentic_data_contracts.adapters.duckdb import DuckDBAdapter

dc = DataContract.from_yaml("contract.yml")
adapter = DuckDBAdapter("analytics.duckdb")

# Semantic source is auto-loaded from contract config (source.type + source.path)
tools = create_tools(dc, adapter=adapter)
```

### Per-Caller Access Control (Optional)

When different callers should see different subsets of a contract's tables, pass `caller_principal` to `create_tools`. Use a static string for single-user sessions (e.g. Chainlit), or a zero-arg callable when identity changes per request (e.g. a Webex room bot serving multiple users from one long-lived process):

```python
from agentic_data_contracts import DataContract, create_tools

dc = DataContract.from_yaml("contract.yml")

# Chainlit app (one user per session)
tools = create_tools(dc, adapter=adapter, caller_principal="alice@co.com")

# Webex bot (multiple users per bot instance, identity per message)
import contextvars

current_sender: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "sender", default=None
)
tools = create_tools(dc, adapter=adapter, caller_principal=lambda: current_sender.get())
# Handler sets current_sender before invoking the agent for each message.
```

The resolver is called per-query, not cached, so one long-lived `Validator` can serve different callers sequentially. Fail-closed: any `allowed_principals` or `blocked_principals` field on a table requires the caller to be identified — an anonymous caller is treated as unauthenticated and denied.

`Principal` and `resolve_principal` are available from the package root for integrators typing their own middleware:

```python
from agentic_data_contracts import Principal, resolve_principal
```

> **Known limitation:** `to_system_prompt()` lists all declared tables in the contract without filtering by principal. Query-time gating remains authoritative (denied queries never reach the database), but the agent may still be told about tables the current caller cannot access and can waste retry budget (`resources.max_retries`) on queries that will be blocked. Principal-aware prompt rendering is a candidate future feature — file an issue if your deployment needs it.

#### Per-Rule Principal Scoping

Individual `SemanticRule` entries accept the same `allowed_principals` / `blocked_principals` pair (mutually exclusive at load time). When a rule carries either field, it is skipped at validate-time for callers outside the scope. This works across every rule kind — `blocked_columns`, `required_filter`, `no_select_star`, `max_joins`, and `result_check`:

```yaml
rules:
  # Block selecting `ssn` for everyone except the security admin.
  - name: redact_ssn
    enforcement: block
    table: pii.users
    blocked_principals: [security_admin@co.com]
    query_check:
      blocked_columns: [ssn]

  # Only the on-call engineer is held to the 60-second timeout result-check.
  - name: oncall_query_budget
    enforcement: warn
    table: prod.events
    allowed_principals: [oncall@co.com]
    result_check:
      max_rows: 1_000_000
```

Same fail-closed contract as per-table scoping: a rule with `allowed_principals` or `blocked_principals` set requires the caller to be identified — anonymous callers are out of scope and the rule is skipped (it does not silently downgrade to "applies to everyone"). This lets you express things like "Alice may not select `ssn` from `pii.users`, but Bob may" directly in YAML, without splitting tables into per-principal views.

### 3. Framework integrations

Contract-aware tools are plain async functions, so they drop into any framework — expand the one you use.

<details>
<summary><b>Claude Agent SDK</b> — requires <code>claude-agent-sdk</code> 0.2.96+</summary>

```python
import asyncio
from agentic_data_contracts import create_sdk_mcp_server
from claude_agent_sdk import (
    ClaudeAgentOptions,
    AssistantMessage,
    TextBlock,
    query,
)

# Load the semantic source once; the tools and the prompt both use it.
source = dc.load_semantic_source()

# One-liner: wraps all 9 tools and bundles into an SDK MCP server
server = create_sdk_mcp_server(dc, adapter=adapter, semantic_source=source)

options = ClaudeAgentOptions(
    model="claude-sonnet-4-6",
    system_prompt=(
        "You are a revenue analytics assistant.\n\n" + dc.to_system_prompt(source)
    ),
    mcp_servers={"dc": server},
    **dc.to_sdk_config(),  # token_budget → task_budget, max_retries → max_turns
)


async def run(prompt: str) -> None:
    async for message in query(prompt=prompt, options=options):
        if isinstance(message, AssistantMessage):
            for block in message.content:
                if isinstance(block, TextBlock):
                    print(block.text)


asyncio.run(run("What was total revenue by region in Q1 2025?"))
```

#### Layer Anthropic's `data` plugin on top (governed analyst skills)

The Agent SDK can load [knowledge-work plugins](https://github.com/anthropics/knowledge-work-plugins) alongside your governed tools, so the agent gets the `data` plugin's analyst *skills* (`validate-data`, `statistical-analysis`, `explore-data`, `sql-queries`, …) while every query it runs is still enforced by your contract. The skills are tool-agnostic — they drive "whatever warehouse tool is connected," which in your process is your governed in-process server.

The one rule that makes this safe: **suppress the plugin's bundled `.mcp.json` warehouse servers** so the agent can't bypass the contract. `strict_mcp_config=True` does exactly that — it uses *only* the servers you pass in `mcp_servers`.

```python
import dataclasses

source = dc.load_semantic_source()
server = create_sdk_mcp_server(dc, adapter=adapter, semantic_source=source)

opts_kwargs = {
    "model": "claude-sonnet-4-6",
    "mcp_servers": {"dc": server},  # the ONLY data path
    "allowed_tools": [f"mcp__dc__{t.name}" for t in tools],
}

# Feature-detect SDK support, then overlay the plugin's skills.
fields = {f.name for f in dataclasses.fields(ClaudeAgentOptions)}
if {"plugins", "skills", "strict_mcp_config"} <= fields:
    opts_kwargs["plugins"] = [
        {"type": "local", "path": "/path/to/knowledge-work-plugins/data"}
    ]
    opts_kwargs["skills"] = [
        "validate-data",
        "statistical-analysis",
        "explore-data",
        "sql-queries",
    ]
    opts_kwargs["strict_mcp_config"] = True  # ← ignore the plugin's warehouse .mcp.json
    opts_kwargs["system_prompt"] = {  # skills need the claude_code harness
        "type": "preset",
        "preset": "claude_code",
        "append": dc.to_system_prompt(source),  # your governance, appended
    }

options = ClaudeAgentOptions(**opts_kwargs)
```

Notes:

- **Curate the skill list — do not use `skills="all"`.** `data-context-extractor` is deliberately omitted: it generates a parallel semantic skill that competes with your contract as the source of metric truth. The viz/dashboard skills (`create-viz`, `build-dashboard`) need code-execution tools you may not want to grant.
- **Set metric precedence in your prompt** (e.g. "resolve metrics via `lookup_metric`/`lookup_domain` before writing SQL") so the plugin's "just write a query" instinct doesn't undercut your governed semantic layer.
- All three [examples](#examples) ship this wiring behind an opt-in `DATA_PLUGIN_PATH` env var — `growth_agent/agent.py` is the canonical, fully-commented template.

</details>

<details>
<summary><b>LangChain / deepagents</b> — requires <code>langchain</code> 1.2.17+</summary>

```python
from agentic_data_contracts import create_langchain_tools, ContractMiddleware
from deepagents import create_deep_agent

# `dc` and `adapter` are from the previous example.
# Returns list[BaseTool] — drop in anywhere LangChain accepts tools.
tools = create_langchain_tools(dc, adapter=adapter)

# Enforcement is auto-applied: session limits and BLOCKED envelopes from the
# underlying tools surface as ToolMessage(status="error"). Running inside an
# agent graph, each tool also reads the run's token usage, so a declared
# token_budget binds here without the middleware. Pair with ContractMiddleware
# (and apply_middleware=False) for graph-level interception.
agent = create_deep_agent(tools=tools)
```

Install: `pip install "agentic-data-contracts[langchain]"`. For graph-level enforcement instead of in-tool — note the **shared session**, without which the middleware enforces against one budget while `run_query` reports `tokens_remaining` from another:

```python
from agentic_data_contracts.core.session import ContractSession

session = ContractSession(dc)
tools = create_langchain_tools(
    dc, adapter=adapter, session=session, apply_middleware=False
)
agent = create_deep_agent(
    tools=tools,
    middleware=[ContractMiddleware(dc, adapter=adapter, session=session)],
)
```

</details>

<details>
<summary><b>Pydantic AI</b> — requires <code>pydantic-ai-slim</code> 2.16.0+</summary>

```python
from agentic_data_contracts import create_pydantic_ai_tools
from pydantic_ai import Agent

# `dc` and `adapter` are from the previous example.
# Returns list[pydantic_ai.Tool] — drop into Agent(tools=...).
tools = create_pydantic_ai_tools(dc, adapter=adapter)
agent = Agent("anthropic:claude-sonnet-4-6", tools=tools)
```

Enforcement is auto-applied in-tool: a blocked query (forbidden operation,
missing required filter, unparseable SQL) or one the database fails to run
(a missing column, a failed cast) raises `ToolFailed`. The model sees the
message as a failed tool result and takes its next step from it, as it does
under the LangChain and Claude Agent SDK adapters. Session-limit exhaustion
raises a terminal `ContractSessionLimitError` that ends the run. Install:
`pip install "agentic-data-contracts[pydantic-ai]"`.

A failed call spends none of Pydantic AI's per-tool retry budget, so the
contract is the one bound: every `BLOCKED —` and `ERROR —` result counts toward
`resources.max_retries`, which ends repeated failures with
`ContractSessionLimitError`, and `token_budget` and `max_duration_seconds`
bound the whole run. A contract with none of these leaves only Pydantic AI's
`UsageLimits(request_limit=...)`, 50 model requests by default. Pydantic AI's
own retries (tool arguments it cannot parse, output validation) still end a
run with `UnexpectedModelBehavior` past the agent's `retries` setting.

**One shared agent for many users.** For a multi-user service, build the `Agent`
**once** and pass each user's state via `deps` — `create_pydantic_ai_toolset`
rebuilds the tools per run, bound to that user's session and principal, so you
don't construct a separate agent (or tools list) per user:

```python
from agentic_data_contracts import ContractDeps, create_pydantic_ai_toolset
from agentic_data_contracts.core.session import ContractSession
from pydantic_ai import Agent

# per_run_step=False: deps are stable within a run, so build the tools once
# per run instead of once per model step.
agent = Agent("anthropic:claude-sonnet-4-6", deps_type=ContractDeps)
agent.toolset(per_run_step=False)(create_pydantic_ai_toolset(dc, adapter=adapter))

# Per user: keep one ContractSession (cumulative limits) and pass it each turn.
result = await agent.run(
    "Revenue by region last quarter",
    deps=ContractDeps(session=user_session, caller_principal="alice@corp.com"),
    message_history=user_history,
)
```

The caller owns each user's `ContractSession` (created once per user, keyed by
user id). Per-user principals drive per-principal table/rule gating, and the same
`ToolFailed` / `ContractSessionLimitError` enforcement applies per user.

Pair with `**contract_run_kwargs(dc, user_session)` on each `run()` to have
Pydantic AI enforce the token budget per model request — see
[Resource Limits](#resource-limits).

</details>

<details>
<summary><b>Directly</b> — no framework required</summary>

```python
import asyncio


async def demo() -> None:
    # Inspect a query without executing. Response is structured JSON.
    inspect = next(t for t in tools if t.name == "inspect_query")
    result = await inspect.callable(
        {"sql": "SELECT id, amount FROM analytics.orders WHERE tenant_id = 'acme'"}
    )
    print(result["content"][0]["text"])
    # {"valid": true, "violations": [], "warnings": [], "log_messages": [],
    #  "schema_valid": true, "explain_errors": [], "pending_result_checks": [...]}

    # Blocked query
    result = await inspect.callable({"sql": "SELECT * FROM analytics.orders"})
    print(result["content"][0]["text"])
    # {"valid": false,
    #  "violations": ["SELECT * is not allowed — specify explicit columns", ...],
    #  "warnings": [], ...}


asyncio.run(demo())
```

</details>

### 4. Recommended production setup

Two things keep an agent's path to a definition short:

- **Let the prompt name the metrics.** `to_system_prompt()` loads the
  contract's semantic source by default, as `create_tools()` does, and lists
  every metric by name under its domain, so the agent can go straight to
  `lookup_domain` / `lookup_metric` without browsing with `list_metrics` first.
  If you already hold a loaded source, pass it so it is not read twice; pass
  `semantic_source=None` to render without one (the pre-0.65 prompt).
  The names are context: on an ambiguous question, a smaller model can lean
  toward their vocabulary (see "Metric Index in the Prompt" in
  `docs/architecture.md`). If your metric names lean on a term your users'
  questions leave ambiguous, that opt-out, or a lower
  `XmlPromptRenderer(metric_index_threshold=...)`, keeps them out of the
  prompt.

  ```python
  source = dc.load_semantic_source()
  tools = create_tools(dc, adapter=adapter, semantic_source=source)
  prompt = dc.to_system_prompt(source)
  ```

- **Say when to look things up, and do not require an inspect before every
  query.** A sentence like this in your system prompt works well:

  > Before writing SQL that computes a metric, look up its domain with
  > lookup_domain and the metric with lookup_metric, and follow both. Run
  > queries with run_query, which validates them; use inspect_query only to
  > check a query without running it.

  Requiring `inspect_query` before every `run_query` costs a turn per query and
  adds no checking, since `run_query` runs the same checks. The one trade-off:
  with `resources.max_retries` set, a blocked `run_query` spends a retry and an
  inspect does not, so an agent that drafts many blocked queries keeps more of
  its budget by inspecting first.

The domain and metric lookups are the step worth keeping: the domain's
description holds the rules that apply across its metrics (how missing values
or wildcards are read, for example), and the agent is more accurate when it
reads them just before writing the query.

## The 9 Tools

| Tool | Description |
|------|-------------|
| `describe_table` | Column names, types, nullability and descriptions for an allowed table (semantic-source descriptions first, warehouse comments behind them) |
| `preview_table` | Sample rows from an allowed table (default 5, at most 100 or `max_result_rows`); returns `{schema, table, columns, rows}` |
| `list_metrics` | List metric definitions, optionally filtered by domain, tier, or indicator_kind; flags `stale` metrics |
| `lookup_metric` | Get a metric definition (SQL, tier, indicator_kind, impacts, impacted_by, decompositions, drill_by, owners, freshness); fuzzy search fallback when no exact match |
| `lookup_domain` | Get full domain context (description, metrics, tables, owners, freshness); fuzzy search fallback |
| `lookup_relationships` | Look up join paths for a table; finds multi-hop paths when given a target table |
| `trace_metric_impacts` | Walk the metric graph upstream (drivers) or downstream (affected) from a metric — across both causal impact edges and arithmetic decomposition edges (a metric's operands are drivers of it), filtered by `kinds` |
| `inspect_query` | Check a SQL query against the contract, and estimate its cost via EXPLAIN, without executing; optional, since `run_query` runs the same checks |
| `run_query` | Validate a SQL query and, if it passes, execute it, returning results as `{columns, rows, row_count, [truncated,] session}` |

### Query protocol

`run_query` and `inspect_query` state the workflow rules in their own tool
descriptions, not only in the rendered system prompt:

> When the query computes a metric, look it up with lookup_metric first and use
> its governed definition as written: a formula written from scratch can pass
> every check and still be wrong.

plus, on `run_query`, *"Use this tool rather than any other SQL or data-access
path, so the contract's checks apply."* `lookup_metric` and `lookup_domain`
carry the same cue in their own descriptions: fetch the definition, and the
domain's rules, before writing SQL that computes a metric.

This is deliberate redundancy. The rendered contract prompt is opt-in — if you wire
`create_langchain_tools(...)` or `create_pydantic_ai_toolset(...)` into an agent with
your own system prompt, the contract may never be rendered — but tool descriptions
travel with the tools on every path. A governance rule the host can drop by writing
its own prompt isn't a governance rule. The precedence sentence matters when your
agent also has a generic SQL tool, a warehouse MCP server, or a shell: without it,
nothing tells the model which path is the governed one.

Each sentence appears only when the capability it names exists — ordering when the
semantic source actually has metrics, precedence when an adapter is configured (a
validation-only setup can't execute, so claiming precedence there would point the
agent at a tool that returns an error). The same rule governs every other clause:
`run_query` mentions the query timeout and result checks only when an adapter is
configured and the contract declares them, and `inspect_query` mentions retries
only when `max_retries` is set.

The descriptions are written in plain register — no `MUST` or `NEVER` — and give
the reason for each constraint. Current models follow instructions literally, and
shouted imperatives make them over-apply a rule.

### Result encoding

`run_query` and `preview_table` both return a `columns` list alongside their
`rows`. By default `rows` is a list of **positional arrays** aligned to
`columns`:

```json
{"columns": ["region", "units"], "rows": [["EMEA", 412], ["APAC", 87]]}
```

This costs less than half the tokens of repeating every column name on every
row, and matters more than it looks: tool results stay in the message history
and are re-sent on every subsequent model request, so an oversized result is
paid for repeatedly rather than once.

Pass `row_format="records"` to `create_tools()` (or to any of the ecosystem
wrappers) to get one dict per row instead — the pre-0.31 shape:

```python
tools = create_tools(contract, adapter=adapter, row_format="records")
# {"columns": ["region", "units"],
#  "rows": [{"region": "EMEA", "units": 412}, {"region": "APAC", "units": 87}]}
```

Both renderings coerce values identically, and carry identical information for
distinctly-labelled columns; only the container differs. One case is not
symmetric: a query with duplicate column labels (e.g. `SELECT t.id, u.id FROM
t, t u`) collapses under `records`, since `dict(zip(columns, row))` is
last-value-wins and silently drops one column — `compact`'s positional arrays
keep both. An unrecognised value raises `ValueError` at `create_tools()` time,
not on the first query.

### Row cap

`create_tools(..., max_result_rows=1000)` caps how many rows `run_query` and
`preview_table` return; pass `None` for no cap. It changes the payload only
when a result is actually truncated: `run_query`'s JSON gains `"truncated":
true` after `row_count`, and `row_count` then counts the rows returned, not
the query's true total — counting that would cost as much as the query this
protects against, so it is never reported. An untruncated result's payload is
byte-identical to what it always was. `preview_table`'s SQL `LIMIT` becomes
`min(requested, 100, max_result_rows)`, so it is never truncated. A value less
than 1 raises `ValueError` at `create_tools()` time, same as `row_format`.

A contract's `result_check` rules (`min_rows`, `max_rows`, `min_value`,
`max_value`, `not_null`) still see every row the adapter fetches, not the
capped rows the agent sees: the tool asks the adapter for `max(max_result_rows,
T + 1)` rows, where `T` is the largest `min_rows`/`max_rows` threshold any rule
declares (0 when there are none, computed once at `create_tools()` time), then
trims to `max_result_rows` only when building the agent's response. A
`max_rows: 20` rule still blocks a 100-row result even when `max_result_rows`
is 5, and since only 21 rows were fetched its message says the query returned
"at least 21 rows". A contract declaring a very large threshold widens the fetch
accordingly — that is the author's declared intent.

## Domain-Driven Agent Workflow

The core design principle: **agents should understand the business domain before writing SQL.** Instead of dumping table schemas and hoping for the best, the contract teaches the agent your business vocabulary through progressive disclosure:

```
1. Domain context     →  "What does 'revenue' mean here?"
2. Metric definitions →  "How is 'total_revenue' calculated?"
3. Query execution    →  "Run the validated SQL"
```

### Defining domains

A domain in the contract carries **catalog metadata** — a description that teaches the agent your business rules (things the SQL alone can't express), plus ownership and review cadence. It does **not** list its metrics: domain membership is *metric-first*, declared on each metric in the semantic source via `domains: [...]`. The contract describes a domain; the metrics decide which domain they belong to. `lookup_domain` stitches the two together at query time by reverse-looking-up metrics that declare the domain.

```yaml
# contract.yml — catalog metadata only
semantic:
  domains:
    - name: acquisition
      summary: "Customer acquisition costs and conversion metrics"
      description: >
        Acquisition metrics track the cost and efficiency of
        acquiring new customers across all channels.
        CAC is calculated using fully-loaded cost, not just ad spend.
      business_owner: growth-platform   # optional
      last_reviewed: 2026-05-15          # optional — drives staleness detection
    - name: retention
      summary: "Customer retention, churn, and lifetime value"
      description: >
        Retention metrics measure how well we keep customers.
        Churn is measured on a 30-day rolling window.
        A customer is "active" if they had at least one qualifying
        action in the window.
```

```yaml
# semantic.yml — metrics declare their domain membership
metrics:
  - name: CAC
    description: "Fully-loaded customer acquisition cost"
    sql_expression: "..."
    domains: [acquisition]
  - name: churn_rate
    description: "30-day rolling churn"
    sql_expression: "..."
    domains: [retention]
```

### How the agent uses domains

The system prompt gives the agent a compact domain index: each domain's name and summary, and its member metrics by name (from the contract's semantic source, which `to_system_prompt()` loads by default). When a user asks a domain-specific question, the agent explores progressively:

```
lookup_domain("acquisition")        → business context + metric descriptions
lookup_metric("CAC")                → SQL expression, source table, filters
lookup_metric("acquisition cost")   → fuzzy match, returns [CAC, CPA] as candidates
list_metrics(domain="retention")    → all metrics in the retention domain
```

**Navigation is bidirectional — two doors into the same graph.** Top-down: a user asks about a *domain*, the agent reads its context, then drills into the metrics. Bottom-up (the common case, since queries usually name a metric): the agent looks up a *metric*, and `lookup_metric` returns that metric's `domains`, which it can follow into `lookup_domain` for the business context. Because membership lives on the metric, the metric path is always a first-class on-ramp to the domain.

Either way, the agent knows that "revenue is recognized at fulfillment, not at booking" *before* it writes a single line of SQL — reducing hallucinated metrics and incorrect calculations.

### Why progressive disclosure works

This pattern -- compact index in the prompt, detailed context on demand -- is the same philosophy behind agent skill systems, MCP tool servers, and RAG architectures. Measured on our benchmarks, its payoff is cost and traceability rather than accuracy: a contract several databases large in the prompt lost no accuracy on questions that name their metric, but on-demand lookup kept the cost per question nearly flat as the contract grew to 22 databases, ran where the full contract no longer fit the context window, and logged which definition each answer used.

## Contract Rules

Rules are enforced at three levels:

- **`block`** — query is rejected and an error is returned to the agent
- **`warn`** — query proceeds and a `WARNINGS:` preamble is prepended to the `run_query` response (also in `inspect_query` under `warnings`)
- **`log`** — query proceeds and a `LOG:` preamble is prepended to the `run_query` response (also in `inspect_query` under `log_messages`); rules at this level are omitted from the system prompt so the agent can't adapt behavior to avoid triggering them

Each rule carries a `query_check` (pre-execution) or `result_check` (post-execution) block. Rules with neither are advisory — they appear in the system prompt but don't enforce anything. Every rule can be scoped to a specific table or applied globally.

**Built-in query checks** (pre-execution, validated against SQL AST):

| Check | Description |
|-------|-------------|
| `required_filter` | Require a column in WHERE clause (e.g., `tenant_id`) |
| `no_select_star` | Forbid `SELECT *` — require explicit columns |
| `blocked_columns` | Forbid specific columns in SELECT (e.g., PII) |
| `require_limit` | Require a LIMIT clause |
| `max_joins` | Cap the number of JOINs |

Query checks read the SQL text before it runs. They keep a cooperating agent from doing by mistake what a rule forbids, and tell it why, so it can correct the query. They are not an access-control boundary: SQL has more ways to route a value into a result than a static check can recognise, so a query written to evade `blocked_columns` can still return a blocked column's values. If a column must never reach a given caller, enforce that in the database as well, with column privileges or a view that leaves it out, and connect the agent with credentials that have only that access.

**Built-in result checks** (post-execution, validated against query output):

| Check | Description |
|-------|-------------|
| `min_value` / `max_value` | Numeric bounds on a column's values |
| `not_null` | Column must not contain nulls |
| `min_rows` / `max_rows` | Row count bounds on the result set |

Example with table scoping and both check types:

```yaml
rules:
  - name: tenant_isolation
    description: "Orders must filter by tenant_id"
    enforcement: block
    table: "analytics.orders"      # only applies to this table
    query_check:
      required_filter: tenant_id

  - name: hide_pii
    description: "Do not select PII columns from customers"
    enforcement: block
    table: "analytics.customers"
    query_check:
      blocked_columns: [ssn, email, phone]

  - name: wau_sanity
    description: "WAU should not exceed world population"
    enforcement: warn
    table: "analytics.user_metrics"
    result_check:
      column: wau
      max_value: 8_000_000_000

  - name: no_negative_revenue
    description: "Revenue must not be negative"
    enforcement: block
    result_check:
      column: revenue
      min_value: 0
```

## Semantic Sources

A semantic source provides metric, table schema, and relationship metadata to the agent. Paths are resolved relative to the contract file's directory (not the process CWD).

**YAML** (built-in):
```yaml
# semantic.yml
metrics:
  - name: total_revenue
    description: "Total revenue from completed orders"
    sql_expression: "SUM(amount) FILTER (WHERE status = 'completed')"
    source_model: analytics.orders
    domains: [revenue]                 # optional — see "Metric Impacts" below
    tier: [north_star, department_kpi] # optional — north_star / department_kpi / team_kpi
    indicator_kind: lagging            # optional — leading | lagging
    business_owner: revenue-platform   # optional — team that owns the definition
    operational_owner: data-eng-finance # optional — team that owns data health
    last_reviewed: 2026-05-15          # optional — drives staleness detection

tables:
  - schema: analytics
    table: orders
    description: "One row per order, not per shipped item."  # optional
    columns:
      - name: id
        type: INTEGER
      - name: amount
        type: DECIMAL
      - name: tenant_id
        type: VARCHAR
```

**Table descriptions (optional).** A table's `description` is the granularity
between `allowed_tables`' schema-group description (a schema and everything
under it) and a column's own — what the *table* means, which an agent needs
before it writes SQL over it: "`orders` is one row per authorisation attempt,
not per settled transaction." It is rendered by `describe_table` ahead of the
column list, and read from a **YAML** source, a **dbt** model's `description`,
an **Ossie** dataset's, and a **Cube** cube's. It is omitted from a contract's
canonical bytes when empty.

That last point has a consequence worth reading before you upgrade to 0.50.0 or later.
A contract keeps a byte-identical digest only if **no** table description
reaches it from anywhere. It gains content, and `contract_digest` moves, if
either:

- its **dbt** models, **Ossie** datasets, or **Cube** cubes carry descriptions —
  the source now carries one it previously discarded; or
- its **YAML** source already had `description:` on a `tables:` entry. That key
  was silently dropped before 0.50.0 (the defect in #89), so writing it was
  natural and had no effect; it is now read, rendered, and frozen.

Moving is the correct behaviour for a content address — the contract genuinely
says more to the agent than it did. But a published ARD attestation over such a
contract needs re-pinning, and the second group above are the authors least
likely to expect it.

`tier`, `indicator_kind`, and `domains` are all optional. For dbt and Cube sources, these fields live under the metric's `meta:` block and are read through the same field names. For Ossie, they live in the model's `nonportable_extensions` block (see [Apache Ossie](#apache-ossie) below).

**Ownership & review cadence (optional).** `business_owner` / `operational_owner` (always *teams*, not individuals — owners outlive any one person) and `last_reviewed` declare who owns a metric's definition vs. its data health, and when it was last vetted. `last_reviewed` feeds `DataContract.find_stale()` (see [Governance Staleness](docs/architecture.md#governance-staleness)) and surfaces in `lookup_metric` / `lookup_domain` as a `stale` flag so the agent can disclose drift at query time. The same three fields are accepted on a `domain`. They are read from the **YAML source** and from an **Ossie** model's `nonportable_extensions` block; dbt/Cube metrics default to unset.

**Metrics over several tables (optional).** A metric whose `sql_expression` reads more than its `source_model` declares the FROM clause it is written against in `from_sql`, and what one row of that FROM is in `grain`:

```yaml
metrics:
  - name: transaction_fee
    description: "Fee for one payment under one fee rule that applies to it"
    source_model: main.fees
    from_sql: >-
      main.payments p
      JOIN main.merchant_data m ON m.merchant = p.merchant
      JOIN main.fees f ON f.card_scheme = p.card_scheme
    grain: one row per (payment, fee rule that applies to it)
    sql_expression: "f.fixed_amount + f.rate * p.eur_amount / 10000"
```

Without them, a join lives only in the description: nothing can build the query that checks the metric, and the agent has to rebuild the join from prose. With them, `lookup_metric` returns both, and `SELECT <sql_expression> FROM <from_sql>` (`metric_query(metric)`) is a whole query. `validate_metric_from_sql(contract, metrics)` is the CI gate for it, and reports a problem when:

- the contract's own `Validator` refuses it: it does not parse as one statement, reads a table the caller may not read, joins more than `max_joins` allows, and so on. The agent will reuse the join, and the `Validator` is what judges that reuse, so the gate refuses exactly what run time would. Rules the agent satisfies by what it adds around the join (`required_filter`, `required_filter_values`, `require_limit`) are left out, and a `warn` or `log` rule is not a problem;
- `from_sql` is more than a FROM clause (a WHERE, GROUP BY, ORDER BY, LIMIT or set operation in it), since the agent writes its own around it;
- `from_sql` does not read the metric's `source_model`;
- given an `explain_adapter`, the database cannot bind a name in the query, such as an alias `from_sql` does not define or a missing column. Only binding is checked, not the contract's cost or row limits, because a join with no WHERE estimates the full scan the agent's own query will narrow. Without an adapter, names are not checked: without the schema, `info.amount` may be a struct field as well as `alias.column`.

The query includes the metric's `filters` as its WHERE clause, since without them it is a different quantity. `dialect`, `sql_normalizer` and `caller_principal` mean what they mean for `Validator`, and should match what the agent's queries are validated with. The default `caller_principal=None` is an anonymous caller, so a join over a principal-restricted table needs the principal that will reuse it. What the query means still needs a reviewer. A `{{ metric:NAME }}` placeholder in a verified example refuses a metric with `from_sql`, because its expression is written against aliases the example's FROM does not define. Both keys are optional and omitted from a frozen contract when unset, so existing digests do not move. A contract that uses them needs 0.62.0 or later, because earlier versions refuse unknown metric keys.

**dbt** — point to a `manifest.json`:
```yaml
semantic:
  source:
    type: dbt
    path: "./dbt/manifest.json"
```

**How a dbt metric becomes one expression.** MetricFlow keeps a metric's pieces apart. In the standard spec, `expr` and `agg` sit on a semantic model's measure, and the metric only names that measure. In the dbt 1.12 spec, they sit on the metric itself (`agg`, `expr`). Filters are Jinja either way. `DbtSource` combines the pieces into one `sql_expression` and takes `source_model` from the semantic model's table. A filter becomes a condition inside the aggregate, `SUM(CASE WHEN status = 'completed' THEN amount END)`, which gives the same result as a `WHERE` clause.

A filter is translated only when it is a plain `{{ Dimension('entity__dim') }}` on the metric's own semantic model. The following are marked **untranslated**:

- ratio, derived, cumulative and conversion metrics;
- `percentile` and `median`, whose SQL differs by dialect;
- semi-additive measures (`non_additive_dimension`, such as a closing balance);
- any filter that needs a join, a time grain, an `Entity` or a `Metric`;
- a filter on a time dimension, even through plain `Dimension()`, because MetricFlow truncates it to its grain before comparing;
- metrics from pre-1.6 `dbt_metrics` manifests, which keep their `filters` and `model` as before.

`fill_nulls_with` becomes `COALESCE(<expr>, <value>)`. `count` compiles to `SUM(CASE WHEN <e> IS NOT NULL THEN 1 ELSE 0 END)`, as MetricFlow compiles it. `join_to_timespine` is not represented: it adds empty time periods to a grouped result and doesn't change any value.

An untranslated metric keeps its name and description. Its `sql_expression` is empty, and `untranslated` says why, which `lookup_metric` passes on to the agent. The source doesn't emit SQL that would compute something else.

dbt 1.12 also writes `target/osi_document.json`, which `OssieSource` can load. For filtered, semi-additive or cumulative metrics that export is not safe: it keeps MetricFlow paths such as `order__status` in the SQL and drops window semantics. Prefer `manifest.json` with `DbtSource`.

dbt's built-in `relationships` schema test compiles into the manifest as a test node — `DbtSource` projects each one into a `Relationship`, resolving the owner via `attached_node` (manifest v12+) and the referenced model via `depends_on.nodes`. Tests with non-`relationships` types (`not_null`, `unique`, custom tests) and tests that can't be resolved are silently ignored. Three optional knobs read from the test's `meta:` block (matching how `tier` / `domains` are read on metrics):

```yaml
# In your dbt schema.yml
models:
  - name: orders
    columns:
      - name: customer_id
        tests:
          - relationships:
              to: ref('customers')
              field: id
              meta:
                preferred: true
                required_filter: "status != 'cancelled'"
                relationship_type: many_to_one  # default; one_to_one / many_to_many also accepted
```

**Cube** — point to a Cube schema file:
```yaml
semantic:
  source:
    type: cube
    path: "./cube/schema.yml"
```

**How a Cube measure becomes one expression.** A measure's `sql` is aggregated by its `type`, and its `filters` fold into the aggregate the same way as dbt filters: `sql: amount`, `type: sum` becomes `SUM(amount)`.
- `{CUBE}.col`, `${CUBE}.col` and `{<cube name>}.col` resolve to plain columns.
- `{dimension}` and `{CUBE.dimension}` resolve to that dimension's SQL.
- `number`, `string`, `time` and `boolean` measures already contain an aggregate, so their SQL is used as written.

The following are marked **untranslated**, as for dbt:
- a reference to another cube (it needs a join), to another measure, or to a `case:` dimension;
- multi-stage measures (`multi_stage`, `time_shift`, `group_by`, `reduce_by`, `add_group_by`) and filters with no `sql`;
- `count_distinct_approx`, `running_total` and `rolling_window`;
- a `number` measure with `filters`;
- a measure with no `type`.

Each cube's `joins:` block projects into `Relationship` instances. The parser handles the single-equality form `{CUBE}.col1 = {Other}.col2` (in either direction); the `from` side is always the column on the cube declaring the join, regardless of how the SQL was written. Cube's `relationship` enum (`belongsTo`, `hasOne`, `hasMany`, plus the snake_case aliases `many_to_one` / `one_to_one` / `one_to_many`) maps to the canonical `Relationship.type`. Reads from each join's `meta:` block:

```yaml
# In your Cube schema
cubes:
  - name: Orders
    sql_table: analytics.orders
    joins:
      - name: Users
        sql: "{CUBE}.customer_id = {Users}.id"
        relationship: belongsTo
        meta:
          preferred: true
          required_filter: "status != 'cancelled'"
          relationship_type: many_to_one  # optional override
```

Joins whose SQL doesn't match the single-equality pattern (composite keys with `AND`-chained equalities) or whose target cube can't be resolved by name are skipped silently — fall back to declaring those in your contract YAML via `YamlSource`.

### Apache Ossie

[Apache Ossie (incubating)](https://ossie.apache.org/) — formerly Open Semantic Interchange — is the vendor-neutral spec for exchanging semantic models across analytics, AI, and BI tools. Point at a model file:

```yaml
semantic:
  source:
    type: ossie
    path: "./semantic/model.yml"
    dialect: DUCKDB   # optional: prefer this engine's expressions
```

Ossie standardises what a metric *is*; this library enforces what an agent may *do* with it. So the spec is a strict subset of the vocabulary here — an Ossie `Metric` carries only `name`, `expression`, `description`, `datatype`, `ai_context`, and `nonportable_extensions` (plus `display_name` and `extended_metadata`, which are not read).

**Supported spec.** `OssieSource` reads spec version `0.3.0.dev0`, checked against apache/ossie commit [`f990f4d`](https://github.com/apache/ossie/tree/f990f4de98fed7a116ec2c2abd2badd746ba5269/core-spec) (2026-12-08). The spec is unreleased, so the version string alone does not pin it. A document that declares any other `version` than `0.3.0.dev0`, `0.2.0.dev0` or `0.1.1` loads with a warning. Earlier shapes are still read, each with one warning per document naming the current spelling:

| Legacy shape | Current spec |
| --- | --- |
| A `semantic_model` list of models | One model per document, at the root (apache/ossie#383) |
| `expression.dialects` | `expression.nonportable_dialects` (apache/ossie#817). If an expression has both, `dialects` is ignored |
| `custom_extensions`, `data` a JSON string | `nonportable_extensions`, `data` an object (apache/ossie#522). If an entity has both, both are read, and a vendor in both keeps its `nonportable_extensions` block |

A document is one model, with its `name`, `datasets`, `relationships` and `metrics` at the root, as the current spec defines it. A model-level key the spec does not define is named in a warning rather than dropped. Nothing in a model is dropped silently: a file with neither shape or a model with no datasets is refused at load, as is a dataset, field or metric with no name or a metric with no expression, rather than loading as less than it declares.

| Ossie | Read as |
| --- | --- |
| `datasets[].source` + `fields[]` | Table schemas of *physical* columns. A field's column is the one its expression reads, in any identifier quoting: a field `customer_name` over `name` registers `name`, and a computed field (`subtotal - discount`) registers none. Because metric expressions still name fields, `describe_table` carries the bridge: the column's description ends `(Ossie field: customer_name)`, and the table's lists its computed fields as `net_total = subtotal - discount`. A `drill_by` in our vendor block names the physical column. A three-part `database.schema.table` is keyed on its trailing `schema.table`; a query-backed dataset registers no table |
| `metrics[].expression` | `sql_expression`, resolved deterministically — your dialect first (`semantic.source.dialect` in the contract, or `OssieSource(dialect=...)`), then `ANSI_SQL`, then Ossie SQL (`expression.sql`, which overrides a `nonportable_dialects` entry for `OSSIE_SQL_2026`), then the first declared entry that is SQL. Dialect names are matched ignoring case. A formula language from Ossie's dialect registry (`TABLEAU`, `DAX`, `MDX`, `MAQL`, `SIGMA`, `THOUGHTSPOT`, `HOLISTICS_AQL`, `SPARQL`) is never the fallback, though you get it if you ask for it by name. A metric written only in those keeps an empty `sql_expression`, and its `untranslated` reason, which `lookup_metric` shows the agent, quotes the formula |
| `datasets[].metrics[]` | A metric named `dataset.metric`, as the spec references it |
| `relationships[]` | `Relationship` between the physical columns its fields read, with its `cardinality` checked against the keys on both sides — see below |
| `ai_context` (anywhere) | Carried into `get_extras()["ossie_ai_context"]`, keyed by model then entity kind, never interpreted. Not yet for a relationship that is skipped (composite, query-backed or computed-field join): its `ai_context` and vendor blocks are dropped (#178) |
| `nonportable_extensions[]` | Ours, at the model level, read as real vocabulary. Every other vendor's carried: model-level blocks into `get_extras()["ossie_custom_extensions"]` (by model, then vendor), and blocks on a dataset, field, metric or relationship into `get_extras()["ossie_entity_extensions"]` (by model, entity kind, entity name, then vendor) |

Metric expressions, of either scope, are passed through unchanged. They name the model's datasets and fields, which may be renamed or computed, not physical columns, so Ossie gives a metric no `source_model`: set one in our vendor block when the expression does read one table as written.

**Cardinality.** A relationship may declare `cardinality`: `ManyToOne` (the default when absent), `OneToMany` or `OneToOne` (apache/ossie#794). A declared cardinality is the relationship's type. With none declared, the type is read off the keys one side at a time: a side whose dataset declares keys is unique exactly when its columns are one of them (names match exactly, as relationship endpoints are resolved), and a side with no keys is taken at the `ManyToOne` default:

| `from` side unique | `to` side unique | Type |
| --- | --- | --- |
| ✓ | ✓ | `one_to_one` |
| ✗ | ✓ | `many_to_one` |
| ✓ | ✗ | `one_to_many` |
| ✗ | ✗ | `many_to_many` |

A declared cardinality the keys contradict is named in a warning, and stands, with one exception: when the keys read `one_to_many` or `many_to_many` and the declaration is neither, the keys' reading is the type. `RelationshipChecker` fires its fan-out warning only on those two types, so keys may add that flag to a declaration but never take it away: a `ManyToOne` whose `to` side is keyed on another column reads as `many_to_many` (or `one_to_many`, when the `from` side is a key). A declaration that already fans out stands. Keys are optional in Ossie, and their absence is not evidence of fan-out, so a dataset with no keys contradicts nothing. `OneToMany`, `one_to_many` and `one-to-many` are all accepted; `ManyToMany`, which the spec does not define, is read as `many_to_many` with a warning, and any other value is named and read as if absent.

Composite-key relationships are **skipped with a warning** rather than split into one edge per column pair — our `Relationship` has single-column endpoints, and splitting would assert two joins that are each individually wrong. Declare those in a `YamlSource` overlay.

**Governance fields.** Ownership, review dates, tiers, decompositions, and the metric-impact graph have no home in the Ossie spec, and every entity in its JSON Schema (model, dataset, field, metric, relationship) sets `additionalProperties: false` — so they cannot be added as extra keys. They ride in the spec's own escape hatch, `nonportable_extensions`, under this project's vendor name, in the model-level block. Metrics are keyed by name, a dataset-scoped one as `dataset.metric`:

```yaml
nonportable_extensions:
  - vendor_name: AGENTIC_DATA_CONTRACTS
    data:
      metrics:
        total_sales:
          business_owner: revenue-analytics
          operational_owner: data-platform
          last_reviewed: "2026-05-01"
          tier: [gold]
          domains: [sales]
          decompositions:
            - {operator: sum, operands: [total_profit, total_cost]}
          drill_by:
            - {dimension: region, column: public.customer.c_region}
      metric_impacts:
        - from: total_cost
          to: total_profit
          direction: negative
          confidence: verified
          evidence: Margin bridge reconciled 2026-Q1.
```

**What the block reads.** At the top of `data`: `metrics`, `metric_impacts` and `decomposition_convention`. Per metric, every field a `yaml` metric entry takes except what the Ossie metric itself supplies (`name`, `description`, the expression, and `untranslated`): `source_model`, `filters`, `domains`, `tier`, `indicator_kind`, `business_owner`, `operational_owner`, `last_reviewed`, `decompositions`, `drill_by`, `sensitivity`, `from_sql` and `grain`. A metric's entry is parsed by `YamlSource`'s own parser, so a value means and fails as it would in a `yaml` source. Any other key is named in a warning, with the nearest read key when there is one (`domian` → `domains`), and dropped (v0.70.0+; before, it was dropped silently). A metric's `description` or other field the Ossie metric supplies is named as such, and settings for a metric the model does not declare are named as applying to nothing. A top-level `relationships` gets its own pointer: a relationship's `required_filter` or `preferred` has no Ossie home, so declare it in a `yaml` entry under `semantic.sources`, in its `annotations.relationships` for an edge the Ossie model declares or in its own `relationships` for a new one.

A `from_sql` is written against physical tables while the metric's expression names Ossie datasets and fields (`orders.order_id`), so `SELECT <expression> FROM <from_sql>` runs only if the FROM aliases each table by its dataset's name (`sales.orders AS orders`) and every field the expression reads keeps its column's name. Nothing checks this at load; `validate_metric_from_sql`, given an EXPLAIN adapter, does.

`data` is an object. The legacy `custom_extensions` stored it as a JSON *string*; that form is still read, with a warning. Restored decompositions and `drill_by` go through the same validators as `YamlSource`, failing loudly at load, and a bare `"tier": "gold"` is promoted to a list exactly as `YamlSource` does. Another vendor's malformed payload is carried verbatim and logged rather than raised on — a neighbour's typo must not stop your contract from being enforced.

`expected_extras` does not apply to an Ossie source: its extras are synthesized by the parser under fixed keys, not authored as free top-level sections. Declaring it on a non-`yaml` source logs a warning rather than being silently dropped. Freezing such a source sets `expected_extras` to the extras the snapshot holds, so the frozen contract reloads strictly (v0.72.0+; before, a policy that did not list the parser's `ossie_*` keys, such as `[]`, made the frozen copy fail to load). The extras keep their names, `ossie_custom_extensions` included, so a renderer configured with them keeps working.

`dialect` applies only to an Ossie source, and on any other logs a warning. Like `expected_extras` it is not part of `contract_digest`: freezing the contract snapshots the expressions the dialect chose and clears the setting, so the digest covers its effect. Versions before 0.66.0 ignore the key without a warning.

> The spec is at `0.3.0.dev0` with no tagged release yet, so expect churn. `dialect` is deliberately treated as an opaque string and never validated, as the spec itself accepts any non-empty string. Producers that export Ossie, such as NVIDIA Auto-Ontology's Import / Export, are read directly; `tests/fixtures/ossie_flat_nvidia_auto_ontology.yml` is that converter's real output. It is a record of what a producer emits, not a spec-valid example: its metric reads `orders.subtotal`, a column that no field declares, which the spec's name-resolution rules do not allow.

### Layered sources

A data product team can own the semantic layer and publish it as Ossie documents, one per data product. An agent team then builds on them without editing them. List the documents in `semantic.sources`; they are merged when the contract loads:

```yaml
semantic:
  sources:
    - name: orders                    # required, unique, never defaulted to `path`
      type: ossie
      path: orders.ossie.yml
    - name: customers
      type: ossie
      path: customers.ossie.yml
    - name: agent                     # the agent team's file, listed last
      type: yaml
      path: overlay.yml
      expected_extras: [column_hints]
```

Each entry takes the settings a single `source` takes (`dialect`, `expected_extras`, `inline`, `digest`, `origin`). An `inline` entry is read as `yaml`, so one with another `type` is a load error. A `yaml` entry's `expected_extras` also governs its annotations: in strict mode an unknown key inside an annotated value, such as a misspelt decomposition `convention`, is an error, as it would be in an addition. Setting `source` and `sources` together, or `sources: []`, is a load error, as is a blank `name` or one with leading or trailing whitespace, which a `use` could never match. In a `yaml` entry's file every top-level key must be text: an unquoted `2024:` reads as a number, which freezing cannot write, so it is a load error asking you to quote it. A single `source` is otherwise unchanged. **From 0.71.0, an unknown key on a `source` entry or a `sources` entry is a load error** (`digets:` for `digest:`), where before it was ignored. **From 0.72.0, so is an unknown key directly under `semantic:`** (`soruces:` for `sources:`), which before dropped the whole layered list and left the contract with no semantics. An error loading one entry is prefixed `semantic.sources entry '<name>': ...`, and a missing file raises `SemanticSourceUnavailableError` naming the entry, so the contract fails closed.

The agent team's file holds what only an agent needs. Its ordinary sections are *additions*; the `annotations` section touches what an earlier source declared:

```yaml
annotations:
  relationships:                       # either direction matches the edge
    - from: sales.orders.customer_id
      to: sales.customers.customer_id
      required_filter: "customers.is_test = FALSE"
  metrics:
    orders.revenue:                    # the metric's full name in the merged result
      domains: [sales]
      notes: "Excludes refunds."
tables:                                # an addition; columns merge into the products' table
  - schema: sales
    table: customers
    columns:
      - name: is_test                  # the required filter's column, which no product lists
        type: boolean
        description: Internal test account; excluded from every analysis
metrics:                               # an addition; may decompose into any product's metric
  - name: revenue_per_customer
    description: Revenue per distinct customer
    sql_expression: SUM(orders.amount) / COUNT(DISTINCT customers.customer_id)
    decompositions:
      - operator: ratio
        operands: [orders.revenue, customers.customer_count]
column_hints: {}
```

**Rules**

- **Additions and annotations are separate.** An annotation whose target no earlier source declares is a load error (with a `*.name` suggestion for a metric), so an upstream rename fails the load instead of turning the annotation into a new entity. `annotations` is an error on the first entry, even an empty block, and is only read in a `sources` list: in a single `source` it stays an ordinary extras key.
- **Annotations fill, never overwrite.** The annotatable fields are `domains`, `tier`, `indicator_kind`, `decompositions`, `drill_by`, `sensitivity` and `notes` on a metric, and `required_filter`, `preferred` and `notes` on a relationship. A field is filled only if the earlier source left it unset; setting one it already set is an error naming both sources. List fields are filled whole. A field that defines the metric or the join (`sql_expression`, `filters`, `type`, ...) is not annotatable, and `description` is the data team's: use `notes`, which is appended to it as a new paragraph.
- **Overlap.** A metric with the same name, or a relationship joining the same two columns in either direction, can be declared by several sources. Identical copies count once. For a metric, a difference in a definitional field (`sql_expression`, `source_model`, `filters`, `from_sql`, `grain`, `untranslated`) or a checked one (`sensitivity`, `decompositions`, `drill_by`) is a conflict, as is any difference in a relationship's `type`, `required_filter` or `preferred`, or in a metric impact's `direction` or `confidence`. Descriptive text (table and column descriptions, column types, relationship descriptions, a metric impact's `evidence`, `description` and `last_reviewed`, extras, and a metric's `description`, `tier`, `domains`, `indicator_kind`, owners and `last_reviewed`) is not compared: the first source in list order that sets it wins, so reordering `sources` can change that text and the digest. Tables merge as the union of their columns.
- **A conflict is a load error naming both sources, unless `use` resolves it.** `use: <source name>` in an annotation picks one conflicting source's definition (metric: `customers.customer_count: {use: customers}`; relationship: `{from: ..., to: ..., use: orders}`; metric impact: `{from: ..., to: ..., use: customers}`). The agent team is never stuck waiting on the data team. A `use` must sit in the last conflicting source or a source listed after it; a `use` in a source listed before one of the candidates is a load error. It must name one of the conflicting sources, and it may carry annotation fields that apply to the chosen definition. The error lists every field that differs, because `use` takes the chosen definition whole. When a losing source set a metric's `sensitivity`, `decompositions` or `drill_by`, or a relationship's `required_filter` or `preferred`, and the merged result does not carry that value, the load logs a warning. A sensitivity list carries it when it holds every one of the loser's entries. If the chosen definition left the field unset, annotate the value in the same entry as the `use` to keep it (if that annotation already sets a different value, change it). If it set the field to something else, an annotation cannot fill it: change the chosen definition (when it is the overlay's own) or choose another source.
- **Explicit override.** To replace a product's definition, the overlay adds its own version and resolves the conflict with `use: <its own source name>`. Nothing is overwritten silently: an addition that collides and has no `use` is still an error.
- **A stale `use` is an error.** A `use` on an entity with no conflict would hide a future one. So when a later product version comes to match the overlay's override, the load tells you the override is no longer needed.
- **An entity declared twice, differently, inside one source** is its own error. `use` cannot resolve it.
- **Reference checks cover overlay additions.** An added relationship endpoint must name a column of a table in the merged result (a table the merged schemas lack is skipped), and a metric impact must name metrics in the merged result. These checks apply only when the winning definition comes from a `yaml` entry. `ossie`, `dbt` and `cube` entries validate on their own, so a cross-product reference belongs in the `yaml` overlay. A column an Ossie product does not list can be declared in the overlay's own `tables:` section.
- **Validation errors name their source.** A merged decomposition, `drill_by` or `sensitivity` error names the source that declared the failing field.
- **Composite joins** cannot be added or annotated. `OssieSource` still skips them with a warning.

**Freezing and the digest.** `freeze_semantic_source()` writes the merged result as one inline `source` and clears `sources`, so a frozen layered contract looks like a frozen single-source one and its digest covers the merged semantics. A product version bump changes the digest when it changes the merged snapshot; freezing drops the entry paths, so copying a product to a new versioned filename with the same content leaves the digest as it was. `sources`, each entry's `name`, and a source's `digest` and `origin` are excluded from the digest, so contracts without `sources` keep their digests. `contract_canonical_bytes` refuses to content-address a contract whose `sources` survived freezing. If any entry declared `expected_extras`, the frozen source's list is the extras keys actually present in the merged result. In the bridge, `source_of_truth` is a list of the entry paths for a `sources` contract, and the prompt's semantic-source fallback renders one entry per source.

> **Pin `agentic-data-contracts>=0.67.0` in any deployment that uses `sources`.** `SemanticConfig` rejected no unknown keys before 0.72.0, so a library older than 0.67.0 ignores `semantic.sources` without a warning and loads the contract with no semantic source at all: no metric or join enforcement, and no discovery tools.

### Pinning a source

A data product team publishes its Ossie document at a release tag. A pin makes the contract load that release and nothing else: an entry can carry the file's `digest`, and the load fails closed if the file has changed.

```yaml
semantic:
  sources:
    - name: sales
      type: ossie
      path: products/sales.ossie.yml
      origin: https://gitlab.example.com/data-products/sales/-/raw/v2.3.0/sales.ossie.yml
      digest: sha256:9f2c1d4e7b8a0c3d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5
```

`digest` is `sha256:` and 64 hex characters; whitespace is stripped and any case is accepted, and it is stored lowercase. It needs a `path`, so it is a load error with `inline`. Pins work the same on a single `semantic.source`, and on every file-backed type (`yaml`, `ossie`, `dbt`, `cube`). `origin` is free text for the reader of a mismatch; by convention it is the GitLab raw URL of the file at the release tag. It is never fetched or checked, and it can be set without a `digest`.

**Computing the pin.** The library computes it the way it checks it:

```bash
uv run python -c "from agentic_data_contracts import semantic_source_digest as d; print(d('products/sales.ossie.yml'))"
```

`semantic_source_digest(path)` resolves a relative `path` against the working directory and lets file errors propagate; it is an authoring tool, not a load.

**What is hashed.** Every contract-driven load reads a pinned file once, hashes those bytes, decodes them as UTF-8, and parses that same text, so the file cannot change between the check and the parse. Line endings are ignored: CRLF, then any lone CR, count as LF, so a Windows checkout with `core.autocrlf=true` matches a digest computed on Linux. Every other byte counts, comments and trailing whitespace included. A pinned file that is not valid UTF-8 is a load error. A mismatch raises `SemanticSourceUnavailableError` naming the entry, both digests and the `origin`, and saying the file differs from the pinned release. A missing file keeps its existing "unavailable" error.

**Upgrading.** A new tag means a new `origin` and a new `digest`, in one reviewed change to the contract. Compute the new digest from the file at the new tag, review the diff of the two releases, and merge. Until then the contract keeps loading the old release, or fails closed if the file on disk no longer matches it.

**Impact analysis.** Because `origin` is a URL in the agent team's contract, a data product team that wants to know who pins its repository searches GitLab for its repo URL. Every contract that pins one of its releases turns up.

**Freezing.** `freeze_semantic_source()` verifies the pin first, so a mismatch fails there too, then clears `digest` and `origin` along with `path` and `dialect`. Both are excluded from `contract_digest`, so pinning a source moves no existing digest, and a frozen contract carries no pin: it holds the content the pin vouched for. `contract_digest()` on a live contract freezes it in place, so it consumes the pin in memory; call `dc.load_semantic_source()` before it, or on a fresh load, if you still need the pin checked.

**Boundary: a source the caller supplies is not checked.** The library checks a pin only on a source it loads. A pinned contract is loaded with `dc.load_semantic_source()`, which verifies the pin, and the result is passed on:

```python
dc = DataContract.from_yaml("contract.yml")
source = dc.load_semantic_source()  # verifies the pin
tools = create_tools(dc, semantic_source=source)
```

`create_tools`, `Validator`, `to_system_prompt`, `check_schema_drift`, `validate_examples` and the framework adapters accept a source object built by the caller, and cannot tell where it came from. There is no runtime warning, because passing the result of `load_semantic_source()` is the documented pattern. How each entry point behaves:

- With `semantic_source` left out, `create_tools`, `to_system_prompt` and `check_schema_drift` load from the contract, and so check the pin. A mismatch raises from the first two; `check_schema_drift` returns an unchecked report with `ok == False`.
- `to_system_prompt(None)` renders without semantics.
- `Validator` and `validate_examples` load nothing unless given a source.
- A framework adapter handed prebuilt tools never loads.

A `YamlSource("overlay.yml")` built by hand bypasses the pin, so the shipped examples load through the contract.

> **Pin `agentic-data-contracts>=0.71.0` in any deployment that uses `digest`.** A library older than 0.71.0 ignores `digest` and `origin` without a warning and loads whatever file is on disk, so the pin protects nothing there.

## Table Relationships

Define join paths so the agent knows how to combine tables correctly:

```yaml
# semantic.yml
relationships:
  - from: analytics.orders.customer_id
    to: analytics.customers.id
    type: many_to_one
    description: >
      Join orders to customers for region-level breakdowns.
      Every order has exactly one customer.

  - from: analytics.bdg_attribution.contact_id
    to: analytics.contacts.contact_id
    type: many_to_one
    description: "Bridge table — filter to avoid fan-out from multiple attribution records."
    required_filter: "attribution_model = 'last_touch_attribution'"

  # When multiple parallel join paths exist between the same pair of tables
  # (role-playing dimensions, multi-role FKs), mark the canonical one
  # `preferred: true`. The agent sees `preferred="true"` in the prompt and
  # `lookup_relationships` returns preferred edges first.
  - from: analytics.orders.customer_id
    to: analytics.users.id
    type: many_to_one
    description: "Customer who placed the order — canonical user join."
    preferred: true
  - from: analytics.orders.sales_rep_id
    to: analytics.users.id
    type: many_to_one
    description: "Salesperson who closed the order."
```

| Field | Required | Description |
|-------|----------|-------------|
| `from` / `to` | Yes | Fully qualified column references (`schema.table.column`) |
| `type` | No | Cardinality: `many_to_one` (default), `one_to_one`, `one_to_many`, `many_to_many` |
| `description` | No | Free-text context for the agent (join guidance, caveats, data quality notes) |
| `required_filter` | No | SQL condition that **must** be applied when using this join (e.g., bridge table disambiguation) |
| `preferred` | No | Mark the canonical join when alternatives exist (defaults to `false`). Surfaces as `preferred="true"` in the prompt, floats the edge to the front of `lookup_relationships` direct-lookup output, and biases multi-hop BFS path-finding toward it. Leave unset for role-playing peers (e.g. `order_date` vs `ship_date`) where no single path is canonical. |

The agent sees these in its system prompt and uses them to write correct JOINs instead of guessing from column names.

### History tables

A history table (a slowly changing dimension) keeps one row per version of a key, each with a validity interval. Declared `many_to_one`, it looks safe, but a join on the key alone matches every version and multiplies the facts. An account that moved region once has two history rows, so each of its orders is counted twice, and nothing errors or comes back NULL. The fan-out check does not fire either, because the declared cardinality is `many_to_one`.

Pick the version rule the business reports by, and declare it as the join's `required_filter`. The agent sees that filter as a condition it must apply, so it should be the rule itself:

```yaml
relationships:
  # Region as it was when the order was placed (validity is half-open:
  # a version's valid_to is the next version's valid_from).
  - from: sales.orders.account_id
    to: sales.account_history.account_id
    type: many_to_one
    required_filter: "order_date >= valid_from AND (valid_to IS NULL OR order_date < valid_to)"
    description: "One row per account version; join the version valid on the order date."
```

To report by the account's region today instead, declare `required_filter: "valid_to IS NULL"`. The two rules attribute history differently, and with an inner join each drops different facts: the current rule drops orders of accounts that no longer have a current version, and the as-of rule drops orders that fall outside every interval.

With either rule, the join on `account_id` alone draws a warning, and the rule passes in `WHERE` or in the join's `ON`. The as-of rule also flags a join that picks only the current version or omits the `valid_from` bound. The check matches column names, though, not tables or logic:

- another table's column of the same name satisfies it, so with several history tables a `p.valid_to IS NULL` meant for one also covers the others;
- a filter that keeps several versions, such as `valid_to IS NOT NULL`, satisfies the current rule;
- in a `LEFT JOIN`, the as-of rule's `order_date` sits on the preserved side, where the `ON` clause removes no rows, so a correct as-of left join is still reported as missing `order_date`.

### Relationship Validation

When a `SemanticSource` is passed to the `Validator`, declared relationships are actively validated against the agent's SQL:

| Check | Trigger | Warning |
|-------|---------|---------|
| **Join-key correctness** | Agent joins on columns that match no declared relationship for the table pair (one pair may declare several); extra equalities beside a matching key are fine | "uses `orders.email`, `customers.email` but declared relationship specifies `orders.customer_id` -> `customers.id`" |
| **Required-filter missing** | Join has `required_filter` but neither WHERE nor that join's ON clause includes it (the join key itself does not count; in an outer join's ON, only the null-extended side counts) | "has required filter `status != 'cancelled'` but query does not filter on: status" |
| **Fan-out risk** | Aggregation (SUM, COUNT, etc.) across a `one_to_many` or `many_to_many` join | "Query aggregates across a many_to_many join (`orders` -> `tags`). Results may be inflated by row multiplication" |

A join is recognised in `JOIN ... ON`, `USING`, or in `WHERE` for a comma or `CROSS` join. A `WHERE` equality between tables already joined by `ON`, or one that correlates a subquery with its outer query, is a filter, not a join. A key may be wrapped: parentheses and casts (`CAST(i.item_id AS VARCHAR)`, `i.item_id::VARCHAR`) are seen through, and an expression over exactly one column (`LOWER(x)`, `COALESCE(x, '')`) is keyed on that column. An expression over several columns, or a subquery, is not a join key.

All relationship checks are **advisory only** (warnings, never blocks). Undeclared joins are silently ignored — the checker only validates relationships you've explicitly defined.

## Metric Impacts

Table relationships tell the agent *how to join*. Metric impacts tell the agent *what drives what* — the causal / economic graph between KPIs. When an agent is asked "why did revenue drop?", an impact graph lets it walk upstream to the drivers (conversion rate, active customers, traffic) rather than blindly querying revenue again. When it's asked to recommend an action, it can cite verified evidence rather than hand-waving.

Declare impacts at the top level of the semantic YAML, alongside `metrics:` and `relationships:`:

```yaml
# semantic.yml
metric_impacts:
  - from: active_customers
    to: total_revenue
    direction: positive           # positive | negative
    confidence: verified          # verified | correlated | hypothesized
    evidence: "A/B test exp-042 (Q3 2025), +3.2% revenue lift, p<0.01"
    description: "Retained customers drive repeat purchases."
```

| Field | Required | Description |
|-------|----------|-------------|
| `from` / `to` | Yes | Metric names (must match a metric declared in the same contract) |
| `direction` | No | `positive` (default) or `negative` |
| `confidence` | No | `hypothesized` (default), `correlated`, or `verified` — lets the agent prioritize backed-up drivers over hunches |
| `evidence` | No | Free text — study reference, A/B test ID, anything the agent should quote when making a recommendation |
| `description` | No | Optional elaboration |

Edges are directional. There's no `domains` field on the edge itself: an impact surfaces whenever either endpoint is in the agent's active domain, so cross-domain drivers (Checkout → Revenue) get discovered for free.

### How the agent uses impacts

`lookup_metric` surfaces an enriched response: each metric carries `impacts` (outgoing edges) and `impacted_by` (incoming edges), each rendered as a one-line citation string:

```
"positive impact on total_revenue (verified): A/B test exp-042 (Q3 2025), +3.2% revenue lift, p<0.01"
```

The agent can quote this verbatim in its answer — structured enough to reason over, readable enough to paste.

`trace_metric_impacts` walks the graph via BFS:

```python
await trace.callable(
    {
        "metric_name": "total_revenue",
        "direction": "upstream",  # upstream = drivers, downstream = affected
        "max_depth": 2,
    }
)
# Returns: {"edges": [{"depth": 1, "from": "active_customers", "to": "total_revenue",
#                       "direction": "positive", "confidence": "verified",
#                       "evidence": "A/B test exp-042..."}]}
```

Impacts declared in contract YAML reference metric names regardless of where the metric itself is defined, so this works even for dbt and Cube-sourced metrics — neither semantic layer has a native causal-graph concept. Unknown metric references in `metric_impacts` emit a warning at tool-creation time (same pattern as domain validation).

`trace_metric_impacts` serializes at most 200 edges per call, nearest (BFS) first; a graph holding more than that adds a `note` naming the true total and how many are shown. A cycle-closing edge (`c -> a` when the graph has `a -> b -> c -> a`) is reported once rather than treated as an error — the graph genuinely closes.

### Metric decomposition and drill dimensions

Impact edges are *causal* — evidential and non-exhaustive. A metric can also declare its *arithmetic identity*: how its value is exactly reconstructed from other metrics. Declare `decompositions` on the metric itself:

```yaml
metrics:
  - name: total_revenue
    sql_expression: "SUM(amount)"
    decompositions:
      - operator: product            # sum | product | ratio | difference
        operands: [paying_customers, arpu]
    drill_by:
      - {dimension: region, column: analytics.dim_customer.region}
```

An identity decomposition is *exhaustive and exact* — nothing else can move `total_revenue` except `paying_customers` and `arpu` — so an agent diagnosing a change can localize it deterministically before reaching for the speculative impact edges. `ratio` and `difference` are binary; `sum` and `product` take two or more operands. Decompositions are validated at load time: every operand must resolve to a declared metric, and the identity edges must form a DAG (a metric cannot transitively decompose into itself). A metric with no decomposition is a valid leaf.

**Operand units and precision are yours to get right.** The library folds operand values with the declared operator and has no view of either. A conversion rate declared as a rounded percentage (`ROUND(100.0 * n / d, 1)`) makes a `product` identity false by ~100× — declare the identity in fraction units. The quieter trap is precision: an operand carried at three decimals leaves a ~0.03% residual, which [`reconcile_decomposition`](#validating-a-verified-examples-corpus) reports identically to ETL drift. Widen its `rel_tol` to the precision the operands actually have; the default `1e-4` assumes they are exact.

**Declaring where the cross term goes.** When an agent attributes a *change* in
`total_revenue` to its factors, the `ΔC·ΔP` cross term has to land somewhere —
and every placement sums correctly, so two reports built on different
placements are indistinguishable. A pilot across 16 sessions found three
distinct placements on identical data, with a 13.5% swing on the headline
contribution and the narrative conclusion flipping between them. That makes the
placement a non-inferable business fact, so declare it:

```yaml
decomposition_convention:
  convention: split_evenly       # source-wide default

metrics:
  - name: activations
    decompositions:
      - operator: product
        operands: [volume, rate]
        convention: fold_into    # explicit | split_evenly | fold_into, overrides the default
        convention_operand: rate # required for fold_into
```

| Convention | Cross term | Known as |
|---|---|---|
| `explicit` | reported on its own line, attributed to no factor | — |
| `split_evenly` | divided equally among the operands | Shapley, at two operands |
| `fold_into` | absorbed entirely by `convention_operand` | Laspeyres / Paasche, at two operands |

Only `product` and `ratio` have a cross term; declaring a convention on `sum`
or `difference` raises at load. The default is resolved onto each decomposition
when the source loads, so a frozen contract states its effective convention
outright. Both `lookup_metric` and `trace_metric_impacts` carry the declaration
to the agent.

`drill_by` lists the dimensional cuts a metric can be sliced by, in priority order (`schema.table.column`) — the exhaustive `GROUP BY` axes ("revenue by region") that dominate weekly-review diagnosis. Its column reference is soft-validated: a malformed shape raises, but a reference to a table the contract hasn't declared is allowed (schemas are optional).

Decomposition operands become identity edges in the same graph as impacts, so `trace_metric_impacts` walks both. Its `kinds` argument selects which — `identity` (arithmetic), `influence` (causal), or `all` (default) — and every returned edge is tagged with its `kind`:

```python
await trace.callable(
    {
        "metric_name": "total_revenue",
        "direction": "upstream",  # operands drive their parent
        "kinds": "identity",  # walk the arithmetic skeleton first
    }
)
# Returns edges like: {"depth": 1, "from": "arpu", "to": "total_revenue",
#                      "kind": "identity", "operator": "product",
#                      "convention": "split_evenly"}
```

Both kinds answer `direction` the same way — every edge points from a driver to
what it affects — so one pair declared as both an impact edge and a
decomposition operand comes back under one direction, as two edges. An identity
walk that finds nothing where edges exist on the other side says so in a `note`
rather than returning a bare `[]`.

Today `decompositions` / `drill_by` are declared directly in YAML contracts or in an Ossie model's `nonportable_extensions`; dbt/Cube extraction is deferred. Variance diagnosis itself is left to the agent, which already performs it from this grounding.

## Checking declarations against the live schema

A contract can declare a column that does not exist. The declaration sits inside `contract_digest`, so the contract stays "frozen" around a column the warehouse renamed — and every gate stays green, because the declarations did not change. The *world* did. `check_schema_drift` is the preflight that notices:

```python
from agentic_data_contracts import DataContract
from agentic_data_contracts.validation import check_schema_drift

report = check_schema_drift(contract, adapter)  # or pass an explicit source
if not report.ok:
    print(report.summary())
    # in CI: sys.exit(1)
```

```text
Checked 5 tables (46 columns): 2 drifted, 0 unchecked.
  drift: main.merchant_category_codes: declared column 'column1' does not exist
  drift: main.merchant_category_codes: declared column 'column2' does not exist
```

It walks every table the contract allows and — where the semantic source declares them — every column of those tables, reporting four kinds: `missing_schema`, `missing_table`, `missing_column`, and `case_mismatch` (a declaration matching a live column only case-insensitively, which matters because the description overlay is an exact-match lookup, so the authored text silently fails to reach a column that is right there).

Four things worth knowing before you wire it into CI:

- **The source argument is an override, not the only way in.** Omit it and the contract's own declared source is loaded, exactly as `create_tools` does. A contract carrying an inline frozen snapshot, checked the obvious way, would otherwise compare no columns at all and report a clean bill of health.

- **Gate on `report.ok`, not `report.has_drift`.** A declaration the check could not reach a verdict on — an unresolved `*` wildcard, or an adapter that raised — lands in `report.unchecked`, and `ok` is False whenever anything is there. A connection failure is no evidence a table is missing, and it is not a pass either. `tables_checked` / `columns_checked` are reported for the same reason: a run that checked nothing must not read like a run that found nothing.
- **It never resolves a wildcard for you.** `resolve_tables()` rewrites `allowed_tables[].tables` in place, and those bytes are inside the canonical form `contract_digest` hashes. A preflight that quietly re-pinned the artifact it was auditing would be worse than the defect. Resolve first, on a copy, and accept the digest movement knowingly.
- **The allow-list is the scope.** Columns are checked for tables the contract allows, not every table the semantic source describes — a dbt manifest carries every model in the project, and walking all of them means hundreds of warehouse round-trips to report drift in tables the agent may not query anyway.

Table and schema names are matched case-insensitively; only *columns* report a `case_mismatch`. A catalog that returns unquoted identifiers upper-cased (Snowflake) would otherwise make a wholly correct lower-case contract fail CI with every table "missing" — and unlike a column, whose overlay is an exact-match lookup, a table-name case difference breaks nothing, because every other path hands the name to the adapter to resolve.

Undeclared *live* columns are never reported: the description overlay is a left join by design, and flagging every undocumented column would drown the finding that matters. Type mismatches (declared `BIGINT`, live `VARCHAR`) are the same class of drift and are not covered yet — names first.

`describe_table` carries the agent-facing half of the same reconciliation. It already held the declarations and the live schema in one scope, so a declared column with no live counterpart now produces a `note` rather than falling out in silence:

```json
{"schema": "main", "table": "merchant_category_codes", "columns": [...],
 "note": "The semantic source declares 2 column(s) this table does not have: column1, column2. Its documentation is stale — trust the column list above, not the declaration."}
```

A note, not an error: the live column list is still correct and still worth having, and failing the call would cost the agent a usable answer over a documentation defect.

## Validating a verified-examples corpus

If you keep a corpus of known-good `question → SQL` examples — the kind an analytics agent accumulates from real sessions and promotes through review — `validate_examples` re-checks each example's SQL against a contract using the *same* two-layer `Validator` that gates live queries. The corpus stays entirely yours (your repo, your format, your review flow); the library never stores, loads, or executes it — it contributes exactly one verb, *validate*.

```python
from agentic_data_contracts import DataContract
from agentic_data_contracts.validation import VerifiedExample, validate_examples

contract = DataContract.from_yaml("contract.yml")
examples = [
    VerifiedExample.from_dict(row) for row in load_your_yaml()
]  # you own the load step

report = validate_examples(
    examples, contract, explain_adapter=adapter
)  # adapter → live EXPLAIN
if not report.ok:
    print(report.summary())  # markdown, ready to post as an MR comment
    # in CI: sys.exit(1)
```

Each example lands in exactly one `status` — `valid` (statically contract-checked and passed), `violation` (a check rejected it), `unverified` (the engine planned it but policy couldn't be statically checked — see below), or `unchecked` (no verdict possible) — with two flags, `contract_checked` and `engine_checked`, recording *what* was verified. `report.ok` is a **safe gate**: it is True only when *every* example is `valid`, so `if not report.ok: sys.exit(1)` fails on violations, unchecked, *and* unverified rows (test `report.violations` directly for a laxer gate). Two uses of the same call:

- **MR gate** — validate the corpus in CI *before* a human reviews it; fail on `not report.ok`, so the human is no longer the only check.
- **Drift sweep** — re-run against a *changed* contract; `report.violations` are the examples the change just broke. With an `explain_adapter`, the live EXPLAIN also catches a dropped or renamed column that static checks can't see.

It confirms an example is still *allowed, well-formed, and plannable against the current schema* — never that it still returns the right answer, because it **never executes** the SQL. Result correctness is the second pass's job, [below](#asserting-the-certified-answer-not-just-compliance); whether an agent can reach that SQL from the contract at all is the [third's](#evaluating-agent-conformance). For SQL an engine parses but sqlglot cannot (e.g. Denodo/VDP), a parse failure falls back to the engine's own planner; those pass as plannable but policy-unverified, flagged in `report.unverified_compliance`. See [`examples/revenue_agent/verify_examples.py`](examples/revenue_agent/verify_examples.py) for a runnable, DuckDB-backed demo.

### Asserting the certified answer, not just compliance

`validate_examples` proves an example is *allowed* — it never proves the SQL is *right*. A query with every table permitted, the tenant filter present, and explicit columns can still sum the wrong rows and pass with `status: "valid"`. To close that gap, an example can carry the certified answer alongside its SQL, and a second pass, `check_example_answers`, executes just the compliant, asserted rows and compares:

```yaml
- id: acme-completed-revenue
  question: "total completed revenue for acme"
  sql: SELECT SUM(amount) FROM analytics.orders WHERE tenant_id = 'acme' AND status = 'completed'
  expected: 10700.00     # the certified answer
  rel_tol: 0.001          # optional, overrides the call-level default for this row
  abs_tol: 0.0            # optional, likewise
  time_scoped: false       # optional; see "relative time windows" below
```

```python
from agentic_data_contracts.validation import check_example_answers

report = validate_examples(examples, contract, explain_adapter=adapter)
answers = check_example_answers(
    report, adapter=adapter
)  # a DIFFERENT adapter type — see below

if not (report.ok and answers.ok):
    print(report.summary())
    print(answers.summary())
    # in CI: sys.exit(1)
```

Note what `answers.ok` means before you paste that gate in: it is True only when at least one assertion was actually *checked* **and** every checked one matched. An **empty** answer report is therefore False, not True — a gate that quietly stopped asserting anything fails rather than passing. The consequence to expect: adopt the recipe before any row carries an `expected` and the build goes red on a corpus with nothing wrong with it. Add the first assertion, or leave `answers.ok` out of the gate until you do.

`check_example_answers` takes `report` — the output of `validate_examples` — not the raw examples. That is deliberate, not incidental: it means the pipeline cannot hand it unvalidated SQL. A row that violates the tenant-filter rule is precisely the query that must not be sent to the warehouse to see what it returns, so a row is executed only when it is `status == "valid"` **and** declares an `expected` or `expected_rows`; everything else (a violation, an unverified or unchecked row, or a valid row with no assertion) produces no result at all. Note the two functions also take different adapter *kinds*: `validate_examples` takes an `ExplainAdapter` (plans only, never runs a query), while `check_example_answers` takes a `DatabaseAdapter` (executes) — the execute-capable adapter enters the pipeline only at this second, already-filtered stage.

Each result lands in exactly one `status` — `match`, `mismatch`, `unassertable`, or `error`. What a `mismatch` carries depends on which assertion it came from: a scalar `expected` populates `expected` / `actual` / `abs_diff` / `rel_diff`, while a breakdown leaves all four `None` and reports through `expected_rows`, `actual_row_count`, and `row_differences` instead. **A SQL statement using a relative time window is refused, not executed**: `WHERE created_at >= CURRENT_DATE - 30` degrades correctly as fixture data ages, so the certified answer would too, for a reason the corpus author never touched. The checker scans for that before running anything — `CURRENT_DATE` / `CURRENT_TIMESTAMP` and friends, plus function-call spellings like `NOW()`, `GETDATE()`, and `TODAY()` — and marks the row `unassertable` when it finds one. Set `time_scoped: true` once you've confirmed the window is pinned some other way (e.g. the SQL binds explicit dates from application code) to run it anyway.

The default tolerance is deliberately tight — `rel_tol=1e-9`, `abs_tol=0.0` — because a certified answer is meant to be *the* number, not an approximation; the default absorbs only floating-point representation noise. Widen `rel_tol` / `abs_tol` per example when the certified answer itself has limited precision — e.g. it was read off a dashboard that rounds to whole dollars — rather than loosening the call-level default for the whole corpus.

One more consequence worth knowing before you write `expected: 0`: the tolerance's relative term is `rel_tol * abs(expected)`, so at `expected == 0` it's always zero and only the absolute term can pass a near-miss. A row asserting "zero failed orders in Q1" matches only an *exact* zero unless you also set an `abs_tol`.

**`expected_rows`: certifying a breakdown, not just a scalar.** A certified answer isn't always a single number — revenue by region, a top-N list, any `GROUP BY` has nowhere to put its answer in `expected`. `expected_rows` is `expected`'s sibling for exactly that shape, and a row declares one or the other, never both:

```yaml
- id: revenue-by-region
  question: "total revenue by region"
  sql: >
    SELECT c.region, SUM(o.amount) AS revenue
    FROM analytics.orders o JOIN analytics.customers c ON o.customer_id = c.id
    WHERE o.tenant_id = 'acme' AND o.status = 'completed'
    GROUP BY c.region
  expected_rows:
    - [EMEA, 5000.00]
    - [APAC, 3000.00]
    - [AMER, 2700.00]

- id: top-3-regions
  ordered: true                # order IS the answer
  expected_rows:
    - [EMEA, 5000.00]
    - [APAC, 3000.00]
    - [AMER, 2700.00]
```

Row identity is inferred from the cells themselves, not declared: a non-numeric cell is a key (the group), a numeric cell is a value (the measurement). Comparison pairs rows by key and is **unordered by default** — a `GROUP BY` without an `ORDER BY` has no guaranteed row order, so a correct query should never fail on the order it happens to come back in. Set `ordered: true` when order *is* the answer (a top-N list); comparison then pairs rows by position instead of by key.

A certified answer of "no rows" — the shape of every data-quality invariant ("no orders without a tenant", "no negative amounts") — is written with `expected`, not `expected_rows: []` (which is rejected as almost certainly a mistake, not a valid assertion): `SELECT COUNT(*) FROM ... WHERE ...` with `expected: 0`.

**`{{ metric:NAME }}`: certifying the metric's own SQL.** A certified example written in plain SQL repeats the metric's logic by hand, so editing the metric changes no certified answer. The metric's `sql_expression` never runs anywhere: it reaches the agent only through `lookup_metric`, and the agent uses it as given. A placeholder makes the example execute the contract's *current* definition instead:

```yaml
- id: rules-matching-one-payment
  sql: >
    SELECT count(*)
    FROM payments p
    JOIN merchant_data m ON m.merchant = p.merchant
    CROSS JOIN fees f
    WHERE p.psp_reference = 12345
      AND {{ metric:fee_rule_matches_transaction }}
  expected: 57
```

Pass the contract's semantic source to `validate_examples(..., semantic_source=source)`. Each placeholder expands to `(<sql_expression>\n)` before anything else sees the SQL. The parentheses keep a metric's top-level `OR` from binding to the example's `AND`, and the newline keeps a trailing `--` comment in the metric from commenting out the closing parenthesis. The Validator, the EXPLAIN dry-run and `check_example_answers` all get the expanded text, which is recorded as `ExampleResult.sql`, so the metric's SQL is also checked against the contract's table rules. The example binds every table alias the expression reads (`p`, `m`, `f` above). When someone edits the metric, the certified answer moves and the row turns `mismatch`.

Expansion is plain text substitution, applied before any `sql_normalizer`, so it works for dialects sqlglot can parse but cannot emit. Every row is expanded before any is validated. A placeholder that cannot expand faithfully raises `ValueError` naming the row: an unknown metric, an empty `sql_expression`, a placeholder with no `semantic_source`, a placeholder inside a metric's own expression (expansion is a single pass), or any other `{{` in the SQL. `{{` is reserved in example SQL, including inside string literals. **A metric that declares `filters` is refused too**: expanding its `sql_expression` alone would drop the filters and certify a different quantity. Write that metric's SQL out in full in the example instead. **A metric its source marked `untranslated` is refused too**, with the source's reason, for example a dbt ratio metric or a filter that needs a join. A dbt or Cube metric that *was* assembled expands like any other.

`answers.covered_metrics` lists the metrics referenced by a row that asserted an answer and matched. `answers.uncovered_metrics(source)` lists the rest, i.e. the metrics no certified example tests. A row that references a metric but asserts no answer is validated but never executed, so it does not count as coverage. Coverage counts references, not what the engine ran: a placeholder inside a SQL comment or string literal is still expanded and still counts, so keep placeholders in live SQL.

Its sibling `reconcile_decomposition(...)` applies the same CI-first, contract-relative spirit to a metric's declared arithmetic identity, executing the `decompositions` above against live data to assert the identity still holds within tolerance. Its default `rel_tol=1e-4` assumes the operands are exact — see [operand units and precision](#metric-decomposition-and-drill-dimensions) when one of them is a rounded percentage or carries limited decimals.

`attribute_change(...)` applies a declared convention to measured values —
values in, contributions out, no database access, because *when* each value was
measured is the caller's business:

```python
from agentic_data_contracts.validation import attribute_change

result = attribute_change(
    contract.load_semantic_source().get_metric("activations"),
    before={"volume": 10_000, "rate": 0.35},
    after={"volume": 15_000, "rate": 0.45},
)
result.contributions  # {"volume": 1750.0, "rate": 1500.0} under fold_into: rate
result.interaction  # 500.0 — the raw residual, so the placement is auditable
```

Its sibling `check_attribution(...)` scores a *reported* breakdown against the
declared convention. Its intended caller is an **eval harness** measuring
whether an agent follows the contract — not CI and not production, since a
reported breakdown exists only inside a written answer.

### Evaluating agent conformance

Both passes above check SQL a human already got right. `validate_examples` asks whether the certified query is still *allowed and plannable*; `check_example_answers` whether it still *returns the right number*. Neither involves an agent, so neither can see the third way a contract decays. Rename a metric, trim a domain description, delete the sentence that explained which order status counts as revenue — enforcement is untouched and the certified SQL still returns `10700.00`, so both passes stay green, while an agent reading that contract can no longer find its way to the query. The contract stopped *teaching*, and nothing said so.

`evaluate_conformance` is the third pass over the same corpus: can an agent reproduce the certified answer from the contract alone, through the governed path? The progression is *enforceable* → *accurate* → *teachable*, and only the last of the three degrades silently today.

The library never runs your agent. You wire the agent the way you already do, give it one `ContractSession` per question with a `ToolRecorder` attached, and hand back what the session recorded:

```python
from agentic_data_contracts import DataContract
from agentic_data_contracts.core.session import ContractSession
from agentic_data_contracts.tools.factory import create_tools
from agentic_data_contracts.validation import (
    Attempt,
    ToolRecorder,
    VerifiedExample,
    evaluate_conformance,
)

examples = [
    VerifiedExample.from_dict(row) for row in load_your_yaml()
]  # you own the load step
corpus = [
    ex for ex in examples if ex.question
]  # a row with no question cannot be evaluated

attempts = []
for example in corpus:
    # One recorder per row: a ToolRecorder serves exactly one attempt and
    # refuses a second read, so two questions can never merge their call logs.
    session = ContractSession(contract, recorder=ToolRecorder())
    tools = {
        t.name: t.callable
        for t in create_tools(
            contract,
            adapter=adapter,
            semantic_source=semantic,
            session=session,
            caller_principal=example.principal,  # a row's principal, or None
        )
    }

    final_text = await your_agent_loop(
        example.question, tools
    )  # your agent, your framework

    attempts.append(Attempt.from_session(example, session, final_text=final_text))

report = evaluate_conformance(attempts)  # pure: no network, no database, no model
print(report.summary())  # markdown, ready to post as a PR comment
```

`evaluate_conformance` itself is pure and synchronous — it scores recorded `Attempt`s and nothing else. Everything expensive and nondeterministic happens in *your* loop, above the call, which is what makes the verdict logic testable without a model and reproducible from a saved run. `Attempt.from_session` also carries off `session.cost_usd` and the recorder's own elapsed time, so a run can be costed. A runnable end-to-end demo with a scripted stand-in agent (no API key, no network) is [`examples/revenue_agent/evaluate_conformance.py`](examples/revenue_agent/evaluate_conformance.py).

**Two orthogonal axes, five states each.** The `answer` axis scores the number: `match`, `mismatch`, `unassertable` (the agent's answering query used a relative time window, so the certified answer decays against it), `skipped` (the row certified no `expected`, **or** certified a breakdown via `expected_rows` — see below), `error`. The `protocol` axis scores the path: `followed`, `violated`, `contaminated`, `not_applicable` (the row activated no protocol rule), `unchecked`. A third field, `answer_source` (`declared` / `sole_scalar` / `last_scalar` / `none`), records *how* the answered number was picked and stays separate from the verdict, so a row that matched on an ambiguously-selected `last_scalar` still reports `answer="match"` and is still excluded from `ok` — the verdict and the evidence for it are different fields.

**`evaluate_conformance` grades a certified breakdown only when the host declares it.** Set `final_rows` and `final_columns` on the `Attempt` — the breakdown counterpart to `final_answer` — and pass 3 scores it through the same `compare_rows` pass 2 uses, with tolerance and naming which group differed:

```python
attempt = Attempt.from_session(
    example,
    session,
    final_rows=[["Europe", 7200.00], ["North America", 2700.00]],
    final_columns=["region", "revenue"],
)
```

The host declares rather than the library inferring, for the same reason `final_answer` exists: `_select_answer` picks a scalar by clustering candidates and *marks the guess* when it is ambiguous, and there is no equally honest inference for a breakdown — choosing whichever query happened to match would let a lucky drill-down pass. Leave them unset and the row reports `answer="skipped"` and passes, exactly as before; note that this means the protocol axis is graded but the numbers are not.

Wiring `final_rows` uniformly is safe: on a row certified with a scalar `expected` it is ignored, and scalar selection runs as usual. A declared breakdown that reached no successful `run_query` reports `protocol="contaminated"` — pass 3 asks whether the answer came *through the governed path*, and one that never queried did not.

**Tolerances are not symmetric with pass 2.** `check_example_answers` accepts corpus-wide `rel_tol`/`abs_tol` overrides that apply to any row setting none of its own, but `evaluate_conformance(attempts)` takes no such override and falls back straight to the library default for an unset row — so the same corpus can `match` in pass 2 and `mismatch` in pass 3 unless the tolerance is set per-row: a row's own `rel_tol`/`abs_tol` apply identically to both passes.

The distinction that makes the gate mean anything is between **nothing to judge** and **couldn't judge**. `skipped` and `not_applicable` *pass*: no assertion was made, no rule was activated, and there is nothing to hold against the contract. `error` and `unchecked` *fail*: something was supposed to be judged and the evaluation could not do it. Conflating those two is the classic evaluation bug — a suite reporting a serene green because every single case was quietly skipped. For the same reason `report.ok` is False on an **empty** report: a harness that stopped producing attempts fails rather than passes.

**`expects_metrics` activates the protocol rule.** The metric-consultation check only judges rows that declare which metric definitions should have been consulted before answering:

```yaml
- id: acme-completed-revenue
  question: "total completed revenue for acme"
  sql: SELECT SUM(amount) FROM analytics.orders WHERE tenant_id = 'acme' AND status = 'completed'
  expected: 10700.00
  expects_metrics: [total_revenue]   # lookup_metric must precede the answering query
```

A row that names nothing lands on `not_applicable` and passes. That is deliberate, not laziness: the output of this pass is meant to be read as *evidence about the contract's prose* — a `violated` row is an argument for rewriting a definition or a domain description. A guessed violation would therefore become wrongly-rewritten contract text, which is worse than the finding never existing. The rule fires only where a human said in the corpus what the right path was.

**The closed world, and the `contaminated` status.** An agent in production may hold tools this library never created — a generic SQL tool, a warehouse MCP server, a shell, a retriever. The recorder cannot see any of them, which makes "never called `lookup_metric`" ambiguous between a real prose gap and the agent simply going around the contract. The evaluator therefore assumes a **closed world**: the eval runs the agent with the contract toolset and nothing else. That is legitimate precisely because it is an eval and not production — "can an agent answer this from the contract alone?" is not a question you can ask in an open world.

The requirement is enforced by **derived evidence, never by assertion**. You are not asked to promise a closed world. An answer declared with zero successful `run_query` calls proves by construction that the number came from somewhere else, and the row is marked `contaminated`. If you *do* have full framework logs, `Attempt.foreign_tool_calls` accepts the names of non-contract tools that were available; it is used only to mark a row `contaminated` and is never input to any other verdict, keeping arbitrary trace formats out of the reasoning path. The **documented limit**: an agent that used `run_query` but drew its business context from a foreign retriever leaves no detectable trace at all. These findings are trustworthy in proportion to how closed the eval world actually was.

**A blocked query is not a conformance failure.** Run the demo and you will see rows whose SQL the contract rejected counted among the *passes*. That is correct, and it is the point of keeping the axes orthogonal. A row certifying no `expected` and activating no protocol rule gives pass 3 nothing to judge, whatever happened to its SQL — legality is pass 1's job, and it already failed that row there. Blocked attempts are still recorded and surface in `reasons` as friction — the demo's blocked rows report `"1 blocked run_query attempt(s) with none accepted"`, and an attempt that recovered reports `"before an accepted one"` (or `"after an accepted one"` for a later drill-down, since the wording is derived from call order). That is diagnostic signal about how hard the contract was to obey, not a verdict. Each pass gates on what it can actually see, and the gate is composed:

```python
report = validate_examples(examples, contract, explain_adapter=explain_adapter)
answers = check_example_answers(report, adapter=adapter)
conformance = evaluate_conformance(attempts)

if not (report.ok and answers.ok and conformance.ok):
    sys.exit(1)
```

**One known limitation on the SDK and middleware paths.** `create_sdk_mcp_server` and the `contract_middleware` decorator both check the session budget *before* calling the inner tool closure, and the recorder lives inside that closure. So when a session budget is exhausted on one of those two paths, the blocked envelope is returned with **no tool call recorded at all**. The attempt's call log is then short for a reason nothing in it explains, and if you also declare a `final_answer`, the row is attributed `contaminated` — implying the agent went around the contract, when in fact it was cut off by its own budget. On those paths, pass `error=` to `Attempt.from_session` when you observe a budget block; an `error` attempt is scored `error` / `unchecked` and fails honestly instead of being mis-diagnosed.

**Wiring it into CI.** Pass 3 differs in *kind* from the first two. It runs an agent: it costs money per invocation, needs a credential, takes minutes, and is **nondeterministic** — the same contract can pass and fail on consecutive runs from sampling alone. Wired as a hard all-must-match gate on every PR it will flake, and a flaky gate gets disabled, which costs you the signal entirely.

| Pass | Trigger | Gate |
|---|---|---|
| 1 `validate_examples` | every PR | hard, all-must-pass |
| 2 `check_example_answers` | every PR | hard, all-must-pass |
| 3 `evaluate_conformance` | path-filtered on contract / semantic YAML changes, plus nightly | threshold over repeats via `pass_rate()`, or advisory with `summary()` posted as a PR comment |

Run each question several times and `by_example()` groups the repeats — keyed on the example's `id`, falling back to its `question`, never on the positional label — so a verdict can be a *measurement* ("7 of 10 runs found the metric") rather than a single sample of a stochastic process.

**Corpus readiness.** `VerifiedExample.question` has always been optional and non-load-bearing, so most existing corpora do not populate it. Adopting this pass therefore starts there: fill in `question` on the rows you want evaluated, and `expects_metrics` on the rows where the path matters. Rows without a question are skipped and counted, never treated as errors — an unevaluatable corpus stays visible instead of silently shrinking the run.

## Checking that a query derives what it depends on

Every check above reads either a policy (allowed tables, required filters) or a declared identity against live data. None of them can see a query that is authorized, parseable, plannable — and simply computes the wrong thing because it dropped a filter the metric's own definition assumes. `check_sensitivity` reads behaviour instead of text: it re-runs the caller's own query against a contract-authored shadow — one SELECT that stands in for a single table — and asks whether the answer moved.

A metric declares what a correct query must respond to with a `sensitivity:` list. Each property names a `shadow` (the table it replaces and the SELECT that replaces it) and an `expect` (`unchanged` or `changes`), plus a required `description` — the claim in the owner's words, so a property nobody stated in words is one nobody can review:

```yaml
    sensitivity:
      - name: only_completed_orders_count
        description: >
          Revenue recognizes completed orders only. A pending or refunded
          order, however large, cannot change total_revenue.
        shadow:
          table: analytics.orders
          sql: >
            SELECT * FROM analytics.orders
            UNION ALL
            SELECT 900 + c.id, c.id, 999999.00, 'pending', c.tenant_id,
                   DATE '2026-01-01'
            FROM analytics.customers c
        expect: unchanged
```

```python
import sys

from agentic_data_contracts.validation import (
    check_sensitivity,
    validate_sensitivity_tables,
)

# CI-time gate: refuses a shadow that reads a table the contract does not
# govern. Pass the adapter's dialect so this parses shadows the same way
# check_sensitivity below will.
problems = validate_sensitivity_tables(
    contract, source.get_metrics(), dialect=adapter.dialect
)

metric = source.get_metric("total_revenue")
report = check_sensitivity(metric, sql, contract=contract, adapter=adapter)
print(report.summary())

# Fails on a violation, on "no verdict possible", and on a query that read
# none of the shadowed tables -- so nothing was checked at all.
if not report.ok:
    sys.exit(1)
```

`check_sensitivity` takes the `MetricDefinition` itself, not a metric name — the same convention as `reconcile_decomposition`. Before anything runs, `sql` goes through the contract's own `Validator` (**step 0**): a policy block (a forbidden table, a missing tenant filter, more than one statement in the string) raises `ValueError`, because an entry point that ran arbitrary SQL past every other check would be a policy bypass. SQL the Validator cannot parse is a different outcome: there is no policy verdict to render on text Layer 1 could not read, so every selected property comes back `unchecked` and nothing at all executes — not even the base query.

**Principal-restricted tables are checked as the caller.** `check_sensitivity` takes `caller_principal` — the same string, zero-arg callable, or `None` that `Validator` and `create_tools` take — and resolves it **once** per call. That one identity is used twice: step 0 validates the query as that caller, and every shadow must read only tables the caller may read (`contract.allowed_table_names_for(caller)`), so a contract-authored shadow can never reach a table the caller is denied — `ValueError` otherwise, even when the caller's own query is allowed. A callable is not re-invoked in between, so it cannot clear the query as one caller and have the shadow governed as another. The default, `None`, is an anonymous caller and fails closed: it is denied every table carrying `allowed_principals`/`blocked_principals`, both in the query and in a shadow. `validate_sensitivity_tables` takes an optional `caller_principal` string too, with a deliberately different default: a CI gate has no caller, so without one it checks shadows structurally against every table the contract declares (`contract.allowed_table_names()`); pass a principal to check against exactly what `check_sensitivity` will enforce for that caller.

The shadow itself is never sent through the Validator; it is contract-authored, like `sql_expression`, and most shadows want the `SELECT *` the Validator would reject. It is constrained a different way instead: its tables must be ones the contract governs. That is checked in two places — at CI time by `validate_sensitivity_tables`, and again at run time inside `check_sensitivity`, which raises `ValueError` the moment a shadow reads an ungoverned table. Both are run-time and CI-time gates, deliberately not a load-time one: `YamlSource` holds no `DataContract` to check a shadow's tables against, so there is nothing to check at load. A shadow sqlglot cannot parse fails closed the same way an unparseable caller query does — its property comes back `unchecked` and nothing executes for it — and `validate_sensitivity_tables` reports it as a problem rather than staying silent about it.

Each property lands in exactly one `status`: `pass`, `violation`, `not_applicable` (the query never references the shadowed table — an outcome, not a failure), or `unchecked` (no verdict was possible — including a *vacuous* test. A base result is vacuous when it has no rows or exactly one all-NULL row — the shape of `SUM` over nothing; a `COUNT` over nothing is `0`, indistinguishable from a real zero, and deliberately is not, so this narrows the gap rather than closing it. Under `expect: changes` a vacuous base is refused before the shadowed query runs, since no answer cannot move; under `expect: unchanged` it is refused only when the shadowed result is identical to it. Any other shadowed result is compared as usual, so a vacuous base that gains or loses a row — and several all-NULL rows that lose one — is a real `violation`). **`report.ok` is the whole CI gate.** It is False on any `violation`; on any `unchecked`, because "no verdict was possible" must not read as a pass; and on a report where **every** property is `not_applicable`. That last case is a query that read none of the shadowed tables, so nothing was checked — and it includes a fully hardcoded answer (`SELECT 10700.00 AS revenue`), the purest form of the defect this feature exists to catch. A run that checked nothing must not read like a run that found nothing; `check_schema_drift` holds itself to the same rule.

The floor is one verdict, not all of them: `not_applicable` beside at least one `pass` does not block, because a metric with properties on several tables legitimately gets `not_applicable` for a query that reads only some of them. When you know no declared property applies to a query, say so with `properties=[]` — it returns an empty report, which is `ok`, and makes the opt-out a visible decision rather than a silent pass. A metric that declares no `sensitivity` properties also returns an empty, `ok` report: nothing was claimed, so nothing failed.

**Determinism is filtered, not proved.** The base query runs `repeats` (default 2) times, and disagreement degrades every property to `unchecked`. Two runs catch most flakiness but not all of it — a `LIMIT` with no `ORDER BY` can agree across both repeats and still not be truly deterministic — so a passing property is evidence of stability, not a proof of it.

**Cost:** the base query runs `repeats` times (default 2), once per call rather than once per property, and only when at least one property applies — a call whose properties are all `not_applicable` executes nothing. Each applicable property then adds at most one execution of its rewritten query. With the default, a metric with four properties costs six executions total, not twelve. A base query that fails — the engine rejects it, or its repeats disagree — is refused once for the whole call, and every property that needed it comes back `unchecked`. That is still not free, which is why this belongs at a promotion gate rather than in an agent's hot path.

**Nothing is written, and no SQL is regenerated.** The shadow is spliced into the caller's own query text as a CTE, at the exact character spans sqlglot finds for the shadowed table — no DDL, no DML, and never a fresh `.sql()` render of a new statement. That is what keeps this working on a dialect sqlglot can parse directly but cannot emit, the same constraint the rest of the library assembles SQL templates around.

**Dialects that parse only after a `SqlNormalizer` rewrite** — Denodo VQL, in this library — are checked too. `check_sensitivity` takes a `sql_normalizer`, and defaults to the adapter when the adapter implements `SqlNormalizer`, the convention `create_tools` follows; `validate_sensitivity_tables` takes the same keyword, with no fallback because it takes no adapter. The normalized text is what gets *parsed*: the query for Layer 1 and to count the target's references, each shadow for governance. The *original* text is what gets edited and executed — the references are located in it by tokenizing, which accepts syntax (VQL's `CONTEXT` clause, for one) that parsing does not — and the edit is then proved by normalizing the result: the edited query must hold no reference to the target, and the final text must parse as one statement. The normalizer must change syntax only; one that changes how the target is named — renaming it, or qualifying it differently from the original — makes the counts disagree, and every such query comes back `unchecked`. On Denodo the rewrite relies on `WITH`, which the VQL grammar supports with several CTEs and no column list; the one detail it leaves unspecified — identifier rules for the `sens_shadow_0` alias — can be confirmed with `WITH sens_shadow_0 AS (SELECT * FROM <some_view>) SELECT COUNT(*) FROM sens_shadow_0`, and fails closed if Denodo refused it.

`lookup_metric` surfaces a declared property's `name`, `description`, and `expect` to the agent — never `shadow.sql`. The shadow is the encoding of the claim, not the claim itself, and putting engine SQL in a tool response would invite the agent to run it directly.

`check_sensitivity` follows the pattern of [`reconcile_decomposition`](#validating-a-verified-examples-corpus) (a declared arithmetic identity, checked against live data) and [`validate_examples`](#validating-a-verified-examples-corpus) (a corpus of SQL, checked for compliance and, separately, correctness): the contract declares a property, the caller supplies execution, the library contributes one verb. A passing property never says the answer is right — only that the query *responded* to an input the contract says it depends on. See [`examples/revenue_agent/check_sensitivity.py`](examples/revenue_agent/check_sensitivity.py) for a runnable, DuckDB-backed demo.

## Custom Prompt Rendering

The system prompt is generated by a `PromptRenderer`. The default `XmlPromptRenderer` produces XML-structured output — XML tags mark section boundaries, and any frontier model reads them:

```python
dc = DataContract.from_yaml("contract.yml")
print(dc.to_system_prompt())  # XML output, works with any frontier model
```

To render the contract differently, implement the `PromptRenderer` protocol:

```python
from agentic_data_contracts import PromptRenderer, DataContract


class MarkdownRenderer:
    def render(self, contract, semantic_source=None):
        tables = "\n".join(f"- {t}" for t in contract.allowed_table_names())
        return f"## {contract.name}\n\nAllowed tables:\n{tables}"


dc = DataContract.from_yaml("contract.yml")
print(dc.to_system_prompt(renderer=MarkdownRenderer()))
```

### Detail thresholds

`XmlPromptRenderer` degrades its own output above three counts, to keep a large
contract from dominating the prompt:

| Above | The prompt loses | The agent recovers it with |
|---|---|---|
| `metric_detail_threshold` (default 20) | per-metric descriptions in a contract without domains; names stay | `lookup_metric("...")` |
| `metric_index_threshold` (default 200 index entries) | metric names, replaced by a count (domains keep `metric_count`) | `list_metrics()` / `lookup_domain("...")` |
| `relationship_detail_threshold` (default 30) | per-relationship `<from>` / `<to>` join keys, replaced by per-table `join_count` | `lookup_relationships(table="...")` |

An index entry is one listing of a metric: a metric in three domains counts
three times. A contract with domains never shows metric descriptions in the
prompt, only names. All three are constructor parameters, and `None` disables
that degradation; leaving `metric_index_threshold` unset follows
`metric_detail_threshold=None`, so "never degrade" keeps every metric name too:

```python
# Render every join key inline, however many there are.
dc.to_system_prompt(
    source, renderer=XmlPromptRenderer(relationship_detail_threshold=None)
)
```

The suppressed content is not small — on a 52-relationship contract the join
keys are roughly 3x the whole `<table_relationships>` fragment. So when either
threshold trips, the renderer logs at `INFO` naming the count, the threshold,
and the parameter that turns it off, and the rendered block says what it
dropped rather than looking complete. Omitting an argument reads the
`METRIC_DETAIL_THRESHOLD` / `METRIC_INDEX_THRESHOLD` /
`RELATIONSHIP_DETAIL_THRESHOLD` class attributes, so a subclass that overrides
them still works.

### Consumer-authored sections (extras)

`YamlSource` interprets five top-level keys — `metrics`, `tables`,
`relationships`, `metric_impacts`, `decomposition_convention` (exported as
`SEMANTIC_KEYS`). Every other
top-level key is carried verbatim as an *extra*: reachable, portable, and
renderable, but never interpreted.

```yaml
# semantic.yml
metrics: []

column_hints:
  - table: analytics.orders
    prefer: order_total
    over: total            # does not exist on this view
    reason: Verified against the warehouse on 2026-03-14.

join_paths:
  - name: leaf_to_root
    description: Traverse the product hierarchy from leaf to root.
    path:
      - {from: dim_leaf, to: dim_mid, "on": mid_id}
      - {from: dim_mid, to: dim_root, "on": root_id}
```

Declare the sections on the contract's `semantic.source`, and load through the
contract, so any `digest` pin on the source is checked too:

```yaml
semantic:
  source:
    type: yaml
    path: ./semantic.yml
    expected_extras: [column_hints, join_paths]  # anything else raises
```

```python
source = contract.load_semantic_source()
prompt = contract.to_system_prompt(
    source,
    renderer=XmlPromptRenderer(extra_sections=["column_hints", "join_paths"]),
)
```

`contract.to_system_prompt(renderer=...)` with no source loads it the same way.

Without `expected_extras`, uninterpreted keys are logged at WARNING and carried
anyway, so no existing contract stops loading. Declare it to turn a typo —
`relationship:` for `relationships:` — into a load-time error instead of a
silently deleted section.

The same rule holds **inside** each list entry, with one deliberate asymmetry: a
key the parser does not read on a `tables:`, `columns:`, `metrics:`,
`decompositions:`, `drill_by:`, `relationships:`, or `metric_impacts:` entry is
warned about by default and raises under `expected_extras`, but is **not**
carried. A top-level key is plausibly a section you authored; a key inside a
`columns:` entry has no addressable home on `Column`, so it is diagnosed and
dropped rather than given a nested-extras shape that would widen the dump format
and move every published digest. The per-entry vocabularies are exported as
`TABLE_KEYS`, `COLUMN_KEYS`, `METRIC_KEYS`, `DECOMPOSITION_KEYS`,
`DRILL_BY_KEYS`, `RELATIONSHIP_KEYS`, `METRIC_IMPACT_KEYS`, and
`DECOMPOSITION_CONVENTION_KEYS` (the one interpreted section that is a mapping
rather than a list of entries).

`nullable` is deliberately **not** part of the column vocabulary, even though
`Column` has the field and `describe_table` emits it. The overlay carries only
descriptions and the field is not serialized, so reading it would store a value
that never reaches a prompt or a digest — the silent drop 0.50.0 removed. Column nullability comes from the adapter, which is the side that knows.

Note that `expected_extras` whitelists *top-level sections only* — naming
`summary` there does not excuse a `summary:` key on a table entry. Declaring
`expected_extras` at all means "fail my build on a key you do not read", and
that promise now holds at every depth.

The contract is the one place to declare the sections: there is no `YamlSource`
call of your own to pass the argument to. (A `YamlSource` you build by hand takes
`expected_extras=` directly, but it is never checked against a pin.)

`expected_extras: []` is strict mode (any uninterpreted key raises); omitting the
key keeps the warn-and-carry default. The setting applies on both load paths —
the external `path` and the frozen `inline` snapshot — so declaring your sections
does not stop working the moment the contract is frozen. It is ignored for `dbt`
and `cube` sources, which have no extras concept.

`expected_extras` is a policy about *reading* the source, not part of what the
agent sees, so it is deliberately excluded from `contract_canonical_bytes`:
adding, changing, or removing it never moves `contract_digest`. The trade is that
it does not travel with a published contract — a consumer rehydrating your frozen
bytes falls back to warn-and-carry and sees the WARNING you silenced. That is the
right way round: the declaration is a lint on *your* authoring, and buying the
consumer's silence with a digest change would invalidate every attestation
pinned to the contract.

The exclusion is scoped to the content-addressed bytes, not to the field, so an
ordinary `model_dump()` still carries it and a local round trip keeps your
declaration. Only what gets published drops it.

Nothing renders unless you name it in `extra_sections`, so a section kept for
internal bookkeeping never reaches a prompt. Naming a section the source does not
carry warns rather than failing quietly. A mapping value replaces the default
YAML-in-a-tag formatter with your own:

```python
XmlPromptRenderer(extra_sections={"join_paths": my_renderer})
```

**Two things to know before you rely on this.**

Extras are part of the contract's identity. They travel through
`freeze_semantic_source()` into `contract_canonical_bytes`, so editing a hint's
prose changes `contract_digest` and invalidates any ARD attestation pinned to it.
That is deliberate — extras are resident prompt text, so they shape agent
behaviour, and a digest that ignored them would verify something different from
what the agent actually saw. It does mean hint prose lives under the same change
discipline as `forbidden_operations`.

Extras are never interpreted. There is no schema validation and no staleness
detection — the `last_reviewed` machinery that flags stale metrics does not apply
here, because applying it would mean reading the content. If your hints need
shape or freshness guarantees, that lint belongs on your side.

## Scaling to Large Organizations

Tested for 200+ tables, 300+ metrics, 50+ relationships across multiple schemas.

| Concern | How it scales |
|---|---|
| **System prompt size** | With domains: compact index (name + summary + count). Without domains: >20 metrics auto-switches to count. >30 relationships: per-table join counts with `lookup_relationships` hint |
| **Relationship lookup** | `lookup_relationships(table=...)` returns joins for a table on demand. With `target_table`, finds shortest multi-hop join path via BFS (up to 3 hops) |
| **Wildcard schemas** | `tables: ["*"]` discovers tables from the database. Resolution is cached — no repeated queries |
| **Metric lookup** | Fuzzy search via `thefuzz` (C++ backed) — sub-millisecond even with 1000+ metrics |
| **SQL validation** | Set-based allowlist check — O(1) per table reference regardless of allowlist size |

## Resource Limits

```yaml
resources:
  cost_limit_usd: 5.00          # max estimated query cost
  max_retries: 3                 # max failed queries (blocks + execution errors) per session
  token_budget: 50000            # max tokens consumed
  max_query_time_seconds: 30     # max wall-clock query time
  max_rows_scanned: 1000000      # max rows an EXPLAIN may estimate
```

`max_query_time_seconds` bounds the query `run_query` executes and the one
`preview_table` issues. It does not bound Layer 2's `EXPLAIN` dry-run, which
runs first. A query over the limit comes back to the agent as a blocked query
with a hint to make it lighter (date filters, a narrower `WHERE`, fewer joins);
in `run_query` it counts against `max_retries`. An adapter implementing
`TimeoutAdapter` (`execute_with_timeout(sql, timeout_seconds)`) cancels the
statement in the database; `DuckDBAdapter` does, via `connection.interrupt()`.
Any other adapter gets a caller-side timeout: the agent is answered on time,
but the statement keeps running until the database finishes it, and
`create_tools` logs a warning at wiring time. Two more reasons to implement it:
after a caller-side timeout the agent's next query can reach the adapter while
the abandoned one still runs, so an adapter over a single non-thread-safe
connection must lock it; and abandoned statements hold worker threads. A
`max_query_time_seconds` of zero or less is rejected at load — omit the field
for no limit. `contract_middleware` wraps a tool that executes its own query,
so it cannot enforce the limit and warns instead. For a server-side engine, set
the engine's own timeout in `execute_with_timeout` — `SET statement_timeout` on
Postgres, `STATEMENT_TIMEOUT_IN_SECONDS` on Snowflake, a job timeout on
BigQuery.

`run_query` and `preview_table` also cap how many rows they fetch, via
`create_tools(max_result_rows=1000)` — see [Row cap](#row-cap) above for the
payload shape. An adapter implementing the optional
`RowLimitAdapter` capability — `execute_limited(sql, max_rows,
timeout_seconds=None)` — fetches at most `max_rows + 1` rows and returns at
most `max_rows`, with `truncated=True` when the extra row existed, so a
many-to-many join never becomes a fully-materialised Python list before it is
cut down. `DuckDBAdapter` implements it with `fetchmany(max_rows + 1)`; a
DB-API adapter can do the same with `cursor.fetchmany(max_rows + 1)`.
`timeout_seconds` is passed only when the adapter is also a `TimeoutAdapter`,
honoured exactly as `execute_with_timeout` honours it; any other adapter gets
`None` and the caller-side deadline described above still applies around the
call. Without `execute_limited`, results are still capped for what the agent
sees, but only after `execute` has fetched every row — `create_tools` logs a
warning once per adapter class, naming it and saying that implementing
`execute_limited` bounds memory. `execute_limited` does not call `execute`, so
a subclass that overrides `execute` alone — a `DuckDBAdapter` subclass
rewriting SQL (a Denodo stand-in stripping VQL's `CONTEXT` clause, say), or
auditing every statement — would be bypassed by it. `create_tools` therefore
uses `execute_limited` only when it is defined at or below the class that
defines `execute` in the adapter's MRO. Otherwise it calls `execute`, so the
override keeps applying, and caps the result afterwards — results are capped
but memory is not bounded — and logs a warning once per adapter class saying
so. Override `execute_limited` too to bound memory.

A runaway query can exhaust memory as well as time, and the row cap above
bounds only what reaches the agent, not what the engine builds while running
the query. `DuckDBAdapter(database, memory_limit="512MB")` caps the engine
itself: a query that exceeds it raises DuckDB's out-of-memory error, which
reaches the agent as a query error like any other, and the connection stays
usable for the next query. The constructor runs `SET memory_limit = ?` after
`connect` rather than `duckdb.connect(config=...)`, because two in-process
connections to the same file with different `config` raise. Both limits are
needed for different things: `memory_limit` bounds the engine, the row cap
bounds the Python objects built from its results. Left unset (the default),
DuckDB uses its own default of 80% of RAM.

An open `DuckDBAdapter` also holds native threads (about 50 per connection from
DuckDB 2.0) and, for a file database, the file's lock, until it is closed. A
process that builds many adapters should close each one: `adapter.close()`,
or `with DuckDBAdapter(path) as adapter:`. `close()` takes the adapter's lock,
so it waits for a query another thread is running; from async code, call it
as `await asyncio.to_thread(adapter.close)` so that wait does not block the
event loop.

`token_budget` is the one limit this library cannot measure on its own — the
tokens are spent by the *model* between tool calls. It is fed from the host
framework's own counter, which the **Pydantic AI** adapter (`ctx.usage`) and
both **LangChain** paths read — `create_langchain_tools` and
`ContractMiddleware` alike, each from the run's own message history. The
remaining paths (`contract_middleware` and the Claude Agent SDK) receive an
`args` dict and nothing else; they warn at wiring time if your contract declares
a budget, so an inert budget is never silent.

With LangChain you no longer need the middleware just to make a budget bind.
Wiring both is still fine — they derive the same per-conversation key from the
same run, so usage is counted once, not twice — but **share one session between
them** if you do. Each otherwise builds its own, and a split pair enforces
against one while reporting `tokens_remaining` from the other:

```python
from agentic_data_contracts.core.session import ContractSession

session = ContractSession(dc)
tools = create_langchain_tools(
    dc, adapter=adapter, session=session, apply_middleware=False
)
middleware = ContractMiddleware(dc, adapter=adapter, session=session)
```

To enforce it elsewhere, feed the session yourself:

```python
session.observe_tokens(my_client.cumulative_tokens, scope="my-run-id")
```

Two limits worth knowing. Usage is observed just before the limit check, so a
budget the current turn has already blown stops *that* call — but an agent that
exhausts its budget and then stops calling tools is never interrupted, because
nothing runs to check. And a sub-agent or subgraph inherits its parent's
`thread_id`, so its own usage is under-counted rather than added; the budget
binds on the parent's spend.

**On Pydantic AI the budget is enforced properly**, by letting the framework
check it on every model request — which never needs a tool call to happen:

```python
from agentic_data_contracts import contract_run_kwargs

result = await agent.run(
    prompt,
    deps=ContractDeps(session=session),
    **contract_run_kwargs(dc, session),  # -> usage= and usage_limits=
)
```

That returns both halves together because they are only correct together: one
`RunUsage` carried across every turn for this session, plus the contract's
budget as a flat ceiling. Pydantic AI's own counter then sees *every* request,
including the answer generation the tools never observe, so nothing has to be
estimated. Two things follow, both measured on a 500-token budget:

- **True spend settles rather than growing.** 600 against a 500-token budget,
  and *flat* however many turns run. Deriving each run's allowance from the
  session's own tally instead is linear in turns — 1100 at 6 turns, 1700 at 12,
  2500 at 20 — because that tally never sees what a run spends after its last
  tool call.
- **A refused turn costs nothing**, because the check runs *before* the request
  is issued.

`max_retries` is deliberately **not** mapped onto `request_limit`: ours counts
failed queries, theirs counts LLM calls.

Keep catching `ContractSessionLimitError` alongside
`pydantic_ai.exceptions.UsageLimitExceeded` — the session still enforces
`max_retries`, `cost_limit_usd` and `max_duration_seconds`, and can be fed from
outside the run. `pydantic_ai.exceptions.UnexpectedModelBehavior` is reachable
too, from Pydantic AI's own retries (see the Pydantic AI section above).
Sequential turns only: one counter per session is shared mutable state.

## Optional Dependencies

| Extra | Package | Purpose |
|-------|---------|---------|
| `duckdb` | `duckdb>=1.1.1` | DuckDB adapter (the one adapter that ships) |
| `bigquery` | `google-cloud-bigquery>=3.7.0` | Driver only — for a `DatabaseAdapter` you write |
| `snowflake` | `snowflake-connector-python>=3.14.1` | Driver only — for a `DatabaseAdapter` you write |
| `postgres` | `psycopg2-binary>=2.9.10` | Driver only — for a `DatabaseAdapter` you write |
| `agent-sdk` | `claude-agent-sdk>=0.2.96`, `mcp>=1.23.0` | Claude Agent SDK integration |
| `langchain` | `langchain-core>=1.3.3`, `langchain>=1.2.17`, `langgraph>=1.1.10` | LangChain / deepagents integration |
| `pydantic-ai` | `pydantic-ai-slim[anthropic]>=2.16.0` | Pydantic AI integration |
| `agent-contracts` | `ai-agent-contracts>=0.3.1` | ai-agent-contracts bridge |

## Optional: Formal Governance with ai-agent-contracts

The library works standalone with lightweight enforcement. Install [`ai-agent-contracts`](https://pypi.org/project/ai-agent-contracts/) to upgrade to the formal governance framework:

```bash
pip install "agentic-data-contracts[agent-contracts]"
```

```python
from agentic_data_contracts.bridge.compiler import compile_to_contract

contract = compile_to_contract(dc)  # YAML → formal 7-tuple Contract
```

**What you get with the bridge:**

| Concern | Standalone | With ai-agent-contracts |
|---|---|---|
| Resource tracking | Manual counters | Formal `ResourceConstraints` with auto-enforcement |
| Rule violations | Exception + retry | `TerminationCondition` with contract state machine |
| Success evaluation | Log-based | Weighted `SuccessCriterion` scoring, LLM judge support |
| Contract lifecycle | None | `DRAFTED → ACTIVE → FULFILLED / VIOLATED / TERMINATED` |
| Framework support | Claude Agent SDK, LangChain, Pydantic AI | + LiteLLM, LangGraph, Google ADK |
| Multi-agent | Single agent | Coordination patterns (sequential, parallel, hierarchical) |

**When to use it:** formal audit trails, success scoring, multi-agent coordination, or integration with non-Claude agent frameworks.

## Examples

Three end-to-end working examples, each demonstrating a different governance archetype. All three run in demo mode without the Claude Agent SDK installed — DuckDB is used for the sample data and the tools are exercised directly.

| Example | Archetype | Governance patterns it teaches |
|---|---|---|
| [`examples/revenue_agent/`](examples/revenue_agent/) | Finance / lagging KPIs / audit-strict | Tenant isolation, `hypothesized` impact edges, north-star metric tier, undefined-metric policy recipe, **the full extras loop** — `column_hints` + `join_paths` in `semantic.yml`, `expected_extras` in `contract.yml`, `XmlPromptRenderer(extra_sections=...)` in the agent, and a live typo-refusal |
| [`examples/growth_agent/`](examples/growth_agent/) | Experimentation / leading indicators | `verified` / `correlated` / `hypothesized` metric impacts with real-ish A/B evidence, time-bounded events rule, `log`-level PII audit invisible to the agent, stale-review detection, **`preferred: true` on the canonical `events.user_id → users.id` join** (alongside a non-preferred `events.referrer_user_id → users.id` for referral-mechanics questions) |
| [`examples/ops_agent/`](examples/ops_agent/) | SRE reliability / real-time dashboards | `blocked_columns` for PII, two `log`-level audit rules (governance trail), `require_limit` + `max_joins` caps, **negative-direction** metric impact (DORA pattern), aggressive resource limits, **`blocked_principals` on `sre.deploys`** (try `--caller intern@co.com` to see a per-table principal denial) |

Run any of them:

```bash
uv run python examples/revenue_agent/agent.py "What was Q1 revenue by region?"
uv run python examples/growth_agent/agent.py  "Which onboarding variant lifted activation?"
uv run python examples/ops_agent/agent.py     "What's our MTTR by severity this week?"
```

Each example directory contains four files:
- `contract.yml` — governance rules, allowed tables, resource limits
- `semantic.yml` — metrics, relationships, metric impacts (and, in `revenue_agent`, `tables:` with per-table and per-column descriptions)
- `setup_db.py` — sample DuckDB data (auto-created on first run)
- `agent.py` — runnable demo with a Claude Agent SDK path plus a fallback that exercises the tools directly

`revenue_agent` additionally ships a **verified-examples validation** demo — `verified_examples.yml` (an external corpus) and `verify_examples.py`, which re-checks it against the contract with a live DuckDB EXPLAIN (valid, static violations, a schema-drift catch only the dry-run finds, and the same SQL diverging by principal):

```bash
uv run python examples/revenue_agent/verify_examples.py
```

…and a **schema-drift preflight** — `check_drift.py`, which reconciles the contract's declared tables and columns against the live warehouse ([above](#checking-declarations-against-the-live-schema)). It prints the clean report, then the same check against two deliberately stale declarations, then the `note` an agent would receive — because a check you have never watched fail tells you nothing:

```bash
uv run python examples/revenue_agent/check_drift.py
```

The two checks answer different questions: a live `EXPLAIN` catches a renamed column the moment some SQL references it, while a column that is *declared and never queried* goes stale in silence, and only the drift preflight sees it.

…and an **agent-conformance** demo — `evaluate_conformance.py`, the third pass over the same corpus ([above](#evaluating-agent-conformance)), driven by a scripted stand-in agent so it needs no API key and no network:

```bash
uv run python examples/revenue_agent/evaluate_conformance.py
```

Reading all three gives you a complete tour of the library's design space: different enforcement levels (`block` / `warn` / `log`), different impact confidences and directions, and resource profiles tuned for very different user-latency expectations.

All three `agent.py` files also carry the [`data`-plugin skills overlay](#layer-anthropics-data-plugin-on-top-governed-analyst-skills) behind an opt-in `DATA_PLUGIN_PATH` env var (off by default, so the examples run with zero external setup):

```bash
git clone https://github.com/anthropics/knowledge-work-plugins /tmp/kwp
DATA_PLUGIN_PATH=/tmp/kwp/data \
    uv run python examples/growth_agent/agent.py "Which onboarding variant lifted activation?"
```

## FAQ

**Do I need `ai-agent-contracts`?** No. The library works standalone with lightweight enforcement (session counters, cost/retry/token budgets). Install [`ai-agent-contracts`](#optional-formal-governance-with-ai-agent-contracts) only if you want the formal 7-tuple contract, weighted success scoring, or multi-agent coordination.

**Which databases are supported?** Any, via the `DatabaseAdapter` protocol. A **DuckDB** adapter ships in the box; the `bigquery`, `snowflake`, and `postgres` [extras](#optional-dependencies) install the driver only, so you implement the (small) adapter against your warehouse's client. Layer 1 validation (static SQL analysis) runs even with no adapter configured; a database adapter adds the EXPLAIN dry-run and query execution.

**Does it execute my SQL?** Only `run_query` does, and only after validation passes (plus an optional EXPLAIN dry-run). `inspect_query` validates without executing, and forbidden operations (DELETE/DROP/UPDATE/…) are blocked before they ever reach the database.

**Do I have to use dbt or Cube?** No. Author metrics inline in a `semantic.yml` with `YamlSource`. dbt (`manifest.json`), Cube, and Apache Ossie are supported if you already have them — the agent-facing behavior is identical regardless of source.

**How does this compare to WrenAI?** [WrenAI](https://github.com/Canner/WrenAI) is a governed text-to-SQL *engine*: you model your data in its MDL semantic layer, and its Apache DataFusion-based engine plans each agent query against that model, dry-plan validates it, and executes it across its supported sources. This library has no engine. It checks the SQL the agent writes against a YAML contract, then passes the query to your own database through a `DatabaseAdapter` as written, and it reads metric definitions from the semantic source you already maintain (dbt, Cube, Apache Ossie, or inline YAML). Pick Wren if you want one engine to own both modelling and execution; pick this library if your warehouse and semantic layer stay as they are and you need governance in front of them. One licensing difference: per-caller table and column rules ([`caller_principal`](#per-caller-access-control-optional)) are part of this MIT library, while Wren lists row- and column-level security as a commercial feature.

**Does it work without the Claude Agent SDK?** Yes. The tools are plain async functions usable from LangChain/deepagents, Pydantic AI, or directly; the example agents fall back to a no-SDK demo mode.

**Is it production-ready?** It's pre-1.0 and actively evolving. Every breaking change is documented in [`CHANGELOG.md`](CHANGELOG.md) with migration notes.

## Architecture

See [`docs/architecture.md`](docs/architecture.md) for the full design spec covering the layered architecture, YAML schema, validation pipeline, tool design, semantic sources, database adapters, and the optional `ai-agent-contracts` bridge.

## License

MIT
