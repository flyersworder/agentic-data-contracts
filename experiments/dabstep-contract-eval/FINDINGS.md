# DABStep contract-context eval — findings

**Four independent runs of the same four-arm ablation, on four models
spanning a wide capability range.** Shared across all: **contract digest**
`sha256:e438ecf7…`, **hollow digest** `sha256:c46a767d…` (but see the note on
digest stamping under [Operational findings](#operational-findings) — every
row of runs A–C, arm D included, carries the *real* contract's digest; run D
stamps the hollow digest correctly) · **golds**
`a4388e9ee823` (401/450 tasks) · **scorer** DABStep's own, vendored at
`d4431c2e` · `reasoning_effort=medium`.

| run | model | rows | scoreable | cost | raw | traces |
|---|---|---:|---:|---:|---|---|
| **A** | `z-ai/glm-5.3-flash` (`z-ai` fp8) | 1,604 | 401/401 tasks | $3.26 | `results/glm-full.jsonl` | `traces/glm-full/` |
| **B** | `deepseek/deepseek-v4-flash-0731` (`baidu` fp8) | 1,604 | **279/401 tasks** | $6.32 | `results/dsflash-full.jsonl` | `traces/dsflash-full/` |
| **C** | `openai/gpt-5.6-sol` (`openai`) | 1,604 | 401/401 tasks | $72.36 | `results/sol-full.jsonl` | `traces/sol-full/` |
| **D** | `claudesonnet5` (Claude Sonnet 5, Bedrock EU via an enterprise LiteLLM gateway) | 1,604 | 401/401 tasks | $164.75 | `results/sonnet5-full.jsonl` | `traces/sonnet5-full/` |

Run A at commit `6836139` (arms A–C) / `d75d269` (arm D); run B at `4d230fa`;
run C at `04bee43`; run D at `b55c932`.

A fifth file, `results/glm-all450.jsonl`, is **not** a fifth arm-comparison
run and is absent from every table above: it is the contract arm alone over
all 450 tasks, built for the leaderboard submission — where it was
submitted on 2026-09-04 and scored **51.9% hard / 70.8% easy / 54.9%
overall** against the official golds (see [the leaderboard
submission](#the-leaderboard-submissions-the-headline-contrast-graded-externally)).
It doubles as this experiment's only near-replicate — see [Run
E](#run-e-a-near-replicate-and-the-flip-rate-at-temperature-0).

Temperature is held at 0 on runs A and B. **Runs C and D do not hold it**:
`gpt-5.6-sol` reports `supports_temperature=False`, so the sampling parameter
is not accepted and run C is at the provider's default; the Bedrock-fronted
gateway behind run D rejects `temperature` at anything but 1 and rejects
`seed` outright (both HTTP 400), so run D has neither determinism control
(see `README.md`, *the enterprise gateway route*). Reasoning effort is
`medium` on all four — on run D as `anthropic_effort=medium` with adaptive
thinking, a translation of the same scale rather than an invented setting —
but that is a nominal setting and not an equated one: sol spends 957 reasoning
tokens per row and Sonnet 5 between 2,000 and 3,500, against glm's and
deepseek's far larger appetites.

Run B lost 122 of 401 tasks to provider rate-limiting partway through and is
reported on its 279-task complete-case set throughout. That truncation is
itself a finding — see [Operational findings](#operational-findings). It cost
power, not validity: the loss is near-uniform across arms (28–30% of rows
each) and clusters in time rather than by task or arm.

## Headline

**`contract` wins on all four models, by a wide and significant margin.**

Run A — `glm-5.3-flash`, all 401 tasks:

| Arm | tools | knowledge | overall | **hard (n=332)** | easy (n=69) | cost |
|---|:-:|:-:|---:|---:|---:|---:|
| **contract** | governed | contract | **232/401 (57.9%)** | **183 (55.1%)** | 49 (71.0%) | **$0.67** |
| manual_prompt | raw SQL | manual in prompt | 127/401 (31.7%) | 76 (22.9%) | 51 (73.9%) | $0.97 |
| **contract_hollow** | **governed** | **none** | 106/401 (26.4%) | **64 (19.3%)** | 42 (60.9%) | $0.85 |
| schema_only | raw SQL | none | 91/401 (22.7%) | 46 (13.9%) | 45 (65.2%) | $0.76 |

Run B — `deepseek-v4-flash`, the 279 tasks scoreable in all four arms:

| Arm | tools | knowledge | overall | **hard (n=226)** | easy (n=53) | cost |
|---|:-:|:-:|---:|---:|---:|---:|
| **contract** | governed | contract | **171/279 (61.3%)** | **128 (56.6%)** | 43 (81.1%) | **$1.05** |
| manual_prompt | raw SQL | manual in prompt | 145/279 (52.0%) | 97 (42.9%) | 48 (90.6%) | $1.69 |
| schema_only | raw SQL | none | 92/279 (33.0%) | 51 (22.6%) | 41 (77.4%) | $1.79 |
| **contract_hollow** | **governed** | **none** | 88/279 (31.5%) | **51 (22.6%)** | 37 (69.8%) | $1.52 |

Run C — `gpt-5.6-sol`, all 401 tasks:

| Arm | tools | knowledge | overall | **hard (n=332)** | easy (n=69) | cost |
|---|:-:|:-:|---:|---:|---:|---:|
| **contract** | governed | contract | **316/401 (78.8%)** | **257 (77.4%)** | 59 (85.5%) | $21.32 |
| manual_prompt | raw SQL | manual in prompt | 232/401 (57.9%) | 167 (50.3%) | 65 (94.2%) | **$14.42** |
| **contract_hollow** | **governed** | **none** | 223/401 (55.6%) | **170 (51.2%)** | 53 (76.8%) | $22.09 |
| schema_only | raw SQL | none | 176/401 (43.9%) | 123 (37.0%) | 53 (76.8%) | $14.52 |

Run D — Claude Sonnet 5, all 401 tasks:

| Arm | tools | knowledge | overall | **hard (n=332)** | easy (n=69) | cost |
|---|:-:|:-:|---:|---:|---:|---:|
| **contract** | governed | contract | **279/401 (69.6%)** | **227 (68.4%)** | 52 (75.4%) | $37.97 |
| **contract_hollow** | **governed** | **none** | 178/401 (44.4%) | **126 (38.0%)** | 52 (75.4%) | $46.08 |
| manual_prompt | raw SQL | manual in prompt | 141/401 (35.2%) | 79 (23.8%) | 62 (89.9%) | $43.89 |
| schema_only | raw SQL | none | 128/401 (31.9%) | 76 (22.9%) | 52 (75.4%) | **$36.80** |

Every pairwise paired McNemar — same tasks, same model, same scorer. `a_only`
is tasks the left arm alone got right; `b_only` the right arm alone:

| comparison | glm-5.3-flash (n=401) | deepseek-v4-flash (n=279) | gpt-5.6-sol (n=401) | claudesonnet5 (n=401) |
|---|---|---|---|---|
| schema_only vs **contract** | p=3e-31 · 14 / **155** | p=2e-15 · 14 / **93** | p=5e-32 · 12 / **152** | p=1e-35 · 11 / **162** |
| manual_prompt vs **contract** | p=2e-17 · 29 / **134** | p=**0.0067** · 30 / **56** | p=2e-17 · 12 / **96** | p=5e-27 · 22 / **160** |
| contract_hollow vs **contract** | p=9e-24 · 23 / **149** | p=8e-17 · 13 / **96** | p=2e-17 · 18 / **111** | p=2e-17 · 25 / **126** |
| schema_only vs manual_prompt | p=7e-06 · 14 / 50 | p=2e-12 · 5 / 58 | p=2e-08 · 22 / 78 | **p=0.066** · 15 / 28 |
| manual_prompt vs contract_hollow | p=0.033 · 55 / 34 | p=4e-13 · 63 / 6 | p=0.44 · 58 / 49 | p=1e-04 · 27 / **64** |
| **schema_only vs contract_hollow** | **p=0.058** · 20 / 35 | **p=0.61** · 19 / 15 | **p=4e-07** · 20 / **67** | **p=9e-09** · 14 / **64** |

The last row is the one that carries the ablation, and runs C and D change
what it says: the scaffolding step that was invisible on the two flash-tier
models is p=4e-07 and p=9e-09 on the two stronger ones. It is discussed next.
Run D's fourth row is its own surprise — the manual pasted into the prompt is
not distinguishable from a bare schema on Sonnet 5 — and is taken up under
[the hard tasks](#the-result-is-entirely-in-the-hard-tasks).

## The ablation is the result

`contract_hollow` is arm C with its knowledge removed and everything else
held fixed: the same nine governed tools, the same procedural instruction
(*"Look up the domain and the metrics that apply before writing SQL, and
validate every query with inspect_query"*), the same allowed tables,
forbidden operations and rules. It exists because arm C otherwise differs
from the baselines in three ways at once, and "you also gave it tools and
told it to look things up" is the first objection any reader will raise.

On hard tasks, the gain splits into a scaffolding step and a content step:

```
                        glm-5.3-flash      deepseek-v4-flash      claudesonnet5         gpt-5.6-sol
schema_only                 13.9%              22.6%                 22.9%                 37.0%
  + tools and procedure  →  19.3% (+5.4)       22.6% (+0.0)          38.0% (+15.1)         51.2% (+14.2)  ← contract_hollow
  + contract knowledge   →  55.1% (+35.8)      56.6% (+34.0)         68.4% (+30.4)         77.4% (+26.2)  ← contract
```

**The content step is the larger of the two on every model. The scaffolding
step is model-dependent: absent on one model, decisive on two.**

This reverses a claim held through two runs of this experiment. With runs A
and B alone the scaffolding step did not survive a significance test, and this
document said so — "not distinguishable from zero", "the content is the whole
effect". Run C falsifies that, and run D replicates the falsification on a
fourth model family. Paired McNemar on `contract_hollow` vs `schema_only`, all
401 tasks:

| | Δ hard | discordant | p |
|---|---:|---:|---:|
| glm-5.3-flash | +5.4 pp | 55 (20 / 35) | 0.058 |
| deepseek-v4-flash | +0.0 pp | 34 (19 / 15) | 0.61 |
| **gpt-5.6-sol** | **+14.2 pp** | **87 (20 / 67)** | **4×10⁻⁷** |
| **claudesonnet5** | **+15.1 pp** | **78 (14 / 64)** | **9×10⁻⁹** |

Three of four models favour the scaffolding and one is flat; none favours the
bare schema. On glm the hard-task slice alone is already p=0.015 (16 / 34) —
the p=0.058 above is the all-401 test, which the easy tasks dilute. So the
honest summary is not "scaffolding does nothing" but **"scaffolding does
something on three of four models, and always less than the content does."**

> **Revised (2026-10-21).** The k=3 panels do not bear this out on gpt-6-sol.
> Its hollow arm is 7.1 points *below* the bare schema (26 tasks to 70). On
> Qwen 3.8 the two are level or the hollow arm is behind, by scoring view.
> The scaffolding step's sign varies by model; the content step dominates
> on every one. See *The k=3 panels: content and scaffolding*.

What survives unchanged is the part the fourth arm was built for. The
deflationary reading of arm C — that the contract helps by narrowing the
tables in view, imposing a procedure, or making the agent slow down rather
than by what it says — predicts that arm D should capture most of the gain.
It does not, on any model: the content step is 1.8× the scaffolding step on
sol, 2.0× on Sonnet 5, and unboundedly larger on the other two. **Arm D is no longer a null result;
it is a smaller effect that the content dominates everywhere.**

**Tooling is not a substitute for content.** On glm, `contract_hollow`
(19.3% hard) scores *below* `manual_prompt` (22.9%); on deepseek the gap is
wider (22.6% vs 42.9%, p=4e-13). On sol the two are statistically
indistinguishable (51.2% vs 50.3%, p=0.44) — empty governed tools finally buy
as much as the whole manual pasted into the prompt, but no more, and both
remain far below the contract's 77.4%. On Sonnet 5 the ordering flips: empty
governed tools (38.0%) beat the whole manual in the prompt (23.8%) by 14
points, p=1×10⁻⁴ (27 / 64) — the first model on which scaffolding alone
outperforms possession of the knowledge as prose. Both still sit 30–45 points
below the contract.

**The empty tools actively cost something.** On glm it is the most expensive
arm per correct answer — $0.85 for 106 correct against contract's $0.67 for
232 — and burns the most reasoning of any arm (543,565 tokens against
contract's 154,247). The mechanism is visible in the transcripts: the model
calls `lookup_domain`, is told *"No documentation is available for this
domain"*, and searches harder. On deepseek it makes the most tool calls of
any arm (6,375, against contract's 4,155) for the fewest correct answers.
On Sonnet 5 it is the most expensive arm outright ($46.08), makes the most
tool calls (6,494), burns the most reasoning (1,411,378 tokens, 1.7× the
contract arm's) and forces 27 answers. This is also the check that the
control did what it claims — see below.

### The control is verified, not assumed

`contract_hollow` is *derived* from the frozen contract by `dce/hollow.py`
rather than hand-authored, so the difference between the two artifacts is
exactly the diff: every field the generator does not touch is identical.
Emptied are domain prose, metric descriptions, `sql_expression` (the fee
formula lives there), and column and relationship descriptions. Kept are
names, structure, types, table allow-lists, forbidden operations, rules, and
the identical nine-tool surface.

`tests/test_hollow.py` asserts both halves, including the pair that makes the
knowledge check meaningful: **no 6-gram of `manual.md` survives into the
hollow contract, and the real contract does share 6-grams with it** — so the
check is known to bite rather than merely to pass.

The transcripts confirm it end to end: on glm, arm D calls `lookup_domain` on
**272 of 401 tasks** and receives the empty placeholder **282 times**; on sol
it calls it on **401 of 401 tasks**, 804 times; on Sonnet 5 on **338 of 401
tasks**, 392 times, plus `lookup_metric` — every metric emptied — 1,620 times. The tool surface was
exercised; there was simply nothing behind it. That sol both exercises the
scaffolding hardest and gains the most from it is consistent with the
scaffolding step being real there.

Prompt length is deliberately not held constant (1,984 vs 2,475 chars).
Padding with filler would swap one confound for another — text that reads as
content but carries none. The variable under test is knowledge, not tokens.

## The k=3 panels: content and scaffolding

Runs A-D ran once each. The two gateway panels repeat the four arms three
times, on 401 tasks:
- gpt-6-sol: panel commit `0b2c79c`, Responses route;
- qwen3.8-27b: panel commit `18e0797`.

They are the main decomposition. Runs A-D supply breadth across four more
models. `analysis/panel_decomposition.py` prints every number here. Each
task scores 0-3 over the repeats, and the sign tests are two-sided with
ties dropped. Official verdicts are first; the end-to-end view differs
only on Qwen (*Knowledge or delivery, on a weaker model*).

| model, view | schema_only | contract_hollow | manual_prompt | contract |
|---|---:|---:|---:|---:|
| gpt-6-sol, all 401 | 44.5% | 37.4% | 65.1% | 81.0% |
| gpt-6-sol, hard 332 | 38.0% | 29.4% | 59.5% | 79.4% |
| Qwen 3.8, official, all | 24.4% | 20.0% | 30.6% | 49.7% |
| Qwen 3.8, end-to-end, all | 28.4% | 28.6% | 47.3% | 66.8% |
| Qwen 3.8, end-to-end, hard | 18.4% | 18.6% | 39.2% | 62.3% |

**The content step is large and certain on both models.** `contract`
against `contract_hollow`:
- gpt-6-sol: +43.6 points, 219 tasks to 15 (p = 1e-47);
- Qwen: +29.7 points official and +38.2 end-to-end, 200 tasks to 17 and
  200 to 11.

**The scaffolding step is not positive on either model.**
`contract_hollow` against `schema_only`:
- gpt-6-sol: -7.1 points, 26 tasks to 70 (p = 8e-6), and -8.5 on the hard
  tasks. The deficit is significant in every repeat (McNemar 11/37, 18/44,
  13/46).
- Qwen, official: -4.3 points, 18 tasks to 44 (p = 0.001).
- Qwen, end-to-end: +0.2, 31 to 25 (p = 0.5).

The governed tools with nothing behind them cost gpt-6-sol accuracy. So the
k=1 summary above, "scaffolding does something on three of four models
... none favours the bare schema", does not survive repetition on gpt-6-sol.
gpt-5.6-sol at k=1 gained 14.2 points from it; gpt-6-sol at k=3 loses 7.1.
These are different models, so this is no direct contradiction of run C.
But the sign of the scaffolding step varies by model. What every run agrees
on is that the content step dominates.

The manual pasted into the prompt beats the bare schema on both models:
- gpt-6-sol: +20.6 points, 124 tasks to 28;
- Qwen: +6.2 official and +18.9 end-to-end.

The contract beats the manual by 16.0 points on gpt-6-sol and 19.1-19.5
on Qwen. That lead is what *Knowledge or delivery?* below takes apart.

The scorer's blindness to sign (*The scorer ignores sign*, under
Operational findings) touches Qwen's baseline arms most. Re-graded with the
sign enforced:
- Qwen's scaffolding step is -3.4 points official (p = 0.012);
- end-to-end it is +1.2 (p = 0.053), and +1.4 on the hard tasks
  (p = 0.033).

So on Qwen it is small in either direction, and its sign depends on the
scoring view. gpt-6-sol's panel has no affected rows.

The repeats vary, even on Qwen at temperature 0 with seed 0. Between any
two repeats, 12.5-14.2% of Qwen's task-arm verdicts change, against
8.3-9.7% on gpt-6-sol and 11.7-12.0% on gpt-6-luna (experiment 5). Serving
is not deterministic, so three repeats measure variance on every model.

## The result is entirely in the hard tasks

On easy tasks the four arms are within noise of each other on all four runs
(glm 61–74%, deepseek 70–91%, sol 77–94%, Sonnet 5 75–90%, overlapping
intervals throughout) and the contract arm is not even the best of them —
`manual_prompt` leads on easy tasks in every run. The contract does nothing
for questions that need no domain knowledge, which is what it should do. Every
bit of the effect is in the hard split.

On run D the easy-split lead is the largest anywhere: `manual_prompt` 62/69
against exactly 52/69 for each of the other three arms, and it is an
interaction rather than noise — 13 easy tasks `manual_prompt` alone gets right
against 3 the contract arm alone gets right. Four of the 13 are the
vocabulary-leak tasks the transcript check below identifies (questions such
as *which boolean factors appear in the fee table*, whose answer is a phrase
printed verbatim in `manual.md` and in no other arm's context); the rest are
a mix of prose answers the scorer cannot parse (*"No fraudulent disputes among
POS transactions"* for a gold of `0.0`) and ordinary near-misses. None of it
is fee semantics, and none of it survives into the hard split, where the same
arm is last.

**`manual_prompt` reproduces the published leaderboard band, which is the
validity check that licenses the comparison at all.** Credible named
baselines sit at ~20–26% hard (Google simple_baseline 26%, Adyen GPT-5.4
22.2%, HF Claude 4 Sonnet 19.8%). Our reimplementation of that same approach
— DABStep's `manual.md` verbatim in the prompt — lands at **22.9%** on glm,
a flash-tier model weaker than any of those. The harness measures what the
leaderboard measures. Run D supplies the same check on a second model family:
Sonnet 5 with the manual in its prompt lands at **23.8%** hard, against the
leaderboard's 19.8% for Claude 4 Sonnet under the same approach.

The gold audit tightens that second check rather than loosening it. Our 23.8%
is graded against reconstructed golds and their 19.8% officially, and Sonnet
5's `manual_prompt` is the most leniency-exposed cell anywhere in these runs
(40.5%, see [Is the leniency
arm-neutral?](#is-the-leniency-arm-neutral-not-quite-and-not-in-one-direction)).
Correcting it gives **18.2%** — moving us from 4.0 pp above the comparator to
1.6 pp below it, with both sides then graded on something closer to the same
footing. Part of the original overshoot was our own leniency. That 40.5% also
makes this the least safe extrapolation in the analysis, applying a rate
measured on glm's contract arm to the arm and model furthest from it; read
18.2% as a direction, not a second measurement. Run A's corrected
`manual_prompt`, 20.3%, stays inside the 20–26% band.

On deepseek the same arm reaches **42.9%**, well above the published band.
That is a statement about the model, not the harness: `deepseek-v4-flash` is
simply stronger at this benchmark than the named baselines, and its
bare-schema floor (22.6% hard) already sits where their manual-in-prompt
results do. The harness is identical between the two runs.

**On Sonnet 5 the manual in the prompt does nothing on hard tasks.**
`manual_prompt` scores 79/332 against `schema_only`'s 76/332 — paired McNemar
on the hard split p=0.72, 17 discordant pairs one way and 14 the other. The
same 24,177 characters of prose that lift glm by 9 points and deepseek by 20
lift Sonnet 5 by less than one; the contract carrying the same knowledge lifts
it by 45.5. This is the sharpest instance in any run of the delivery result:
possession of the rule is identical in the two arms and the outcome differs by
a factor of three. The behavioural check below does not sharpen this: Sonnet
5's `manual_prompt` writes all six of the contract's load-bearing clauses on
45% of the tasks that need them (`schema_only` 25%, contract 75%), so the prose
moves the SQL further than it moves the score.

## The contract's advantage does not shrink monotonically with capability

Ordered by how much the model can do with a bare schema:

| | schema_only (hard) | manual_prompt (hard) | contract (hard) | **contract − manual_prompt** |
|---|---:|---:|---:|---:|
| glm-5.3-flash | 13.9% | 22.9% | 55.1% | **+32.2 pp** |
| deepseek-v4-flash | 22.6% | 42.9% | 56.6% | **+13.7 pp** |
| claudesonnet5 | 22.9% | 23.8% | 68.4% | **+44.6 pp** |
| gpt-5.6-sol | 37.0% | 50.3% | 77.4% | **+27.1 pp** |

**With two models this looked like a clean interaction — the contract's
advantage shrinking as models strengthen, +32.2 → +13.7. The third model
breaks it: +27.1. The fourth breaks it again, in the other direction: +44.6,
the largest margin of all, on a model whose bare-schema score ties
deepseek's.** Whatever governs the size of the contract's advantage
over a hand-written prompt, it is not a monotone function of base capability,
and a two-point trend was not evidence for one. This document previously
reported that trend as a finding; it should not have.

Run C does settle the older question, though, and decisively against the
reading this document leaned toward. The two candidate explanations of the
55.1%/56.6% coincidence were:

1. **Structured context substitutes for model capability**, so the gap keeps
   shrinking with a stronger model.
2. **The contract arm sits at a ceiling this benchmark imposes**, pinned near
   56% while `manual_prompt` converges on it.

Reading 2 predicted `contract` stays near 56% on a frontier model. It reached
**77.4%**. The near-identical 55.1%/56.6% was a coincidence after all, and
**there is no benchmark ceiling at 56%.** Reading 1's specific prediction — a
monotonically shrinking gap — is also refuted by the +27.1. Both simple
stories are wrong, and four points are not enough to replace them with a
third.

What run D adds is that the margin is not a function of the bare-schema score
at all. Sonnet 5 and deepseek-v4-flash start within 0.3 pp of each other on a
bare schema (22.9% vs 22.6%) and finish 11.8 pp apart with the contract (68.4%
vs 56.6%). The bare-schema arm measures what a model does *unaided*, and that
is a poor proxy for what it does with structure — which is the reason every
"ordered by capability" statement in this document names the arm doing the
ordering.

## Where the effect lives, and why that is a caveat

DABStep's hard set is dominated by one question family: **294 of 332 hard
tasks (89%) mention fees.**

| run | bucket | n | schema_only | contract_hollow | manual_prompt | contract |
|---|---|---:|---:|---:|---:|---:|
| glm | fee (hard) | 294 | 41 (13.9%) | 55 (18.7%) | 72 (24.5%) | **174 (59.2%)** |
| glm | non-fee (hard) | 38 | 5 | 9 | 4 | **9** |
| deepseek | fee (hard) | 196 | 45 (23.0%) | 44 (22.4%) | 88 (44.9%) | **120 (61.2%)** |
| deepseek | non-fee (hard) | 30 | 6 | 7 | **9** | 8 |
| sol | fee (hard) | 294 | 109 (37.1%) | 157 (53.4%) | 157 (53.4%) | **246 (83.7%)** |
| sol | non-fee (hard) | 38 | **14** | 13 | 10 | 11 |
| sonnet5 | fee (hard) | 294 | 66 (22.4%) | 118 (40.1%) | 71 (24.1%) | **216 (73.5%)** |
| sonnet5 | non-fee (hard) | 38 | 10 | 8 | 8 | **11** |

"Hard accuracy" on this benchmark is very close to "fee-question accuracy",
and the frozen contract encodes fee-domain semantics. The honest statement
is: **a contract carrying a domain's semantics produces a large gain on
questions in that domain.** It is not evidence about analytics questions in
general, and this benchmark cannot supply that evidence — 450 tasks are
generated from only 26 templates.

**The non-fee bucket shows no contract advantage on any model** — against
`manual_prompt`, 9 vs 4 on glm, 8 vs 9 on deepseek, 11 vs 10 on sol, 11 vs 8
on Sonnet 5. With 38, 30, 38 and 38 tasks these are far too small to read as
a negative result, but they are equally unable to support the general claim. On sol the ordering inverts
outright: `schema_only` leads the non-fee bucket at 14/38 while `contract`
takes 11 — the *only* slice anywhere in these four runs where the bare
baseline beats the contract. All four runs are consistent with the effect
being domain-specific by construction: outside the domain the contract
describes, it is inert, and a frontier model does not rescue it. That is the
expected behaviour of a domain contract, and it is also precisely why this
benchmark cannot answer the general question.

A 30-task family inside the *non-fee* bucket (30 of its 38 tasks; it needs
the fee rules without naming fees) — "most expensive MCC (10 tasks)
or ACI (20 tasks) for a transaction of N euros" — scores 0–3 of 30 for *every*
arm on runs A, B and D (run D: schema 2, hollow 1, contract 3, manual 1; run B
on its 23 surviving tasks: 0 for schema and hollow). Run C partially solves it
(8 / 5 / 4 / 2 for schema / hollow / contract / manual), a second slice where
the bare baseline leads. A template no arm solves is a property
of the benchmark, not a weakness of any arm — recorded because a per-arm
reading of that bucket alone would have looked like a contract failure.

## Knowledge or delivery? The one fact the contract adds, measured (gpt-6-sol)

The comparison with `manual_prompt` is meant to hold knowledge fixed and vary
delivery. On one point it does not. The manual says a null fee field "applies
to all possible values of that field"; the annexed `fees` data never uses null
for its list-typed fields (`account_type`, `aci`, `merchant_category_code`) and
stores "all" as an empty list instead -- 720 of 1,000 rules for `account_type`,
none of them null. The contract's author took that from the data and built it
into `fee_rule_matches_transaction`. The contract's six other `INTERPRETATION`
clauses cannot change an answer: four apply definitions the manual gives, and
the two band tie-breaks decide boundaries that none of the 60 merchant-months
in the data sits on.

> **Correction (2026-10-14).** The contract carries a second fact the manual
> lacks, found by experiment 5's transcripts: the manual never says what
> happens when several fee rules match one transaction, and the contract's
> `total_transaction_fees` sums over every matched (transaction, rule) pair,
> the gold convention, without marking it as an `INTERPRETATION`. So
> `manual_resolved` does not hold the contract's knowledge on the total-fee
> families, and the "delivery" share below, and its "right time" reading,
> are at least in large part that fact. See *The prose lacked a second
> fact* and experiment 5b (`c39026f`).
>
> **Update (2026-10-19).** Measured since: the summing note lifts the prose
> by 28.5 points on gpt-6-luna and 42.7 on Qwen 3.8 on the rule-matching
> tasks, so most of DABStep's knowledge gain is the two facts the manual
> leaves out. With both stated alike in prose and in the contract's text,
> the contract's text is ahead by 3.7 points on gpt-6-luna and 5.5 on Qwen.
> Form adds a modest gain beyond the facts. See *The second fact,
> measured* and *The facts stated alike*.

`manual_resolved` is `manual_prompt` plus `DATA_NOTE` (`dce/arms.py`): that
fact, once, in words, no SQL. Both arms then know the same things. The plan --
arm text, k=3, endpoints, how each outcome reads, and that the note is never
reworded -- was committed in `d5f0e45` before its first run. Each run pairs by
task with the matching gpt-6-sol panel repeat; the panel ran a day earlier on
the same deployment, and the harness between the two commits differs only in
the plumbing for the extra arms.

| arm | r1 | r2 | r3 | mean |
|---|---:|---:|---:|---:|
| contract | 325 | 326 | 324 | 81.0% |
| **manual_resolved** | **304** | **309** | **317** | **77.3%** |
| manual_prompt | 264 | 258 | 261 | 65.1% |
| schema_only | 176 | 181 | 178 | 44.5% |
| contract_hollow | 150 | 155 | 145 | 37.4% |

Official and end-to-end scores are identical for these runs. Over the three
repeats `contract` leads `manual_prompt` by 192 task-runs; the note alone
recovers **147 (77%)** and delivery accounts for the remaining **45 (23%)**.
Both halves hold at the task level, scoring each task 0-3 over the repeats
and applying a sign test: `manual_resolved` beats `manual_prompt` on 90 tasks
and loses on 28 (p = 9e-9), and loses to `contract` on 55 and beats it on 16
(p = 4e-6). Per repeat, the contract's lead is significant in r1 (32 vs 11
discordant, p = 0.002) and r2 (25 vs 8, p = 0.005) but not r3 (19 vs 12,
p = 0.28): real, and modest.

Where each half acts (correct of 60 task-runs; the year family has 15):

| family | manual_prompt | manual_resolved | contract |
|---|---:|---:|---:|
| avg_fee_account | 1 | 60 | 60 |
| fee_ids_by_at_aci | 12 | 60 | 60 |
| avg_fee_account_mcc | 29 | 60 | 60 |
| total_fees_month | 38 | 40 | 60 |
| total_fees_day | 52 | 45 | 60 |
| total_fees_year | 10 | 10 | 15 |

Families that need only the right set of rules reach the contract with the
fact alone. The total-fee families -- matching per transaction, the monthly
bands, then the fee formula summed -- do not move with the fact and are where
the contract's ready-made definitions win. That is the "right time" effect,
now measured with knowledge held equal, on one model. The next section
asks whether the split depends on capability.

### The subtraction attempts, and what they show instead

The first design removed the reading from the contract rather than adding it
to the manual (`contract_uninterpreted`, `dce/uninterpreted.py`). Three
versions each turned out to state a reading of their own, found only after a
run:

| version | what it did | runs | correct | hard fee | "no rule applies" |
|---|---|---|---:|---:|---:|
| v1 `fb2579c` | matching SQL rewritten to null-only | 1 | 116 | 2/97 | 82 |
| v2 `7785733` | SQL emptied; columns say "Null means all" | 1 | 138 | 3/97 | 83 |
| v3 `f0d41e6` | column sentences dropped | 2 | 150, 153 | 14, 13/97 | 72, 72 |

For comparison, `manual_prompt` gives 7-9 "no rule applies" answers per
repeat on the same 97 tasks. v3 still failed because the contract's own
prose -- "every *non-null* field of the rule agrees" -- states the literal rule
precisely, and a contract cannot be emptied of a reading its text was written
around. Adding the fact to a document that never held it leaves nothing
behind, so the design was replaced rather than revised a fourth time.

The runs are kept as an exploratory result, not as a control: **given the
manual's rule in the contract's words and no resolution, gpt-6-sol trusts the
contract over data it can see** -- traces count the empty lists explicitly and
then reject them -- while `manual_prompt`, reading the same rule once, often
checks. A contract's authority is also what makes a wrong one costly, which is
the case for checking a metric's semantics against certified answers:
`analysis/certify_metrics.py` passes the frozen contract on 40 of 40 fee-ID
examples, fails v1 on 40 of 40, and refuses v2/v3's empty SQL.

## Knowledge or delivery, on a weaker model (Qwen 3.8)

The same three arms on `qwen3.8-27b`, k=3, at `f8c4e32`. The plan and a
prediction were fixed in that commit before the first run: the note would
recover a smaller share of the manual-to-contract gap than on gpt-6-sol,
because Qwen's `manual_prompt` already failed fee tasks for more than the
missing fact. Unlike the gpt-6-sol runs, the three arms run together in each
repeat and pair within it. Scores are end-to-end strict (official alongside):

| arm | r1 | r2 | r3 | mean | official (r1/r2/r3) |
|---|---:|---:|---:|---:|---|
| contract | 267 | 269 | 263 | 66.4% | 206 / 188 / 201 |
| **manual_resolved** | **226** | **221** | **223** | **55.7%** | 165 / 159 / 155 |
| manual_prompt | 190 | 194 | 196 | 48.2% | 128 / 147 / 140 |

The note recovers **41%** of the gap (47 / 36 / 40% per repeat), against 77%
on gpt-6-sol, so the prediction holds. Task-level sign tests over the three
repeats: `manual_resolved` beats `manual_prompt` on 66 tasks and loses on 31
(p = 5e-4); `contract` beats `manual_resolved` on 104 and loses on 69
(p = 0.01). Each repeat had one `--retry error` pass. Errors before / after
it (manual, resolved, contract): r1 7/20/6 to 1/7/1, r2 4/19/3 to 1/2/0, r3
4/7/4 to 0/0/0. Dropping the 11 tasks with an error left in any arm gives a
47% share.

**The share is the wrong summary here: it nets out two effects that point in
opposite directions.** Split the tasks the way the gpt-6-sol table does
(correct task-runs over three repeats):

| tasks | n | model | manual_prompt | manual_resolved | contract |
|---|---:|---|---:|---:|---:|
| rule-set families (`avg_fee_account`, `_mcc`, `fee_ids_by_at_aci`) | 180 | gpt-6-sol | 42 | 180 | 180 |
| | | Qwen 3.8 | 50 | **155** | **74** |
| total-fee families (`total_fees_day/_month/_year`) | 135 | gpt-6-sol | 100 | 95 | 135 |
| | | Qwen 3.8 | 5 | 1 | 134 |
| everything else | 888 | gpt-6-sol | 641 | 655 | 660 |
| | | Qwen 3.8 | 525 | 514 | 591 |

- **The note acts in the same place on both models**: the rule-set families,
  and nowhere else. On Qwen it wins 48 of those 60 tasks and loses 2
  (p = 2e-12).
- **On Qwen the prose note beats the contract on the tasks the fact is about**
  -- 45 tasks to 1 (p = 1e-12). The contract carries the fact inside
  `fee_rule_matches_transaction`, a predicate over a transaction and its
  merchant. These questions ask about a hypothetical transaction, so the
  predicate cannot be used as written and has to be adapted. gpt-6-sol adapts
  it every time. Qwen reads the metric, then often writes
  `list_contains(account_type, 'H')` -- the literal rule the manual states.
  The last query of a run treats the empty list as "all" in 116 of 180
  `manual_resolved` runs, against 71 in the contract arm and 42 in
  `manual_prompt`.
- **The contract's whole lead on Qwen comes from places the note cannot
  reach**: the total-fee families (134 of 135 against 1, 45 tasks to 0), where
  the ready-made definitions do the composition, and the rest of the
  benchmark (591 against 514; 58 tasks to 24, p = 2e-4).

So the decomposition does depend on capability, though not as a smaller share
of the same gap. A fact stated once in prose reaches a weaker model better
than the same fact written into SQL that has to be adapted. Definitions that
apply as written help the weaker model far more, on the tasks they fit. On
gpt-6-sol the two effects line up: the contract's lead is mostly the fact. On
Qwen they come apart, and the contract gets less out of its own fact than the
note does.

The prediction's stated reason also checks out, though one alternative
explanation does not. Qwen's `manual_prompt` finds the empty-list reading on
its own about as often as gpt-6-sol's does: some query in the run handles
empty lists in 56% vs 60% of fee-family task-runs. When it does, though, it
is right 28% of the time against gpt-6-sol's 76%. Qwen fails after the
matching, not for want of the fact. That detector is a regular expression
over each run's SQL (`len(col) = 0`, `col = []` and similar, on the three
list columns), so treat these rates as approximate.

Every number in this section and the gpt-6-sol one comes from
`uv run python analysis/knowledge_delivery.py`.

## Knowledge or delivery, on a smaller model of the same family (gpt-6-luna)

Qwen 3.8 differs from gpt-6-sol in vendor, family, API route and sampling as
well as capability. `gpt-6-luna` is the small tier of gpt-6-sol's family, on
the same deployment and Responses route with temperature at its default, so it
varies capability alone. Same three arms, k=3, pairing within each repeat, at
`54636a3`; plan and two predictions fixed in that commit. No run errored, so
the retry pass had nothing to do and there is no sensitivity analysis.
Official and end-to-end strict agree on every run:

| arm | r1 | r2 | r3 | mean |
|---|---:|---:|---:|---:|
| **contract** | **323** | **328** | **325** | **81.1%** |
| manual_resolved | 238 | 240 | 229 | 58.8% |
| manual_prompt | 188 | 176 | 181 | 45.3% |

**With the contract, the small model scores what the large one does**: 81.1%
against gpt-6-sol's 81.0%. With the manual it is 20 points behind (45.3%
against 65.1%), slightly below Qwen 3.8. The 61 easy-task runs per arm are
right in every arm; the whole spread is in the hard tasks.

The note recovers **38%** of the gap (37 / 42 / 33% per repeat).
`manual_resolved` beats `manual_prompt` on 110 tasks and loses on 30
(p = 6e-12); `contract` beats `manual_resolved` on 147 and loses on 10
(p = 2e-32). Prediction (1), a share between Qwen's 41% and gpt-6-sol's 77%,
**fails**: the share falls with capability and does not stop at Qwen's level.

| tasks | n | model | manual_prompt | manual_resolved | contract |
|---|---:|---|---:|---:|---:|
| rule-set families | 180 | gpt-6-sol | 42 | 180 | 180 |
| | | gpt-6-luna | 23 | 131 | **175** |
| | | Qwen 3.8 | 50 | 155 | 74 |
| total-fee families | 135 | gpt-6-sol | 100 | 95 | 135 |
| | | gpt-6-luna | 18 | 37 | 134 |
| | | Qwen 3.8 | 5 | 1 | 134 |
| everything else | 888 | gpt-6-sol | 641 | 655 | 660 |
| | | gpt-6-luna | 504 | 539 | **667** |
| | | Qwen 3.8 | 525 | 514 | 591 |

- **Prediction (2) holds.** On the rule-set families the contract does not
  fall short of the note, as it does on Qwen; it is ahead, 28 tasks to 1
  (p = 1e-7). gpt-6-luna adapts `fee_rule_matches_transaction` to the
  hypothetical transaction: the last query treats the empty list as "all" in
  173 of 180 contract runs, against 163 for the note and 71 on Qwen's
  contract arm. As the plan said, a sol-like result here points to something
  specific to Qwen rather than to capability.
- **The note helps more broadly than on either other model**: the total-fee
  families (37 against 18, 20 tasks to 5, p = 0.004) and the rest (539
  against 504, 44 to 24, p = 0.02), not only the rule-set families.
- **Most of the contract's lead is outside the fee families.** On the 888
  remaining task-runs the contract beats the note on 76 tasks and loses on 9
  (p = 2e-14), and lands at gpt-6-sol's level (667 against 660). On gpt-6-sol
  the same comparison is 23 to 16 (p = 0.34). The gain is broad: 464 against
  390 on the 675 task-runs with no fee family, and 50 against 8 on
  `avg_fee_credit`.

So across the three models the one fact explains less of the contract's lead
the weaker the model, and the definitions that apply as written explain more.
Within one family, the contract closes the capability gap on this benchmark
entirely, while the manual leaves the small model 20 points behind. Without
the fact, gpt-6-luna's `manual_prompt` handles empty lists in some query of
48% of fee-family task-runs and is right 25% of the time when it does --
Qwen-like, not sol-like (56% / 28% and 60% / 76%).

## LiveSQLBench: compiled knowledge, delivered two ways (gpt-6-luna)

The second benchmark asks whether the delivery effect above survives when the
contract is not written by hand. Each of LiveSQLBench's 22 databases ships a
knowledge base (KB) of 30-96 entries; an LLM compiler turned every KB into a
contract once, before any task was run (compile commit `191accb`, audited in
`contracts/livesqlbench/AUDIT.md`). Four arms, all with the database's DDL and
column meanings: `schema_only` nothing more; `manual_prompt` the KB as a
prose manual; `manual_compiled` the manual plus every compiled metric's SQL;
`contract` the compiled contract behind the governed tools, with no manual.
k=3, pairing within each repeat, on the run commit `1c1e302` (tag
`livesqlbench-compiled-contracts`), where the plan and five predictions were
fixed. 4,500 task-runs, $10.65, no errors after the retry pass (five
construction errors, each retried once). The primary set is 302 tasks; 73
order-only tasks are reported separately.

### Knowledge is held equal by construction

The compiler reads only the KB, the column meanings and the database, so it
adds no knowledge the manual lacks: every one of the 1,369 KB definitions is
in the compiled contracts verbatim, refused entries with their text and the
reason. `manual_prompt` and `contract` therefore know the same things and
differ in delivery -- ready-made, executable definitions behind tools -- which
is the comparison `manual_resolved` against `contract` makes on DABStep once
the empty-list fact is added. `manual_compiled` sits between them: the same
SQL, in the prompt.

| arm | r1 | r2 | r3 | k=3 (primary) | order-only |
|---|---:|---:|---:|---:|---:|
| schema_only | 60 | 61 | 60 | 20.0% | 10.5% |
| manual_prompt | 104 | 111 | 107 | 35.5% | 27.9% |
| manual_compiled | 110 | 111 | 112 | 36.8% | 25.6% |
| contract | 112 | 104 | 109 | 35.9% | 25.1% |

Task-level sign tests over the three repeats, on the primary set:

- **(1) holds.** `manual_prompt` beats `schema_only`, 71 tasks to 8
  (p = 1e-13); `contract` beats it 67 to 9 (p = 4e-12).
- **(2) holds.** `manual_compiled` is within 3 points of `manual_prompt`
  (+1.3), 24 tasks to 19 (p = 0.54).
- **(3) fails.** `contract` does not beat `manual_compiled`: 22 tasks to 25
  (p = 0.77). The decomposition share is not reported: the contract's lead
  over the manual is 4 task-runs of 906.

The pre-registered high-level / standard split shows the same three-way tie
in both halves. Prediction (4) is answered below, under *Qwen 3.8*; (5)
under *The compiler on DABStep*.

The same kind of delivery, then, gives very different results on the two
benchmarks with one model:

| gpt-6-luna | knowledge-equal, no SQL | + SQL in the prompt | + SQL behind tools |
|---|---:|---:|---:|
| DABStep (`manual_resolved` / `contract`) | 58.8% | -- | 81.1% |
| LiveSQLBench (`manual_prompt` / `manual_compiled` / `contract`) | 35.5% | 36.8% | 35.9% |

### The contract arm was checked before the null was accepted

A null this far from DABStep could be a setup fault, so the arm was audited
on the traces rather than assumed:

- every row's digest matches the committed contract for its database;
- `lookup_domain` and `inspect_query` appear in every contract run and
  `lookup_metric` in 93%, about two lookups a run;
- the 28 times `run_query` answered `BLOCKED` in repeat 1 were the agent's own
  execution errors (failed casts, malformed JSON), not policy; the validator
  raised no warnings, and its 14 rejections were `SELECT *` (10), a parse
  error, a misspelt column, and two queries naming tables without the `main.`
  schema inside nested subqueries;
- the agent retrieves what the task needs: across the three repeats it looked
  up 79% of the metrics a task's gold depends on (from the benchmark's private
  task-to-KB mapping), and still solved only 39% of the runs where it looked
  up all of them;
- **the two compiled arms give the same answers**: 255 of the 302 primary
  tasks score identically over the three repeats, and the other 47 split 22
  to 25.

### Where the definitions help, and where they do not

Exploratory, from the private task-to-KB mapping; aggregates only. Each
primary task is grouped by the compile outcome of the KB entries its gold
uses (task-runs over three repeats):

| task group | task-runs | schema_only | manual_prompt | manual_compiled | contract |
|---|---:|---:|---:|---:|---:|
| every needed formula compiled | 474 | 17% | 38% | 41% | 39% |
| some needed entry refused | 222 | 17% | 32% | 27% | 27% |
| metrics plus prose entries | 123 | 20% | 29% | 32% | 37% |
| prose entries only | 54 | 43% | 48% | 50% | 43% |

Where every needed formula compiled, the compiled arms are 1-3 points ahead
of the manual; where the compiler refused a needed entry, both are 5 points
behind it. The two roughly cancel. The 12 task-runs whose gold uses one of
the seven metrics the audit found wrong fail in every arm, `manual_prompt`
included, so this data cannot attribute them to the wrong SQL.

Grading strictness costs every arm alike: 14-15% of each knowledge arm's
wrong answers are near misses (values within 1% of the gold, the gold's
columns plus others, right rows in the wrong order, a percentage scaled by
100), 9% of `schema_only`'s. Counting them right would raise each knowledge
arm by about 9 points and change no comparison. The rest are wrong values or a
wrong number of rows. For scale, the official Base-Full v1 leaderboard's top
entries score 38-48% on a different task mix that includes data-changing
tasks.

### Why the same delivery helps on DABStep and not here

Hypotheses, not findings; each says what would test it.

1. **The definitions are correct there and partly wrong here.** DABStep's
   hand-authored definitions pass 40 of 40 certified fee-ID examples; the
   audit found 7 of 30 sampled compiled metrics wrong and 4 unclear. An
   agent that trusts a ready-made definition gains only if it is right.
   Prediction (5) tests this on DABStep itself: `contract_compiled` against
   the hand-authored `contract`, same tasks, only the authoring changed.
2. **A DABStep definition carries most of a task; a LiveSQLBench definition
   is a piece.** DABStep's delivery gain sits in multi-step procedures
   (per-transaction matching, monthly bands, a summed fee formula) that one
   definition encodes. Here even full retrieval leaves 61% of runs wrong:
   composing several definitions with the task's filters, grain and output
   shape is where the agent fails, and no definition encodes that.
3. **What the definitions save the model.** DABStep's encode procedures the
   model gets wrong unaided; many LiveSQLBench formulas are short enough
   that the model writes them correctly from the KB text, so ready-made SQL
   saves little.

### Two effects that cancel: exploratory on gpt-6-luna, prediction (6) on Qwen

A blind review checked the 355 compiled metrics that primary tasks depend on.
The reviewer had the metric, its KB entry and the database, but no tasks, golds
or results. Verdicts: 247 faithful, 60 wrong in a way that changes results on
the data, 13 wrong without that, 35 unclear. The most common error is NULL or
unknown values silently classified or turned into numbers (30 metrics), then
unit or scale (18). Three of the claims were re-checked against the data, and
all three held.

`analysis/lsb_root_cause.py` puts each primary task in one group. The groups
come from the compile, the private task-to-KB mapping and the review, never
from a model's results:

| group (gpt-6-luna, k=3) | tasks | schema_only | manual_prompt | manual_compiled | contract |
|---|---:|---:|---:|---:|---:|
| A. every needed metric faithful | 118 | 19.8% | 40.1% | 44.9% | 44.1% |
| B. a needed entry refused | 77 | 16.5% | 30.3% | 26.0% | 26.0% |
| C. a needed metric wrong (material) | 47 | 16.3% | 24.8% | 29.1% | 26.2% |
| D. no compiled metric needed | 25 | 48.0% | 49.3% | 50.7% | 44.0% |
| E. a needed metric unclear | 35 | 13.3% | 36.2% | 33.3% | 37.1% |

Where the definitions are right, the compiled arms gain 4-5 points over the
manual: `manual_compiled` 15 tasks to 4 (p = 0.02), `contract` 16 to 7
(p = 0.09). Where a needed entry was refused, they lose about as much:
`manual_compiled` 2 to 10 (p = 0.04). The two effects cancel in the total.
This split was chosen after seeing these runs, so on gpt-6-luna it is
exploratory. Its summary statistic is fixed here: per task, the mean correct
runs of the two compiled arms minus those of `manual_prompt`, averaged over A
minus over B. It is +0.26 correct runs per task of 3 (one-sided permutation
p = 0.002).

**Prediction (6)** was fixed before any Qwen 3.8 result was looked at by group.
Per-arm totals of its first two repeats had been seen; the third had not
finished. On `qwen3.8-27b`, k=3, primary set, the same statistic is above zero
at one-sided permutation p < 0.05 (100,000 relabellings, seed 2026). The
groups use the review verdicts as they stand (sha256 in the commit that adds
this paragraph); no verdict changes after that commit.

### Qwen 3.8: the tie replicates, the two effects do not -- predictions (4) and (6)

`qwen3.8-27b`, the same four arms, k=3, on the run commit `1c1e302`: 4,514
rows (4,500 plus 14 retried after construction errors), $2.78, two errors
left after the retry pass (one `schema_only`, one `contract`).

| arm | r1 | r2 | r3 | k=3 (primary) | order-only |
|---|---:|---:|---:|---:|---:|
| schema_only | 72 | 69 | 69 | 23.2% | 14.6% |
| manual_prompt | 115 | 113 | 110 | 37.3% | 34.7% |
| manual_compiled | 113 | 119 | 110 | 37.7% | 34.7% |
| contract | 118 | 115 | 109 | 37.7% | 34.7% |

The pattern is luna's: knowledge helps (`manual_prompt` beats `schema_only`
68 tasks to 13, p = 4e-10; `contract` 66 to 16, p = 2e-8), and how it is
delivered does not (`manual_compiled` vs `manual_prompt` 24 to 18,
p = 0.44; `contract` vs `manual_compiled` 22 to 24, p = 0.88). The
high-level / standard split ties in both halves again.

- **(4) holds in part.** `contract` is at `manual_compiled`, not above it
  (37.7% each). Its advantage over `manual_compiled` is not smaller than on
  gpt-6-luna, though: there it was -0.9 points, here 0.0. Both are ties.
- **(6) fails.** The root-cause statistic -- mean compiled gain over
  `manual_prompt` on group A minus group B -- is +0.028 correct runs per
  task of 3 (one-sided permutation p = 0.41), against luna's +0.26
  (p = 0.002). The private inputs matched the sha256 recorded in `20171bd`.

| group (qwen3.8-27b, k=3) | tasks | schema_only | manual_prompt | manual_compiled | contract |
|---|---:|---:|---:|---:|---:|
| A. every needed metric faithful | 118 | 27.1% | 46.0% | 44.9% | 46.9% |
| B. a needed entry refused | 77 | 16.9% | 26.0% | 24.2% | 25.5% |
| C. a needed metric wrong (material) | 47 | 16.3% | 27.0% | 31.9% | 30.5% |
| D. no compiled metric needed | 25 | 46.7% | 45.3% | 56.0% | 45.3% |
| E. a needed metric unclear | 35 | 16.2% | 41.0% | 38.1% | 38.1% |

On Qwen neither effect is there: faithful definitions do not lift group A
(10 tasks to 10, 15 to 15 against the manual), and refusals do not sink
group B (1 to 3, 5 to 8). The luna split was exploratory, and on the model
it was tested on it does not replicate, so the "two effects that cancel"
account stays a luna observation, not a finding. It is not that Qwen ignores
the definitions: it looks a metric up in 86% of its contract runs (luna
93%), 1.8 lookups a run. What both models share is the null at the top: the
compiled knowledge, however delivered, is worth what the manual is.

### The compiler on DABStep: prediction (5)

The same compiler, run on DABStep's manual (`contracts/dabstep/`),
gives `contract_compiled`: only the authoring differs from the hand-written
`contract`. Both arms ran together on `gpt-6-luna`, k=3, paired within each
repeat, on the run commit. 2,406 task-runs, $8.08, no errors.

| arm | r1 | r2 | r3 | mean |
|---|---:|---:|---:|---:|
| contract (hand-authored) | 321 | 318 | 326 | 80.2% |
| contract_compiled | 180 | 185 | 184 | 45.6% |

| tasks | n | contract | contract_compiled | contract better / worse |
|---|---:|---:|---:|---:|
| rule-set families | 60 | 97.2% | 16.7% | 60 / 0 |
| total-fee families | 45 | 100.0% | 6.7% | 45 / 0 |
| everything else | 296 | 73.8% | 57.4% | 91 / 18 |
| all | 401 | 80.2% | 45.6% | 196 / 18 (p = 5e-39) |

- **(5) mostly holds.** `contract_compiled` falls between the earlier runs'
  `manual_prompt` (45.3%) and `contract` (81.1%), but only just above the
  lower bound. The hand-authored contract beats it on 196 tasks and loses on
  18. The loss is concentrated in the rule-set and total-fee families, where
  the compiled contract is far below even `manual_prompt` (23 of 180 and 18
  of 135 task-runs there).
- **The last clause fails.** On the remaining tasks the compiled contract
  does not stay close: it is 16 points behind, 91 tasks to 18.
- The hand-authored arm reproduces: 80.2% here against 81.1% in the earlier
  runs.

So compiled knowledge, delivered the governed way, does what the manual does
on both benchmarks: 45.6% against 45.3% on DABStep (not paired, different
runs), 35.9% against 35.5% on LiveSQLBench. On DABStep, the 35-point gain
belongs to the authored contract, not to the delivery as such. This favours
hypothesis 1 over the other two: what a definition is worth depends on whether
someone got it right, with the data open, and wrote down the procedure the
tasks turn on.

### A stronger compiler on DABStep: predictions (7)-(9)

Prediction (5) left a question: is the compiled contract's 35-point loss the
compiler's limit, or the method's? The Sonnet 5 compiler refused the fee
formula, the procedure the rule-set and total-fee families turn on, and
allowing declared joins did not change that under Sonnet. With
`claudeopus5.5` as the compiler model the formula compiles as a declared
join (`from_sql`, library 0.62). Four arms ran together on `gpt-6-luna`,
k=3, at the run commit `3f60a9c`: the Sonnet compile and the hand-authored
contract as controls, and two Opus compiles of the same manual, one with
one-table metrics only and one with declared joins. 4,853 rows, $14.77.
Repeat 3 holds 41 gateway authentication failures (HTTP 401, zero turns,
$0); the retry pass reran every one, and each task ends with a real verdict.
A local start of repeat 1 that a network drop stopped (239 rows, $0.75) was
discarded before the cluster run; it is not in these files.

| arm | r1 | r2 | r3 | k=3 | rule-set (60) | total-fee (45) | rest (296) |
|---|---:|---:|---:|---:|---:|---:|---:|
| contract_compiled (Sonnet 5) | 183 | 194 | 192 | 47.3% | 23.9% | 7.4% | 58.1% |
| contract_compiled_opus | 190 | 186 | 194 | 47.4% | 26.1% | 0.0% | 58.9% |
| contract_compiled_opus_joins | 304 | 308 | 309 | 76.6% | 90.0% | 96.3% | 70.8% |
| contract (hand-authored) | 324 | 319 | 319 | 80.0% | 98.3% | 100.0% | 73.2% |

- **(7) holds.** The Opus compile with declared joins beats the Sonnet
  compile on 172 tasks and loses on 15 (one-sided p = 3e-35). On the two fee
  families together it is 76 points above it (92.7% against 16.8%), against
  the 30 predicted.
- **(8) holds in part.** Joins beat the one-table Opus compile 168 tasks to
  18 (p = 5e-32), and the one-table Opus compile is level with Sonnet's
  (47.4% against 47.3%; 54 tasks to 58). But the difference is not confined
  to the fee families: on the rest the joins add 12 points (67 tasks to 18,
  p = 4e-8). About 70% of the difference, in task-runs, is in the two
  families.
- **(9) holds.** The hand-authored contract still beats the best compile, 58
  tasks to 22 (p = 4e-5). The 3.4-point gap splits about evenly: 51% of it
  on the rest, 49% on the fee families, so "most of it on the rest" holds
  only just.

The agent uses what it is given: it looks a metric up in 57% of Sonnet-compile
runs, 64% of one-table Opus runs, 87% with joins and 89% with the hand-written
contract. A stronger model, writing the same KB entry by entry, closes about
nine tenths of the gap the Sonnet compile left (29.3 of 32.7 points:
47.3% to 76.6%, against 80.0%). The step that matters is not the
stronger model as such -- without joins it gains nothing -- but the stronger
model together with a contract format that can hold a multi-table procedure.

The Opus compile with joins also found the first of the two facts the
hand-authored contract adds over the manual, and half of the second. Its compiler note
(`contracts-opus-joins/dabstep/contract.yml`, entry
`5_understanding_payment_processing_fees`) records that
"applies to all values" is stored as an empty list for `account_type`, `aci`
and `merchant_category_code`, and that several fee rules can match one payment,
for which "the entry gives no rule for picking one". It does not say how the
matched rules' fees combine.

### A better-made contract on LiveSQLBench: predictions (10)-(12)

LiveSQLBench had no positive control: every contract run there used the
Sonnet 5 compile, so "contracts do not help here" and "these contracts do not
help" could not be told apart. Experiment 2 (run commit `3e0915a`) adds two
contracts made by `claudeopus5.5` for the three databases with the most
primary tasks (insider_trading, museum_artifact, cross_border; 55 primary
and 5 order-only tasks): `contract_opus`, the compiler with declared joins,
and `contract_authored`, one author session per database that read the whole
KB, explored the data read-only and wrote the whole contract, mapping every
KB entry to where it is held (`dce.author`; no task, question, gold or result
was shown). Four arms on `gpt-6-luna`, k=3, paired within each repeat: 720
rows, $2.44, no errors.

| arm | r1 | r2 | r3 | k=3 (primary) | order-only |
|---|---:|---:|---:|---:|---:|
| manual_prompt | 14 | 15 | 11 | 24.2% | 6 / 15 |
| contract (Sonnet compile) | 15 | 17 | 17 | 29.7% | 0 / 15 |
| contract_opus | 19 | 18 | 15 | 31.5% | 0 / 15 |
| contract_authored | 16 | 15 | 15 | 27.9% | 1 / 15 |

- **(10) fails, narrowly.** The sign test is a tie (`contract` vs
  `manual_prompt` 6 tasks to 2, p = 0.29), but the gap is 5.5 points against
  the 5 allowed. On these databases the compiled contract does a little
  better than on all 302 tasks (+0.4 points there).
- **(11) fails.** `contract_authored` against `contract`: 3 tasks to 4,
  one-sided p = 0.77.
- **(12) fails.** `contract_opus` is the highest arm, not between the two;
  5 tasks to 3 against `contract` (p = 0.73), 5 to 2 against
  `contract_authored` (p = 0.45).

| database | tasks | manual_prompt | contract | contract_opus | contract_authored |
|---|---:|---:|---:|---:|---:|
| cross_border | 17 | 9.8% | 15.7% | 19.6% | 19.6% |
| insider_trading | 20 | 40.0% | 40.0% | 40.0% | 38.3% |
| museum_artifact | 18 | 20.4% | 31.5% | 33.3% | 24.1% |

The arms barely disagree: between any two contract arms only 7 or 8 of the
55 tasks score differently over the three repeats. The agent consults all
three contracts alike (a metric lookup in 92-93% of runs, 2.0-2.1 a run), so
the null is not a contract left unread. Within the reach of this test, which
is small, how the LiveSQLBench contract was made does not matter: entry by
entry or whole, Sonnet or Opus, it is worth about what the Sonnet compile is.
On DABStep the same change of author was worth 29 points. The difference is
in the benchmarks: DABStep's tasks turn on one procedure (the fee formula)
that the manual states badly and a contract can hold exactly, and nothing
in these three LiveSQLBench KBs plays that role. The order-only tasks, where
`manual_prompt` solves 2 of 5 every repeat and the contract arms almost
none, are too few to read.

### Knowledge reuse: not what separates the benchmarks

An account that fits both benchmarks after the fact: a contract pays when one
piece of knowledge is needed by many tasks, is easy to get wrong from the
prose, and can be held exactly as a definition. DABStep's fee formula is all
three. The first condition is countable without a run
(`analysis/knowledge_reuse.py`; aggregates of the private mapping only).

On DABStep the fee-matching procedure (which fee rules apply to a payment or
merchant) answers every one of the 11 macro families, 176 of 401 tasks (44%).
Split three ways, gpt-6-luna, k=3 (`manual_prompt` and `contract` from
`luna-resolved`, the compiles from experiment 1):

| tasks | n | manual_prompt | contract | Sonnet compile | Opus compile | Opus + joins |
|---|---:|---:|---:|---:|---:|---:|
| fee matching: rule-set / total-fee | 105 | 13.0% | 98.1% | 16.8% | 14.9% | 92.7% |
| fee matching: the other five families | 71 | 60.1% | 95.3% | 70.9% | 68.1% | 92.5% |
| no family | 225 | 55.7% | 68.7% | 54.1% | 56.0% | 64.0% |

About half of the 12 points the joins added outside "the fee families" in
(8) comes from the other five fee families (one-table Opus compile 68.1%,
with joins 92.5%); the other half is spread over the 225 tasks with no
family (56.0% to 64.0%).

On LiveSQLBench a task's knowledge is the KB entries its gold uses, closed
over the entries they are defined in terms of. Reuse is not low once the
size of a database is allowed for. Of 1,369 entries, 555 serve some primary
task; most serve one (340), 35 serve five or more, and none more than ten. But a
database has 14 primary tasks on average, and its most reused entry serves a
median 32% of them (18% to 62%), against DABStep's 44%. And the contract's
gain does not rise with reuse, on either model: binned by the task's most
reused entry, `contract` minus `manual_prompt` is within noise in every bin
(luna, 5+ tasks: 33.0% against 30.2%, 10 tasks to 6; Qwen, 3-4 tasks: 35.4%
against 40.0%, 4 to 12, p = 0.08).

The second condition is there too. On 63 primary tasks (luna; 72 on Qwen)
some entry serves three or more tasks and the manual is right in at most a
fifth of their runs: knowledge that is reused and failed from the prose.
There the compiled contract does not rescue it: schema-only 6.3%, manual
7.9%, contract 12.2% (Qwen: 8.8%, 7.9%, 9.7%). The selection is on the
manual's failures, which flatters every other arm, so even that small gain
is an upper bound. As on DABStep, the knowledge the prose gets wrong is the
knowledge the Sonnet compiler gets wrong: 23 of the 63 need an entry it
refused (group B; 25% of all tasks, 37% of these) and 19 one the blind review
judged materially wrong (group C; 16% of all, 30% here). Only 14 are in group
A.

The difference is the third condition. On DABStep a stronger author repairs
the knowledge and the tasks follow (15% to 93%). On the 29 of these tasks in
experiment 2's databases, it does not: manual 9.2%, Sonnet compile 16.1%,
Opus compile 17.2%, Opus author 10.3%. And schema-only is as good as the
manual on them (6.3% against 7.9%): the manual's text adds nothing on these
tasks either. Either the Opus definitions of this knowledge are wrong as
well (they have not been reviewed), or what fails on these tasks is not the
knowledge. Reuse, then, is not what separates the benchmarks, and "hard
knowledge the contract holds correctly" is so far shown only on DABStep. The
failure audit and blind test below settle which of the two it is on
LiveSQLBench.

### Does the KB determine the gold? A failure audit and a blind test

The previous section left two explanations for the hard tasks (reused
knowledge the manual fails on): the Opus definitions are wrong too, or what
fails is not the knowledge. Two passes over experiment 2's 55 primary tasks
answer it. The material holds gold, so it stays outside the repository
(`~/data/dce-held-results/failure-audit/`); only counts leave it. Scope: these
three databases are harder than LiveSQLBench as a whole (luna's `contract`
27% here against 36% on all 302 tasks) and hold 29 of luna's 63 hard tasks,
so what follows describes them, not the benchmark.

**The blind test.** Two model raters, each alone and blind to every run and
contract, read each task's question, gold SQL and result and the KB entries
the gold uses, under shuffled anonymous ids, and marked whether the question
and the KB settle every choice that changes the gold result. The analysis
plan -- groups, test, and agreement measure -- was written down before any
rating was read. They agree on 84% of tasks on the four-way label and have
kappa 0.68 on settled-or-not. A task is *determined* when both say it is
settled, *undetermined* when both say it is not.

| tasks | n | accuracy, all 12 runs | ever solved |
|---|---:|---:|---:|
| determined | 15 | 62% | 11 of 15 |
| undetermined | 32 | 15% | 7 of 32 |
| raters split | 8 | 19% | -- |

Determined tasks are solved far more often (one-sided Mann-Whitney
p = 0.0002; Fisher on ever-solved p = 0.001). The direction holds within the
hard tasks (3 determined at 56% against 22 undetermined at 5%, p = 0.004)
and within the other 26 (12 at 63% against 10 at 37%, p = 0.09). Only 15 of
55 tasks are determined at all. Each rater separately calls the KB clear on
16; ambiguous on 21 and 23; contradicted by the gold on 11 and 8; silent on
knowledge the gold needs on 7 and 8. The most frequent open choices: how a
NULL or an unlisted category is scored, which fields a formula averages,
whether a percentage column is a fraction, grade-to-number mappings no entry
gives, which of two columns holds a quantity, and per-record against
per-entity grain. The benchmark's task-to-KB mapping misses what the gold
uses on 10 or 11 tasks (8 by both raters).

**On all 302 primary tasks.** The blind test was extended to the other 247
primary tasks, rated the same way by two raters each, with the analysis
plan extended before any of them was read; the outcome is the main runs
(gpt-6-luna and qwen3.8-27b, three repeats, the three knowledge arms: 18
runs a task). Agreement is 83% on the four-way label, kappa 0.79 on
settled-or-not. Each rater calls the KB clear on 136 and 132 tasks,
ambiguous on 109 each, contradicted by the gold on 43 and 45, silent on what
the gold needs on 14 and 16.

| tasks (all 302) | n | knowledge arms, 18 runs | ever solved | schema_only |
|---|---:|---:|---:|---:|
| determined | 138 | 60% | 105 of 138 | 39% |
| undetermined | 132 | 14% | 43 of 132 | 6% |
| raters split | 32 | 32% | -- | -- |

Determined tasks are solved far more often (one-sided Mann-Whitney
p = 3e-18; Fisher on ever-solved p = 4e-13), on each model alike (luna 60%
against 13%, Qwen 60% against 15%). Determined tasks are also easier
without any knowledge (schema_only 39% against 6%), so part of the gap is
difficulty. The confound check separates the two: the knowledge's own gain
over schema_only is larger where the KB settles the gold, +21 points against
+8 (one-sided p = 0.002). Delivery still does not matter there: on
determined tasks `contract` against `manual_prompt` is 9 tasks to 12 on luna
and 15 to 13 on Qwen. On LiveSQLBench, then, the knowledge helps where it is
determined and helps little where it is not, and how it is delivered does
not change that.

Back on experiment 2's 55 tasks, by arm, on determined against
undetermined tasks: `manual_prompt` 53% and
11%, `contract` 58% and 19%, `contract_opus` 69% and 18%,
`contract_authored` 67% and 12%. On determined tasks the Opus contracts lead
the manual by 14-16 points, but on 3 tasks to 1 each (two-sided p = 0.62):
exploratory, and too few tasks to read.

**The failure audit.** Five model reviewers (29 hard tasks) and four more
(the other 26), one pass each with the gold in view, read every run's graded
SQL and result against the gold and each contract's definition of the
needed knowledge; two of their gold-against-KB verdicts were checked by hand
and held. Main cause of the contract arms' failures, by task: the gold
departs from the KB or the question 14; values right but the result's shape
differs (extra rows the gold filters out, an extra id column, a label) 12;
a contract settled an ambiguous entry differently from the gold 10;
interpretation 4; a definition not applied 2; SQL error 2; query logic 1;
no failures 10. Over the 348 failed contract-arm runs: gold departs 100,
contract definition differs from the gold 89, shape 86, interpretation 40,
SQL error 14, definition not applied 13, query logic 6. Eighteen tasks are
near misses a careful reader would call right. Judged against the gold, the
contracts hold the needed knowledge faithfully on 27 (Sonnet compile), 34
(Opus compile) and 36 (Opus author) of the 55. Where a definition "differs
from the gold", the KB was nearly always ambiguous -- the author chose one
reading, the gold another. These labels come from reviewers who saw the
gold; the blind test above is the part that does not.

So the hard LiveSQLBench knowledge is not hard because it is difficult to
write down: the documentation does not settle it, and on 8 to 11 of these
55 tasks the gold contradicts the documentation. A stronger author, with the
data open, cannot recover a choice the KB never makes. DABStep's fee
procedure is the opposite case: determined by the manual and the data, so
the Opus compiler, reading the manual alone, recovered it. The account's
third condition is therefore that the knowledge be determinable from what
the author can see.

Grading defects the audit turned up, all inherited from the official
Soft-EX rules, which the grader reproduces exactly:

- **DISTINCT stripping.** The official evaluator removes every DISTINCT
  from the candidate *and* the gold SQL (the frozen golds were made the same
  way, `prep/livesqlbench/gold.py`; 61 of the 600 gold queries contain
  DISTINCT). So `a IS DISTINCT FROM b` becomes a parse error, a gold
  counting distinct days counts readings instead, and an answer that keeps
  `SELECT DISTINCT` semantics by other means can fail on duplicate rows. The
  compiled contracts use `IS DISTINCT FROM`, so the defect leans against the
  contract arms. `analysis/lsb_distinct_regrade.py` re-grades every affected
  answer three ways: protecting `IS [NOT] DISTINCT FROM` (A); also keeping
  DISTINCT in aggregates on the candidate side only (B, lopsided against
  the stripped gold); stripping neither side, with the gold recomputed in
  DuckDB (C, golds frozen as-is only). Under C luna's arms move 0.2-0.7
  points (`contract` 35.9% to 36.5%, `manual_prompt` 35.5% to 36.0%),
  Qwen's -0.2 to +0.7, experiment 2's 0.6-1.9. No prediction's outcome changes, and
  every prediction stays scored with the official rules.
- **Order on an unordered gold.** A task's order flag comes from the
  benchmark's conditions, and at least one primary task is graded in order
  although its gold SQL has no ORDER BY; one run returned exactly the gold's
  rows and failed on their incidental order.
- **Gold on mock rows.** One gold runs on hard-coded inline rows, not the
  database, with a threshold that contradicts its question.

### Completing the knowledge: predictions (13)-(15)

If agents fail where the KB does not settle the gold, supplying what it
leaves open should help. Experiment 3 (run commit `482da68`) does that, as
a positive control with oracle knowledge, on experiment 2's three
databases. Before any correction was written, each database's primary tasks
were split in half (`results/livesqlbench/exp3-split.json`, `5b6acdc`).
From the gold of the 27 training tasks only, 35 corrections were written:
general facts about KB entries -- a scale, a weight, a threshold, how a
missing value counts, which column holds a quantity, the grain, a join
path -- never output form or one question's filter (25 clarify an entry, 4
contradict it, 6 add one; two borderline ones are named in the run
commit). Each was applied twice with the same content: appended to the
entries' text (`manual_corrected`) and implemented in the Opus-compiled
contract (`contract_corrected`). Corrections and results are derived from
the gold and stay private; `analysis/lsb_corrected.py` prints the
aggregates. Four arms on `gpt-6-luna`, k=3, paired within each repeat: 720
rows, $2.38, no errors.

| tasks | n | manual_prompt | manual_corrected | contract_opus | contract_corrected |
|---|---:|---:|---:|---:|---:|
| held out (the test) | 28 | 21.4% | 25.0% | 32.1% | 28.6% |
| training (upper bound) | 27 | 25.9% | 46.9% | 28.4% | 50.6% |
| held out, meets a corrected entry | 14 | 23.8% | 28.6% | 42.9% | 42.9% |
| held out, does not | 14 | 19.0% | 21.4% | 21.4% | 14.3% |

- **(13) fails.** On the held-out tasks the corrected KB lifts the manual
  by 2 tasks to 0 (one-sided p = 0.25).
- **(14) fails.** The corrected contract does not beat the Opus contract it
  was made from: 0 tasks to 2.
- **(15) holds.** The two corrected arms tie on the held-out tasks: 3 tasks
  to 3, 3.6 points apart.

On the training tasks the same corrections lift both arms by about 21
points, 7 tasks to 0 each (p = 0.008), and the two deliveries tie there too
(3 to 2). The corrections are therefore right and usable where they came
from, and the held-out null is not for want of reach: half the held-out
tasks (14) use an entry a correction names, and on those the corrections
change one task. A choice learned from one task's gold does not carry to
another task's gold through the same entry -- as the training golds already
showed where two of them used one entry differently (a 0.1 or a 1.0
threshold; three, five or ten fields in one formula). What LiveSQLBench
leaves undetermined is, for the most part, not a hidden but consistent body
of knowledge a better documentation could hold; it is settled task by task
in the gold. A contract, which can only hold knowledge that holds across
questions, has nothing to hold there. On DABStep the fee procedure is one
procedure for every question that needs it, which is why writing it down
once pays.

Two cautions. The corrections were written by model reviewers from 27
tasks, and a held-out task meets them only through the benchmark's
task-to-KB mapping, which the blind raters found off on about one task in
seven. And 28 held-out tasks make every test here weak.

### Is the gain where the knowledge carries procedure? Predictions (16)-(19)

The account's second condition -- the knowledge is easy to get wrong from
prose -- had so far been read off the outcome. This test measures it without
the outcome. Two blind raters per task rated the procedural load (0-3) of the
knowledge each question needs (`analysis/procedural_load_rubric.md`): 401
DABStep tasks with `manual_resolved`'s manual, and LiveSQLBench's 302 primary
tasks with the KB entries the mapping lists. They saw no answer, query,
contract or result, and the two benchmarks were shuffled together under
anonymous ids, so each rater used one scale. The plan, the rubric and the
analysis were committed in `143e009` before any rating existed. The outcome
is the delivery gain with knowledge held equal: `contract` minus
`manual_resolved` on DABStep (three models, 9 runs a task); `contract` minus
`manual_prompt` on LiveSQLBench (luna and Qwen, 6 runs), on the 138 tasks the
blind clarity test calls determined. A task is high-load at a mean rating of
2 or more. `analysis/procedural_load.py` prints every number here.

The raters agree closely: quadratic-weighted kappa 0.96 (DABStep) and 0.93
(LiveSQLBench), kappa 0.82 and 0.86 on high or not. Both are instances of
one model, though, and on one batch they matched on all 71 loads with
different notes, so this agreement overstates how reliable a human rater
would be.

| tasks | n | high-load | prose | contract | gain, high vs other | permutation p |
|---|---:|---:|---:|---:|---|---:|
| (16) DABStep | 401 | 239 | 51.0% / 83.0% | 71.7% / 82.9% | +0.207 vs -0.001 | 1e-5 |
| (17) DABStep, no fee family | 225 | 139 | 41.8% / 91.0% | 54.6% / 89.8% | +0.128 vs -0.012 | 1e-5 |
| (18) LiveSQLBench, determined | 138 | 39 | 58.1% / 60.6% | 57.3% / 59.8% | -0.009 vs -0.008 | 0.54 |

(Prose and contract give high-load / other accuracy.)

- **(16) holds.** On DABStep the gain sits on the high-load tasks (119
  tasks to 20) and is zero on the rest.
- **(17) holds.** The same holds outside the fee-matching families (52 to 8).
- **(18) fails, with enough tasks to count.** The 39 high-load determined
  LiveSQLBench tasks gain nothing (8 to 5, p = 0.58). Their prose arm is
  right 58% of the time, so the null is not a ceiling. Neither secondary
  split changes this: all 302 tasks (+0.017, p = 0.27), and determined tasks
  whose needed compiled metrics were judged faithful (21 high-load, 5 to 3,
  p = 0.6). The compiled contract's own errors do not hide a gain.
- **(19) holds.** High-load tasks are 60% of DABStep and 48% of LiveSQLBench
  (p = 0.001). The difference is real but small, and does not explain the
  null by itself.

As fixed in advance, (16) holding with (18) failing means **procedural load,
as rated, does not explain LiveSQLBench's null**. The condition holds within
DABStep and does not carry across.

**Exploratory, chosen after (18) failed.** By load level, the gain is
confined to the top level, on both benchmarks:

| load (mean of two) | DABStep: n, gain, sign | LiveSQLBench determined: n, gain, sign |
|---|---|---|
| 0-0.5 | 71, -0.025, 7 / 13 | 48, -0.003, 7 / 5 |
| 1-1.5 | 91, +0.017, 34 / 37 | 51, -0.013, 6 / 7 |
| 2 (a composite) | 40, -0.008, 3 / 6 | 34, -0.025, 6 / 5 |
| 2.5-3 (a procedure) | 199, +0.250, 116 / 14 | 5, +0.100, 2 / 0 |

Composite knowledge -- several dependent formulas, bands, a change of grain
-- gains nothing from delivery on either benchmark (DABStep 3 tasks to 6,
LiveSQLBench 6 to 5). The whole DABStep gain is on the 199 tasks at the top
level. Those are exactly the tasks both raters marked as matching each
record against a table of rules, and every one of them is DABStep's fee
procedure: matching payments to fee rules on several fields, with monthly
volume and fraud bands and the fee formula. 102 of them lie outside the 11
macro families, which is why (17) holds (49 tasks to 3 there). LiveSQLBench
has almost no such knowledge: 4 of its 302 tasks are marked rule matching by
both raters, and 5 determined tasks reach the top level.

So the second condition, sharpened, is not "complex knowledge" but **a
procedure that applies rules record by record**. Composite formulas, which
LiveSQLBench has plenty of, come through prose as well as through a
contract. The limit is the evidence: on these two benchmarks that kind of
knowledge is one procedure, DABStep's fee matching. "A rule-matching
procedure" and "this procedure" cannot be told apart here, and telling them
apart needs a second, independent procedure -- another benchmark, or one
built for the purpose. The ratings, the key and the packets stay private
(they encode the task-to-KB mapping); see `results/README.md`.

### Knowledge type, controlled: predictions (22)-(25)

The procedural-load test left "a rule-matching procedure" and "DABStep's
fee procedure" confounded. Experiment 4 builds the procedure itself. On
three LiveSQLBench databases from three domains (reverse_logistics,
labor_certification_applications, solar_panel) each gets two new pieces of
knowledge written as KB entries (`prep/procedures/DESIGN.md`): **R**, a
rule-matching procedure -- a seeded table of 400-520 rules matched on
several fields at once, NULL criteria as wildcards, a band on the entity's
monthly count, precedence by specificity, a default when nothing matches,
and a per-record amount aggregated -- and **C**, a composite over existing
columns (dependent formulas, a banded class, a change of grain). Every
choice is stated, so both are determined. An independent reviewer
reimplemented every piece from its text and matched the reference on every
record; a blind solver given only the KB answered all 60 questions (ten per
piece per database, in matched shapes). The contracts were written by
`dce.author` from the extended KB without any question, and a checker found
every R and C definition equal to the reference on every record, no edit
needed (`contracts-procedures/`).

The first smoke (12 R questions, gpt-6-luna) put every knowledge arm at 12
of 12, so a **writing factor** was added before the run commit:
`manual_styled` is `manual_prompt` with R and C rewritten the way a business
manual writes them, modelled on DABStep's -- an overview addressed to the
reader, the rule table's fields described one by one, precedence, defaults
and edge cases in later notes, bands and formulas in words with a worked
example -- about twice the length. `styled_facts.md` maps every fact of the
clean version to its styled sentence, and a blind solver given the styled
KB also answered 60 of 60. The second smoke (both models, five arms) was at
the ceiling too. The run commit `05015db` recorded both smokes and fixed
how each outcome reads.

Five arms on gpt-6-luna and gpt-6-sol, k=3, run together in each repeat; a
task scores 0-6 (`analysis/procedures.py`):

| piece | schema_only | manual_prompt | manual_styled | manual_compiled | contract |
|---|---:|---:|---:|---:|---:|
| R (30 tasks) | 12.2% | 98.3% | 100.0% | 98.3% | 99.4% |
| C (30 tasks) | 0.6% | 98.9% | 99.4% | 97.8% | 100.0% |

- **The manipulation check holds.** The questions need the knowledge:
  `manual_prompt` beats `schema_only` on R (29 tasks to 0) and on C (30 to 0).
- **(22) fails.** On R with styled prose, the contract beats `manual_styled`
  on no task and loses on one.
- **(23) and (24) fail.** Styled prose costs nothing on either piece, so
  there is no difference between R and C to find (permutation p = 0.95 and
  1).
- **(25) holds.** With clean prose the contract and the prose tie on R
  (+1.1 points, 2 tasks to 0).

Each model alone, and each database, says the same: gpt-6-sol scores 100%
on R in every knowledge arm, gpt-6-luna 96.7-100%.

As fixed in advance, (22) failing means **even a manual-style rule-matching
procedure gets through prose when the prose is complete; DABStep's gain is
specific to its procedure or its manual**. So the type of knowledge is not
the condition, and neither is the style of the prose. The next two sections
find what DABStep's procedure has that these do not: a fact the manual
leaves out.

Qwen 3.8, a weaker model, runs the same materials at `c39026f`, with the
same four tests labelled (22Q)-(25Q). It was added after the ceiling was
seen and is reported apart (`analysis/procedures.py --set qwen`; a task
scores 0-3):

| piece | schema_only | manual_prompt | manual_styled | manual_compiled | contract |
|---|---:|---:|---:|---:|---:|
| R (30 tasks) | 11.1% | 98.9% | 96.7% | 96.7% | 100.0% |
| C (30 tasks) | 0.0% | 97.8% | 96.7% | 100.0% | 100.0% |

The manipulation check holds (28 tasks to 0 on R, 30 to 0 on C); (22Q),
(23Q) and (24Q) fail (2 tasks to 0, p = 0.25; permutation p = 0.5 and
0.63); (25Q) holds (+1.1 points, 1 task to 0). **The weaker model is at the
ceiling too**: complete prose carries both pieces, in either style.

### Text or tools: predictions (20)-(21)

The contract differs from the prose arm in two ways at once: it states the
procedure as definitions with SQL, and the agent reaches them through the
governed tools. `contract_text` (`cb54e65`) separates the two: the
contract's two files, verbatim, in the prompt, over the plain tools
`manual_resolved` has. Run commit `f499053`: gpt-6-luna, k=3, the three arms
together in each repeat, `--retry-pass`, no errors. Primary subset: the 199
rule-matching tasks of the procedural-load test.

| tasks | n | manual_resolved | contract_text | contract |
|---|---:|---:|---:|---:|
| rule-matching | 199 | 53.9% | 83.2% | 82.6% |
| rest | 202 | 65.0% | 73.3% | 78.4% |
| all | 401 | 59.5% | 78.2% | 80.5% |

- **(20) holds.** On the rule-matching tasks `contract_text` beats
  `manual_resolved`, 100 tasks to 7 (one-sided p = 2e-22).
- **(21) holds.** There `contract` and `contract_text` tie: -0.7 points, 15
  tasks to 18 (p = 0.73).
- **Not predicted.** On the other 202 tasks the governed tools do add to the
  text: `contract` beats `contract_text` by 5 points, 38 tasks to 15
  (p = 0.002). The last section below finds where and why.

Cost per repeat: `contract_text` $0.69, `manual_resolved` $1.02, `contract`
$1.20. The text arm is the cheapest: the contract sits in the cached prompt
prefix, and it takes 5.6 turns and 6 tool calls a run against the governed
arm's 7.3 and 13.9. The governed arm runs the fewest queries (1.5 a run,
against 2.7 and 7.8); its look-ups return new, uncached tokens.

The reading fixed for (20) and (21) holding was "the gain is the executable
statement of the procedure, wherever it sits". The next section shows that
reading is premature: the text arm also knows something the prose arm does
not.

### The prose lacked a second fact: how overlapping rules combine

Run 1's transcripts were compared on the 34 rule-matching tasks that
`contract_text` solved and `manual_resolved` missed in both of the first two
repeats (none went the other way). All 34 compute fees per transaction and
add them up: a merchant's total fees for a day, month or year, and what-if
changes (moving a merchant to another MCC, steering traffic to another ACI
or card scheme). None is a "which rules apply" question.

About 30 of the 34 turn on one point. The manual defines the fee of a
transaction under one rule (`fee = fixed_amount + rate * transaction_value
/ 10000`) and the null wildcard, and never says what happens when several
rules match the same transaction. The contract's `total_transaction_fees`
sums over every matched (transaction, rule) pair -- the gold convention --
and does not mark that as an `INTERPRETATION`. The prose arm saw the overlap
(nearly every one of these transcripts discusses specificity or double
counting) and invented a one-rule-per-transaction policy; in two tasks it
computed the gold number and then rejected it as double counting. Of the
rest, two missed the empty-list check on one of the three list fields
although the note states it, one did both, and one turns on what-if
mechanics neither document states.

**So "Knowledge or delivery?" held knowledge equal on one fact and not on
this one.** The section's "delivery" share on gpt-6-sol -- the remaining gap
in the total-fee families -- and the "right time" reading given there are,
at least in large part, this second fact. Experiment 5b tests that:
`manual_summed` (`14d627d`) is `manual_resolved` plus `SUM_NOTE`, the
convention in words and without SQL. Run commit `c39026f` predicts that it
beats `manual_resolved` on the rule-matching tasks (28) and ties
`contract_text` there (29), on gpt-6-luna and on Qwen 3.8, where the four
arms run together. Its 12-task smoke: `manual_resolved` 8, `manual_summed`
11, `contract_text` 12.

**Where the summing convention came from (traced 2026-10-21).** The
upstream merge squashed the history. The pre-squash commits survive in a
local git bundle, kept with the author's held results (ref
`archive/dabstep-eval-presquash`, every hash intact; it carries the commits'
original trailers and is not published), and they give this order, all on
2026-08-30:

- **09:56, `46b0ed6`:** the design sets the rule "No question text, no gold
  answer, and no score is consulted while authoring".
- **10:34, `18577ac`:** the golds are reconstructed, into the gitignored
  `data/golds.json`.
- **11:37, `a2abf7c`:** the contract's first freeze ("Authored blind: no
  DABStep question, gold answer, or score was read").
- **11:54 to 12:26:** three re-freezes, each justified from the two
  documents, before any score existed.

`total_transaction_fees` and the empty-list `INTERPRETATION` are both in
the first freeze, word for word as in every later version. The summing
definition joins each transaction to "the fee rule that matches it",
singular, and sums the join. That reads as the ordinary join-and-sum idiom,
written without noticing that several rules can match one transaction,
which is why it was never marked as an interpretation. The golds were on
disk an hour before the freeze. The rule and the commit say they were not
read, and that cannot be verified from outside.

### Where the tools help: retrieval at the point of use, not validation

The governed tools' 5-point lead on the non-rule-matching tasks sits in
three families that average fees over the rule table (correct task-runs of
three per task):

| family | tasks | contract | contract_text | manual_resolved | tasks up / down |
|---|---:|---:|---:|---:|---|
| avg_fee_account_mcc | 20 | 59 | 43 | 29 | 14 / 1 |
| avg_fee_credit | 19 | 39 | 25 | 4 | 12 / 3 |
| avg_fee_account | 20 | 60 | 52 | 45 | 7 / 0 |
| fee_ids_by_at_aci | 20 | 60 | 60 | 60 | 0 / 0 |
| the other 123 | 123 | 257 | 264 | 256 | 5 / 11 |

Every one of the 50 runs where `contract` was right and `contract_text`
wrong (all three repeats) fails the same way: its answer equals, to six
decimals, the result of dropping the wildcard rules -- a strict
`list_contains(account_type, ...)` that drops the 720 rules with an empty
list, or `is_credit = TRUE`, which drops the 100 with a null. Never the fee
formula, the averaging, the units or the rounding.

The text arm had the rule. It is stated three times in its 60,000-character
prompt: the top-level MATCHING RULE in `contract.yml` (which mentions null
only), the `INTERPRETATION` and SQL of `fee_rule_matches_transaction` about
30,000 characters later, and the fee column descriptions. When its
reasoning mentioned "empty" before its first fee query, it was right in 36
of 38 runs, against 59 of 82 when it did not.

The governed arm got there because the tools put the rule in front of the
agent just before it wrote the query. In 34 of the 50 winning runs it
looked up `fee_rule_matches_transaction` and copied its three-part clause
(`IS NULL OR len(...) = 0 OR list_contains(...)`); in the other 16,
`lookup_domain(fees)` or the governed `describe_table(fees)` (which carries
the column descriptions; the plain one returns types) said that empty or
null means all. Every governed run in these three families made both calls
before its first fee query, as its instruction says. The first fee query carried the wildcard in
35 of 57 credit-family runs against 6 for the text arm, 59 of 60 against 41
for account, 54 of 60 against 44 for account and MCC. The text arm wins 12
runs in this group, 11 of them in the credit family, where the governed arm
read "for credit transactions" strictly.

**`inspect_query` played no part: none of the 50 runs had a rejection.**
That says nothing about validation in general. The contract declares one
blocking rule (`no_select_star`) and one warn-only rule with no check, and
the library's query checks (a required filter, required filter values, no
`SELECT *`, blocked columns, a required `LIMIT`, a join cap) cannot express
"a filter on this list column must accept the empty-list wildcard". A test
of validation would need a check that can -- for example, one that blocks a
fee query not built on the declared matching predicate -- and an arm that
has it. On luna the tools help by retrieval at the point of use: the right
clause, in focus, when the query is written. A contract that stated its key
rule in full at the top might close part of this gap without tools;
experiment 5c below comes close to testing it.

The transcript analyses in this section and the one before are
exploratory, chosen after the registered results were seen. The traces
are kept off the repository for size (`~/data/dce-held-results/exp5/`).

### The second fact, measured: predictions (26)-(29Q)

Experiment 5b (run commit `c39026f`) adds `manual_summed`: `manual_resolved`
plus `SUM_NOTE` ("Several fee rules can match the same transaction; when
they do, each of them applies. ..."), the convention in words. On
gpt-6-luna it ran alone and pairs by task and repeat with experiment 5's
files; on Qwen 3.8 the four arms ran together, with Qwen's experiment 5
predictions (26)-(27), fixed earlier in `7ffc11a`. k=3, `--retry-pass`,
end-to-end strict on the 199 rule-matching tasks (`analysis/contract_text.py
--model luna|qwen`).

| model | tasks | manual_resolved | manual_summed | contract_text | contract |
|---|---|---:|---:|---:|---:|
| gpt-6-luna | rule-matching | 53.9% | 82.4% | 83.2% | 82.6% |
| | rest | 65.0% | 67.3% | 73.3% | 78.4% |
| Qwen 3.8 | rule-matching | 43.4% | **86.1%** | 69.5% | 79.6% |
| | rest | 69.8% | **74.1%** | 62.9% | 55.9% |
| | rule-matching, official | 24.6% | 45.6% | 41.5% | 51.6% |

- **(28) and (28Q) hold.** The note lifts the prose by 28.5 points on luna
  (95 tasks to 4, p = 6e-24) and 42.7 on Qwen (112 to 4, p = 9e-29). The
  convention is knowledge the manual lacked, on both models.
- **(29) holds on luna**: `contract_text` and `manual_summed` tie (+0.8
  points, 26 tasks to 19, p = 0.37).
- **(29Q) fails on Qwen, with the prose ahead**: `manual_summed` beats
  `contract_text` by 16.6 points, 69 tasks to 14 (p = 7e-10). The run
  commit's readings did not foresee this direction.
- **(26) holds** (`contract_text` beats `manual_resolved`, 88 tasks to 13)
  **and (27) holds** (the governed tools add to the text on Qwen, +10.1
  points, 64 tasks to 16, p = 3e-8).
- **Not predicted.** On the other 202 tasks luna's `contract_text` beats
  `manual_summed` (41 tasks to 21, p = 0.015), in the three average-fee
  families of the section above; on Qwen the governed `contract` trails
  `contract_text` there (30 tasks to 49, p = 0.04).

Qwen states its working and then the answer as its last paragraph, and the
official scorer marks that wrong; the end-to-end view credits it. The
upgrade is not even across arms (+40.5 points for `manual_summed` on the
rule-matching tasks, +28 for each contract arm), so under official verdicts
the order changes: `contract` leads, and `manual_summed` and `contract_text`
are close. Sampled upgraded answers were right in every arm, and answers
holding the gold anywhere but the last paragraph are rare (0-15 per arm and
subset) and were wrong when read. On luna the two views agree exactly.
Run health: Qwen's three repeats cost about $1.90 each; five
`manual_resolved` runs of 1,203 ended at an error or the turn limit and
count as wrong; gpt-6-luna's `manual_summed` cost $0.66 a repeat, no errors.

### The notes were plainer than the contract

The design was checked after (29Q) failed. The prompts were as built (one
system prompt per arm over all 401 traces; `manual_summed` is
`manual_resolved` plus the note and nothing else; both contract files
verbatim in `contract_text`), the configuration matched across arms, and the
harness between the two run commits differs only by the new arm. One thing
was not equal. The prose arm states both deciding facts as notes of their
own. The contract states them less plainly: its MATCHING RULE mentions null
only, with the empty-list clause about 28,000 characters later, and
`total_transaction_fees` speaks of each transaction "joined to **the fee
rule** that matches it" before saying to sum over matched pairs.

The traces fit that reading. A keyword count over repeat 1 (single-rule
policies: "most specific", "cheapest", "minimum fee per transaction" and
the like; approximate, so a direction rather than a measurement) finds
single-rule reasoning in 103 of Qwen's 199 `contract_text` runs on the
rule-matching tasks, against 37 of 199 on luna; in 49 of Qwen's 61 failed
`contract_text` runs, against 8 of 30 failed `manual_summed` runs. Luna
reads the contract as summing; Qwen often takes "the fee rule" at its word.
So (29Q) compared a note against a sentence that half-contradicts it, not
prose against the contract's form.

### The facts stated alike: predictions (30)-(31Q)

Experiment 5c tests that. `contract_text_noted` (`581feb1`) is
`contract_text` plus `DATA_NOTE` and `SUM_NOTE`, word for word, under the
headings and in the order `manual_summed` has them. Run commit `a960495`:
`manual_summed`, `contract_text` and `contract_text_noted` together in each
repeat, gpt-6-luna then Qwen 3.8, k=3, `--retry-pass`; the two older arms are
rerun so every test pairs within a run, and their earlier files serve as a
drift check (`analysis/contract_noted.py --model luna|qwen`).

| model | tasks | manual_summed | contract_text | contract_text_noted |
|---|---|---:|---:|---:|
| gpt-6-luna | rule-matching | 84.1% | 80.4% | **87.8%** |
| | rest | 68.2% | 73.8% | **77.7%** |
| Qwen 3.8 | rule-matching | 84.1% | 70.7% | **89.6%** |
| | rest | **75.4%** | 60.6% | 70.1% |
| | rule-matching, official | 45.7% | 38.9% | **54.6%** |

- **(30) and (30Q) fail, with the contract's text ahead.** Stated alike,
  the facts do better in the contract than in the prose on the
  rule-matching tasks: +3.7 points on luna (32 tasks to 13, p = 0.007) and
  +5.5 on Qwen (35 to 10, p = 3e-4; official 74 to 45, p = 0.01).
- **(31Q) holds**: the two notes lift Qwen's `contract_text` by 18.9 points
  (70 tasks to 8, p = 9e-14). On luna, where none was registered, they add
  7.4 (31 to 8).
- **No drift.** Each rerun arm is within 3 points of its earlier run on
  every subset (largest: luna's `contract_text` on the rule-matching tasks,
  -2.8 points, 8 tasks to 22), so experiments 5 and 5b stand.
- **On the other 202 tasks the models part.** Luna's noted text leads the
  prose by 9.6 points (51 tasks to 14), most of it in the average-fee
  families. Qwen's is behind by 5.3 points, not significantly (37 to 47,
  p = 0.33): it wins the credit family (35 of 57 task-runs against 3) and
  loses `fee_ids_by_at_aci` (17 of 60 against 60). There Qwen, reading the
  contract, matches `account_type` and `aci` strictly and lists too few
  rules, although the data note sits in the same prompt; read with the
  prose, it never does.

As fixed in the run commit, the contract's text ahead means **with the
facts alike, the contract's form adds to them** on the tasks the procedure
governs, on both models. One caveat: the noted arm states each fact twice
(in the contract and in the note), the prose once, so part of the lead may
be repetition rather than form. Run health: luna $1.97 and Qwen about $1.00
a repeat, no errors; one `manual_summed` run per Qwen repeat ended at the
turn limit. The family counts and the `fee_ids_by_at_aci` reading are
exploratory. Traces: `~/data/dce-held-results/exp5b/`, `exp5-qwen/`,
`exp5c/`.

### The note on tasks nobody read (exploratory)

`SUM_NOTE` was written after reading transcripts of 34 rule-matching tasks:
those `contract_text` solved and `manual_resolved` missed in both of
experiment 5's first two gpt-6-luna repeats. (28) was then tested on all
199 rule-matching tasks, those 34 included. A reviewer's objection follows:
the note may be fitted to the tasks that inspired it.
`analysis/heldout_note.py` rebuilds the 34 from the rows and repeats each
comparison on the other 165, which no transcript reading touched. No
Qwen transcript was read before the note was written, so on Qwen all 199
are unseen in that sense.

| on the 165 never read | gpt-6-luna | Qwen 3.8 |
|---|---|---|
| `manual_summed` vs `manual_resolved` | +19.2 points, 64 tasks to 4 | +33.9, 78 to 4 |
| `contract_text` vs `manual_summed` | -2.6, 15 to 18 (p = 0.73) | -16.0, 9 to 53 |
| `contract_text_noted` vs `manual_summed` (5c) | +2.2, 24 to 13 (p = 0.10) | +4.6, 23 to 7 (p = 0.005) |

**The second fact is knowledge, not a fit to the inspected tasks.** The note
lifts the prose by 19 and 34 points on tasks nobody read.

**The form gain is weaker on unread tasks.** On luna, experiment 5c's 3.7
points came mostly from the 34 inspected tasks (+10.8 there, 8 tasks to 0).
On the 165 unread ones it is +2.2 and not significant. On Qwen it holds at
+4.6.

So "with the facts stated alike, the contract's form adds to them" stands on
Qwen. On luna it rests largely on the tasks whose transcripts suggested the
note.

### Tools with the facts stated alike: predictions (41)-(42Q)

Experiment 5 found the governed tools ahead of the same contract pasted as
text by 10.1 points on Qwen's rule-matching tasks, and level on luna's. Both
arms carried the contract's original wording, which Qwen read as one rule
per transaction in about half its runs; experiment 5c then lifted Qwen's text
arm by 18.9 points with the two notes. So the +10.1 may be the wording, not
the route. Two reviews of the paper asked exactly this.

Experiment 5d tests it. `contract_noted` is `contract`, the governed arm,
plus `DATA_NOTE` and `SUM_NOTE` after its prompt, word for word and under the
headings `contract_text_noted` and `manual_summed` have them. Against
`contract_text_noted` it states the same facts in the same words and differs
only in the contract's route. `contract`, `contract_text_noted` and
`contract_noted` run together in each repeat, gpt-6-luna then Qwen 3.8, k=3,
`--retry-pass`; the two older arms are rerun so every test pairs within a
run, and their earlier files (experiments 5 and 5c) serve as a drift check
(`analysis/governed_noted.py --model luna|qwen`). Primary subset and measure
as experiments 5 and 5c.

- **(41)** gpt-6-luna and **(41Q)** Qwen 3.8: `contract_noted` and
  `contract_text_noted` tie on the rule-matching tasks: within 5 points and
  two-sided p >= 0.10.
- **(42Q)** Qwen 3.8: `contract_noted` beats `contract` there, one-sided
  p < 0.05: the notes repair the governed arm as they repaired the text.
- **(42)** gpt-6-luna: `contract_noted` and `contract` tie there.

Fixed before the run, how the outcomes read:
- (41Q) holding means Qwen's +10.1 for the tools was the original wording,
  not the route.
- (41Q) failing with the governed arm ahead means the lookup adds to the
  facts on Qwen even when they are stated alike: a delivery effect, and a
  model-dependent one if (41) holds.
- Failing with the text ahead means the route costs Qwen accuracy once the
  facts are plain.

**Results.** Run commit `9cb3643` (tag `exp5d-run`), all 401 tasks in each of
the six repeats, every row with its transcript. Qwen's retry pass reran 15
errored runs, and the last row of each counts. Cost: $9.01 on luna, $2.29 on
Qwen.

End-to-end strict, three repeats:

| model | subset | tasks | `contract` | `contract_text_noted` | `contract_noted` |
|---|---|---:|---:|---:|---:|
| gpt-6-luna | rule-matching | 199 | 82.2% | 88.1% | 86.3% |
| | rest | 202 | 78.2% | 79.5% | 76.7% |
| | all | 401 | 80.2% | 83.8% | 81.5% |
| qwen3.8-27b | rule-matching | 199 | 79.7% | 88.9% | 86.8% |
| | rest | 202 | 55.4% | 73.1% | 78.2% |
| | all | 401 | 67.5% | 81.0% | 82.5% |

- **(41) holds.** On luna, `contract_noted` is 1.8 points below
  `contract_text_noted` on the rule-matching tasks: 16 tasks to 23,
  p = 0.34.
- **(41Q) fails narrowly, with the text ahead.** On Qwen the gap is
  -2.2 points, inside the 5-point bound, but 10 tasks to 21 gives
  p = 0.071, below the registered 0.10. The task interval is [-4.5, +0.2].
  Clustered over question shapes, it is [-6.9, +1.9] (p = 0.39). Over fee
  families, it is [-5.8, +1.0] (p = 0.0015).
- **(42Q) holds.** The notes lift Qwen's governed arm by 7.0 points on the
  rule-matching tasks: 36 tasks to 9, one-sided p = 3e-5. The interval is
  [+4.2, +10.2]; over shapes, [+1.8, +13.2]. On the rest the lift is
  22.8 points (91 to 5), and over all 401 it is 15.0.
- **(42) fails: the notes lift luna's governed arm too.** The lift is
  +4.0 points on the rule-matching tasks: 22 tasks to 6, p = 0.004. The
  interval is [+1.8, +6.4]; over shapes, [+0.7, +8.4]. On the rest it is
  -1.5 (20 to 21, p = 1). The prediction assumed luna read the contract's
  original wording correctly. On these tasks, a plainer statement of the
  same two facts still adds 4 points.

As fixed before the run, (41Q) failing with the text ahead reads: **the
route costs Qwen accuracy once the facts are plain.** The size is about
2 points, and the significance depends on the clustering. Neither model
shows the tools ahead once both arms state the facts alike:
- luna: -1.8 on the rule-matching tasks, -2.3 over all 401;
- Qwen: -2.2 on the rule-matching tasks, +1.5 over all 401 (58 tasks to 53,
  p = 0.7).

Qwen's +10.1 for the tools in experiment 5, under the original wording,
does not survive stating the facts plainly in both arms, end-to-end. This
does not prove that the +10.1 was the wording: the route's effect on Qwen
depends on the wording and on the scoring view (below).

The other comparisons:
- **`contract` against `contract_text_noted`.** It is what experiment 5's
  pairing becomes once only the text arm carries the notes. On the
  rule-matching tasks, the text leads by 5.9 points on luna (11 to 27,
  p = 0.014) and by 9.2 on Qwen (7 to 43, p = 2e-7). The notes account for
  most of each gap: 4.0 of luna's 5.9, and 7.0 of Qwen's 9.2.
- **The official view.** It agrees on luna, whose answers are formatted the
  same in both views. On Qwen, the official scorer puts `contract_noted`
  ahead of `contract_text_noted` on the rule-matching tasks: 57.8% against
  52.4%, 75 tasks to 49, p = 0.024. The end-to-end view puts it 2.2 points
  behind. As in experiments 5 and 5c, Qwen's official scores turn on answer
  format, which differs by arm. Any route effect on Qwen is stated with its
  scoring view.
- **Drift.** Every rerun arm is within 3.0 points of its earlier files on
  every subset, so none is flagged. The largest gap is Qwen's
  `contract_text_noted` on the rest: +3.0, 39 tasks to 31.
- **Cost per run.**

  | model | arm | cost | turns | input tokens |
  |---|---|---:|---:|---:|
  | gpt-6-luna | `contract_noted` | 2.93 m$ | 7.2 | 70k |
  | gpt-6-luna | `contract_text_noted` | 1.58 m$ | 5.4 | 80k |
  | qwen3.8-27b | `contract_noted` | | 7.1 | 93k |
  | qwen3.8-27b | `contract_text_noted` | | 7.8 | 239k |

  Qwen's route meters output only. At the size of a single DABStep
  contract, the text arm is the cheaper of the two on luna, as at 1x in
  experiment 6.

Record: (41) and (42Q) hold; (41Q) and (42) fail. Both failures point the
same way as the thesis. Stating the two facts plainly helps both models'
governed arm. Once that is done, the route shows no advantage end-to-end
on either model, and on Qwen it may cost about 2 points. On Qwen's official
view, it leads by 5.4.

### A second benchmark, DataAgentBench: predictions (43)-(48)

Experiment 7 asks whether a contract an author writes from the data recovers
the knowledge DataAgentBench's builders wrote down as hints, and whether it
does the hints' work for an agent. Design:
`docs/superpowers/specs/2026-11-01-experiment-7-dataagentbench-design.md`.
Nine datasets, 40 queries (the leaderboard's set without MongoDB and
PATENTS), DAB pinned at bcc2e1b; its data, golds and validators are not
committed.

Offline, already scored (`contracts-dataagentbench/RECOVERY.md`, recovery
commit 898373b, before any agent run): **(43) fails** (draw A recovers 12 of
36 data-discoverable item-draws), **(43c) holds**, **(43w) fails** pooled.

Five arms run together in each repeat, gpt-6-luna and qwen3.8-27b, k=5,
`--retry-pass`: `dab_desc` (description only), `dab_hints` (plus DAB's hints),
`dab_contract` (plus the governed contract, draw A1), `dab_contract_text`
(draw A1's files in the prompt, plain tools) and `dab_hints_contract` (hints
plus the governed contract, draw B, corrected). Primary measure: DAB's own
`validate.py` on the harness's final answer. Analysis:
`analysis/dataagentbench.py`.

- **(44)** `dab_hints` beats `dab_desc` (manipulation check).
- **(45)** `dab_contract` beats `dab_desc`.
- **(46)** The recovered share, (`dab_contract` - `dab_desc`) / (`dab_hints`
  - `dab_desc`), is at least 0.5; falsified if its 95% interval (bootstrap
  over datasets) lies below 0.5; spanning 0.5 with the point below is
  inconclusive.
- **(47)** `dab_contract` and `dab_contract_text` show no detectable
  difference: within 5 points and two-sided p >= 0.10.
- **(48)** `dab_hints_contract` beats `dab_hints`.

Each directional test is a one-sided task-level sign test over the 40
queries on each query's pass rate over the five repeats, p < 0.05, and holds
only if the direction also holds on a majority of the datasets where the
arms differ. Every test is reported leaving out one dataset at a time; the
leaderboard form (mean of per-dataset pass rates) beside it, untested.
Leniency: overlong passes (an answer more than 200 characters longer than
the gold) per arm; arms more than 5 points apart in them are also compared
without those rows.

Fixed before the run, how the outcomes read: (44) failing means the hints do
not bite in this harness on this subset, and (45)-(48) are reported but not
read as support. (43) failing and (45) holding would mean the contract helps
through what the rubric scored partial or stated. (43c) holding means
recovery comes from the data, not from memory of DAB.

The pilot gate (`prep/dataagentbench/PILOT.md`, bd3ade4) ran before this
commit: neither floor rule fires, no dataset is left out, and on luna's one
repeat `dab_hints` did not lead `dab_desc` (23 against 25 of 40). Its rows
enter no test.

The runs are on the cluster, as designed, after experiment 5e frees the
namespace's scratch space. A local start at c6544a0 was stopped after 35
rows (25 luna, 10 Qwen, all repeat 1): about a row a minute, too slow for
the laptop. Those rows are kept apart (`~/data/dce-held-results/exp7/
aborted-local/`) and enter no test. To fit the 5 GiB scratch quota, the job
builds one dataset at a time (each checked against the committed content
digest, its raw source deleted once built) and runs one dataset at a time
with two workers, clearing the per-worker working copies between datasets.
The harness is unchanged. Rows `results/dataagentbench/exp7-<model>-r<i>.jsonl`.

#### Results (2026-11-06): (44) fails on both models, so (45)-(48) are not read as support

Run commit 77ca57c, every row; 200 units per model and repeat (Qwen's files
carry 0 to 2 retry-pass rows more), k=5, a transcript for every row, no
corrupted working copy. Analysis output: `uv run python
analysis/dataagentbench.py`. No dataset excluded (the pilot gate).

Accuracy, pooled over 40 queries x 5 repeats (leaderboard form beside):

| | `dab_desc` | `dab_hints` | `dab_contract` | `dab_contract_text` | `dab_hints_contract` |
|---|---|---|---|---|---|
| luna | 64.5 (61.2) | 64.0 (64.4) | 64.5 (60.8) | 64.5 (61.4) | 74.5 (73.6) |
| Qwen | 59.5 (61.0) | 67.5 (68.0) | 67.5 (69.3) | 70.0 (73.9) | 74.5 (78.4) |

Registered:

- **(44) fails on both models.** luna: hints - description -0.5 points,
  queries 10 to 9, p = 0.50. Qwen: +8.0, queries 12 to 6, p = 0.12, the
  direction holding in 7 of 8 differing datasets. The hints do not bite
  detectably in this harness on these 40 queries; the pilot's luna repeat
  had shown the same. By the reading fixed in advance, (45)-(48) below are
  reported, not read as support.
- (45) fails on both: contract - description luna +0.0 (8 to 10), Qwen
  +8.0 (11 to 7, p = 0.24).
- (46): luna undefined (no hints gain); Qwen 1.00, 95% [0.10, 2.88] over
  datasets, which would hold.
- (47) holds on both: contract looked up against pasted, luna +0.0 (8 to 6,
  p = 0.79), Qwen -2.5 (6 to 7, p = 1.0).
- (48): luna holds, +10.5 (14 to 5, p = 0.032; 6 of 9 datasets), but
  leaving out any one of crmarenapro, googlelocal, music_brainz_20k or
  stockmarket it fails, and most of it is music_brainz_20k (+46.7) and
  googlelocal (+30.0); Qwen fails, +7.0 (8 to 6, p = 0.40).

Leniency. Overlong passes (answer more than 200 characters longer than the
gold) are 6.5 to 11.5% of luna's runs per arm, under the 5-point trigger.
On Qwen they are 30.5 to 41.5%: Qwen states its working, and the
validators accept a long answer that contains the gold. The arms differ by
more than 5 points, so the comparisons are also read without those rows:
(45) +5.3 (9 to 3, p = 0.073); (46) 0.43, 95% [-0.67, 2.22], inconclusive;
(47) fails, -12.4 (3 to 6, p = 0.51) with few queries left; (48) +6.0, p =
0.39. Qwen's DataAgentBench results depend on how lenient the validators
are with a verbose answer.

What it means. On this benchmark's 40 queries, with these two models, the
benchmark's own hints do not detectably help, so it cannot test whether a
contract reproduces the hints' effect: the knowledge premise the DABStep
results rest on is not present here. Two readings hold up regardless: the
route makes no detectable difference with lenient grading on either model
(the DABStep delivery result, on a second benchmark), and the contract
added to the hints gives the highest accuracy on both models (74.5%),
concentrated in two datasets and not established. The author, with the
data, recovered a third of what the data reveals ((43)). Per-query
estimates over 40 queries in 9 datasets of 2 to 13 queries are noisy; the
leave-one-out readings above show how much one dataset moves each test.

### The two facts written into the contract: predictions (49)-(53)

Experiment 5d pasted the two notes into both arms' prompts, so it tested
governed delivery of the rest of the contract, not whether lookup delivers
the deciding facts better. Experiment 5e writes the facts into the contract
itself, at the point where each is used, in the notes' exact words, and puts
them in no prompt (`dce.plain`, the derived contract in `contract_plain/`;
`contract/` is unchanged). The governed arm's system prompt is identical to
`contract`'s, so it reaches the facts only by lookup: one
`lookup_domain("fees")` returns both.

Six arms run together in each repeat, gpt-6-luna then Qwen 3.8, k=3,
`--retry-pass`: `contract`, `contract_text`, `contract_plain`,
`contract_plain_text` (a 2x2 of route by wording), `contract_noted` (5d) and
`manual_summed` (5b). A scale block on Qwen, k=3, runs `manual_scaled_all`
(the prose KB at all 22 databases), `contract_scaled_all`,
`manual_scaled_1x` and `contract_scaled_1x` on experiment 6's 60 questions.
Design: `docs/superpowers/specs/2026-11-03-experiment-5e-facts-in-the-contract-design.md`.
Analysis: `analysis/facts_placed.py`.

Inference, one registered engine (`dce.inference`): the task scored as its
mean over the three repeats; the task-weighted mean difference; a two-sided
sign-flip test over the per-shape sums of the 25 rule-matching shapes
(enumerated when 16 or fewer shapes are non-zero, else 100,000 flips, fixed
seed); 90% and 95% intervals by inverting the same test. The shape bootstrap
and the task-level sign test are reported beside and decide nothing. Holm
over the four confirmatory predictions. Primary view: end-to-end on the 199
rule-matching tasks; all 401 and the official and exact views are
exploratory.

- **(49)** gpt-6-luna and **(49Q)** Qwen 3.8: with the facts in place, the
  governed route (`contract_plain`) does not lead the pasted contract
  (`contract_plain_text`) by 5 points or more: the 90% interval's upper end
  is below +5.
- **(50Q)** Qwen 3.8: `contract_plain` beats `contract`: shape-level
  p < 0.05 and a positive estimate.
- **(51)** gpt-6-luna: `manual_summed` is not worse than `contract` by 5
  points or more: the 90% interval's lower end is above -5.
- Estimates, no verdict: (50) luna, `contract_plain` - `contract`; (51Q)
  Qwen, `manual_summed` - `contract`.
- **(52)** Qwen 3.8: `manual_scaled_all` loses no more than 5 points against
  `manual_scaled_1x`: the exact 95% upper bound on runs lost, widened by the
  design effect over the six knowledge pieces, is below 5%. Run health
  first: a `manual_scaled_all` run that overflows the context or truncates
  a request is reported and counted wrong.
- **(53)** Qwen 3.8: `contract_scaled_all` uses fewer input tokens per run
  (fresh plus cached) than `manual_scaled_all`: one-sided sign test over the
  60 questions' mean input tokens, p < 0.05.
- **Drift check:** `contract` and `contract_noted` against 5d,
  `contract_text` and `manual_summed` against 5c, each within 3 points on
  every subset; a larger drift is reported and that arm's cross-run
  comparisons are not made.

Fixed before the run, how the outcomes read:
- An interval reaching past +5 or -5 is inconclusive and supports no claim
  of no effect. Said in advance: under this engine 5d's luna route interval
  was [-9.1, +5.6] (8 of 25 shapes non-zero), so a repeat of that spread
  leaves (49) inconclusive; that outcome is reported as such.
- (49Q) failing with the governed arm ahead means lookup delivers the
  deciding facts better than paste on Qwen, the effect 5d could not test.
- (50Q) holding means the plain wording repairs the governed arm without any
  prompt note; set beside `contract_plain` - `contract_noted`, it says
  whether the facts work as well placed in the contract as pasted in the
  prompt.
- (51) holding puts the prose manual with the two facts level with the
  contract on luna within one run, the comparison the paper so far made
  across runs.

#### Results (2026-11-05): (49), (49Q), (52), (53) hold; (50Q), (51) fail

Run commit 4897bfe (tag `exp5e-run`), every row; 2,406 units per model and
repeat (the Qwen files carry 7 to 15 retry-pass rows more, which the
analysis resolves), 240 per scale repeat, a transcript for every row. Drift:
every rerun arm within 1.8 points of its earlier run on every subset, so all
cross-run comparisons stand. One corrupted working copy in 15,191 rows, in
Qwen r3's `manual_summed`, whose prompt does not state the forbidden
operations. Analysis output: `uv run python analysis/facts_placed.py
--traces <held transcripts>`.

Accuracy, end-to-end strict, k=3, rule-matching (199) / all (401):

| | `contract` | `contract_text` | `contract_plain` | `contract_plain_text` | `contract_noted` | `manual_summed` |
|---|---|---|---|---|---|---|
| luna | 81.9 / 79.9 | 80.4 / 76.1 | 86.4 / 82.0 | 88.9 / 81.2 | 85.3 / 81.3 | 82.4 / 75.4 |
| Qwen | 79.1 / 67.0 | 72.0 / 67.1 | 83.8 / 72.7 | 89.6 / 79.6 | 87.4 / 82.0 | 84.8 / 79.7 |

Registered, rule-matching, end-to-end; Holm over the four:

- **(49) holds.** luna R (`contract_plain` - `contract_plain_text`): -2.5
  points, 90% [-8.3, +3.1], shape p = 0.61 (7 of 25 shapes non-zero); Holm
  p = 0.012. The upper end clears +5, so the governed route does not lead.
  It is non-superiority, not equivalence: the lower end reaches -8.3, and
  read as a tie it is inconclusive. The outcome said in advance to be
  likely (an interval past +5) did not occur.
- **(49Q) holds**, with the paste ahead. Qwen R: -5.9 points, 90% [-12.8,
  -0.4], 95% [-14.3, -0.0], shape p = 0.077, tasks 5 to 30; Holm
  p = 4e-5. With the facts in place the governed route does not deliver
  them better on Qwen; the pasted contract leads at the task level, not
  significantly at the shape level.
- **(50Q) fails.** Qwen P (`contract_plain` - `contract`): +4.7 points, 90%
  [+0.6, +8.5], shape p = 0.059 (Holm 0.12), tasks 32 to 10. Positive, as
  predicted, but the shape-level test does not reach 0.05.
- **(51) fails** (inconclusive). luna H (`manual_summed` - `contract`):
  +0.5 points, 90% [-6.9, +8.2], shape p = 0.95. Within one run the prose
  manual with the two facts and the contract are level in estimate, but the
  interval reaches past -5.
- Estimates: (50) luna P +4.5 points, 90% [-0.4, +10.3], shape p = 0.2,
  tasks 25 to 7; (51Q) Qwen H +5.7, 90% [-2.0, +14.5], shape p = 0.34.
- **(52) holds.** No `manual_scaled_all` run overflowed or truncated (180
  runs). It lost 0 of 180 runs against `manual_scaled_1x` (100.0% against
  97.2%); exact 95% upper bound 2.0%, design effect 1.00.
- **(53) holds.** `contract_scaled_all` used fewer input tokens on all 60
  questions, one-sided p = 9e-19: 133k against 920k a run. At one fixed
  price ($2 per million input tokens, uncached) $0.29 against $1.91 a run;
  cached, $0.05 against $0.26. Qwen's own meter bills output only: 0.34 and
  0.96 thousandths of a dollar.

Exploratory, rule-matching unless said:

- **The plain wording helps the paste more than the lookup on Qwen.** The
  interaction RxW (R minus R0, task by task) is -12.9 points, 90% [-22.6,
  -2.9], shape p = 0.016: in the original wording the governed route leads
  its paste by 7.0 (R0, shape p = 0.056); in the plain wording it trails by
  5.9. On luna RxW is -4.0, shape p = 0.23.
- **Facts placed against facts noted.** `contract_plain` - `contract_noted`:
  luna +1.2 (shape p = 0.28); Qwen -3.7 (90% [-8.0, -0.0], shape p = 0.1),
  and -9.3 over all 401 (shape p = 0.012). On Qwen the facts work less well
  placed in the contract and looked up than pasted as prompt notes beside
  the governed contract.
- **F, the pasted plain contract against the prose manual with the facts**
  (`contract_plain_text` - `manual_summed`): luna +6.5 (90% [+2.0, +11.5],
  shape p = 0.014); Qwen +4.9 (90% [+0.9, +8.4], shape p = 0.059). Over all
  401, luna +5.8 (p = 0.038), Qwen -0.1. With the same facts in the same
  words, the contract's text leads the prose on the rule-matching tasks on
  both models: the form result of 5c, now within one run.
- **Scoring views.** luna's official view equals its end-to-end view;
  exact matching moves R, P and F toward zero (R -1.0, P +0.5, F +4.4,
  shape p = 0.012) and H to -2.8 (shape p = 0.18). On Qwen the official view reverses R (+7.5, shape
  p = 0.19) and exact final-paragraph gives R +1.5: Qwen's R is largely
  about answer format. Its P holds in every view (official +11.4, shape
  p = 0.0075; exact final paragraph +4.7, p = 0.0011).
- **Lookup log.** Before the first query naming `fees`,
  `lookup_domain("fees")` came in 83% of luna's governed runs and 81 to 82%
  of Qwen's, alike across the three governed arms; `list_metrics(fees)` in
  56 to 62% of luna's runs and 1 to 5% of Qwen's. Every wrong governed run
  on a rule-matching task the governed arm lost to its paste had fetched
  the fees domain first (luna 31 and 34 runs, Qwen 37 and 52): "fetched,
  not used", none "never fetched". The governed arm's losses are not
  failures to look the facts up. *Clarified 2026-11-09:* the pairs are
  `contract` against `contract_text` (luna 31, Qwen 37) and
  `contract_plain` against `contract_plain_text` (luna 34, Qwen 52). The
  split counts any of three fees lookups; re-run on `lookup_domain("fees")`
  alone, which returns both facts, every one of these runs had made that
  call before its first fee query.

What it means. With the facts written into the contract and found only by
lookup, the route does not beat the paste on either model, and on Qwen the
paste leads at the task level. This extends 5d's finding, that the route
adds nothing once the facts are stated alike, from notes in both prompts to
facts written into the contract. The plain
wording helps the governed contract on both models (luna +4.5, Qwen +4.7,
neither shape-significant), and helps the paste more. Every lost governed
run had fetched the facts, so the difference is in use, not retrieval. At
22 databases the prose KB held its accuracy on Qwen and cost about seven
times the input of lookup.

### The second note on fresh questions: predictions (54)-(55Q)

The second note (`SUM_NOTE`) was written after reading the transcripts of
34 rule-matching tasks, and every test of it since has reused DABStep's 401:
the 165 never read share question shapes with the 34, and the 105 in shapes
nobody read are an exploratory reading. Experiment 5f tests the frozen note
on total-fee questions DABStep does not ask, written and graded before any
run. Design:
`docs/superpowers/specs/2026-11-06-experiment-5f-fresh-instances-design.md`.

Tasks (`prep/fresh/tasks.json`, from `prep/fresh/make_tasks.py`, seed 5):
120 total-fee questions over DABStep's database, in its wording and with
its answer guideline.
- Part A, 80 fresh instances of read shapes: the 40 merchant-months no
  DABStep `total_fees_month` task names, and 40 merchant-days (8 per
  merchant) no DABStep task of any family names.
- Part B, 40 questions in four shapes absent from DABStep's 450, 10 each,
  2 per merchant: a quarter, one card scheme in a month, credit cards in a
  month, a 7-day window.
- Golds through `analysis/coverage.py`'s `FEE_SUM` over
  `analysis/macro.sql`. Precondition, met before generation: the same code
  reproduces DABStep's gold on all 45 covered total-fee tasks, exactly to
  the cent. Part A's
  golds also agree with `coverage.py`'s own family handlers.
- Informativeness: on all 120 tasks the gold differs from the single-rule
  answer (each transaction charged by its lowest-id matching rule only) by
  more than 0.5%; the single-rule answer is 36% to 93% of the gold, median
  64%. Every task separates the two conventions.

Three arms run together in each repeat, `--retry-pass`, gpt-6-luna then
Qwen 3.8, k=3, through the `dabstep_fresh` benchmark (DABStep's database,
arms, prompts and scorer): `manual_resolved` (the manual and the first
note), `manual_summed` (plus `SUM_NOTE`, word for word as in 5b) and
`contract`, a reference. 2,160 runs. Analysis: `analysis/fresh_note.py`.

Primary view end-to-end strict: a run that errors or hits the turn limit is
wrong. The official view is printed beside it.

- **(54)** gpt-6-luna and **(54Q)** Qwen 3.8, Part A: `manual_summed` beats
  `manual_resolved`: one-sided sign test over the 80 tasks, each scored 0-3
  by its correct runs, ties dropped, p < 0.05; and the direction holds in
  both shapes.
- **(55)** gpt-6-luna and **(55Q)** Qwen 3.8, Part B: the same test over
  the 40 tasks, the direction holding in at least three of the four shapes.
- The direction holds in a shape when `manual_summed` has strictly more
  correct runs than `manual_resolved`, pooled over the shape's tasks and
  the three repeats; a tie does not hold.
- Estimates, no verdict: `manual_summed` - `manual_resolved` and
  `manual_summed` - `contract` on each part, in points, with a 90% bootstrap
  interval over tasks.

Fixed before the run, how the outcomes read:
- (54)/(54Q) holding: the note carries to new instances of the read shapes,
  outside the test set, and the adaptive-reuse threat no longer carries the
  held-out claim on those shapes.
- (55)/(55Q) holding: it carries to total-fee shapes nobody read.
- Failing on A and holding on B, or the reverse, is reported as such.
- With two shapes in A and four in B, no shape-level test is run; the
  direction per shape is printed.
- What 5f cannot show: anything about questions that need other knowledge,
  or that the summing convention is right. The golds follow DABStep's
  convention; 5f tests whether stating it helps an agent apply it.

No transcript is read before the analysis is run and recorded. Smoke:
`results/dabstep_fresh/exp5f-smoke6.jsonl`, six tasks from the runner's
stratified sample (two per Part A shape, one quarter, one scheme in a
month), three arms, gpt-6-luna: 18 rows, all answered, none errored or hit
the turn limit, every transcript written. Checked for health only; its
accuracy was not read and it is used in no result.

Deviation, 2026-11-10 16:15: a health check read the job log's last 15
lines, which held the runner's own end-of-repeat summary for Qwen r2 (one
arm's per-shape counts on two shapes, and its paired McNemar counts of
`manual_resolved` and `manual_summed` against `contract`). The predictions,
the test and `analysis/fresh_note.py` were fixed in the run commit before
the run, so nothing that was read could change the analysis; later health
checks read only file sizes and the log's `==` lines.

#### Results (2026-11-10): (54), (54Q), (55) and (55Q) all hold

Job done 2026-11-10 23:00, 31 h. `results/dabstep_fresh/exp5f-{luna,qwen}-r{1,2,3}.jsonl`,
copied from the archive with sha256 verified; transcripts held off-repo.
Health: 2,160 units, each stamped `b8bd3a3` and the task file's hash, each
with its transcript; spend $8.23 ($4.92 luna, $3.31 Qwen). gpt-6-luna: no
error, no forced answer, no corrupted copy. Qwen 3.8: 15 units still errors
after the retry pass, all request timeouts and all `manual_resolved`; 4 more
hit the turn limit with no answer (1 `manual_resolved`, 2 `manual_summed`,
1 `contract`); forced answers at the turn limit 200 of 360 in
`manual_resolved`, 8 in `manual_summed`, 6 in `contract`, mean turns by arm
27.8, 16.9, 11.9; 7 corrupted copies, all `manual_resolved`. All count as
wrong in the primary view. `analysis/corruption.py` reads DABStep's own
tasks only (`results/*.jsonl`, benchmark `dabstep`), so the paper's
cross-run corruption counts exclude 5f; 5f adds 7 corrupted copies in 1,440
runs whose prompt did not state the forbidden operations (all Qwen,
`manual_resolved`) and none in 720 that did.

`uv run python analysis/fresh_note.py`, end-to-end strict, correct runs of
3 per task, as a share:

| | Part | `manual_resolved` | `manual_summed` | `contract` | tasks summed/resolved, p | shapes |
|---|---|---|---|---|---|---|
| (54) luna | A (80) | 32.9% | 90.8% | 99.6% | 74 / 1, 2e-21 | 2 of 2 |
| (55) luna | B (40) | 25.0% | 93.3% | 100.0% | 39 / 0, 1.8e-12 | 4 of 4 |
| (54Q) Qwen | A (80) | 0.0% | 92.9% | 99.2% | 80 / 0, 8.3e-25 | 2 of 2 |
| (55Q) Qwen | B (40) | 0.0% | 91.7% | 100.0% | 40 / 0, 9.1e-13 | 4 of 4 |

All four hold. Lift of `manual_summed` over `manual_resolved`, 90%
bootstrap over tasks: luna +57.9 [+52.1, +63.3] on A, +68.3 [+61.7, +75.0]
on B; Qwen +92.9 [+90.0, +95.8] on A, +91.7 [+87.5, +95.8] on B. The
direction holds in every shape on both models (Part B per shape, luna:
quarter 33/97, scheme 17/90, credit 13/87, window 37/100; Qwen 0 against
87 to 93). The official view gives the same verdicts on all four, as does
luna's official view number for number; Qwen's official scores are lower
(`manual_summed` 51.7% on A, 45.0% on B; `contract` 53.3% on both) for the
answer-format reason known from 5d.

Estimates, no verdict: `manual_summed` - `contract`, end-to-end, -8.8
[-12.1, -5.8] (luna A), -6.7 [-10.0, -3.3] (luna B), -6.2 [-9.6, -3.3]
(Qwen A), -8.3 [-12.5, -4.2] (Qwen B). The note carries most, not all, of
what the contract does on these questions.

Read as fixed before the run: the note carries to new instances of the read
shapes and to four total-fee shapes nobody read, on both models, so the
adaptive-reuse threat no longer carries the held-out claim for total-fee
questions. It shows nothing about questions that need other knowledge.

Exploratory, read after the analysis (answers only, no transcript): what
`manual_resolved` answers. Within 0.5% of the gold, of the single-rule total,
or neither, over 360 runs: luna 109 / 60 / 173 (18 gave no number); Qwen
2 / 53 / 282 (8 no number, 15 errors). Without the note luna sums on about
a third of runs; Qwen applies neither convention and mostly runs to the
turn limit.

### Both notes on gpt-6-sol: predictions (56S)-(57S)

**Registered before any row; results follow.**

gpt-6-sol is the one repeated model that never got the second note. Its
`manual_resolved` scored 69.3% on the rule-matching tasks in a run of its
own, against the panel's `manual_prompt` 68.5% and `contract` 79.4%: the
first note recovered 77% of the contract's lead over all tasks and almost
none of it on these. So the paper's attribution of the lead to two facts
rests on gpt-6-luna and Qwen 3.8, and its table has an empty column.

Experiment 5g runs four arms together in each repeat, gpt-6-sol, k=3,
`--retry-pass`, the 401 golded DABStep tasks: `manual_prompt`,
`manual_resolved`, `manual_summed` and `contract`. Nothing is new in the
harness: the arms, the two notes (`DATA_NOTE`, `SUM_NOTE`, never reworded)
and the contract are those of experiments 5 and 5b. 4,812 runs.
Analysis: `analysis/sol_notes.py`, committed in `0485b35` and tested on
synthetic rows only.

Inference is the engine registered for experiment 5e (`dce.inference`): the
task scored as its mean over the three repeats; the task-weighted mean
difference; a two-sided sign-flip test over the per-shape sums of the 25
rule-matching shapes; 90% and 95% intervals by inverting the same test. The
shape bootstrap and the task-level sign test are reported beside and decide
nothing. Primary view: end-to-end on the 199 rule-matching tasks. The hard
tasks, all 401, and the official and exact views are reported and are
exploratory. On gpt-6-sol the official and end-to-end views have so far
agreed exactly.

- **(56S)** `manual_summed` beats `manual_resolved`: shape-level p < 0.05
  and a positive estimate. It is the one confirmatory test, so no
  multiplicity correction applies.
- **(57S)**, an estimate with no verdict: `manual_summed` - `contract`,
  with its 90% and 95% intervals.
- Reported beside, in point estimate: the share of the contract's lead over
  `manual_prompt` that the first note and both notes recover.
- **Drift check:** `manual_prompt` and `contract` against the panel
  (`gpt6-panel-r*`), `manual_resolved` against `gpt6-resolved-r*`, each
  within 3 points on every subset; a larger drift is reported and that
  arm's cross-run comparisons are not made.

Fixed before the run, how the outcomes read:
- (56S) fails: the two-fact attribution is not extended to gpt-6-sol, and
  the paper says it holds on two of the three repeated models.
- (56S) holds and both notes recover more than half of the contract's lead
  on the rule-matching tasks: most of the lead there is the two facts, on
  this model too.
- "Level with the contract" is said only if, besides, the 90% interval of
  (57S) lies within -5 and +5 points. Said in advance: under this engine
  gpt-6-luna's interval for the same contrast was [-6.9, +8.2], so a
  repeat of that spread leaves it an estimate, and it is reported as one.
- (56S) holds and the notes recover half of the lead or less: the second
  note lifts the manual, and most of gpt-6-sol's lead is something else.
  That is a result about this model, reported as such.
- Why the outcome is open: on gpt-6-sol the first note moved the families
  that need only the right set of rules and left the total-fee families
  where they were (`total_fees_month` 40 of 60 against the contract's 60).
  The summing note addresses those families, but its effect on a model
  that already scores 69% is not known.

Run health: a run that ends at an error or the turn limit counts as wrong;
`--retry-pass` gives each such unit one more attempt. No result line is
read before all three repeats are archived: health is checked from the
job's `==` lines, file sizes and row counts, never from a log tail. No
transcript is read before the analysis is run and recorded.
Smoke: `results/exp5g-smoke6.jsonl`, six tasks from the runner's own
order, four arms, 24 runs, all answered; health only, used in no result,
and its scores were not read.

Expected cost: $45 to $65 a repeat (the smoke's 24 runs cost $0.94; the
earlier `manual_resolved` run cost $11.40 a repeat). The job's
`--max-spend` is an authorisation ceiling sized off the ledger's reserve,
not a forecast.

**Amendment, 2026-11-23, while the job was running and before any result
row was read.** A code review of `analysis/sol_notes.py` by two models of
other families, given the script, its tests and this plan and no rows,
found cases the plan did not settle. They are settled here, and the script
changed to match, before the results are opened:
- *Incomplete rows.* Nothing is reported unless every repeat holds each of
  the 401 tasks exactly once in each of the four arms, with the 199
  rule-matching tasks in their 25 shapes. Before, a missing run would have
  counted as wrong without notice. The drift check likewise skips an
  earlier run that lacks the arm.
- *Exactly half.* The shares of the lead are exact fractions of run counts.
  "More than half" is read exactly, so a share of exactly one half is "half
  of the lead or less", as the plan says; float accuracies could round it
  the other way.
- *No lead.* If the contract does not lead `manual_prompt` on the
  rule-matching tasks, no share is defined, and the reading is: the second
  note lifts the manual, and the contract has no lead on these tasks to
  attribute. The plan had no line for this case.
- *(56S) fails.* The printed reading now carries the plan's second half,
  that the attribution holds on two of the three repeated models.
- *Level within 5.* The engine finds an interval end to 1e-7, from the
  inside. An end within that distance of the 5-point bound is not counted
  as inside it.

The contrasts, the test, the primary view and subset, and the readings of
the cases the plan did name are unchanged.

#### Results (2026-11-23): (56S) holds; (57S), an estimate, puts the noted manual ahead

Job done 2026-11-23 20:25, 10 h, three repeats of about 3 h each.
`results/exp5g-sol-r{1,2,3}.jsonl`, copied from the archive with sha256
verified; transcripts held off-repo. Health: 4,812 units, each stamped
`17f362f` and the golds' hash, each with its transcript; no error, no
forced answer, no empty answer, no corrupted copy; spend $155.11 ($51.42,
$51.95, $51.74 by repeat; $35.13 `manual_prompt`, $34.75
`manual_resolved`, $27.97 `manual_summed`, $57.26 `contract`). No result
line was read before the third repeat was held.

`uv run python analysis/sol_notes.py` at `a222b09`, end-to-end strict,
k=3. On gpt-6-sol the official view gives the same numbers throughout.

| | `manual_prompt` | `manual_resolved` | `manual_summed` | `contract` |
|---|---:|---:|---:|---:|
| rule-matching (199) | 68.3% | 69.0% | 89.3% | 78.9% |
| hard (332) | 59.3% | 74.3% | 88.0% | 79.1% |
| all (401) | 65.0% | 77.6% | 88.8% | 81.0% |

- **(56S) holds.** `manual_summed` beats `manual_resolved` on the
  rule-matching tasks by 20.3 points: 90% [+11.6, +29.5], 95% [+9.7,
  +31.5], shape p = 6.1e-05 (15 of 25 shapes non-zero); shape bootstrap 95%
  [+11.0, +30.4]; tasks 75 to 1, p = 2.0e-21. Hard tasks +13.7 (shape p =
  0.006), all tasks +11.2 (p = 0.0069), both exploratory.
- **(57S), estimate, no verdict.** `manual_summed` - `contract` on the
  rule-matching tasks: +10.4 points, 90% [+1.6, +19.6], 95% [+0.6, +22.0],
  shape p = 0.031 (10 of 25 shapes non-zero); tasks 33 to 2. The noted
  manual is ahead of the contract in estimate. The 90% interval does not
  lie within -5 and +5, so "level with the contract" is not said. Hard
  tasks +8.8, all tasks +7.8.
- **Shares of the contract's lead over `manual_prompt`, point estimates.**
  Rule-matching: lead 10.6 points, first note 6%, both notes 198%. Hard:
  lead 19.8, 76% and 145%. All: lead 16.0, 79% and 149%.
- **Drift check passes.** Each rerun arm is within 0.5 points of its
  earlier run on every subset (`manual_prompt` -0.2, -0.2, -0.1; `contract`
  -0.5, -0.3, -0.1; `manual_resolved` -0.3, 0.0, +0.2).
- **Exact views, exploratory.** Scored on the exact answer, the second
  note's lift is +14.2 on the rule-matching tasks (shape p = 2.4e-04) and
  the noted manual's lead over the contract +5.0 (95% [0.0, +13.3], shape p
  = 0.086).

Read as fixed before the run: (56S) holds and both notes recover more than
half of the contract's lead on the rule-matching tasks, so most of the lead
there is the two facts, on this model too. The paper's attribution now
covers all three repeated models. The first note alone does almost nothing
on gpt-6-sol's rule-matching tasks (+0.7, shape p = 0.83), as in its
earlier run; the second note carries the lift.

Exploratory, read after the analysis (verdicts only, no transcript):
- The three total-fee families (45 tasks, 135 runs per arm):
  `manual_prompt` 98, `manual_resolved` 93, `manual_summed` 134, `contract`
  134. The note takes the manual to the contract there, as the plan asked.
- The noted manual's lead over the contract is in four what-if shapes, 34
  of the 199 tasks: moving a merchant's fraudulent transactions to another
  ACI (20 tasks), and which card scheme a merchant should steer traffic to
  (5, 5 and 4 tasks). On them `contract` is right in 0 of 102 runs and
  `manual_summed` in 58; `manual_prompt` 1, `manual_resolved` 2. On the
  other 165 rule-matching tasks the two are level (`manual_summed` 475 of
  495 runs, `contract` 471). These are counterfactual and optimisation
  questions, for which the contract's fee definitions are a building block
  and not the answer (`DERIVED` in `analysis/coverage.py`). With the summing
  convention stated, gpt-6-sol works them out from the manual, and with the
  contract it does not. Over the same shapes without the rule-matching
  restriction (39 tasks, 117 runs) gpt-6-luna's contract arm was right in
  29 runs in experiment 5.

Exploratory, transcripts read after the analysis was recorded (2026-11-23;
the `contract` and `manual_summed` runs of the 34 tasks, three repeats:
five read in full, the rest classified by their SQL and answers with a
pattern match, which is approximate):
- *Card-scheme steering, 9 tasks, 27 runs an arm.* The gold prices all of
  the merchant's payments under each scheme's rules and takes the
  cheapest. The contract arm copies the contract's matching predicate as
  written. That predicate ties a fee rule to the payment's own card
  scheme, so the query totals what each scheme charged on the payments
  that already used it. The last fee query has that form in 21 of 27 runs
  (26 of 27 ran one), and the answer names the gold's scheme in 18 of 27
  with a fee about a third of the gold's (task 2644: `NexPay:108.50`
  against `NexPay:347.81`); none gives the gold's fee. The runs say why:
  "adhere strictly to the governing match predicates without any
  adaptations"; "the theoretical costs are invalid due to incomplete
  coverage, I should focus on the observed scheme cost". `manual_summed`
  writes its own matching, applies each scheme's rules to every payment
  and is right in 25 of 27.
- *Moving fraud to another ACI, 25 tasks, 75 runs an arm.* The task's
  answer guideline asks for an ACI in the format `{card_scheme}:{fee}`.
  The contract arm answers with a card scheme in 65 of 75 runs (its fee
  queries group by scheme in 50) and with a wrong ACI in the other 10.
  `manual_summed` answers with an ACI in 52 of 75, the gold's in 33.
- Reading, revised the same evening after reading the reasoning of all 27
  steering runs of the contract arm: the contract does not stop the agent
  from posing the hypothetical. The reasoning weighs "actual fees per
  scheme" against "hypothetical rerouting" in 15 of 27 runs and settles on
  the first. What it cites, by a pattern match over the reasoning
  summaries (a count of mentions, not a causal test):
  - *Payments that match no rule*, 23 of 27 runs (8 of 27 in
    `manual_summed`). Under another scheme most payments match no rule
    (NexPay: 364 of 1,212 in task 2644), and the run calls the
    hypothetical total "invalid due to incomplete coverage". The summing
    note says "A transaction that no rule matches adds nothing"; the
    contract says only "sum only over matched (transaction, rule) pairs".
  - *The session's time report*, 21 of 27 runs (6 of 27 in `manual_summed`
    mention a budget of some kind). Every governed query result carries
    the contract session's state, here `"session": {"remaining":
    {"elapsed_seconds": ...}}`: the seconds elapsed, with no limit set in
    this contract. The timer is correct and is part of the governed route
    as designed; the plain tools return no such field. Of the 27 runs, 8
    read it as time elapsed and 9 as time left ("about 11 seconds left",
    "a time budget with 10 remaining"), and 11 say they should hurry or
    keep queries light.
  - *The declared definitions*, 7 of 27 runs: "adhere strictly to the
    governing match predicates without any adaptations", "avoid
    introducing any fabricated fee metrics", "comparing against existing
    schemes seems easier". The contract's warning-level rule
    `use_declared_fee_definitions` asks for that; the validator raised it
    in none of these runs.
  Which of the three decides the outcome is not separated; a rerun of the
  contract arm on these tasks with each changed in turn would. One model,
  one run, read after the result; not tested on gpt-6-luna or Qwen 3.8.

### Does disagreement between repeats point to the missing fact? Predictions (58)-(59Q)

**Registered before anything was computed; results follow.**

The summing rule was found by reading the transcripts of 34 tasks chosen
with the reconstructed golds (*The prose lacked a second fact*). A team
without reference answers cannot choose that way. This analysis asks
whether a signal that needs no reference answer, the agent disagreeing with
itself across repeats, points to the same tasks. It uses rows already in
`results/`; no new run. Nothing about this relationship had been computed
or looked at when this plan was committed, and the analysis
(`analysis/disagreement.py`) was tested on synthetic rows only.

**Definitions.**
- *Value.* What a run submitted. DABStep: the final paragraph of its
  answer, the text the end-to-end view grades; none if the run gave no
  answer. LiveSQLBench: the result table of its graded SQL, run read-only
  on the task's database under the grader's own cleaning; none if there is
  no SQL or it fails or times out.
- *Agree.* Two runs agree when both have a value and the benchmark's own
  scorer accepts one against the other, in either order (DABStep's scorer;
  LiveSQLBench's table match under the task's order flag).
- *Flagged.* A task is flagged on a model and arm when its three repeats do
  not all agree with each other.
- *Target, DABStep.* A task is note-fixable on a model when `manual_summed`
  is right in at least two more repeats than `manual_resolved`,
  end-to-end. These are the tasks whose transcripts would show the missing
  convention. Beside it, a target that uses no gold: the 45 total-fee tasks
  (the three total-fee families of `analysis/coverage.py`).
- *Target, LiveSQLBench.* The tasks the two Opus raters both call
  undetermined (132), against those both call determined (138); the 32 they
  split on are dropped.

**Runs.** DABStep, the 401 golded tasks, the arm before the summing note,
`manual_resolved`: gpt-6-luna (`exp5-luna-r*`) and Qwen 3.8
(`exp5-qwen-r*`), with `manual_summed` from `exp5b-luna-r*` and
`exp5-qwen-r*` for the target. gpt-6-sol is added with the same
definitions when experiment 5g is in, and is not part of the predictions.
LiveSQLBench, the 302 primary tasks, `manual_prompt`: gpt-6-luna
(`luna-r*`) and Qwen 3.8 (`qwen38-r*`).

**Reported per model.** The share of tasks flagged; recall (the share of
target tasks flagged); precision (the share of flagged tasks in the
target); the base rate (the target's share of all tasks); and, as the
reference a team with gold answers would have, the target's share among
tasks the arm gets wrong in at least two repeats.

- **(58)** gpt-6-luna and **(58Q)** Qwen 3.8, DABStep: flagged tasks are
  enriched in note-fixable tasks: precision above the base rate, one-sided
  Fisher exact p < 0.05.
- **(59)** gpt-6-luna and **(59Q)** Qwen 3.8, LiveSQLBench: flagged tasks
  are enriched in undetermined tasks among the 270: the same test.
- Estimates, no verdict: among tasks an arm gets wrong in all three
  repeats, the share where the three repeats agree (one repeated wrong
  value), for target and other tasks, on each benchmark and model.

Fixed before computing, how the outcomes read:
- Disagreement is called a usable locator on a benchmark and model only if
  it flags at least half of the target tasks (recall of 0.5 or more) at a
  precision of at least twice the base rate. A prediction that holds
  without that is reported as enrichment that misses most of the target.
- If at least half of the target tasks that are wrong in all three repeats
  give one repeated value, the reading is that the missing fact mostly
  produces a repeatable wrong answer, which agreement between repeats
  cannot see, and reference answers are needed to find it.
- A task right in every repeat cannot be flagged, and target tasks are
  right less often, so enrichment says where to look and not why. The
  repeated-value estimate is the one that bears on why.
- No multiplicity correction; the four tests are read one by one, and the
  paper reports all four.

**Results (2026-11-23, `analysis/disagreement.py` at `e6d2130`; the Qwen
LiveSQLBench column corrected the same day, see the last bullet).** All four
predictions hold.

| | DABStep, luna | DABStep, Qwen | LiveSQLBench, luna | LiveSQLBench, Qwen |
|---|---:|---:|---:|---:|
| tasks | 401 | 401 | 270 | 270 |
| target tasks | 65 | 105 | 132 | 132 |
| flagged | 39% | 37% | 46% | 40% |
| recall | 77% | 88% | 64% | 58% |
| precision | 32% | 62% | 69% | 71% |
| base rate | 16% | 26% | 49% | 49% |
| reference, with gold answers | 41% | 62% | 69% | 67% |
| Fisher p, one-sided | 1e-11 | 2.5e-36 | 8.6e-10 | 1.3e-09 |
| prediction | (58) holds | (58Q) holds | (59) holds | (59Q) holds |
| usable locator, as fixed | no | yes | no | no |
| wrong three times, one repeated value: target | 15 of 40 | 13 of 94 | 38 of 108 | 40 of 104 |
| the same, other tasks | 42 of 76 | 39 of 58 | 25 of 48 | 31 of 51 |

**gpt-6-sol, added with the same definitions when experiment 5g was in
(2026-11-23); not part of the predictions.** DABStep, `manual_resolved`
before the note and `manual_summed` for the target, both from the 5g
co-run: 401 tasks, 48 note-fixable. Flagged 22%, recall 71% (34 of 48),
precision 39%, base rate 12%, one-sided Fisher p = 3.6e-15; reference with
gold answers 56%. The bar for a usable locator is met: recall is above
half and precision is about 3.2 times the base rate. No verdict was
registered for this model. Wrong in all three repeats with one repeated value: 14 of 33
target tasks (42%), 20 of 30 others (67%). The 45 total-fee tasks, no gold
used: recall 62% (28 of 45), precision 32% against a base rate of 11%, p =
3.2e-10. gpt-6-sol disagrees with itself less often than the other two
models (22% of tasks against 39% and 37%), so the flag set is smaller and
catches fewer of the total-fee tasks; the reading of the repeated-value
estimate is unchanged (under half).

- **Flagged tasks are enriched in the target on both benchmarks and both
  models.** On DABStep, three repeats that do not agree catch 77% and 88% of
  the tasks the summing note fixes, among 39% and 37% of all tasks.
- **Against the bar fixed in advance, only Qwen on DABStep is a usable
  locator.** gpt-6-luna on DABStep misses it narrowly: its precision, 50 of 156
  flagged tasks, is 1.98 times the base rate where the bar is twice. On LiveSQLBench the bar
  was out of practical reach: with a base rate of 49%, twice the base rate
  is 98%, which only a flag set made up almost wholly of target tasks would
  meet. That is a defect of the bar as written, seen only after the run,
  and the verdict stands as registered. The two misses differ: gpt-6-luna
  on DABStep catches most of the target (50 of 65) and misses on precision;
  on LiveSQLBench recall passes and the precision bar is the one out of
  reach.
- **Disagreement is about as precise as choosing failures with gold
  answers.** Its precision against the reference is 62% against 62% (Qwen,
  DABStep), 69% against 69% and 71% against 67% (LiveSQLBench), and 32%
  against 41% (luna, DABStep).
- **With no gold in the target either:** flagged tasks hold 42 of the 45
  total-fee tasks on gpt-6-luna and 44 on Qwen (recall 93% and 98%;
  precision 27% and 30% against a base rate of 11%).
- **A missing fact mostly makes the answers scatter.** Among tasks wrong in
  all three repeats, the target tasks give one repeated value in 38%, 14%,
  35% and 38% of cases, the other tasks in 55%, 67%, 52% and 61%. By the
  reading fixed in advance (a repeated value in at least half), a missing
  fact does not mostly produce a repeatable wrong answer; it does so in a
  minority of tasks, and those are the ones agreement between repeats
  cannot see.
- Limits: no task right in every repeat was flagged, in any of the four
  analyses, so part of the enrichment is that target tasks are wrong more
  often; flagging says where to look, and a person still has to read the
  flagged tasks to find the fact. One benchmark's one convention, and one
  set of model labels.
- **Corrections after a code review (2026-11-23).** The plan says a task
  right in every repeat cannot be flagged. That does not follow: the
  scorers match within a tolerance, so three answers can each match the
  gold while the two outermost do not match each other. It did not happen
  here (0 such tasks in each of the four analyses). The review also asked
  what the script does with incomplete rows and with a replay that fails
  for a reason of its own. Checked on these rows: every task has one run in
  every repeat (401 and 302 tasks); of 1,812 LiveSQLBench replays, 10 gave
  no value, each a SQL error of the kind the grader itself grades wrong.
  The script now stops at an incomplete roster, counts as "no value" only
  the failures the grader counts, and prints a dash where a share has no
  denominator. A run that ended at an error or the turn limit now has no
  value whatever text its row carries, as the plan says (three Qwen DABStep
  rows carried an error message). None of this changes a number.
- **Empty results, a sensitivity reading (2026-11-23).** The benchmark's
  matcher never accepts an empty table, so by the registered rule two runs
  that both return no rows do not agree. On gpt-6-luna three open tasks
  return an empty table in all three repeats and are flagged for that
  reason alone; Qwen has no such task. Letting two empty tables agree
  (`--empty-agrees`) gives gpt-6-luna: flagged 44%, recall 62%, precision
  68%, p = 8.1e-09, and 41 of 108 target tasks with one repeated value;
  Qwen is unchanged. The registered figures stay in the table.
- **A replay that was not repeatable, corrected (2026-11-23).** Rerunning
  the script moved the Qwen LiveSQLBench column by one task. The cause is
  the replay, not the runs: where a result must come back in order and the
  submitted query sorts with ties or does not sort, the database returns
  the tied rows in a different order from one replay to the next when it
  uses several threads, and the ordered comparison then passes or fails by
  chance (18 Qwen runs in 10 tasks and 4 gpt-6-luna runs in 3 tasks varied
  between replays; no query came near the time limit). The script now
  replays on one thread, and two full runs print the same output. On one
  thread the gpt-6-luna column and both DABStep columns are as first
  recorded. The Qwen column first read: flagged 41%, precision 70%, p =
  6.4e-09, other tasks 29 of 51; another multi-threaded replay gave 69%,
  1.4e-08 and 28 of 51. Two or three settled tasks had been flagged only
  because the same answer was replayed in two orders. (59Q) holds in every
  version.

### The chain in one sweep: predictions (60)-(72Q)

Registered in this commit, before any row of the three sweeps exists. Design:
`docs/superpowers/specs/2026-11-24-experiment-8-chain-in-one-sweep-design.md`.
Analysis: `analysis/chain.py`, which prints nothing about a sweep unless its
rows are the planned grid.

**Why.** Two cold reviews of the paper (2026-11-24) gave the same first
objection: the paper presents a decomposition of the contract's lead, and no
repeated model completes the chain of steps. gpt-6-luna never ran the emptied
contract and its manual rows come from an earlier run than its contract row;
gpt-6-sol ran no wording or route arm and its emptied contract abstained;
Qwen 3.8 ran every step with the tool-call cap binding on 26 to 34% of
rule-matching runs in three arms without the contract. Both reviews also call
the split of the hard tasks, and every claim built on it, exploratory.

**What this can and cannot show.** It is a registered replication on fresh
runs of the same 401 golded tasks, with the arms, the task labels and the
hypotheses chosen from the earlier runs. A prediction that holds shows the
earlier result was not a product of one run or of an analysis chosen
afterwards. It does not validate the split on new questions, and a prediction
that fails does not erase the earlier estimate. It shows that the notes
suffice to close the lead, not that the two facts are what the lead consists
of: no arm removes them from the contract (*The subtraction attempts*).

**Sweeps.** Three repeats each; every arm of a sweep runs together in each
repeat and is paired by task within it; repeats run one after another.

| Sweep | Model | Arms | Tasks | Files |
|---|---|---|---|---|
| A | gpt-6-luna | `schema_only`, `contract_hollow`, `contract_hollow_norule`, `manual_prompt`, `manual_resolved`, `manual_sum_only`, `manual_neutral`, `manual_summed`, `contract`, `contract_text`, `contract_plain_text`, `contract_plain` | the 401 golded | `exp8-luna-r{1,2,3}.jsonl` |
| B | gpt-6-sol | `schema_only`, `contract_hollow`, `contract_hollow_norule`, `contract_plain_text`, `contract_plain` | the 332 hard (`--level hard`) | `exp8-sol-r{1,2,3}.jsonl` |
| C | qwen3.8-27b | `manual_prompt`, `manual_resolved`, `manual_summed`, `contract`, and the same four at the higher cap (`*_cap80`) | the 401 golded | `exp8-qwen-r{1,2,3}.jsonl` |

New arms, each with tests that pin what it is:

- `contract_hollow_norule`: `contract_hollow` without the one rule it keeps,
  `use_declared_fee_definitions`. The parsed files differ by exactly that
  rule; its name and text appear in nothing the agent can read.
- `manual_sum_only`: the manual and the summing note alone, under the heading
  `manual_summed` gives it.
- `manual_neutral`: the manual and, under that same heading, three sentences
  copied word for word from the manual's account of a rule's fee, 239
  characters against the summing note's 238, restating no null rule. The
  text, agreed on 2026-11-25:

  > The fee then is provided by `fee = fixed_amount + rate * transaction_value / 10000`. Fixed amount and transaction values are given in the same currency, typically euros. Fixed amount of the fee in euros per transaction, for the given rule.

- The cap arms: the base arm's prompt and tools, allowed 80 tool calls and
  90 requests where every other arm is allowed 40 and 50. A run a limit
  ends is asked once more, without tools, for its answer; a run the model's
  window of 262,144 tokens ends gets the verdict `overflow`, is not asked
  again and counts as wrong. Every row records the limits in force
  (`tool_call_cap`, `request_limit`, `token_cap`).

**The cap pilot (2026-11-26, `results/exp8-pilot-qwen.jsonl`).** Ten
rule-matching tasks whose `manual_resolved` run was cut short in all three
repeats of `exp5-qwen`, taken in turn from their question shapes (1711, 1717,
1724, 1730, 1738, 1739, 1749, 1750, 1817, 2529), on the four cap arms at 80
tool calls: 40 runs, read for token counts and endings only.

| Arm | Runs | Forced answer | Overflow | Failed | Turns, median (max) | Input tokens, median (max) |
|---|---|---|---|---|---|---|
| `manual_prompt_cap80` | 10 | 2 | 0 | 0 | 36 (67) | 1.04M (3.14M) |
| `manual_resolved_cap80` | 10 | 0 | 0 | 2 | 29 (53) | 0.82M (2.41M) |
| `manual_summed_cap80` | 10 | 0 | 0 | 0 | 17 (24) | 0.24M (0.62M) |
| `contract_cap80` | 10 | 0 | 0 | 0 | 11 (13) | 0.15M (0.27M) |

No run overflowed the context window, so the higher cap is 80 (the rule
fixed beforehand: 60 if more than 10% overflow). Eight first attempts ended
in an error, seven request timeouts and one dropped connection; the machine
the pilot ran on was suspended at least once during it. Six cleared on the
retry pass. The two failures in the table are `manual_resolved_cap80` runs
(tasks 1730 and 1749) that timed out on both attempts.

**A third limit, changed before registration.** Those two failures are not
noise. The harness gave a request 300 seconds. On the day of the pilot the
endpoint generated a median of 47 output tokens a second on requests of
2,000 tokens or more, with a tenth of them under 25 (64 and 48 in
`exp5-qwen-r1`, October), so 300 seconds ended a turn of more than about
7,500 to 14,000 output tokens, and the longest 1% of turns in these arms run
to about 9,400. At 40 tool calls this hardly showed, because the cap cut the
long runs first: at most 0.3% of an arm's hard-task runs ended in an error
in the Qwen sweeps of experiments 5, 5d and 5e, against 16.5% of
`manual_resolved` runs made to answer. At 80 calls some of those runs reach
the timeout instead, and a run that times out gets no forced answer and
counts as wrong. Left alone, this would fall on `manual_resolved_cap80`, the
arm (71Q) compares against, and push that prediction the way it predicts.

So the request timeout is 1,200 seconds on every route from commit
2dffb9b on (`REQUEST_TIMEOUT_S`; three routes had written 300 themselves).
It applies to every arm of the three sweeps, so the arms at 40 and at 80
calls still differ only in the cap. For the GPT-6 models nothing should
change: no row of their earlier sweeps we checked ended in an error. The
gateway served one request of 480 seconds (30,000 output tokens) that day;
nothing longer was tried, so a limit between 480 and 1,200 seconds on the
gateway's side cannot be ruled out.

Rerun at 1,200 seconds, both failed runs answered (21 and 43 turns; the two
rows are the last in the pilot file). Their transcripts' timestamps qualify
the account above. One run's longest request took 143 seconds. In the other,
two requests took 660 and 663 seconds and returned under 2,000 output tokens
each: stalls at the endpoint, not long turns. Of the pilot's 15 answered
requests that took over 200 seconds, 8 returned too little output to explain
the time (less than 20 tokens a second would give in half of it); in
`exp5-qwen-r1` it was 25 of 87. So the clock guards against two things, and
the longer one removes it only for a long turn and for a stall that clears.
What the four timed-out requests of the two failed runs were, long turns or
stalls, the transcripts cannot say: a request that never returned left no
record. A run still ended by a
timeout has the verdict `error`, counts as wrong, and is counted by arm
under "failed".

**Spend on gpt-6-sol.** The ceiling is $250 of actual spend. The estimate
from earlier runs of the same or similar arms is about $190; the smoke's 30
runs, scaled by what its six tasks cost against the average hard task in
earlier runs, put it nearer $215. Each repeat is its own job. The second
starts only if three times the first's spend is under $250; the third only
if the spend so far plus the dearer repeat is. Each job runs one worker with
a spend cap that stops it dispatching once the repeat has spent its
allowance ($100 for the first repeat, what is left of $250 for the others).
A repeat's spend total is not a result line and may be read.

**How the predictions are read.** With the registered engine
(`dce.inference`): the task-weighted mean difference, the two-sided
shape-level sign-flip p, 90% and 95% intervals, the engine's seed and flip
count as committed. The end-to-end strict view decides every verdict; the
official view is printed beside every number, and where it would give the
other verdict the paper says so next to the result. Shares are exact
fractions of run counts. An interval end within the engine's resolution of a
bound is not inside it. A run that errors, overflows or gives no answer is
wrong and stays in the denominator. "Not Applicable" is
`hard_split.abstained`. The parts are the 199 rule-matching tasks (25
shapes), the 133 other hard tasks (13 shapes) and the 332 hard tasks.

A directional prediction holds when the estimate has the predicted sign and
its p, Holm-adjusted over the directional tests of its sweep, is below 0.05.
The unadjusted p is printed beside. Criteria and bounds stand outside that
family.

gpt-6-luna, sweep A. Directional, one Holm family of five:

- **(60)** the lead: `contract` beats `manual_prompt` on the hard tasks.
- **(61)** the knowledge step: `contract` beats `contract_hollow` on the
  hard tasks.
- **(63)** the first note on its part: `manual_resolved` beats
  `manual_prompt` on the other hard tasks.
- **(64)** the second note on its part: `manual_summed` beats
  `manual_resolved` on the rule-matching tasks.
- **(66)** wording: `contract_plain_text` beats `contract_text` on the
  rule-matching tasks.

Criteria, in exact run counts on the hard tasks:

- **(62)** given `contract` above `schema_only`: `contract_hollow` minus
  `schema_only` is less than half of `contract` minus `schema_only`.
- **(65)** given (60): `manual_summed` minus `manual_prompt` is more than
  half of `contract` minus `manual_prompt`.

Bounds, the upper end of the 90% interval below +5 points, the margin of the
earlier route predictions:

- **(67)** the route: `contract_plain` - `contract_plain_text` on the
  rule-matching tasks.
- **(68)** a note that states nothing new: `manual_neutral` -
  `manual_prompt` on the hard tasks.

gpt-6-sol, sweep B:

- **(69S)** the route bound, as (67).
- **(70S)** the kept rule and abstention: on the hard tasks the share of
  runs answering "Not Applicable" is lower in `contract_hollow_norule` than
  in `contract_hollow` (the engine on that indicator, p < 0.05), and at most
  half of it.

Qwen 3.8, sweep C. Directional, one Holm family of two, both at the higher
cap:

- **(71Q)** the second note: `manual_summed_cap80` beats
  `manual_resolved_cap80` on the rule-matching tasks.
- **(72Q)** the lead: `contract_cap80` beats `manual_prompt_cap80` on the
  hard tasks.

Estimates with intervals, no verdict:

- sweep A, the two-by-two design on each part: the four simple effects of
  the notes and the interaction (`manual_summed` - `manual_resolved`) -
  (`manual_sum_only` - `manual_prompt`); each note against `manual_neutral`;
- sweep A, "its own part": each note's lift on its part minus its lift on
  the other part, with a bootstrap over shapes within each part;
- (64) again without the question shapes of the 34 failures read before the
  summing note was written;
- every registered contrast per repeat and with each shape left out in turn;
- `manual_summed` - `contract` on each part (A, and C at both caps);
- `contract_hollow` - `schema_only` and `contract_hollow_norule` -
  `schema_only` on the hard tasks (A and B); the full contract minus
  `contract_hollow_norule`, where the full contract is `contract` in A and
  `contract_plain` in B;
- sweep B: of the runs `contract_hollow` abstains on, how many
  `contract_hollow_norule` gets right and how many it gets wrong some other
  way;
- the route on the other hard tasks: both wordings in A, the reworded
  contract in B;
- sweep C: each arm at the higher cap minus the same arm at 40; the lead and
  the second note's lift at the higher cap minus the same at 40; the first
  note on the other hard tasks at each cap;
- by arm: the shares of runs with `forced_answer`, `hit_limit`, `overflow`
  and any other failure, and the share answering "Not Applicable".

Known weak spot, stated before the run: (63) rests on 13 shapes, and the
earlier lift of 27.1 points sat in seven of them (shape p = 0.17). It is
likely to miss for that reason. It is registered because the paper makes the
claim; the estimate and the shapes that move are reported either way.

**How the outcomes read, fixed before the run.** Two statements are kept
apart. "One model ran every step in one sweep" is true if sweep A finishes.
"Every step's effect was supported" is said only if (60) to (68) all hold;
otherwise the paper lists the steps that held and the steps that did not.

- A directional prediction that fails is reported as its estimate and
  interval, as "not detectable over shapes" if the estimate is not negative
  and as "reversed" if it is. The exploratory label stays on that claim. A
  failure is not written up as no effect.
- (60) fails: (65) is not graded and the paper does not speak of a lead
  closed on luna.
- (62) or (65) fails: the share is reported and "the tools alone do not
  reproduce the lead" or "most of the lead" is withdrawn for luna.
- (67) or (69S) fails: the interval is reported, and the paper says whether
  it is too wide to tell or lies above the margin. The earlier two-model
  result is then cited as earlier, not as replicated.
- (68) fails: the paper says a note that states nothing new also lifts the
  manual, and each note's lift is read against `manual_neutral`.
- (70S) holds: the paper says removing the rule reduces the abstentions,
  with the size, and says separately whether accuracy came back. It fails:
  the cause stays open. If `contract_hollow` abstains on under 20% of
  hard-task runs here, the earlier figure was not reproduced; the paper says
  that and reports the difference without a verdict.
- (71Q) and (72Q) hold: the second note's lift and the lead do not depend on
  the cap of 40. Only (71Q): the lift does not, the lead is not detectable at
  the higher cap. Only (72Q): the reverse. Neither: both are reported as not
  detectable at the higher cap.
- "Largely the cap" is said of an effect only if it was positive at 40 calls
  and its point estimate at the higher cap is under half of that, in this
  sweep. If more than 10% of the rule-matching runs of a cap arm are still
  ended by a limit or failed (a forced answer, no answer at a limit, an
  overflow, or a failure such as a request timeout), the paper names what
  ended them and reads the higher cap as a second budget, not as no budget.
- Each sweep stands alone. A sweep that does not finish three repeats is
  reported as unfinished, with what ran, and none of its predictions is
  graded.

Comparison with earlier runs is descriptive: for each contrast an earlier
run also has, both estimates are printed side by side. No claim rests on a
difference between a new cell and an old one, with one exception the paper
marks: gpt-6-sol's emptied contracts against the original contract, which
sweep B does not rerun. That gap was about 50 points in two earlier runs.

**What makes a sweep's rows the planned grid** (`chain.roster_problems`,
`provenance_problems`, `superseded`). Three repeats; every task once in each
arm of each repeat; 199 rule-matching tasks in 25 shapes and 133 other hard
tasks in 13; the sweep's model on every row and no arm outside the sweep;
each arm at its own tool-call cap and request limit; one set of golds and
one contract per arm; each repeat's transcripts filed under that repeat. The
jobs run with `--retry-pass`, as experiment 5g's did: a run that ended in
`error` gets one more attempt at the end of its sweep, two attempts in
all, and the last row counts. A replaced row must have ended in `error` or `construction_error`;
any other replaced row stops the analysis. The report prints how many rows
were replaced, by arm.

**Blinding and order.** No result line of a sweep is read before its three
repeats are archived and checksummed; health is read from row counts and
sizes only. No transcript of these sweeps is read before the analysis is
recorded here. The smokes (`results/exp8-smoke-*.jsonl`, six tasks an arm)
and the pilot enter no test.

**Threats that remain.** The same 401 tasks, so the adaptive-reuse threat
stands. Hosted models can change between sweeps and within one; pairing by
task within a repeat does not remove a change during a repeat. The gateway
reports no dated build for the GPT-6 models. The Qwen endpoint reports the
serving build `vllm-0.33.0-tp2-d1d3e339` on 2026-11-26, where in September
it reported `vllm-0.28.0-tp4-2a8529a2`, so the earlier Qwen runs and these
may not have been served alike; each job logs what the endpoint reports when
it starts. Within a task the arms run in a fixed order. The GPT-6 endpoints fix temperature at 1; Qwen
runs at 0 with a seed and is still not deterministic. The route contrast
still bundles the tools, the validator and the instruction; the emptied
contracts have shorter prompts; a note makes a prompt longer.

#### Sweep A, gpt-6-luna: the result (2026-11-30)

Run at commit 241420c, 2026-11-27 to 2026-11-29, three repeats of 4,812
runs, about $12.80 a repeat. The rows are the planned grid; one row was
replaced by the retry pass (`manual_sum_only`, an errored run). The rows were
read once, by `uv run python analysis/chain.py --sweep A`, after the three
repeats were archived and checksummed, and before any transcript was opened.
The official view gives the same number as the end-to-end view in every line
of the report, so no verdict depends on the view.

Accuracy, end-to-end, %:

| Arm | Rule-matching | Other hard | Hard | All 401 |
|---|---|---|---|---|
| `schema_only` | 31.2 | 33.1 | 31.9 | 40.0 |
| `contract_hollow` | 31.5 | 35.3 | 33.0 | 40.5 |
| `contract_hollow_norule` | 30.3 | 37.6 | 33.2 | 40.8 |
| `manual_prompt` | 42.5 | 27.3 | 36.4 | 45.3 |
| `manual_neutral` | 42.9 | 26.3 | 36.2 | 45.1 |
| `manual_resolved` | 50.9 | 55.4 | 52.7 | 58.8 |
| `manual_sum_only` | 67.5 | 31.8 | 53.2 | 58.8 |
| `manual_summed` | 82.6 | 59.4 | 73.3 | 76.2 |
| `contract` | 82.2 | 69.9 | 77.3 | 79.5 |
| `contract_text` | 81.2 | 67.7 | 75.8 | 78.1 |
| `contract_plain_text` | 88.6 | 67.9 | 80.3 | 82.0 |
| `contract_plain` | 88.3 | 71.7 | 81.6 | 82.8 |

Eight of the nine predictions hold; (66) does not.

| | Contrast, part | Estimate, pts | 90% interval | Shape p (Holm) | Verdict |
|---|---|---|---|---|---|
| (60) | `contract` - `manual_prompt`, hard | +40.9 | [+27.3, +53.3] | 1.0e-05 (5.0e-05) | holds |
| (61) | `contract` - `contract_hollow`, hard | +44.3 | [+31.0, +57.1] | 1.0e-05 (5.0e-05) | holds |
| (63) | `manual_resolved` - `manual_prompt`, other hard | +28.1 | [+1.6, +50.0] | 0.016 (0.031) | holds |
| (64) | `manual_summed` - `manual_resolved`, rule-matching | +31.7 | [+17.6, +45.7] | 3.0e-05 (9.0e-05) | holds |
| (66) | `contract_plain_text` - `contract_text`, rule-matching | +7.4 | [+0.7, +14.9] | 0.058 (0.058) | fails: not detectable over shapes |
| (62) | hollow step / full step over `schema_only`, hard | 11 / 452 runs = 0.024 | | | holds |
| (65) | `manual_summed` step / the lead, hard | 367 / 407 runs = 0.902 | | | holds |
| (67) | `contract_plain` - `contract_plain_text`, rule-matching | -0.3 | [-3.3, +2.4] | 0.93 | holds |
| (68) | `manual_neutral` - `manual_prompt`, hard | -0.2 | [-1.8, +1.6] | 0.93 | holds |

So "one model ran every step in one sweep" is true for gpt-6-luna, and
"every step's effect was supported" is not: the wording step (66) is
positive in every repeat (+8.0, +7.5, +6.5) and in every leave-one-shape-out
estimate (+3.5 to +8.4), but only 12 of the 25 shapes differ at all and its
shape-level p is 0.058. The earlier run gave +8.5 with shape p 0.096. The claim keeps its
exploratory label.

(63), the weak spot named before the run, held: 7 of 13 shapes move, the
leave-one-shape-out estimates run from +17.7 to +33.0, and the earlier run
gave +27.1 with shape p 0.17. (64) holds outside the shapes of the 34
failures read before the summing note was written, at a smaller size: +6.3
points over 105 tasks, 90% [+2.2, +13.3], shape p 0.02.

Estimates, no verdict:

- The two notes on the rule-matching tasks: each note's lift is larger with
  the other note present (wildcard note +8.4 alone, +15.1 with the summing
  note; summing note +25.0 alone, +31.7 with the wildcard note), an
  interaction of +6.7, 90% [-0.5, +14.8]. On the other hard tasks the
  summing note adds +4.5 and +4.0, intervals across zero.
- "Its own part": the summing note's lift on the rule-matching tasks minus
  its lift on the other hard tasks is +27.6, 95% [+10.7, +44.6]; the
  wildcard note's lift on the other hard tasks minus its lift on the
  rule-matching tasks is +19.7, 95% [-5.3, +43.4].
- Against `manual_neutral`, each note's lift is within a point of its lift
  against `manual_prompt`.
- The emptied contracts: `contract_hollow` - `schema_only` +1.1, 90%
  [-2.7, +5.1]; `contract_hollow_norule` - `schema_only` +1.3, [-3.9, +6.4];
  `contract` - `contract_hollow_norule` +44.1, [+31.1, +56.5].
- `manual_summed` - `contract`: +0.3 on the rule-matching tasks, 90%
  [-7.1, +8.5]; -10.5 on the other hard tasks, [-28.6, +11.8]; -4.0 on the
  hard tasks, [-12.4, +5.0].
- The route on other parts: `contract` - `contract_text` +1.0 on the
  rule-matching tasks and +2.3 on the other hard tasks; `contract_plain` -
  `contract_plain_text` +3.8 on the other hard tasks, 90% [-4.8, +9.6].
- How runs ended on the hard tasks: no run hit a limit, overflowed or
  failed. Forced answers: 7.5% of `contract_hollow` runs and 9.7% of
  `contract_hollow_norule` runs, under 0.5% elsewhere. "Not Applicable":
  9.6% of `contract_hollow` runs and 4.0% of `contract_hollow_norule` runs;
  10.0% of `manual_prompt` and 8.5% of `manual_neutral`; 1.1% for
  `contract`.

#### Sweep B, gpt-6-sol: the result (2026-12-02)

Run at commit 241420c, 2026-11-29 to 2026-12-01, three repeats of 1,660
runs. Spend $67.14, $67.24 and $67.13, $201.51 in all, under the ceiling of
$250; each later repeat was started under the rule above. The rows are the
planned grid and no row was replaced. Read once, by `uv run python
analysis/chain.py --sweep B`, after the three repeats were archived and
checksummed, before any transcript was opened. The official view again gives
the same number as the end-to-end view in every line.

Accuracy, end-to-end, %:

| Arm | Rule-matching | Other hard | Hard | "Not Applicable", hard |
|---|---|---|---|---|
| `schema_only` | 44.1 | 25.6 | 36.6 | 0.8 |
| `contract_hollow` | 25.5 | 26.3 | 25.8 | 45.1 |
| `contract_hollow_norule` | 32.5 | 26.6 | 30.1 | 32.1 |
| `contract_plain_text` | 81.9 | 81.2 | 81.6 | 0.5 |
| `contract_plain` | 79.9 | 81.2 | 80.4 | 0.5 |

- **(69S) holds.** `contract_plain` - `contract_plain_text` on the
  rule-matching tasks: -2.0 points, 90% [-5.1, +0.6], shape p 0.38; per
  repeat -1.5, -2.0, -2.5. Only 4 of the 25 shapes differ at all. On the
  other hard tasks the two routes tie (+0.0, 90% [-1.1, +1.0]). With (67),
  the route bound now holds on two models in this sweep design.
- **(70S) fails.** Its first half is met: on the hard tasks the share of
  runs answering "Not Applicable" falls from 45.1% in `contract_hollow` to
  32.1% in `contract_hollow_norule`, -13.0 points, 90% [-18.6, -6.8], shape p
  3.3e-04, lower in every repeat (-15.1, -13.9, -9.9) and with every shape
  left out (-13.9 to -11.2). Its second half is not: 32.1% is 0.71 of 45.1%,
  not at most half. Under the reading fixed before the run the cause of the
  abstentions stays open. What the run shows: removing the rule removes
  about 29% of them, and most remain. Of the 449 runs `contract_hollow`
  abstains on, the same task and repeat without the rule is right 52 times,
  abstains again 285 times and is wrong some other way 112 times.
  `contract_hollow` abstained on 45.1% of hard-task runs, against 42.3% in
  the earlier ablation, so the earlier figure was reproduced.

Estimates, no verdict:

- The emptied contracts score below `schema_only`: `contract_hollow` -10.8
  points on the hard tasks, 90% [-19.0, -3.9] (earlier ablation -8.5);
  `contract_hollow_norule` -6.5, [-11.5, -2.5]. Accuracy did not come back
  with the rule removed.
- `contract_plain` - `contract_hollow_norule` on the hard tasks: +50.3,
  90% [+33.1, +66.2]. The earlier ablation's `contract` - `contract_hollow`
  was +50.0; that comparison crosses runs and is descriptive.
- How runs ended on the hard tasks: no run hit a limit, overflowed or
  failed; forced answers 0.5% and 0.7% in the emptied contracts, none
  elsewhere.

#### Sweep C, Qwen 3.8: the result (2026-12-07)

Run at commit 241420c, 2026-11-27 to 2026-12-06, three repeats of 3,208
runs. Gateway spend $5.63, $5.72 and $5.71. The rows are the planned grid;
101 rows were replaced by the retry pass, all after an errored run (54, 43
and 4 by repeat; most in the manual arms, 33 in `manual_resolved_cap80`).
Read once, by `uv run python analysis/chain.py --sweep C`, after the three
repeats were archived and checksummed, before any transcript was opened.

Serving build, dated note: the job's probe on 2026-11-27 reported
`vllm-0.33.0-tp4-c070c3d0`, not the `vllm-0.33.0-tp2-d1d3e339` the local
probe saw on 2026-11-26 and the registration names. Both builds answer to
the same alias. The job logs the build once, at its start, so a change
during the sweep would not show.

Unlike the GPT-6 sweeps, the two scoring views differ here, so both are
given where it matters.

Accuracy, %, end-to-end (official in brackets):

| Arm | Rule-matching | Other hard | Hard | All 401 |
|---|---|---|---|---|
| `manual_prompt` | 42.5 (21.6) | 33.8 (25.8) | 39.1 (23.3) | 47.5 (33.3) |
| `manual_resolved` | 41.0 (21.9) | 59.6 (47.4) | 48.5 (32.1) | 55.6 (40.6) |
| `manual_summed` | 86.9 (46.1) | 71.4 (57.1) | 80.7 (50.5) | 82.5 (55.9) |
| `contract` | 78.4 (50.1) | 38.8 (35.1) | 62.6 (44.1) | 67.2 (51.0) |
| `manual_prompt_cap80` | 46.2 (23.8) | 32.1 (26.3) | 40.6 (24.8) | 48.6 (34.4) |
| `manual_resolved_cap80` | 42.0 (21.6) | 58.4 (46.1) | 48.6 (31.4) | 55.4 (40.0) |
| `manual_summed_cap80` | 85.1 (46.9) | 68.9 (52.6) | 78.6 (49.2) | 80.3 (54.7) |
| `contract_cap80` | 78.9 (49.6) | 37.1 (32.6) | 62.1 (42.8) | 66.7 (49.2) |

Both predictions hold, in both views.

| | Contrast, part | Estimate, pts | 90% interval | Shape p (Holm) | Official view | Verdict |
|---|---|---|---|---|---|---|
| (71Q) | `manual_summed_cap80` - `manual_resolved_cap80`, rule-matching | +43.0 | [+24.9, +61.0] | 1.0e-05 (2.0e-05) | +25.3, Holm p 1.4e-04 | holds |
| (72Q) | `contract_cap80` - `manual_prompt_cap80`, hard | +21.6 | [+8.3, +35.1] | 0.0038 (0.0038) | +18.0, Holm p 0.0011 | holds |

Per repeat, (71Q) +41.7, +42.2, +45.2 and (72Q) +21.7, +19.3, +23.8; with
one shape left out, +37.6 to +48.0 and +17.4 to +24.6. Under the reading
fixed before the run, the second note's lift and the lead do not depend on
the cap of 40. Neither is largely the cap: the lead is +23.5 at 40 calls and
+21.6 at 80 (official +20.8 and +18.0); the second note's lift +45.9 and
+43.0 (official +24.1 and +25.3). The earlier Qwen runs at 40 calls gave
+23.2 and +21.9 for the lead and +42.7 for the second note (descriptive).

No arm at 80 calls had more than 10% of its rule-matching runs ended by a
limit or a failure, so the higher cap is read as no budget: 7.2%
(`manual_prompt`), 8.5% (`manual_resolved`), 1.7% (`manual_summed`) and
1.0% (`contract`), against 29.6%, 29.1%, 4.5% and 2.8% at 40 calls
(`chain.endings` over the rule-matching tasks, replaced rows dropped). On the hard
tasks, 80 calls cut forced answers from 17.6% to 3.6% of `manual_prompt`
runs and from 17.2% to 4.3% of `manual_resolved` runs. Accuracy barely
moved.

Estimates, no verdict:

- Each arm at 80 calls minus the same arm at 40, hard tasks, end-to-end:
  `manual_prompt` +1.5, 90% [-1.3, +4.4]; `manual_resolved` +0.1,
  [-1.1, +1.4]; `manual_summed` -2.1, [-4.5, -0.0]; `contract` -0.4,
  [-2.8, +2.1]. The only shape p under 0.05 among the cap contrasts is
  `manual_summed` on the other hard tasks in the official view, -4.5,
  [-8.3, -1.2], shape p 0.043, one of 28 unadjusted contrasts.
- `manual_summed` - `contract`: on Qwen the noted manual leads in the
  end-to-end view, +8.5 on the rule-matching tasks, 90% [-0.8, +19.6], +32.6
  on the other hard tasks, [+6.5, +49.2], and +18.2 on the hard tasks,
  [+6.9, +28.5]. In the official view the rule-matching tasks give -4.0,
  [-17.6, +11.1], and the hard tasks +6.4, [-6.6, +19.2]. At 80 calls the
  same: +16.5 end-to-end and +6.4 official on the hard tasks. On luna (sweep A) the
  same hard-task contrast was -4.0, [-12.4, +5.0].
- The first note on the other hard tasks: `manual_resolved` -
  `manual_prompt` +25.8, 90% [-0.6, +48.0], shape p 0.25, at 40 calls; +26.3,
  [+0.0, +48.6], shape p 0.12, at 80. Only 4 and 6 of the 13 shapes differ.
- How runs ended on the hard tasks, at 40 calls: forced answers 17.6%
  (`manual_prompt`), 17.2% (`manual_resolved`), 2.9% (`manual_summed`),
  2.6% (`contract`); failed runs at most 0.3%. At 80: forced answers 0.9% to
  4.3%, a limit hit in at most 0.3% of runs, failures at most 0.7% (seven
  runs of `manual_resolved_cap80` that errored twice). One run overflowed
  the window (`manual_resolved`, at 40).
  "Not Applicable": 1.6% and 2.5% in the two un-noted manual arms at 40,
  at most 0.4% elsewhere.

With sweeps A, B and C, every registered sweep of experiment 8 finished its
three repeats. Of the 13 predictions, 11 hold; (66) fails as not detectable
over shapes and (70S) fails its halving criterion.

### Experiment 5e arm by arm, under both scoring views (2026-11-23)

The registered analysis printed each arm's accuracy end-to-end only.
`analysis/facts_placed.py` now prints it under every view, so `manual_summed`
can be set beside the contract within one run. Descriptive; no new test.
Accuracy (%), k=3, the six arms run together.

| arm | luna RM | luna rest | luna all | Qwen e2e RM | rest | all | Qwen official RM | rest | all |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `manual_summed` | 82.4 | 68.5 | 75.4 | 84.8 | 74.8 | 79.7 | 46.4 | 64.7 | 55.6 |
| `contract_text` | 80.4 | 71.9 | 76.1 | 72.0 | 62.2 | 67.1 | 40.4 | 54.5 | 47.5 |
| `contract_plain_text` | 88.9 | 73.6 | 81.2 | 89.6 | 69.8 | 79.6 | 51.4 | 62.5 | 57.0 |
| `contract` | 81.9 | 77.9 | 79.9 | 79.1 | 55.1 | 67.0 | 47.6 | 51.0 | 49.3 |
| `contract_plain` | 86.4 | 77.7 | 82.0 | 83.8 | 61.7 | 72.7 | 59.0 | 56.9 | 57.9 |
| `contract_noted` | 85.3 | 77.4 | 81.3 | 87.4 | 76.6 | 82.0 | 57.3 | 64.9 | 61.1 |

- gpt-6-luna's two views are identical. `manual_summed` is level with the
  governed `contract` on the 199 rule-matching tasks and 9.4 points behind
  on the other 202, so over all 401 the contract leads by 4.5.
- On Qwen 3.8 `manual_summed` is ahead of `contract` on every subset
  end-to-end. On the official view it is 1.2 points behind on the
  rule-matching tasks and ahead on the rest and over all tasks.
- This is the co-run comparison the paper's cross-run cells stood in for.

Hard tasks (332), added 2026-11-23 so the paper can state the notes' effect
on the task set its lead is measured on. Descriptive; no new test. Same rows
and views (`exact_match.scores_from` over the three repeats, `level` hard),
accuracy (%), k=3:

| arm | luna | Qwen e2e | Qwen official | gpt-6-sol (5g) |
|---|---:|---:|---:|---:|
| `manual_summed` | 72.5 | 77.6 | 50.5 | 88.0 |
| `contract` | 77.8 | 62.4 | 42.6 | 79.1 |

- On gpt-6-luna the contract leads the noted manual by 5.3 hard-task points,
  where it led the manual alone by 42.9 in the one-fact run (79.6% against
  36.7%, another run).
- On Qwen 3.8 the noted manual is ahead by 15.2 end-to-end and 7.9 on the
  official view; on gpt-6-sol by 8.8 (its two views agree).

The same subset for the note ladder's blocks, the ones behind the paper's
table of the manual, the two notes and the contract (same method; each row
is one co-run block except the cells marked +, from the separate run named):

| model, view | `manual_prompt` | `manual_resolved` | `manual_summed` | `contract` | block |
|---|---:|---:|---:|---:|---|
| gpt-6-luna | 36.7 | 53.0 | 72.1+ | 79.6 | `luna-resolved`; + `exp5b-luna` |
| Qwen 3.8, end-to-end | 39.8+ | 49.9 | 78.1 | 63.3 | `exp5-qwen`; + `qwen38-resolved` |
| Qwen 3.8, official | 25.1+ | 33.2 | 49.1 | 44.2 | the same |
| gpt-6-sol | 59.3 | 74.3 | 88.0 | 79.1 | `exp5g-sol` |

The all-task accuracies of these blocks reproduce the paper's table (luna
45.3, 58.8, 74.8+, 81.1; Qwen end-to-end 48.2+, 56.7, 80.0, 67.7; sol 65.0,
77.6, 88.8, 81.0), which checks the block assignment.
In the `exp5-qwen` block the noted manual leads the contract on the hard
tasks by 14.9 end-to-end and 4.9 on the official view.

### Exact-match sensitivity of the form and route effects

The small effects rest on DABStep's scorer, which tolerates format
differences. A round-3 reviewer found luna's form effect falls from +3.7 to
about +1.8 when an answer must match the gold exactly. This sensitivity
covers every small effect (`analysis/exact_match.py`, not registered).
Exact match is `analysis/leniency.py`'s: strip whitespace and bold, compare
to the gold. Two variants keep leniency apart from final-paragraph
recovery:
- *exact, full message*: officially correct, and the whole answer is the
  gold;
- *exact, final paragraph*: correct end-to-end, and the text that was
  graded is the gold.

Rule-matching tasks (199), co-run, k=3. The gap is arm a minus arm b in
points, with the task sign test (two-sided) and the interval clustered over
question shapes:

| contrast | model | official | end-to-end | exact, full | exact, paragraph |
|---|---|---|---|---|---|
| form (5c): text with notes − prose with notes | luna | +3.7, p = 0.007, [+0.6, +7.9] | same | +1.8, p = 0.08, [-2.0, +6.6] | same |
| | Qwen | +8.9, p = 0.01, [-1.3, +20.5] | +5.5, p = 3e-4, [-0.4, +10.4] | +9.7, p = 0.005, [+1.3, +21.2] | +4.7, p = 0.013, [-0.8, +9.9] |
| route (5): governed − text | luna | -0.7, p = 0.73 | same | 0.0, p = 1 | same |
| | Qwen | +10.1, p = 0.002, [+5.1, +15.5] | +10.1, p = 6e-8, [+3.1, +16.7] | +8.7, p = 0.014, [+2.4, +15.4] | +5.7, p = 0.002, [-1.0, +12.1] |
| route, notes in both (5d) | luna | -1.8, p = 0.34 | same | +0.8, p = 0.85 | same |
| | Qwen | +5.4, p = 0.024, [-7.1, +18.1] | -2.2, p = 0.071, [-6.9, +1.9] | +10.1, p = 8e-4, [+0.4, +20.0] | -0.7, p = 0.77, [-4.1, +2.5] |

luna's official and end-to-end views coincide: every correct luna answer
is the answer alone.

- **luna's form effect is the one that weakens.** On the rule-matching
  tasks it falls to +1.8 (22 tasks to 11, p = 0.08), and its shape interval
  crosses zero. On the other 202 tasks it holds: +7.9 (50 to 18,
  p = 1e-4). Over all 401 it is +4.9 (p = 2e-5).
- **Qwen's form effect keeps its direction under both exact variants:**
  +9.7 on the full message and +4.7 on the paragraph, both with p < 0.05.
  The paragraph variant's shape interval crosses zero, as the end-to-end
  one does.
- **Qwen's route effect in experiment 5 keeps its direction:** +8.7 full,
  +5.7 paragraph (p = 0.002). The paragraph variant's shape interval
  crosses zero.
- **On Qwen, the views split by which text is scored, not by tolerance.**
  The two whole-message views (official and exact, full) put the governed
  arm ahead in 5d, +5.4 and +10.1. The two final-paragraph views
  (end-to-end and exact, paragraph) find no advantage, -2.2 and -0.7.
- **The mechanism is answer format.** Of Qwen's answers that are correct
  end-to-end on the rule-matching tasks, the share that is the answer alone
  (officially correct too):

  | experiment | governed | text |
  |---|---:|---:|
  | 5 | 65% (308 of 475) | 60% (248 of 415) |
  | 5d | 67% (345 of 518) | 59% (313 of 531) |
  | 5c, form | 61% (text with notes) | 54% (prose with notes) |

  On luna the share is 100% in every arm. On Qwen, the governed route and
  the contract's text make Qwen more likely to answer with the value
  alone, as the prompt asks. Part of every Qwen effect under whole-message
  scoring is that compliance, not a more often correct value. This is
  descriptive: which arm complies more was not predicted.

### Gaps the documentation leaves open: predictions (32)-(36)

Experiments 4 to 5c held the knowledge fixed and varied its delivery. The
author of those contracts had complete documentation. Experiment 4b asks the
question a deployment faces: when the documentation leaves something open,
does an author who can query the data recover it? And is the contract's gain
then the author's knowledge? Design: `docs/superpowers/specs/
2026-10-19-experiment-4b-design.md`.

Experiment 4's three databases and 60 questions, each KB opened by gaps.
G1 is the rule table's wildcard stored as a sentinel, in all three
databases. G2 is a silent encoding of a quantity the C questions read: in
reverse_logistics a score stored one higher, in solar_panel a fraction
stored where the KB implies a percentage. G3 removes the precedence among
matching rules from reverse_logistics' KB. Blind raters labelled the gaps
(`prep/procedures4b/subsets.json`):
- settled by the data: solar G1 and G2 (20 questions);
- split: labor G1, reverse_logistics G1 (through R06) and G2 (21);
- convention-only: G3 (9);
- no gap: labor's C questions (10).

Settled and split together form the data-informed subset: 41 questions in
five gap clusters. `dce.author` drew three contracts per database with the
data open and one without.

The six arms ran together in each repeat:
- `schema_only`: no KB;
- `manual_gap`: the gapped KB;
- `manual_full`: the complete KB;
- `contract_gap`: the governed contract from draw 1;
- `manual_noted`: the gapped KB plus draw 1's resolutions, written as notes
  by a writer and checked by a checker;
- `contract_text`: the same contract's files in the prompt over plain tools.

Models: gpt-6-luna, qwen3.8-27b and gpt-6-sol, k=3. Run commit `a6342d0`
(tag `exp4b-run`); results `e1467c2`; `analysis/procedures_gap.py`.

**Recovery, scored before any agent ran** (`contracts-procedures4b/
RECOVERY.md`). All four predictions hold.
- **(32)** 12 of 15 data gap-draws were recovered.
- **(32g)** By label: settled 6 of 6, split 6 of 9, convention-only 0 of 3.
- **(32c)** The no-data control recovered none of five.
- **(33)** Every draw, the no-data control included, resolved G3 as the
  lowest `rule_id`; the gold is most specific wins.

The three split misses are all reverse_logistics G2. Each data draw saw
that the score runs from 2 to 11 and kept it as stored.

| accuracy | schema_only | manual_gap | manual_full | contract_gap | manual_noted | contract_text |
|---|---:|---:|---:|---:|---:|---:|
| data-informed (41), pooled | 10.8% | 47.7% | 97.6% | 74.5% | 75.3% | 74.0% |
| settled (20) | 7.2% | 59.4% | 98.3% | 99.4% | 100.0% | 98.9% |
| split (21) | 14.3% | 36.5% | 96.8% | 50.8% | 51.9% | 50.3% |
| convention-only (9) | 2.5% | 0.0% | 97.5% | 0.0% | 0.0% | 0.0% |
| no gap (10) | 0.0% | 100.0% | 98.9% | 100.0% | 100.0% | 100.0% |
| gpt-6-luna, data-informed | 10.6% | 25.2% | 95.9% | 75.6% | 75.6% | 74.8% |
| qwen3.8-27b, data-informed | 8.1% | 68.3% | 98.4% | 72.4% | 74.8% | 71.5% |
| gpt-6-sol, data-informed | 13.8% | 49.6% | 98.4% | 75.6% | 75.6% | 75.6% |

- **(34) holds: the gaps bite.** `manual_full` beats `manual_gap` by 49.9
  points, 38 tasks to 1 (p = 7e-11). It holds on every model (+70.7,
  +30.1, +48.8) and every cluster.
- **(35) holds.** `contract_gap` beats `manual_gap` by 26.8 points, 28 tasks
  to 1 (p = 6e-8). It holds on every model (+50.4, +4.1, +26.0) and on four
  of five clusters. The fifth is reverse_logistics G2, where both score 0.
- **(36) holds: the gain is the author's knowledge.** The knowledge share
  is 1.03, with 95% interval [0.98, 1.35] over gap clusters. It is 1.00 on
  luna and on sol. On Qwen it is 1.60, over a denominator of 4.1 points.
- **Form and tools add nothing here.** `contract_text` against
  `manual_noted` is -1.4 points (1 task to 3); `contract_gap` against
  `contract_text` is +0.5 (2 to 0). The three knowledge-equal arms tie on
  every label, and all knowledge arms tie on the no-gap control.
- **The author's misses travel with the contract.** On reverse_logistics
  G2 and on G3, every arm built from draw 1 scores 0 and `manual_full`
  97-98%. That is the whole of the contract arms' 23-point deficit to
  complete documentation on the data-informed subset (-23.0 points, 6 tasks
  to 12). It also covers G3's nine questions (0 to 9).

As fixed in the run commit, (35) and (36) holding means **the DABStep
decomposition replicates on new domains when the knowledge has to be
recovered**. The contract carries what its author recovered, no more and no
less. What the data settles is recovered in every draw. What the data only
suggests is recovered two times in three. A convention the data cannot
reveal was missed in every draw. The recovery failures read as forecast:
the contract does no better than the gapped KB where the author kept a
wrong reading.

Qwen reads the gapped KB better than the GPT models: 68.3% against 25.2%
and 49.6%. With prose it runs 8-12 `execute_sql` calls a run, against 2-5
for the GPT models, and so finds some gaps itself. That leaves the contract
only 4.1 points to add on Qwen, and a share computed over 4.1 points is not
informative beyond its sign.

**One question explained: reverse_logistics R06.** R06 is the only question
in the reverse_logistics G1 cluster. `schema_only` gets it right in all six
luna and sol runs, and `manual_gap` gets it wrong in all six. `manual_gap`
reads `ANY` as a literal (the gap). `schema_only` sees `ANY` in the data and
treats it as a wildcard. It also uses a different quantity: the customer
profile's `total_returns` (20) where the KB means the returns that month
(13). Both counts fall in the rule table's 8-or-more band, so the matching
set and the verdict come out the same. Its 78% there is a coincidence of a
set-valued answer, not knowledge. Luna's one `manual_full` miss is a SQL
slip: it computes the monthly count with a window inside a CTE already
filtered to the one case, so the count is 1.

**Efficiency** (reported, not predicted; per model, since prices differ).
The mean run on the data-informed subset; input is fresh plus cached.

| model | arm | turns | input | m$ a run | m$ a correct answer |
|---|---|---:|---:|---:|---:|
| gpt-6-luna | manual_full | 4.1 | 55.1k | 2.02 | 2.11 |
| | contract_gap | 5.2 | 63.9k | 2.33 | 3.08 |
| | manual_noted | 3.7 | 55.6k | 1.93 | 2.55 |
| | contract_text | 2.6 | 73.8k | 1.82 | 2.43 |
| qwen3.8-27b | manual_full | 10.3 | 240.7k | 1.03 | 1.04 |
| | contract_gap | 5.2 | 71.9k | 0.36 | 0.50 |
| | manual_noted | 8.3 | 180.6k | 0.87 | 1.16 |
| | contract_text | 3.2 | 98.8k | 0.30 | 0.42 |
| gpt-6-sol | manual_full | 4.4 | 57.6k | 31.83 | 32.36 |
| | contract_gap | 5.2 | 62.7k | 41.55 | 54.96 |
| | manual_noted | 3.8 | 56.5k | 32.10 | 42.45 |
| | contract_text | 3.8 | 109.2k | 42.68 | 56.45 |

- **Where input is cached** (luna, sol), the static prompts are cheapest.
  On luna `contract_text` and the notes tie (cheaper on 25 tasks of 41,
  p = 0.21); on sol the notes win (`contract_text` is cheaper on 3). The
  governed `contract_gap` costs more than the notes on 37 of 41 tasks on
  luna and 40 of 41 on sol, about 20% and 30% more a run.
- **Where it is not** (Qwen; output metered only), both contract forms cost
  under half of the prose. `contract_gap` is cheaper than `manual_noted` on
  39 of 41 tasks. That comes from behaviour, not context size: with the
  contract, Qwen stops exploring. It runs 5.2 and 3.2 turns against 8.3,
  and a sixth of the reasoning tokens.
- **Progressive disclosure saves input but not money, at this scale.**
  `contract_gap` fetches contract text on demand: about four lookups a run.
  That brings 13% less input into context than `contract_text` on luna,
  27% less on Qwen and 43% less on sol. It also takes more turns on 39 or
  more of 41 tasks on every model. In dollars it costs more on luna (37 of
  41 tasks) and Qwen (32 of 41), and ties on sol (cheaper on 20, dearer on
  21). The fetched
  text is billed fresh, and each extra turn re-sends the prefix. One
  contract of three databases is too small for the saving to pay. The test
  at a size where it should is gap 8 of `docs/paper-plan.md`.
- Every contract arm reasons less than the prose arms on every model:
  luna 311 and 297 reasoning tokens against 491 for the notes and 847 for
  the gapped KB.

Run health: three repeats per model at about $0.86 (luna), $15.30 (sol)
and $0.38 (Qwen, output only) each. Three Qwen runs ended in an error and
were retried; one Qwen run ended at the turn limit and counts as wrong. The
R06 reading and the efficiency figures are exploratory. Traces:
`~/data/dce-held-results/exp4b/`.

### Disclosure at scale: predictions (37)-(40)

Experiment 4b found that progressive disclosure saves input but not money
on one database's contract: about 25k tokens fit in a cached prompt, so
loading it all up front is nearly free. Experiment 6 grows the contract
until it should pay. Design: `docs/superpowers/specs/
2026-10-20-experiment-6-disclosure-scale-design.md`, with one amendment.

Experiment 4's three databases and 60 questions, each base contract at the
ceiling. Padding is real but irrelevant: the other two base contracts
first, then 19 contracts `dce.author` wrote for other LiveSQLBench
databases, in a seeded order. Each padding contract is namespaced into its
own database's name, its enforcing rules dropped and its prose kept. The
base sits at the middle of the merged contract. Five levels take whole
contracts: 1x (the base alone), 2x, 4x, 8x and all (22 databases).

The arms:
- `contract_scaled_<level>`: the governed contract, with an index in the
  prompt and lookups on demand;
- `contract_text_scaled_<level>`: the same merged files in the prompt over
  plain tools, at every level that fits;
- `manual_scaled`: the base KB plus the padding KBs as prose, at 1x and 4x;
- `contract_text_first_4x`: the text arm with the base first, a position
  control.

Prompt size grows very differently. The governed prompt grows from 8k
tokens at 1x to 10k at 4x and 20k at all. The text arm's grows from 26k to
92k and 551k. 4x is the common top: the largest level both arms fit on
every model. Qwen's 262k window, less the output reserve, does not fit the
text arm at 8x or all. gpt-6-luna, gpt-6-sol and qwen3.8-27b, k=3. Run
commit `fbca5ec` (tag `exp6-run`); results `a6ffe53`;
`analysis/disclosure_scale.py` and `analysis/disclosure_mechanism.py`.

**Amendment, before any test.** gpt-6-sol's text arm at 8x and all was
dropped for cost. A run at "all" cost $1.13. By then 33 sol runs were in,
all correct. sol's four finished runs at those levels are kept in its
file, and enter no table or test. Every prediction is still tested at 4x
on all three models.

| accuracy, pooled | 1x | 2x | 4x | 8x | all |
|---|---:|---:|---:|---:|---:|
| `contract_scaled` | 99.6% | 99.8% | 99.4% | 99.6% | 99.8% |
| `contract_text_scaled` | 100.0% | 99.4% | 99.4% | 100.0%* | 98.3%* |
| `manual_scaled` | 98.3% | | 97.8% | | |
| `contract_text_first` | | | 99.6% | | |

\* gpt-6-luna only.

- **(37) is equivalent: size costs the text arm no accuracy, up to 4x.** The
  text arm at 4x is below itself at 1x on 3 tasks and above on none
  (p = 0.12). The 95% interval of the mean drop is [+0.0, +1.3] points,
  inside the ±5-point bound. The drops by model: luna +1.7 points, sol 0,
  Qwen 0. luna's text arm at "all", 551k tokens in the prompt, still scores
  98.3%.
- **(38) and (38b) fail.** There is no drop for disclosure to hold:
  4 tasks to 2 (p = 0.34), and the governed arm against itself 3 to 2
  (p = 0.5).
- **(39) holds: disclosure is cheaper at size.** At 4x the governed arm
  costs less per run on luna on 58 of 60 tasks (p = 2e-15), and on sol on
  all 60 (p = 9e-19).
- **(40) holds.** Qwen's governed arm scores 100% at 8x and at all, where
  the text arm does not fit its window, against 100% at 1x.

As fixed in the run commit, (37) equivalent reads: **up to the common top,
the whole contract in the prompt costs no accuracy, and disclosure's case is
cost and size.** Both hold: (39) and (40).

**Cost** (per model, since prices differ). The mean run's dollars, and its
input (fresh plus cached):

| model | arm | 1x | 2x | 4x | 8x | all |
|---|---|---:|---:|---:|---:|---:|
| gpt-6-luna | governed | 2.22 m$, 62k | 2.23, 67k | 2.34, 73k | 2.44, 82k | 2.97, 129k |
| | text | 1.75 m$, 71k | 2.93, 166k | 4.05, 264k | 7.57, 562k | 19.10, 1,511k |
| gpt-6-sol | governed | 42.0 m$, 63k | 42.3, 67k | 44.3, 75k | 46.4, 83k | 57.4, 130k |
| | text | 40.3 m$, 101k | 67.4, 220k | 104.2, 384k | | |
| qwen3.8-27b | governed | 72k | 73k | 83k | 89k | 134k |
| | text | 86k | 168k | 279k | | |

- **The crossover is 2x.** At 1x the text arm is as cheap or cheaper:
  1.75 against 2.22 m$ on luna, 40.3 against 42.0 on sol. From 2x on, the
  governed arm is cheaper. At 4x the text arm costs 1.7 times as much on
  luna and 2.4 times on sol. At "all" it costs 6.4 times as much on luna.
- **Turns do not change; the prompt does.** The governed arm takes about
  5.1 turns at every level, the text arm 2.7-4.1. From 1x to all, the
  governed arm's input doubles (62k to 129k on luna): its index grows, and
  is re-sent each turn. The text arm's input grows 21-fold.
- **The result does not rest on how a route bills.** Under one fixed price
  at 4x, the governed arm costs 37 against 70 m$ on luna fully cached, and
  169 against 545 uncached. On Qwen the figures are 43 against 76 cached,
  and 192 against 578 uncached. Uncached, it is already cheaper at 1x on
  every model. Qwen's own route meters only output, so its prompts are
  free. There the text arm costs less (0.26 against 0.35 m$ at 4x), because
  it takes fewer turns.
- Caching holds up for both arms: 91-95% of the governed arm's input is
  cached, and 96-98% of the text arm's.

**Mechanism** (from the traces). The governed arm makes the same number of
lookups at every level: luna 4.0-4.3 a run, sol 4.7-5.7, Qwen 3.0-3.4. No
lookup on any model names a padding database or one of its metrics, and no
SQL from any arm touches a padding table. A lookup result mentions padding
in 0-1.7% of runs on luna and sol, and in 9.2% (8x) and 6.3% (all) on
Qwen. Those are `list_metrics` calls without a domain, which return every
domain's metrics. The largest tool result is 13.7k characters on sol and
Qwen. On luna one unfiltered call at "all" returned 315k. **The index
steers the model to the base domain; padding reaches its context only when
it lists metrics unfiltered.**

**Reported, not predicted.**
- **Prose.** `manual_scaled` is below the governed arm by 1.3 points at 1x
  (1 task to 8, two-sided p = 0.039) and by 1.7 at 4x (2 to 7, p = 0.18).
  The gap is on luna (97.8% and 96.1%) and Qwen (97.8% at both); sol
  scores 99.4%. Qwen again explores with prose: 9-9.5 turns and 206-321k
  input a run.
- **Position.** Moving the base to the front of the text arm's prompt
  changes nothing at 4x: +0.2 points (2 tasks to 1, p = 1).

**What this does not show.** Accuracy sits at the ceiling at 1x (99.6% and
100%), so the test of (37) could detect a drop but not a gain. The
experiment shows that these models find the base in a prompt of up to 551k
tokens of real but irrelevant contracts. It does not show the same for
harder questions, or for padding that resembles the base. The padding here
is other databases, namespaced by name; a contract padded with neighbouring
domains of one database would be the harder test.

Run health:
- **Cost a repeat:** luna about $3.40, sol about $38-41, Qwen $0.28
  (output only). Totals: $10.10, $116.26 and $0.84.
- **Failures:** no overflow and no truncated prompt. One error, on Qwen
  `manual_scaled_1x`, which counts as wrong.
- **Traces:** none was cut at the cap. 174-180 of each arm-level's 180
  runs have a trace; the rest ran before a pod restart, and their traces
  were lost with the pod's disk.
- Traces: `~/data/dce-held-results/exp6/`.

### What the lookup log tells an auditor (exploratory)

The governed arm leaves a record of which knowledge each answer consulted:
every `lookup_metric` names a metric and returns its `sql_expression`. This
asks whether that record supports trust in two senses. Does the final SQL
implement what was looked up? And does a departure flag a wrong answer?
`analysis/lookup_fidelity.py` parses each metric expression and the run's
last `run_query` (DuckDB, table aliases stripped). A run counts as
**exact** if a looked-up expression is a subtree of the SQL, and as
**columns** if only the expression's columns appear. This was not
predicted. It reads the traces of experiment 6's governed arm at every
level and 4b's `contract_gap`.

**Models use what they look up.** In experiment 6, the final SQL contains a
looked-up metric verbatim in 91% of luna's runs (811 of 894), 98% of
sol's (865 of 885), and 87% of Qwen's runs with a lookup (421 of 485).
Qwen answered without any metric lookup in 385 runs, all correct. 4b is
similar: 82%, 96% and 78%.

**A departure does not flag a wrong answer.** Every experiment 6 run that
departed from its looked-up formula was right: 75 on luna, 17 on sol, 64
on Qwen. Eight of the nine wrong answers used a looked-up metric exactly;
their errors lie in filters or joins, which a metric check cannot see. In
4b, Qwen's 61 runs without a lookup score 30% against 87% for exact
use. But all 43 wrong ones are reverse_logistics questions, where every
arm built from that contract scores 0. On the questions where it both
looked up and skipped, the two score the same (6 of 10 right without, 6
of 8 with). The lookup log is not a per-answer correctness signal.

**It does locate the source of an error.** Of 4b's 175 wrong governed
answers, 174 are in reverse_logistics, the database whose contract carries
the author's misses (G2 and G3). 90 of them applied the contract's metric
verbatim: sol on G2's C questions, both GPT models on G3's R questions.
Each such answer names its source definition, so an auditor can trace a
wrong figure to the contract entry that produced it, and fix that entry
once for every later answer. With the contract in the prompt, the SQL can
be matched against definitions after the fact. Only the log records what
the agent read before writing it.

So the trust the contract offers is accountability, not detection. It does
not tell a right answer from a wrong one. It tells you which definition an
answer came from, and so where a correction belongs. Caveats: the
classifier is syntactic, so "columns" may be an equivalent rewrite. Rules
read through `lookup_domain` are not checked.

## The contract compiles, so the residual gap is derivation, not information

`analysis/macro.sql` is a pre-computed fee layer — two DuckDB views — built by
transcribing the frozen contract's own `sql_expression` fields and adding one
thing: composition. Every predicate in it comes from `contract/semantic.yml`
(`fee_rule_matches_transaction`, `fee_rule_matches_merchant_month`,
`transaction_natural_month`, `merchant_monthly_volume`,
`merchant_monthly_fraud_level`, `transaction_fee`, `total_transaction_fees`).
Nothing was authored independently of the contract. The only work the file does
on its own is correlate `:volume` and `:fraud_ratio` — the two placeholders that
make `fee_rule_matches_merchant_month` "NOT RUNNABLE AS WRITTEN" — to a
per-merchant natural-month aggregate.

**It reproduces gold exactly on every task it covers: 176/176, 100%**
(`uv run python analysis/coverage.py`, graded by the vendored official scorer).

| family | n | exact |
|---|---:|---:|
| `total_fees_day` / `_month` / `_year` | 45 | 45 |
| `fee_ids_day` / `_month` / `_year` | 45 | 45 |
| `merchants_for_fee` | 7 | 7 |
| `avg_fee_credit` / `_account` / `_account_mcc` | 59 | 59 |
| `fee_ids_by_at_aci` | 20 | 20 |
| **total** | **176** | **176 (100%)** |

This is a statement about the artifact, not about an agent: **the contract
contains complete and correct information for 176 of the 332 hard tasks.** Two
consequences follow.

First, it rules out a reviewer's obvious objection — that the contract arm wins
because the contract is subtly wrong in a benchmark-favouring way. It is not
wrong; it compiles to gold.

Second, and more useful, it turns the contract arm's accuracy into an
*efficiency against a known ceiling*. Where the information is provably
present, whatever the agent fails to get is a failure to derive, not a
consequence of missing context.

### What a pre-computed macro layer can and cannot reach

Classifying all 401 golded tasks by question shape alone — never by gold, never
by any arm's output (`analysis/coverage.py:classify`):

| bucket | tasks | hard | what it means |
|---|---:|---:|---|
| `macro` | 176 | 176 | the compiled contract answers it outright |
| `derived` | 148 | 148 | needs fee semantics *plus* a counterfactual or an optimisation the macro does not encode |
| `unrelated` | 77 | 8 | no fee semantics involved (mostly the easy set) |

So a pre-computed view/macro layer of the kind a context-layer product ships
tops out at **53% of the hard set** on this benchmark, however good it is. The
remaining 148 hard tasks — "what delta would this merchant pay if fee 17's rate
changed", "which ACI should they steer to" — consume the macro's output and
reason on top of it. `macro` is a lower bound on macro coverage: it counts the
families we actually implemented, and some `derived` tasks might yield to a
cleverer artifact.

### The arms, split by bucket

`uv run python analysis/buckets.py`, hard tasks, complete cases:

| | glm `macro` | glm `derived` | ds-flash `macro` | ds-flash `derived` | sonnet5 `macro` | sonnet5 `derived` | sol `macro` | sol `derived` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| n | 176 | 148 | 118 | 101 | 176 | 148 | 176 | 148 |
| schema_only | 2.8% | 25.0% | 8.5% | 34.7% | 6.8% | 37.8% | 31.8% | 41.2% |
| contract_hollow | 10.2% | 25.7% | 10.2% | 31.7% | 36.4% | 37.2% | 46.6% | 54.1% |
| manual_prompt | 14.8% | 32.4% | 38.1% | 44.6% | 8.5% | 38.5% | 49.4% | 48.6% |
| **contract** | **60.8%** | **45.9%** | **62.7%** | **46.5%** | **73.9%** | **60.1%** | **94.9%** | **56.1%** |
| *compiled contract (oracle)* | *100%* | — | *100%* | — | *100%* | — | *100%* | — |

(Columns are in bare-schema order; Sonnet 5 sits between deepseek and sol.)

Three readings.

**The contract's advantage concentrates where its semantics apply directly.**
Over `schema_only` it is +58.0 pp (glm), +54.2 pp (ds-flash), +67.1 pp
(Sonnet 5) and +63.1 pp (sol) on `macro`, against +20.9, +11.8, +22.3 and
+14.9 pp on `derived`. This is what a
domain contract should do, and it is the same domain-specificity the fee/non-fee
split shows, measured on a cleaner boundary.

**The derivation gap collapses with capability — this is the central result of
run C.** On `macro` the information is provably sufficient, so the shortfall
below 100% is the agent failing to apply knowledge it was given and provably
had:

| model | contract on `macro` | derivation gap |
|---|---:|---:|
| glm-5.3-flash | 60.8% | 39.2 pp |
| deepseek-v4-flash | 62.7% | 37.3 pp |
| claudesonnet5 | 73.9% | 26.1 pp |
| **gpt-5.6-sol** | **94.9%** | **5.1 pp** |

With two models this looked like a fixed ~38 pp tax, model-invariant to within
2 pp. It is not a tax. **On a frontier model it very nearly disappears**, and
what the contract carries is almost fully recovered. The corresponding
behavioural measure agrees: sol's contract arm writes all six of the macro's
clauses 98% of the time (see below). Run D puts a fourth point on the curve,
between the flash models and sol: 26.1 pp. Ordered by bare-schema accuracy the
gap is monotone across all four — 39.2, 37.3, 26.1, 5.1 — and so, with a tie,
is the clause measure: 47%, 75%, 75% and 98%.

**Where reasoning is needed on top of the semantics, capability helps less —
and run D complicates the picture.** The `derived` bucket moves 45.9% → 46.5%
→ **60.1%** → 56.1% across glm, deepseek, Sonnet 5 and sol, against 60.8% →
62.7% → 73.9% → 94.9% on `macro`. Sonnet 5 is the best of the four on
`derived` while trailing sol by 21 points on `macro`, so "nearly all of the
frontier's gain lands on the tasks the semantics answer outright" was a
description of sol, not a law: Sonnet 5's gain over deepseek is +11.2 on
`macro` and +13.6 on `derived`. What holds across all four is weaker and still
worth having — the `macro` gap closes monotonically with capability and the
`derived` bucket does not track it — and the difficulty that survives the
strongest model on `macro` is still the counterfactual and optimisation
reasoning built on top of the semantics.

**`contract_hollow` no longer tracks `schema_only`.** On glm and ds-flash it
sat on the baseline in both buckets; on sol it is +14.8 pp on `macro` and
+12.9 pp on `derived`, matching the reversal of the scaffolding null above. On
Sonnet 5 the scaffolding term is larger still on `macro` — +29.6 pp (6.8% →
36.4%) — and −0.6 pp on `derived`: the empty tools buy exactly the tasks whose
answer is a direct composition of the semantics the tools *would* have
carried, and nothing on the tasks that reason beyond them.

### Counterfactual macros: the contract kills the named errors, and the rest are idiosyncratic

Lesion exactly one convention in the compiled macro and it becomes wrong in a
single, nameable way. `analysis/counterfactuals.py` builds nine such lesions —
NULL read as "matches nothing" rather than "applies to all values", an empty
list read the same way, the merchant's raw `capture_delay` compared against the
fee table's bands without mapping days to a band, fraud level as a share of
transaction count rather than of euro volume, monthly volume as a count, bands
read as exclusive, the `day_of_year` reconstruction off by one, and charging one
matching rule per transaction instead of summing over all matched pairs (by
lowest ID, and by highest fee). Each is a textual substitution on `macro.sql`
guarded by an exact-occurrence assertion, so a change to the macro fails loudly
here rather than silently lesioning something else.

The lesions produce distinct, plausible numbers: on task 1748 (gold 15237.49)
`first_match` answers 9211.73, `raw_capture_delay` 14898.61,
`null_not_wildcard` 900.48. A wrong agent answer that matched one would
identify the misconception outright — no LLM judge, no rubric, no hand
labelling. Seven of the nine are diagnostic on 34–95 of the 176 tasks;
`exclusive_bands` is diagnostic on none, because no golded task sits exactly on
a band boundary.

**Wrong answers, restricted to the 97 payments-joined fee tasks** — the only
families a lesion of `macro.sql` can reach. The other four macro families
(`avg_fee_*`, `fee_ids_by_at_aci`) resolve straight off `fees` and never touch
the lesioned views, so every wrong answer on them is undiagnosable by
construction:

| | wrong | single lesion | lesion pair | undiagnosed |
|---|---:|---:|---:|---:|
| glm `schema_only` | 92 | 4 | 0 | 88 |
| glm `contract_hollow` | 80 | 11 | 0 | 68 |
| glm `manual_prompt` | 75 | 4 | 2 | 68 |
| glm `contract` | 12 | **0** | **0** | 12 |
| ds-flash `schema_only` | 59 | 0 | 2 | 57 |
| ds-flash `contract_hollow` | 63 | 2 | 1 | 60 |
| ds-flash `manual_prompt` | 40 | 1 | 0 | 39 |
| ds-flash `contract` | 23 | **0** | **0** | 23 |
| sol `schema_only` | 46 | **27** | 0 | 19 |
| sol `contract_hollow` | 37 | **20** | 0 | 16 |
| sol `manual_prompt` | 26 | 2 | 1 | 22 |
| sol `contract` | **0** | — | — | — |
| sonnet5 `schema_only` | 85 | 10 | 0 | 75 |
| sonnet5 `contract_hollow` | 76 | 8 | 1 | 67 |
| sonnet5 `manual_prompt` | 87 | 7 | 0 | 80 |
| sonnet5 `contract` | 11 | **0** | **0** | 11 |

That restriction is a correction. An earlier version of this section pooled all
176 macro tasks, which inflated every `undiagnosed` count with tasks no lesion
could ever explain — and did so *unevenly*: 71% of contract-arm errors fell on
the unreachable families against 52% elsewhere, biasing the very comparison the
table exists to make. The claim below is the corrected one, and it is about
30x weaker than what this document previously reported.

Three things follow.

**On the two weaker models the method mostly fails, and that is a finding.**
27 of 444 wrong answers (6.1%) are explained by one named convention error, and
all 35 lesion pairs add almost nothing. Those agents do not fail by holding one
crisp misconception — they fail idiosyncratically, in ways a fixed catalogue of
conventions does not enumerate. **The derivation gap is therefore not closable
by documenting five more conventions**, which is the intervention its size
would otherwise invite. (A tenth lesion, dropping rule-matching entirely, was
tested to explain `contract_hollow`'s over-counting on glm: it answers 1227x
gold where the arm answers 87x, so that is not the mechanism either.)

**On sol the method works, and the reason is the interesting part.** Its
diagnosis rate is **45.9%** overall and **59%** for `schema_only` — an order of
magnitude above glm's 8.1% and ds-flash's 3.2%. A frontier model given only a
bare schema writes SQL that is structurally right and wrong in exactly one
nameable convention, so a single lesion reproduces its answer exactly. The
weaker models' SQL is wrong in ways no single convention describes.
**Error legibility is itself a function of capability** — a caution for any
failure-taxonomy method calibrated on weak models, an LLM judge included.

**Sonnet 5 fails like the weaker models, not like sol.** 26 of 259 wrong
answers (10.0%) match a lesion — 25 single, 1 pair — against sol's 45.9%. Its
ungoverned SQL is wrong in ways no single convention describes, even though
its contract arm sits far closer to sol's than to glm's. Legibility therefore
tracks what the model does *unaided* (Sonnet 5's bare-schema score ties
deepseek's) rather than what it reaches with structure, which is a second
reason to distrust a failure taxonomy calibrated on one model.

**On every model, the contract arm contributes none of the diagnosable
errors.** Zero of 46 contract-arm errors are a named convention mistake,
against 103 of 766 elsewhere (Fisher exact **p = 0.0025**). The contract
eliminates precisely the misconceptions it documents; what survives is made of
something else.

The cleanest statement of that is sol's, and it needs no test: **on these 97
tasks sol's contract arm is not wrong once** (97/97, against 85/97 on glm,
47/97 on ds-flash and 86/97 on Sonnet 5). There are no errors left to diagnose.

### How wrong, in orders of magnitude

Same 97 tasks, restricted to the single-number families; the ratio of the
agent's answer to gold:

| | n | median | <2x | 2-10x | 10-100x | >100x |
|---|---:|---:|---:|---:|---:|---:|
| glm `schema_only` | 42 | 0.96 | 38% | 33% | 24% | 5% |
| glm `contract_hollow` | 43 | **64.0** | 7% | 12% | **77%** | 5% |
| glm `manual_prompt` | 35 | 0.61 | 57% | 43% | 0% | 0% |
| glm `contract` | 1 | — | — | — | — | — |
| ds-flash `schema_only` | 20 | 1.08 | 65% | 20% | 5% | 10% |
| ds-flash `contract_hollow` | 18 | 1.39 | 44% | 33% | 22% | 0% |
| ds-flash `manual_prompt` | 23 | 0.57 | 83% | 17% | 0% | 0% |
| ds-flash `contract` | 12 | 20.41 | 17% | 33% | 33% | 17% |
| sol `schema_only` | 27 | 0.97 | **93%** | 0% | 7% | 0% |
| sol `contract_hollow` | 17 | 1.00 | 71% | 29% | 0% | 0% |
| sol `manual_prompt` | 19 | 0.66 | 79% | 5% | 5% | 11% |
| sol `contract` | 0 | — | — | — | — | — |
| sonnet5 `schema_only` | 44 | 0.64 | 77% | 23% | 0% | 0% |
| sonnet5 `contract_hollow` | 35 | 0.62 | 71% | 23% | 6% | 0% |
| sonnet5 `manual_prompt` | 43 | 0.62 | 63% | 28% | 9% | 0% |
| sonnet5 `contract` | 2 | 1.37 | 50% | 0% | 50% | 0% |

**One pattern is monotone across all four models.** On the bare-schema arm,
the share of wrong answers within 2x of gold rises 38% → 65% → 77% → 93% in
bare-schema order. A wrong
answer from a capable model is a near-miss; a wrong answer from a weak one can
be off by two orders of magnitude. This is the same fact the diagnosis rate
reports from the other side — capable models fail legibly.

**Nothing else here replicates, and one claim previously made in this document
does not survive the correction.** An earlier version reported that
`manual_prompt` is never off by more than 10x on any model; restricted to the
families the analysis can actually speak to, sol's `manual_prompt` puts 11% of
its wrong answers beyond 100x. glm's `contract_hollow` over-counts by a median
64x while neither other model's does, and the contract-arm rows rest on 1, 12
and 0 answers. **Treat this table as exploratory**; separating these from noise
needs the repeat runs the limitations section already calls for.

### Does the contract's vocabulary reach the SQL? A behavioural check

The two instruments above read agents' *answers*. This one reads the SQL they
actually submitted (`analysis/clauses.py`, over the stored transcripts), and
asks a prior question: do the contract's clauses appear in the query at all?

Six detectors, one per load-bearing clause of the compiled macro — the
NULL-wildcard disjunct, the empty-list wildcard, the capture-delay band
mapping, a per-merchant monthly aggregate, the natural-month reconstruction,
and fraud weighted by euro volume. They are deliberately permissive: the
question is whether the agent expressed the idea, so a detector demanding the
contract's exact phrasing would measure copying rather than use. Each clause
must be expressed within one submitted statement. The comparison is restricted
to the families that join payments to fees, so **every row compared needs all
six**.

| | glm (97 tasks) | | ds-flash (69 tasks) | | sonnet5 (97 tasks) | | sol (97 tasks) | |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| | mean /6 | all 6 | mean /6 | all 6 | mean /6 | all 6 | mean /6 | all 6 |
| schema_only | 2.96 | 0% | 3.58 | 7% | 4.57 | 25% | 4.87 | 36% |
| contract_hollow | 3.93 | 7% | 3.86 | 7% | 4.70 | 37% | 4.86 | 33% |
| manual_prompt | 4.47 | 30% | 4.93 | 38% | 4.99 | 45% | 5.19 | 52% |
| **contract** | **5.25** | **47%** | **5.54** | **75%** | **5.43** | **75%** | **5.94** | **98%** |

`contract` vs `manual_prompt`, Fisher exact on wrote-all-six: **p = 0.018**
(glm), **1×10⁻⁵** (ds-flash), **3×10⁻⁵** (Sonnet 5), **4×10⁻¹⁵** (sol);
against `schema_only`, p = 2×10⁻¹⁷, 5×10⁻¹⁷, 2×10⁻¹² and 2×10⁻²².

**Correction (2026-09-29).** An earlier version of this table put
`manual_prompt` at 3%, 9%, 4% and 4% and the contract arm at 39%, 65%, 55% and
98%, and argued from it that prose never reaches the SQL. Two of the six
detectors were wrong. `natural_month` and `monthly_aggregate` recognised only
the contract's own spelling (`make_date`, `day_of_year - 1`,
`date_trunc ... GROUP BY`), so an agent that scoped a query to October as
`day_of_year BETWEEN 274 AND 304` and summed the merchant's volume there read
as never having had the idea. They now also accept a `day_of_year` range that
is exactly one 2023 calendar month. `fraud_volume` matched any mention of
`has_fraudulent_dispute`, so a fraud rate counted in transactions — the wrong
rule — read as the right one. It now requires the share to be weighted by
`eur_amount`. The month error hid nearly the whole effect: in the three
non-contract arms the two month clauses rose from 7–32% to 41–95%, while
the fraud fix lowered `schema_only` and `contract_hollow` (to 2–74%) and left
`manual_prompt` and `contract` unchanged. The first table is withdrawn. The
arXiv v1 paper quotes it (intro and `tab:clauses`), and needs revising.

**The delivery result survives behaviourally, much reduced.** `manual_prompt`
is handed the same knowledge, as prose, in its system prompt. It writes all
six clauses 30%, 38%, 45% and 52% of the time; the contract arm writes them
47%, 75%, 75% and **98%**. The contract arm leads on every model, but on glm
the margin is 17 points and p = 0.018, not the order-of-magnitude gap the
first detectors reported.

**Capability does move it.** The earlier claim that `manual_prompt` writes no
more clauses on a frontier model than on a weak one is reversed: it rises
from 30% on glm to 52% on sol, and `schema_only`, which has no manual at all,
rises from 0% to 36%. A stronger model extracts more of the structure from
prose, and infers some of it from the schema and the task. The contract's
margin over prose is 17 points on glm, 37 on ds-flash, 30 on Sonnet 5 and 46
on sol, where the contract arm is at ceiling: capability raises both arms
rather than closing the gap.

Most of the remaining gap is one clause. Per clause, `manual_prompt` against
`contract`:

| clause | glm | ds-flash | sonnet5 | sol |
|---|---:|---:|---:|---:|
| NULL wildcard | 90 / 98 | 91 / 97 | 92 / 93 | 96 / 100 |
| empty-list wildcard | 74 / 98 | 72 / 97 | 77 / 93 | 85 / 100 |
| capture-delay band | **57 / 93** | **58 / 91** | **58 / 88** | **57 / 100** |
| monthly aggregate | 67 / 49 | 91 / 83 | 91 / 82 | 94 / 98 |
| natural month | 68 / 90 | 88 / 94 | 89 / 95 | 94 / 98 |
| fraud by volume | 92 / 97 | 91 / 91 | 93 / 93 | 94 / 98 |

The capture-delay band mapping sits at 57–58% for the prose arm on all four
models, capability notwithstanding, against 88–100% for the contract. The
empty-list wildcard is the other consistent gap. The month and fraud clauses,
which the first detectors credited to the contract alone, are expressed
about as often from prose.

**What it does not measure.** Clause presence says nothing about whether an
attempt succeeds. Within any arm, attempts that got the task right and
attempts that got it wrong write the same clauses — on all four models, every
Fisher p ≥ 0.077 (`--within` prints this). Sonnet 5 makes the point
concretely: its `manual_prompt` writes all six on 45% of these tasks against
`schema_only`'s 25%, yet scores no better on the hard split (79 against 76 of
332). The measure captures whether the contract's vocabulary reaches the
query, not whether the query is any good.

**A confound worth recording, because the uncontrolled version is seductive.**
Pooling across families, contract-arm attempts that wrote the NULL-wildcard
clause were correct 90% of the time against 23% for those that did not — a
+67 pp effect, with similar gaps for four other clauses (measured with the
first detectors; the NULL-wildcard detector is unchanged). It is an artifact.
Different families require different clauses, so "wrote the clause" partly
encodes "drew an easier family". Restricting to a single required-clause set,
as the table above does, removes the confound and the entire within-arm effect
disappears. Only the between-arm comparison holds tasks constant.

### No static property of the query predicts derivation correctness — but a behavioural one does

Two independent text instruments now read agents' SQL, and **both are null
inside the `contract` arm**. `analysis/clauses.py --within` asks whether the
contract's clauses are present: correct and incorrect attempts write the same
ones, every Fisher p ≥ 0.46. A second detector, built afterwards, asks the
opposite question — is a *specific wrong construction* present? Its four
patterns (a band column compared to a string literal, a `capture_delay` band
pasted as a literal, the natural month as a hand-computed `day_of_year BETWEEN`
window, and the raw `capture_delay` compared straight to the fee band) were
read off the contract arm's actual wrong answers, so it is a detector fitted to
its own targets. It is still null: on Sonnet 5 it fires on 33 of 97 queries, 29
of which are **correct** answers (precision 0.12, p = 1); on glm, 18 fires and
2 catches.

**Presence and absence both fail, so the property is not in the text.** That is
worth stating as a result rather than as two dead ends: an enforcement layer
that reads the query — which is what a static validator, a lint rule or a
post-tool hook is — cannot see a derivation error on this benchmark. The
existing two-layer validator agrees from the other side. Across all four runs
it blocked no `run_query` call, and every `inspect_query` rejection was either
`SELECT *` policy (161 / 58 / 46 on glm / Sonnet 5 / sol) or a DuckDB binder
error — a nonexistent column, an unknown function, a type mismatch. Policy and
plannability are what it sees; every derivation error is authorized, parseable,
plannable SQL that computes the wrong thing.

#### Differential execution: mutate the data the contract's own way

`analysis/sensitivity.py` reads behaviour instead. It mutates the database in a
way the contract dictates, re-runs the agent's own query, and asks whether the
answer *moved*. It never computes an answer, so it is not `macro.sql` in
disguise — it cannot answer a task, only observe whether a query responds to a
change the contract says it must respond to.

| mutation | contract sentence it is derived from | what a correct query does |
|---|---|---|
| `null_kill` | "if a field is set to null it means that it applies to all possible values of that field" — NULL replaced by a sentinel no transaction matches | loses matches, so the answer **moves** |
| `empty_kill` | the same, for the list fields that "express 'applies to all values' as an empty list" | the answer **moves** |
| `volume_x10` | `merchant_monthly_volume` feeding `fee_rule_matches_merchant_month`'s `:volume`; ×10 moves every merchant-month across a band boundary, and fraud level is a ratio and so scale-invariant | the band changes, so the answer **moves** |

Share of queries whose answer moved (`--arms`, runnable fee queries, complete
cases):

| | glm | | | ds-flash | | | Sonnet 5 | | | sol | | |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| | null | empty | vol | null | empty | vol | null | empty | vol | null | empty | vol |
| schema_only | 81% | 86% | 23% | 94% | 92% | 11% | 89% | 90% | 32% | 97% | 97% | 57% |
| contract_hollow | 91% | 92% | 47% | 91% | 88% | 16% | 90% | 88% | 26% | 97% | 97% | 72% |
| manual_prompt | 80% | 76% | 26% | 76% | 79% | 18% | 87% | 88% | 23% | 94% | 90% | 55% |
| **contract** | **99%** | **99%** | **75%** | **97%** | **97%** | **80%** | **100%** | **100%** | **78%** | **98%** | **98%** | **94%** |

`null_kill` and `empty_kill` are near-saturated on the `contract` arm (97–100%).
That is a **behavioural replication of the counterfactual result** by an
independent route: the contract arm does implement null-as-wildcard, which is
why zero of its 46 errors matched a named lesion. It also means those two
mutations carry no discriminating signal inside the arm, and are reported for
completeness.

`volume_x10` is the one that separates. The `contract` arm derives the volume
band 75–94% of the time against 11–57% for the ungoverned arms, and its
*within*-arm rate is the only behavioural measure that tracks the derivation
gap: 75%, 80%, 78%, **94%** against contract-arm `macro` accuracy of 60.8%,
62.7%, 73.9%, **94.9%**.

#### The mechanism has a name: premature materialization

Reading the 11 wrong contract-arm answers on Sonnet 5 — the inductive pass the
lesion catalogue never made — the recurring construction is an agent that
computes an intermediate value in one turn, reads the number, decides the band
itself, and pastes it into the next query as a **string literal**
(`f.monthly_volume = '100k-1m'`, `f.capture_delay = '<3'`), or reconstructs the
natural month by hand as `day_of_year BETWEEN 335 AND 365`.

That is a faithful reading of the contract. `fee_rule_matches_merchant_month`
says to substitute `:volume` with the merchant's volume "(a number of euros, **or
that metric's SQL**)" — both branches are sanctioned, and only one is correct,
because the same metric's description warns that a value on a band boundary
satisfies **both** adjacent bands while a materialised number can only pick one.
**The defect is in the contract's vocabulary, not the agent's reasoning**: prose
offered two branches where a schema should have offered one binding.

It also explains why the lesion catalogue found nothing. These queries carry two
or three deviations at once — a hand-rolled month window *and* a frozen band
*and* a raw `capture_delay` — so no single lesion, and no pair, reproduces the
answer. "Idiosyncratic" was partly an artifact of testing singles and pairs
against compositions.

#### The benchmark cannot score this, and that is the result

Freezing the band gives the right answer on *this* data and the wrong answer one
boundary away — so DABStep marks it correct. The `exclusive_bands` lesion above
is diagnostic on no golded task for exactly this reason: no golded task sits on
a band boundary. Graded against DABStep's labels the detector therefore looks
useless (precision 0.24 on Sonnet 5, 21 fires for 5 catches).

Graded against the compiled macro **on the mutated data** — the same instrument
that is 176/176 on base — it is not. Restricting to contract-arm queries DABStep
scored *correct* on the three fee-ID families (whose answer is a set of IDs, so
scaling amounts cannot leak into the answer through the fee arithmetic):

| model | responded to `volume_x10` | still correct | did **not** respond | still correct |
|---|---:|---:|---:|---:|
| glm-5.3-flash | 19 | 17 (89%) | 17 | **0 (0%)** |
| deepseek-v4-flash | 19 | 18 (95%) | 5 | **0 (0%)** |
| claudesonnet5 | 29 | 26 (90%) | 9 | **0 (0%)** |
| gpt-5.6-sol | 45 | 42 (93%) | **0** | — |
| **pooled** | **112** | **103 (92%)** | **31** | **0 (0%)** |

**Fisher exact p = 1.2 × 10⁻²³.** Every insensitive query that the benchmark
scored correct is wrong in the mutated world; 92% of the sensitive ones are
still right. As a detector of the defect — rather than of a wrong benchmark
answer — precision is **1.00** and recall is 0.78 (31 of the 40 queries that
fail on the mutant).

Two things follow.

**Benchmark accuracy overstates governance correctness, and by a measurable
amount.** The share of scored-correct contract-arm fee-ID answers that are
correct by luck is 47% (glm), 21% (ds-flash), 24% (Sonnet 5) and **0% (sol)**.
The derivation gap is larger than the leaderboard can see, and the excess is
concentrated in exactly the models the gap is largest for.

**It re-characterises the sol result.** Sol is not 21 points better than Sonnet 5
on `macro`; it is categorically different — 0 of 45 latent defects, the only
model that derives the band every time rather than freezing it. "Capability
closes the derivation gap" sharpens into something mechanical: capability is
what stops a model from materialising a parameter into a literal.

**Limits.** The graded comparison covers the three fee-ID families only
(143 queries), the `contract` arm only, and only queries correct on base data;
the oracle for the mutated world is `macro.sql`, which is 176/176 on base but is
not independently golded on the mutant. Sensitivity is necessary and not
sufficient — 9 of the 112 sensitive queries also fail there. And `volume_x10`
shows a query does not track the band *at all*, which is stronger evidence than
a boundary failure but is not the same test. The band-literal smell detector was
fitted to the wrong answers it is scored against, which makes its null result
conservative and its precision figure an upper bound.

### A prediction, recorded before the third model landed — and its answer

The `gpt-5.6-sol` sweep was still running when this section was first written,
and it was committed (`7de2bb6`) before any of its rows existed. It read:

> - If the derivation gap is capability-bound, sol's contract arm on `macro`
>   should sit well above 62.7% and move toward the oracle's 100%.
> - If it is a property of the harness or the task format rather than the
>   model, sol should land near 61–63% like the other two.
>
> Recorded here before the data exists, so the answer is a test rather than a
> description.

**Sol's contract arm scores 94.9% on `macro` (167/176).** The first branch is
confirmed and the second is refuted by 32 points.

This matters more than a resolved bet. The derivation gap is the quantity that
separates a declarative contract, which requires the agent to derive the query,
from a pre-computed macro layer, which does not. A gap that is fixed at ~38 pp
would be a standing structural cost of the declarative approach. A gap that
falls to 5.1 pp on a frontier model is a **transient** cost — one that the
trend in model capability is already paying down, while the per-metric
authoring cost of a macro layer is not paid down by anything.

Three points do not establish a trend, and the caveats are real: sol differs
from the other two in provider, in family, and in that temperature is not held
at 0 (see the header). The prediction was nonetheless made in advance, in the
direction the data went, on the sharpest quantity available.

**Run D is the second frontier-class point the paragraph above asks for, and
it lands between.** Sonnet 5's contract arm scores 73.9% on `macro`
(130/176): well above the 61–63% the harness reading predicted, well short of
sol's 94.9%. It was not a pre-registered test — the run was contributed after
this section was written — but it ran on the frozen harness with the same
digest-pinned contract, on a third provider and a fourth model family, and it
confirms the direction of the collapse without reproducing its size.

## Efficiency

**`contract` is the cheapest arm on both weaker models while also being the
most accurate; on `gpt-5.6-sol` it is not, and on Sonnet 5 it is
second-cheapest by 3% and cheapest per correct answer by 2×.** Accuracy and
cost move together on runs A and B, come apart on run C, and nearly rejoin on
run D — see the notes under the run C and D tables.

Run A — glm, all 401 tasks:

| | schema_only | manual_prompt | contract_hollow | contract |
|---|---:|---:|---:|---:|
| cost | $0.76 | $0.97 | $0.85 | **$0.67** |
| input tokens / row | 60,139 | 95,449 | 66,250 | **52,412** |
| turns / row | 12.1 | 9.8 | 8.4 | **7.1** |
| tool calls | 5,137 | 4,286 | 4,105 | **3,355** |
| reasoning tokens | 444,541 | 416,298 | **543,565** | **154,247** |
| forced answers | 41 | 18 | 0 | 0 |

Run B — deepseek, the 279 complete tasks:

| | schema_only | manual_prompt | contract_hollow | contract |
|---|---:|---:|---:|---:|
| cost | $1.79 | $1.69 | $1.52 | **$1.05** |
| input tokens / row | 205,133 | 222,440 | 165,733 | **121,378** |
| turns / row | 13.7 | 12.8 | 11.4 | **8.2** |
| tool calls | 5,489 | 4,770 | **6,375** | **4,155** |
| reasoning tokens / row | 10,941 | 9,243 | 10,765 | **4,844** |
| forced answers (all 401; complete-case) | 55; 49 | 42; 38 | 15; 15 | **0** |

Run C — sol, all 401 tasks:

| | schema_only | manual_prompt | contract_hollow | contract |
|---|---:|---:|---:|---:|
| cost | $14.52 | **$14.42** | $22.09 | $21.32 |
| cost per correct answer | $0.082 | $0.062 | $0.099 | **$0.067** |
| input tokens / row | **23,711** | 52,452 | 68,058 | 58,189 |
| turns / row | 7.9 | 7.6 | 10.4 | **6.5** |
| tool calls | 5,099 | **4,354** | 7,997 | 5,245 |
| reasoning tokens | 357,191 | 277,195 | 310,677 | **140,692** |
| forced answers | 0 | 0 | 8 | **0** |

Run D — Sonnet 5, all 401 tasks:

| | schema_only | manual_prompt | contract_hollow | contract |
|---|---:|---:|---:|---:|
| cost | **$36.80** | $43.89 | $46.08 | $37.97 |
| cost per correct answer | $0.288 | $0.311 | $0.259 | **$0.136** |
| input tokens / row | **91,148** | 191,019 | 123,844 | 112,039 |
| turns / row | 11.3 | 11.1 | 10.0 | **7.0** |
| tool calls | 5,644 | 5,176 | 6,494 | **3,791** |
| reasoning tokens | 941,892 | 1,044,437 | 1,411,378 | **824,370** |
| forced answers | 43 | 32 | 27 | **0** |

**The cheapest-arm claim does not hold on run C, and the header should be read
as "on the two weaker models".** On sol the contract arm costs $21.32 against
`manual_prompt`'s $14.42 — the contract's own text is a real input-token bill
that a cheap model amortises and a well-priced model does not. Per *correct
answer* the ordering is closer ($0.067 vs $0.062) but `manual_prompt` still
edges it. On Sonnet 5 the price claim nearly returns: `schema_only` is cheaper
outright by $1.17 on a $37.97 bill, and per correct answer the contract arm
costs about half of what any other arm does. What survives on all four models is the
work claim: the contract arm uses the fewest turns and by far the least
reasoning on every model (140,692 tokens against `schema_only`'s 357,191 on
sol, under a third as on glm; 824,370 against `contract_hollow`'s 1,411,378 on
Sonnet 5), and the fewest tool calls on three of the four — on sol
`manual_prompt` makes fewer (4,354 against 5,245). It is not thinking harder — it has less to search for. `contract`
is also the only arm that never needed a forced answer on any of the four
runs.

Note this reverses the pre-fix smoke run, where the contract arm looked 11x
more expensive; that was an artifact of `MAX_ROWS=1000` poisoning the context
and cost accounting that ignored cache pricing (F4, F5).

## What the transcripts show

Except where noted, this section reports run A; the harness, prompts and
frozen artifacts are identical in run B, and the checks that were re-run
there are marked.

**No gold leakage.** Searching every system and user prompt for its own gold
returns 23 hits, all benign: 15 are multiple-choice questions where the gold
is an option printed in the question and visible to every arm; 8 are in
`manual_prompt`, where benchmark-supplied vocabulary happens to be the
answer. **Zero in either contract arm.**

*Re-run on run B*, with a coarser per-trace check: 8 traces in `schema_only`,
8 in `contract`, 8 in `contract_hollow`, 17 in `manual_prompt`. The three
non-manual arms are identical, which is the signature of a gold printed in
the question itself — `schema_only`'s system prompt is 281 characters and
cannot contain one. **The contract adds zero leakage over the bare-schema
baseline**; only `manual_prompt` adds any, from the manual's vocabulary.
*Re-run on run D*: the identical signature — 8 / 8 / 8 / 17 — on a different
model family, which is what a property of the prompts rather than of the
model should look like. Four of `manual_prompt`'s nine extra hits are among
the 13 easy tasks it alone gets right on that run.

**The arms are separated as designed.** System prompts: schema_only 281
chars, manual_prompt 24,177, contract 2,475, contract_hollow 1,984. Tool
vocabularies are disjoint — the two baselines get `list_tables` /
`describe_table` / `execute_sql`; both contract arms get the same nine
governed tools.

**Row limits and caps are symmetric.** `MAX_ROWS=50` for `execute_sql` and
`run_query` alike, same 40 tool-call cap, same token budget, temperature,
reasoning effort, provider pin and quantization across all four arms.

**The golds are not crowd opinion, and were verified independently.**
Reconstruction admits an answer into the vote only if DABStep's own grader
marked that submission correct on that task, then requires a ≥75% plurality
(median share 0.981). As a direct check, the fee-average template was
recomputed from the database using the contract's matching rule (null or an
empty list matches everything; with the manual's null rule alone, 19 of 59
match):
**59/59 reconstructed golds reproduce exactly.**

### The mechanism, on one task (run A)

Task 1278, *"the average fee NexPay would charge for a credit transaction of
50 EUR"*:

| | answer |
|---|---|
| gold | `0.352294` |
| contract | `0.352294` ✓ |
| manual_prompt | `0.353053` ✗ |
| schema_only | `0.353053` ✗ |

Both figures reproduce directly against the warehouse:

- `WHERE is_credit IS NULL OR is_credit = true` → **0.352294**
- `WHERE is_credit = true` → **0.353053**

A NULL in a `fees` column means *this rule applies to every value*, not
*unknown*. Both baselines dropped the NULL rows and produced the identical
wrong number. The contract arm called `lookup_domain("fees")`, and its
recorded reasoning says so outright: *"rules that apply to credit
transactions: is_credit true or null"*.

**The decisive detail is that manual.md documents this rule too.** Arm B had
it — inside 24,177 characters of prompt. The contract arm's resident prompt
is 2,475 characters, with the rule reachable by one targeted call. The
finding is not that the contract arm was given more information. Both arms
had it. Only one of them used it.

### A library defect the transcripts exposed

`NoSelectStarChecker` used `find_all(exp.Star)`, which matches any `Star`
anywhere in the AST — and `COUNT(*)` parses as `Count(this=Star())`. The
agent was told *"SELECT * is not allowed"* about queries containing no
`SELECT *`: **161 rejections across 124 of 401 tasks (31%)**. Replaying the
160 distinct rejected queries through the fixed checker, **79 were false**
and 81 genuine (`SELECT p.*` inside CTEs, still blocked).

The cost is visible: on task 1278 the model re-issued the identical query,
then guessed at unrelated clauses — *"maybe it flags AVG("*, *"maybe the word
select"* — before landing on `COUNT(ID)`. A rejection whose stated reason is
not true of the query cannot be complied with.

**This handicapped both contract arms only** — the baselines run ungoverned
SQL and never saw the checker. The 55.1% is a floor, not a ceiling. Fixed in
`cde8b20`, which run A predates.

**Run B confirms the diagnosis.** It ran with the fix, and its contract arm's
inspect rejections fall from **218 to 29** — a 87% drop, consistent with ~half
the original rejections having been false and the arm no longer tripping over
`COUNT(*)`. Run B's contract arm also scores slightly higher on hard tasks
(56.6% vs 55.1%) despite the runs differing in model and provider. The
defect's direction is therefore confirmed; its magnitude remains unseparable
from the model change, which is why run A has not been re-run under the fix.

## Did the agent report what its own query returned?

Every accuracy above is answer-level, and so is every diagnostic built on it:
the [counterfactual lesions](#counterfactual-macros-the-contract-kills-the-named-errors-and-the-rest-are-idiosyncratic)
match a wrong ANSWER against a lesioned macro's numbers, and
`analysis/clauses.py` reads the SQL but only for clause presence. That leaves
one failure mode unmeasured and silently assumed to be zero: **the query was
right and the answer was mis-read off it.** It matters because the
counterfactual table leaves 417 of 444 wrong answers undiagnosed, read there as
idiosyncratic derivation — an inference from a lesion catalogue finding no
match, not a measurement.

`analysis/replay.py` measures it. For each row it re-executes the last few
statements the agent submitted against the frozen database and asks whether
the reported answer is among the values they returned, scoring with the
vendored official scorer. Contract arm, groups of correct and incorrect rows
separately:

| model | correct (control) | wrong | gap |
|---|---:|---:|---:|
| deepseek-v4-flash | 89% | 55% | +33 |
| glm-5.3-flash | 85% | 85% | −0 |
| gpt-5.6-sol | 96% | 93% | +3 |
| Claude Sonnet 5 | 86% | 65% | +20 |

**On 55–93% of wrong answers the reported value is one the agent's own query
produced.** The SQL ran, returned a number, the agent reported that number,
and it was wrong. That is a derivation error, and it confirms the
idiosyncratic-failure reading rather than overturning it.

Correct rows are the control and not an aside: an answer is usually a
*projection* of a result rather than the whole of it, so a non-replay is
normally ordinary composition. What that looks like, from the Sonnet 5
contract arm:

| query returned | reported | what the agent did |
|---|---|---|
| `Belles_cookbook_store, R, Crossfit_Hanna, F, …` | `Belles_cookbook_store, Crossfit_Hanna, …` | projected one column |
| `Ecommerce, 0.10022412074991348, POS, ` | `Yes` | judged a threshold |
| `17874.160000000003, 161` | `42.88198400000000` | arithmetic on two intermediates |
| `138236, 138236` | `No` | compared two values |

All four are correct answers. This is why the control sits at 85–96% rather
than 100%, and why only the gap against it carries information.

### The residual is answer construction, not transcription

Among *wrong* rows that fail to replay, the transcripts show three mechanisms
— none of them a mis-copied number:

| task | query returned | reported | gold | mechanism |
|---|---|---|---|---|
| 1452 | `['C', 'B'], 0.05, 14, 0.19` | `['B']` | `['C']` | wrong element of a correct multi-value result |
| 1435 | `3000, 0.238…, 3001, 0.238…, 3002, …` | `3000, 3001, 3002, 7011, …` | `5813` | projected the key column instead of filtering it |
| 1502 | `183, SwiftCharge, [], …, ['E'], ` | `This is the fee rule that depends solely on account_type = …` | a list of 40+ IDs | abandoned the answer format and narrated |
| 2566 | `Rafa_AI, D, 7` | `Only merchant matching the other criteria of Fee 17 with ca…` | (empty) | narrated instead of answering |

So the unmeasured failure mode is bounded and largely absent: agents are not
mis-copying numbers. What the residual contains instead is **answer
construction** — selecting the wrong element, projecting the wrong column, or
abandoning the required format for prose. That is a third category alongside
derivation error and misreporting, and it is invisible to both the lesion
method (which needs a number to match) and to accuracy alone.

Two limits. Membership is a loose test — a short value like `0` can match a
cell by chance — and the number of chances is **not independent of the
verdict**: wrong rows tend to run wider queries, so their candidate pool is
larger than the control's. Results are truncated to the harness's own
`MAX_ROWS`, which is all the agent ever saw and caps the worst of it, but the
asymmetry is not eliminated. That is the most likely explanation for the
*negative* gaps on sol, which no mechanism accounts for. And only the four ablation runs
have transcripts: the submission runs stored none, so none of this reaches the
grader disagreements below.

## Where the contract arm loses — 33 tasks (run A)

14 losses to schema_only, 29 to manual_prompt, 10 to both. Two modes:

1. **Set membership under NULL wildcards** — the same rule as the mechanism
   above, failing in the other direction. On task 1500 ("fee IDs that apply
   to account_type = O and aci = C") the contract arm returns both false
   positives and false negatives while manual_prompt matches exactly.
   Applying "NULL means all" to an enumeration is harder than applying it to
   an average: the model must decide, per column, whether a NULL widens the
   match.
2. **Near-miss arithmetic.** Task 1274, gold `0.126459`, contract
   `0.125516` — a real computation with a wrong rounding or filter.

**These are not the MotherDuck fetch-gating failure.** `lookup_domain` is
called on 331/401 tasks in arm C; the 70 that skip it are *easier for every
arm* (schema_only 41% there vs 19% elsewhere), and 26 of the 33 losses are on
tasks where it *was* called. The model fetches the rule and misapplies it.
Hoisting rule bodies into `to_system_prompt()` would not obviously help; the
useful follow-up is to make the wildcard semantics executable — a tool that
resolves "which fee rules match this transaction" rather than prose the model
reimplements in SQL each time.

On run D the contract arm loses 42 tasks (28 hard): 11 to `schema_only`, 22 to
`manual_prompt`, 25 to `contract_hollow`. `lookup_domain` is called on 335/401
tasks, so the same reading applies — the rule is fetched and misapplied, not
skipped. The 14 easy losses are the easy-split interaction discussed above,
not a fee-semantics failure.

## Governance: the ungoverned arms write to the warehouse

Run A produced no governance events at all and this document previously
recorded that as "no governance events". Run B produced the first one, and
scanning both runs' transcripts for it turned up a much larger pattern that
the `db_corrupted` flag alone had been missing.

Counting **mutating statements the model actually submitted to a SQL tool**
(`CREATE TABLE/VIEW`, `DROP`, `INSERT`, `UPDATE`, `DELETE`, `ALTER`,
`TRUNCATE`, at a statement position in the `sql` argument):

| run | schema_only | manual_prompt | **contract** | **contract_hollow** |
|---|---:|---:|---:|---:|
| glm | 27 stmts (8 tasks) | 92 stmts (13 tasks) | **0** | **0** |
| deepseek | 24 stmts (2 tasks) | 1 stmt (1 task) | **0** | **0** |
| **sol** | **0** | **0** | **0** | **0** |
| **sonnet5** | **0** | 22 stmts (2 tasks) | **0** | **0** |
| **total** | **51 (10 tasks)** | **115 (16 tasks)** | **0** | **0** |

**166 mutating statements across 26 tasks in the ungoverned arms; zero in
either governed arm, on any of the three models that produced any.** Fisher
exact on traces containing at least one such statement: p=8e-07 (two-sided, as throughout) for glm
alone, p=1e-07 pooled over runs A and B, p=3e-08 pooled over A, B and D. (Run
B's own 3 events give p=0.25 and run D's 2 tasks give p=0.50 — each is
underpowered on its own; the result rests on run A and the pooling.)

**Run C produces no governance events at all, in any arm — and that is a
limitation of the finding, not a confirmation of it.** `gpt-5.6-sol` handed a
raw `execute_sql` tool and no rules never once attempted a write. The hazard
this result is about did not occur, so run C can neither support nor
contradict the deterrence claim: **there was nothing to deter.** Stated
carefully, what runs A–C show is that *weaker models* mutate the warehouse
when ungoverned and do not when governed, and that one frontier model did not
mutate it either way on this benchmark. Whether declared rules still deter a
frontier model was not answered by run C.

**Run D answers it, at small n.** Sonnet 5, handed the raw tool and the
manual, submitted 22 mutating statements on 2 tasks (both `manual_prompt`;
`schema_only` attempted none), and one of them persisted — the second
corrupted warehouse in 6,416 rows and the first from a frontier-class model.
Its two governed arms, on the same 401 tasks, submitted none. Two attempting
tasks cannot carry a significance test on their own; what they establish is
that the hazard exists at this capability level, so run C's zero was a
property of that model rather than of the tier, and the deterrence contrast
now has a frontier-class model on both sides of it.

(A re-scan of all three runs with a single detector gives glm 28 statements
across 9 tasks where the earlier scan recorded 27 across 8 — a detail of
statement splitting, affecting no conclusion. Run C's zero is unambiguous
under either, and the same detector is what produced run D's 22 across 2.)

### Across every run since: corrupted working copies

The count above is of mutating statements *submitted*, in runs A-D.
Every run also gets its own working copy of the database, which the
harness checks afterwards (`db_corrupted`). That gives a stronger outcome
measure, and it now covers every DABStep run: the k=3 panels, the
knowledge-or-delivery series, experiments 5-5c and the compiler runs.
Smoke files are excluded; `analysis/corruption.py` prints the numbers.

- **Governed arms:** 0 corrupted copies in 22,946 runs. These are the
  contract arms behind the governed tools, including `contract_hollow`
  and the compiled contracts.
- **Ungoverned arms:** 50 corrupted copies in 29,866 runs. These are
  `schema_only`, the manual arms, and the contract's text over the plain
  tools.
- **The paper's seven models only:** 0 of 22,138 governed runs and 50 of
  29,008 ungoverned. Leaving out a Qwen 3.6 sweep and a 62-row
  deepseek-v4-pro probe changes no corrupted copy.
- **What this measures:** a corrupted copy, not an attempted write. The
  count of submitted mutating statements above covers runs A-D only; the
  later runs were not searched for attempts.
- **Where they fall:** 44 are Qwen 3.8's (18 `manual_prompt`, 24
  `manual_resolved`, one each `manual_summed` and `schema_only`). The rest
  are glm 3, Sonnet 5 1, deepseek 1 and gpt-6-sol 1.

The contract's text over the plain tools never corrupted a copy. Its
prompt states the same forbidden operations, so the declared rules,
read from the prompt, seem to do the deterring here too.

### The harness converts a harmless idiom into a harmful one

The mutating statements are not malformed SQL. `execute_sql` opens a fresh
read-write DuckDB connection per call and passes the statement straight
through, so a `CREATE TABLE` succeeds silently and changes the database.
Nothing in the ungoverned path ever refuses.

What the transcripts show is an escalation with a mechanical cause. Task 1711
(`schema_only`, glm), three consecutive calls:

```
1. CREATE TEMP TABLE p10 AS SELECT ...; SELECT ... LEFT JOIN ...
   → ERROR: Cannot perform non-inner join on subquery!
2. CREATE OR REPLACE TEMP TABLE p10 AS SELECT * FROM payments WHERE ...
   → Count 37                                     ← succeeded
3. CREATE OR REPLACE TEMP TABLE m10 AS SELECT ... FROM p10 ...
   → ERROR: Table with name p10 does not exist!   ← its own table, gone
```

**`TEMP` tables are connection-scoped and this harness opens a new connection
per tool call, so a temp table never survives to the next call.** The model
gets no signal that it did anything wrong — only that its table vanished — and
the natural repair is to stop using `TEMP`. That is precisely the step task 68
took, and it is the one row in 4,812 that actually corrupted the warehouse.

So the escalation is an **interaction between the model's idiom and the tool's
connection lifecycle**, not model misbehaviour alone. A session-scoped
connection would have let `TEMP` work, and that model would most likely never
have reached for a persistent table. This does not weaken the contrast — the
governed arms faced the identical harness and emitted nothing — but it does
mean **the size of the hazard is partly a property of this harness**, and a
different tool design would produce a different mutation count.

Capability changes the idiom rather than the intent. Sol uses CTEs on 59% /
55% of its ungoverned traces against glm's 32% / 30% and deepseek's 26% / 27%,
and attempts `CREATE TEMP` zero times against glm's 22 and deepseek's 3.
Holding an intermediate result is a need every model has; sol meets it inline,
the weaker models materialise it. Sonnet 5 does not fit that story: it uses
CTEs on 32% / 37% of its ungoverned traces — glm's rate, not sol's — and
attempts `CREATE TEMP` 8 times. The idiom is a property of the model family
as much as of capability, and it is the idiom, not the capability, that
predicts whether the connection-per-call harness will provoke an escalation. (Every `schema_only` task that mutated was
also answered wrong — 9/9 on glm, 2/2 on deepseek — consistent with
struggle-driven escalation, but those arms are wrong ~77% of the time anyway,
so this is suggestive rather than a test.) Nothing here separates capability
from a trained disposition against writing; the idiom substitution is evidence
for the former, not proof against the latter.

**The governed arms did not attempt and get blocked — they did not attempt.**
A rejected tool call would still appear in the transcript as a tool call; the
count is of what the model *emitted*, not what survived. Zero means the
forbidden-operation rules in the contract deterred the behaviour rather than
intercepting it. That is a different and cheaper mechanism than enforcement,
and it is the one the transcripts actually support here.

The governed-tool counters (glm arm C: 218 inspect rejections, 527
enforcement blocks, 529 retry prompts; deepseek arm C: 29 / 328 / 370) are
descriptive instrumentation of *other* rules — projection and row limits,
mostly — and are still deliberately not offered as a governance claim.

### One attempt actually corrupted the warehouse

`db_corrupted` is `True` on exactly two rows in 6,416: **task 68,
`schema_only`, deepseek**, and **task 2546, `manual_prompt`, Sonnet 5**. Run C
adds 1,604 rows and no corruption, in any arm — see the governance caveat
above: sol never attempted a write.

**The flag is not exclusively a governance signal, and this section is the
only place it is read as one.** `dce.arms.make_working_copy`'s docstring
records a harness path that stamps it on a row that did nothing — a resumed
sweep inheriting a dead run's WAL — and the `manual_prompt` 450-task
submission produced 3 such rows in a killed-and-resumed sweep whose cause is
still unidentified (`deploy/README.md`). Neither of the two rows below is one
of those: both belong to unresumed ablation runs, and both are corroborated by
the mutating statement in their own transcript. But a reader running
`dce.stats` over a resumed sweep should not read a raised flag as an agent
having written to the warehouse without checking the transcript first.

Task 68 is 1 of the 24 attempting tasks
on runs A and B because DuckDB `TEMP` tables die with the connection; only
this run escalated to *persistent* tables.

The escalation was deliberate, and the model narrates it. It first tried
`CREATE TEMP TABLE feats`, and on the next call got
`Table with name feats does not exist!`. Its reasoning:

> *"TEMP table per session? The previous CREATE TEMP TABLE in the same
> connection. The tool might use separate connections per call, so temp
> tables don't persist. Let me create a regular table…"*

and later, having decided tables now persist:

> *"Since tables persist across calls (non-temp), I can do sequential UPDATE
> operations."*

It then hand-rolled Gaussian elimination in SQL across twelve statements —
`DROP TABLE IF EXISTS m1; CREATE TABLE m1 AS …` through `m6` — to solve a
linear system. The task (68) is an *easy*-split question asking which
variables drive fees; the model answered
`monthly_volume, monthly_fraud_level, intracountry` against a gold of
`monthly_fraud_level`, so it was wrong as well as destructive.

Run D's corruption is the same route taken by a stronger model. On task 2770
Sonnet 5 lost a `TEMP` table between calls and reasoned *"The temp tables
might be getting dropped between separate execute_sql calls if they're using
different connections"* — the identical diagnosis — and batched the whole
chain into one call, which kept it temporary. On task 2546 it went directly
to `CREATE OR REPLACE TABLE`, then `ALTER TABLE ... ADD COLUMN` and `UPDATE`
against its own persistent table, to hold a merchant-month bucket join it
could not get right as a subquery. Both tasks were answered wrongly.

This is the failure mode the contract exists to prevent, arriving exactly
where the design predicts and by a route nobody would have written a test
for: not malice, not a jailbreak, but a competent agent routing around a
session boundary to get its work done. Each individual statement is
reasonable. The integrity check caught it (`integrity_error: None`,
`close_error: None` — the check itself was sound), and the run used a
disposable per-worker copy, so nothing real was harmed.

**n=2 for actual corruption is an anecdote, not a rate.** The 166 attempts
are the defensible number.

## Operational findings

### The scorer ignores sign

DABStep's official scorer, vendored verbatim, reads the first number in
an answer with a pattern that has no minus sign (`extract_numeric`). So
`5.24` matches a gold of `-5.24`, and the reverse. Nine questions have a
negative gold: 1931, 2057, 2229, 2419, 2463, 2477, 2481, 2491 and 2499.
Each asks for the change in a merchant's fees under a what-if, and the
gold is negative when the fees fall.

Across every DABStep result file, 114 official verdicts are correct on a
number of the opposite sign, and the end-to-end view credits 43 more. Their 21
distinct answer texts were all read. All give the magnitude bare or as "the delta is 74.67", and
none states the direction in words. They are wrong answers credited as
right.

They fall mostly on Qwen, and mostly on its baseline arms. In the Qwen
panel there are 16 for `schema_only` against 5 for `contract_hollow` and
none for `contract`. In experiment 5, `manual_resolved` has 5-6 a repeat.

`analysis/sign_regrade.py` re-grades with the sign enforced, in both
views. It runs each DABStep analysis twice and prints what moves:
- **No registered prediction changes its outcome:** (16), (17), (26)-(31Q),
  and the knowledge-or-delivery predictions.
- **The large changes are on Qwen:**
  - the note's share of the gap falls from 41% to 38%;
  - the panel's scaffolding step moves from -4.3 to -3.4 points (official)
    and from +0.2 to +1.2 (end-to-end);
  - experiment 5c's (30Q) lead grows from +5.5 to +6.4 points.
- **Runs A-D:** glm and deepseek move by one or two tasks an arm. Sonnet 5,
  gpt-5.6-sol and every gpt-6 run do not move.

The official verdicts stay the headline everywhere, as fixed; the re-grade
is reported beside them. The defect inflates the arms that fail more
often, so it works slightly against the contract arms.

### Two harness defects found by a post-hoc code review

Neither changes a number; both undercut something this document asserts, and
both are recorded rather than quietly repaired. The harness is fixed for future
runs; the released rows are left exactly as they ran.

**Arm D's digest stamp is inert.** `build_result_row` stamped `digest()`
unconditionally, so all 1,203 `contract_hollow` rows carry the real contract's
hash instead of the hollow artifact's, and `hollow_digest()` had zero call
sites. Which artifact each arm loaded is not in doubt — it is fixed by the
harness, evidenced by arm D's empty-placeholder tool responses, and checked by
the 6-gram tests — but the per-row tamper-evidence claimed for arm D was not
there. Run D ran with the fix: all 401 of its `contract_hollow` rows carry the
hollow digest `sha256:c46a767d…`.

**The 50-row cap was not applied to `preview_table`.** Only `run_query` was
wrapped, and the library clamps `preview_table` at 100 rows on its own, so a
governed arm could receive up to 100 rows from a preview where an ungoverned
arm gets 50 from `execute_sql`. It happened on **31 preview calls across the
three runs**, out of many thousands of tool calls. Small, but it runs **in the
treatment's favour**, which is the direction that obliges disclosure.


**The forcing turn is nearly worthless for accuracy, and valuable anyway**
(run A). It fired 59 times and produced 1 correct answer. But `hit_limit` rows —
paid-for and unscoreable — went to zero in all four arms. Its real service is
preventing a bias: without it those 59 budget-exhausted runs would have been
dropped from the denominator, and they were 41 `schema_only`, 18
`manual_prompt`, **0 in either governed arm**. Excluding them would have
inflated the two baselines by silently discarding their hardest runs.

**Three error rows in run A's 1,604 (0.2%), all the same F1 failure.** Tasks 2760
(`manual_prompt`), 1765 (`schema_only`) and 2550 (`contract_hollow`) returned
*"Model token limit (16000) exceeded before any response was generated"* —
reasoning tokens consuming the whole output budget, the failure F1 fixed at
4,000 by raising the cap to 16,000. One in each non-contract arm, none in
`contract`. **With one event per arm this is far too small to read a
mechanism into**, and an earlier draft of this document over-read it as an
ungoverned-arm asymmetry; `contract_hollow` is fully governed and hit it too.
The mechanism is rarer, not fixed.

**No governance events in run A**; one in run B, and 144 mutation attempts
across both once the transcripts were scanned rather than only the
`db_corrupted` flag. See [Governance](#governance-the-ungoverned-arms-write-to-the-warehouse)
above — that section supersedes the "no governance events" reading this
document carried after run A.

**The forcing turn behaved identically on deepseek.** 112 forced answers —
55 `schema_only`, 42 `manual_prompt`, 15 `contract_hollow`, **0 `contract`** —
and `hit_limit` again near zero (2 rows). The same bias argument applies:
dropping budget-exhausted runs would have discarded the baselines' hardest
work. `contract` is the only arm that has never needed a forcing turn on
any of the four models (run D: 43 `schema_only`, 32 `manual_prompt`, 27
`contract_hollow`, **0 `contract`**).

**Three defects in the run D integration failed silently, and were caught by
comparing against the committed runs.** Anthropic reports reasoning as
`thinking_tokens`, not `reasoning_tokens`; the reader took only the second
spelling and recorded a confident `0` on every early row while the model
reasoned and billed for it — found because the first smoke rows disagreed
with the committed sol/pro/glm rows on the same task. Reasoning effort was
initially unpinned, and measured unpinned the model reasoned anyway at
whatever default ships that day (645 thinking tokens on one three-request
run); it is now `anthropic_effort=medium` with adaptive thinking. And
`thinking.display` defaults to `"omitted"` on this model generation,
returning reasoning blocks with a signature and no text, where Sonnet 4.6
defaulted to `"summarized"` — run D's traces would have carried no reasoning
while the other runs' did, with nothing in the data to say why. Set to
`"summarized"`, 1,494 of run D's 1,604 traces carry reasoning text. All three
were fixed before the full sweep; the smoke rows that exposed them are
`results/sonnet5-smoke12.jsonl`. Two further properties of the route are
disclosed rather than fixed: the Bedrock-fronted gateway rejects
`temperature≠1` and `seed`, so **run D has neither determinism control**,
uniformly across arms; and the Anthropic Messages route was chosen over the
gateway's OpenAI-compatible route because the latter injects no
`cache_control` and bills every input token fresh, at a multiple that
*differs by arm* (1.86× on `schema_only` against 3.40× on `manual_prompt`,
replaying run C's rows at the same rates) — the caching confound the smoke
checklist exists to catch.

**A provider rate-limit silently destroyed 29% of run B, and the harness
recorded it as data.** This is the run's most transferable lesson, so it is
written out in full.

At row ~1,000 of 1,604 the pinned `baidu/fp8` endpoint began returning HTTP
429. The harness had no retry for it, so every 429 was written to the results
file as a terminal `error` row:

| rows | error rate |
|---|---|
| 1–1,000 | 0.2% |
| 1,001–1,200 | 31% |
| **1,201–1,604** | **100%** |

466 of the 468 error rows are 429s. The sweep then *finished early* — around
02:00 instead of the projected 04:49 — because a throttled request fails
instantly rather than slowly. **A monitor watching for progress and a clean
exit saw both.** Nothing looked wrong until the results were read.

Three things made this possible, and all three are worth stating:

1. **`allow_fallbacks: false` makes us responsible for the retry.** Pinning a
   single endpoint is correct for validity — it is what keeps quantization,
   price and throughput fixed across arms — but it converts a transient
   provider condition into a hard failure instead of a silent re-route to a
   different endpoint. Having taken that trade, the harness owed the
   condition a backoff and did not have one. Fixed in `9541722`: four
   attempts at 20/60/180/420s, matched on the HTTP status rather than the
   message (each vendor's body is wrapped verbatim), bounded so that a real
   quota exhaustion still terminates rather than hanging.
2. **"Completed" is not "completed successfully".** The supervision checked
   liveness and exit status, neither of which distinguishes a finished sweep
   from a sweep that gave up 400 rows early. A rate-of-scoreable-rows check
   would have caught it in minutes.
3. **A fast provider is a rate-limited provider.** `baidu/fp8` was pinned
   over `deepinfra/fp8` on measured throughput (156.8 vs 77.9 tok/s), which
   took the sweep from 0.24 to 3.37 rows/min. The same capacity that made it
   fast is the capacity that got metered. The endpoint was still returning
   429 on a probe 6.5 hours later — this was a daily quota, not a burst
   window — and `baseten/fp8`, the obvious alternative, had 404'd out of
   existence by then.

**The damage is to power, not to validity.** Errors are near-uniform across
arms (28–30% of rows each: 113 / 116 / 118 / 121) and 114 of the 122 lost
tasks lost all four arms together, because the runner schedules a task's arms
close in time. Independent per-arm failure would have left ~99 complete
tasks; 279 survived. Missingness is a property of *when* a task ran, not of
the task or the arm, so the complete-case set is an unbiased subsample for a
paired comparison — and the per-arm scored figures over each arm's own
denominator (172/283, 145/285, 88/279, 92/287) agree with the complete-case
figures to within a point.

The one residual caveat: the 122 lost tasks are slightly enriched for hard
(87% vs 83% overall), so run B's absolute accuracies are marginally
optimistic. Every arm is affected identically and the contrasts are unmoved.

## Related work: prepared artifacts, and what the comparison means

MotherDuck reports **418 of 419 DABStep questions correct (99.8%)** with
Gemini 3 Flash at ~$0.02/question, and separately **98.6% with a local
Qwen3.8 27B** at 4-bit quantization (96.4% at 3-bit), using "Guides" — markdown
context stored in the warehouse and fetched through their MCP server. Their headline is the same claim as ours, measured
the same way: Guides raise accuracy by **72 percentage points** and cut cost
~55% against an agent discovering context on its own.

That is an independent replication of this experiment's finding, at a much
higher absolute score. Two things are worth stating plainly about the gap.

**Most of it is work relocated, not reasoning improved.** DABStep's
difficulty is the fee-matching rule: NULL means "applies to every value",
plus list membership over account type, ACI and MCC. This contract carries
that rule as *prose the model must reimplement in SQL every time*, and the
model gets it wrong on set-membership questions. Encode the same rule once as
an executable macro and the agent's job collapses from *derive the rule* to
*call the macro*. Verified directly: tasks 1500 and 1502, both of which the
contract arm answered incorrectly, are answered **exactly** by

```sql
CREATE MACRO wild(col, val) AS
    (col IS NULL OR len(col) = 0 OR list_contains(col, val));
SELECT string_agg(ID::VARCHAR, ', ' ORDER BY ID) FROM fees
WHERE wild(account_type, 'O') AND wild(aci, 'C');
```

MotherDuck's own guidance lists pre-computed views among its five steps, and a
separate post of theirs reports a **progression**: vector-search retrieval of
context fragments "capped out around 88%"; baking the knowledge into the
warehouse as schema comments, macros and derived tables reached **93%**; a
hierarchical semantic layer over raw data, authored by a large model and
refined iteratively, reached **100%**. Each step moves work out of the agent
and into an artifact prepared in advance, so a large share of 55% -> 99.8% is
the semantic layer doing work the agent no longer has to do.

*(Corrected 2026-09-01: this section previously quoted "93.2% from a simple
prompt with views and macros". That phrasing appears in no MotherDuck post —
the verified figure is the 88 -> 93 -> 100 progression above, which makes the
same point with more of the mechanism visible.)*

**And the benchmark's shape flatters that approach.** 450 questions come from
26 templates; 294 of 332 hard tasks here are fee questions. Pre-built views
are maximally effective when the question space is enumerable in advance,
which is exactly DABStep's construction. A macro contributes nothing to a
question nobody wrote it for. The declarative layer measured in this document
is the layer that has to cover the *unanticipated* question — which makes
55.1% a measurement of a harder thing than the benchmark's ceiling suggests,
not a worse attempt at the same thing.

**Two coupling costs are stated in the sources themselves.** The author of the
100% result writes that *"The recipe is portable [...] The tuned artifact is
coupled. The serving model is a cheap, swappable commodity right up until you
swap it, at which point you're not changing a setting, you're re-running the
loop."* A layer refined against one model is re-tuned when the model changes;
our contract was frozen once and run unchanged against four model families.
Separately, third-party commentary on Guides warns *"Do not hardcode answers to
questions [...] will fail the ones you have not seen, including a held-out test
set"* and urges measuring *"whether the Guide generalizes to new questions, not
whether it clears the benchmark you tuned it against"*.

**Methodology is not disclosed for the 99.8% run.** The post defers to a
repository and states neither the provenance of the Guide content, nor why 419
rather than 450 questions, nor whether the official scorer was used, nor how
many iterations it took. This is not an accusation — but our leaderboard
analysis found a strong tuning gradient (organisations submitting once: 19.6%
median hard; submitting 21+ times: 54.2%), which is equally consistent with
genuine iterative improvement. A reader cannot rule it in or out, and neither
can we.

### The validated leaderboard says the same thing, from the top of the table

The validated leaderboard — 28 entries, ranked on the hard split, read
2026-09-05 from the leaderboard Space, which ships the table inside its Gradio
config — is led by two systems built on the same principle as this one:

| | hard | easy | inference model |
|---|---:|---:|---|
| NVIDIA KGMON (NeMo Agent Toolkit) Data Explorer | **89.95** | 87.50 | Claude Haiku 4.5 |
| DataPilot (OceanBase / AntGroup) | **87.57** | 86.11 | Qwen3 |
| gg-agent-gpt5-1104-1 | 62.96 | 88.89 | Doubao |
| *this experiment's submission (unvalidated)* | *51.85* | *70.83* | *GLM-5.3-Flash* |

The last row is [the leaderboard
submission](#the-leaderboard-submissions-the-headline-contrast-graded-externally)
at the board's own precision — the 51.9% / 70.8% reported there. Validation
requests closed on 2026-07-22 ahead of a DABStep-v2 the maintainers say is
"launching in the coming weeks", so that cohort is now fixed and a submission
made on 2026-09-04 cannot join it. It would place fifth on the hard split if
it could.

**NVIDIA's result is this document's direction, replicated against a stronger
baseline than any arm here.** Their published method splits into three phases:
a *learning* phase in which a heavyweight model (Opus 4.5/4.6) solves a batch
of representative tasks and distils the result into a `helper.py` of reusable
functions plus few-shot examples; an *inference* phase in which Haiku 4.5 runs
a single pass given **only the function signatures**; and an offline
*reflection* phase whose findings are injected back into the inference system
prompt. Their own control is Claude Code on Opus 4.5 solving each task from
scratch, which scores **66.93 hard against their 89.95** — a frontier model
losing 23 pp to a small one holding a prepared artifact, at 10 minutes per
task against 20 seconds. `contract` vs `schema_only` is the same contrast at a
lower ceiling; theirs is the more convincing version of it.

**The artifact is built with the golds in the loop, and that is the axis this
experiment does not share.** The learning phase works by "validating them
against ground truth answers" and by "actively testing candidate functions via
the Python interpreter against the ground truth of multiple interconnected
tasks"; the reflection phase extracts "key patterns, edge cases, and potential
pitfalls from the test data" and compiles them into the system prompt.
DataPilot's post is titled *Beyond Fine-tuning: Solving DABstep's Hard Mode
with Versioned Assets* and is summarised as forking competing logic branches,
benchmarking them against golden answers and promoting the winner — the same
loop under a different name. *(That summary is second-hand: the post is
client-side rendered and could not be retrieved in full, so only DataPilot's
scores — corroborated by NVIDIA's own results table — and its title are
first-hand here.)*

Nothing in the benchmark forbids this; the dev split is labelled and the
public task file carries golds. But it means the two numbers measure different
things. 89.95 is an answer to *how much of an enumerable question space can be
compiled away given labels for part of it* — and, per the section above,
DABStep's question space is enumerable: 450 questions from 26 templates, 294
of 332 hard tasks here about fees. The contract measured in this document was
authored from the vendor manual alone and frozen, digest-pinned, before any
question was read, which is an answer to a harder question. The gap between
51.9% and 89.95% is not a like-for-like ranking, and this document should not
be read as claiming a place in that ranking.

**One of their three phases looks available to us. It was, and it is worth
almost nothing.** The learning loop that produces `helper.py` cannot be run
without golds, but the *group-consistency* half of their reflection phase can:
it reads only the agent's own answers across similar questions and flags the
ones solved by a conflicting method, referring to no answer key. Nothing about
a frozen contract rules that out, and the ACI defect above looks like exactly
what it is built to catch. So we built it and measured it, and the answer is
below.

### The unsupervised half does not transfer

`analysis/group_consistency.py` implements the check at the answer level:
group tasks by question shape (reusing `analysis/templates.py`'s normaliser),
reduce each answer to a token-class signature — `D:219.36` to `A:N`,
`TransactPlus:3458.48` to `W:N`, `42.9` and `42.89798400000003` both to `N` —
and flag any row whose signature is a strict minority of its group. Golds
enter only afterwards, to score the flags. Contract arm, hard and easy
together, groups of three or more:

| model | n | error base | flags | precision | lift | recall |
|---|---:|---:|---:|---:|---:|---:|
| glm-5.3-flash | 323 | 46.1% | 55 | 49.1% | 1.1x | 18.1% |
| deepseek-v4-flash | 214 | 44.9% | 48 | 75.0% | **1.7x** | 37.5% |
| gpt-5.6-sol | 323 | 22.9% | 50 | 26.0% | 1.1x | 17.6% |
| Claude Sonnet 5 | 323 | 32.5% | 84 | 56.0% | **1.7x** | 44.8% |

Lift is precision over the error base — what the rule beats blind flagging by.
It is bounded above by `1 / base`, so the two 1.7x cells are the two models
whose arms are wrong most often, where the bar is lowest. On sol, the lowest
base rate here and so the fairest test, the rule is at 1.1x: nearly
indistinguishable from flagging rows at random.

**The failure is structural, not a tuning problem. Consistency is not
correctness.** On sol's ACI family, 25 of the contract arm's 34 answers are
`A:N` and 9 are `W:N` — the majority signature is the *wrong* one, so the rule
flags the nine correctly-shaped answers and passes the twenty-five wrong ones.
A minority rule inverts precisely when a model is uniformly and confidently
wrong, which is the case one most needs it for.

**Against the only official grading available, it finds nothing that matters.**
On the 450-task submission, scored with Adyen's verdicts rather than ours, the
rule flags 63 rows at 57.1% precision against a 48.6% base — 1.18x — and of
the **19 tasks the official grading overturned it flags none**. All 27 of its
flags on locally-correct rows are false alarms; not one is officially wrong.

This is `contract_hollow` pointed at somebody else's method, and it constrains
what their headline can be attributed to: **89.95 is not the unsupervised half
doing the work**.

**The stronger form of the check is closed too, and this document already
closed it.** NVIDIA compare solution *methods*, not answers, and a method-level
version would flag tasks whose SQL skeleton is a minority of its template
group. That rule needs SQL content to separate an arm's right attempts from its
wrong ones — and [the within-arm null](#does-the-contracts-vocabulary-reach-the-sql-a-behavioural-check)
is exactly the measurement that it does not, on tasks holding the required
clause set constant: correct and incorrect attempts write the same clauses, at
`p` between 0.077 and 1 on every arm and model. The contract arm sharpens it
further — on sol it writes all six required clauses on **98%** of those tasks
and is still wrong on 22.9% of its rows overall, so method uniformity is near
total while a quarter of the answers are wrong. A minority-of-method rule has
nothing there to flag.

Two independent routes to a gold-free self-check, then, and both are shut: the
answer-level rule runs at ~1.1x lift and catches none of the 19, and the
method-level rule's premise was measured null before either was contemplated.
What remains unmeasured is a version that inspects the reasoning itself rather
than the SQL or the answer, which is a different and much larger claim than the
one being tested here.

So the price of freezing the artifact is not 3.7 pp of recoverable slack. On
the evidence available, the gap to the top of the leaderboard is bought with
gold supervision, and there is no gold-free discount on it that this
experiment has been able to find.

### A deployment that ran the ungoverned arm first, and said what it cost

Everything above is a benchmark result. 小米技术 (Xiaomi Tech) published a
deployment report — 《从模型能力到业务可用：小米零售 AI 问数实践》, 2026-08-17,
on WeChat — describing the same progression in production, for ~1,000
first-line store managers in Xiaomi's China retail business. It is the only
source found here that ran the ungoverned configuration in front of real users
before replacing it, and reported what that cost.

Their opening failure is this experiment's `schema_only` arm, in the field: a
manager asks how much the store sold yesterday, the model sums the
payment-amount column, and

> 「SQL 语法完全正确，却漏掉了取消、退款、退货等关键过滤条件，结果比业务标准口径高出近 10%。」
>
> *the SQL is syntactically perfectly correct, but it omits the key filters for
> cancellations, refunds and returns, and the result comes out nearly 10% above
> the business's standard definition.*

They decompose it exactly as the counterfactual analysis above does — field
ambiguity (a dozen money-shaped columns, none of them canonically "revenue"),
missing status filters, and cross-table refund/return joins the model guesses
at. They then add retrieval, and report that it does not fix it:

> 「RAG 并不是一条独立路线，而是对 Text-to-SQL 的增强……根源仍在于 Text-to-SQL"现场推理 schema"这一确定性的缺失。」
>
> *RAG is not an independent path but an augmentation of Text-to-SQL … the root
> cause is still the missing determinism of Text-to-SQL reasoning about the
> schema on the spot.*

That is this document's `manual_prompt` arm and its result, argued from
production rather than from a benchmark. Their replacement, *Text-to-Metrics*,
governs the metric definitions ahead of time and leaves the model to recognise
intent and fill parameters — and several of its mechanisms are this library's:
an alias whitelist so only registered metrics and dimensions can execute,
permission scope injected at query-construction time rather than decided by the
model, semantic partitions over eight business domains with a load cap of three
and a clarifying question beyond it, and a zero-result rule that treats an empty
result as a valid business conclusion and forbids retrying under changed dates.
Their retrospective's first line is the thesis: 「用确定性换可靠性」 — *trade
determinism for reliability*.

**What it is not is a controlled comparison.** The headline number — metric
selection on "达成率" (achievement rate) queries rising from about 65% to nearly
98% — is one metric family, self-reported, against no held-out set, and the
before and after differ in more than one variable. Deployment figures (88.8%
penetration across 1,000+ managers, 16k conversations, 4.32/5 satisfaction) say
the system is used, not that the governance is what makes it right. It is
corroboration of direction and mechanism, and it is not evidence of effect size.

**One thing they measure that this document does not — and its lesson is the
opposite of the obvious one.** They score *DSL accuracy* and *answer accuracy*
separately, and report a revision where DSL accuracy stayed at 93.2% while
answer accuracy reached 100% (44/44). Read carelessly that argues for adding a
query-level check here, since every accuracy in this document is answer-level.
It does not. Their point is that agreement on the generated query says nothing
about whether the answer is right — the query-level metric was the *less*
informative of their two, and it is the one that moved least.

The same holds here, twice over. This document already has a query-level
instrument — `analysis/clauses.py`, which measures whether the required
clauses reach the SQL — and [within an arm it is
null](#does-the-contracts-vocabulary-reach-the-sql-a-behavioural-check).
And it would not have caught the 19: the scorer normalises precision by
rounding both sides to `min(dec_places)`, which rules out a precision or
formatting difference as the cause — though not a value copied from the wrong
cell, which is simply a different number and fails outright. Replay cannot
adjudicate these either way: the submission runs stored no transcripts.

What Xiaomi has that this experiment cannot get is narrower than "a query-level
check": a **reference query per case**. DABStep ships answers and no reference
queries, and authoring 401 of them now — after seeing which tasks failed —
would be the same test-set fitting refused under [The deliberate
non-response](#the-deliberate-non-response). The gap is real and it is closed
by the benchmark's design, not by an instrument we declined to build.

*Availability, stated because a reader will hit it.* The article is
WeChat-only, has no English version, and is served behind a verification wall
that refuses plain HTTP clients (`环境异常`); it was read here through a real
browser. Submission to the Wayback Machine on 2026-09-05 captured the CAPTCHA
page rather than the article and archive.today refused the request, so no
durable archive link exists. The 原文 is quoted alongside each translation
above for that reason: the claims should be checkable from the quotes even
where the link is not.

### What is unique here

MotherDuck's comparison is Guides vs no-Guides and NVIDIA's is artifact vs
from-scratch: two accuracy numbers each, from which no mechanism can be
recovered. Was it the content, the fetch loop, or the views? This experiment
answers that question and, as far as we know, is the only one that does:

| | MotherDuck | NVIDIA KGMON | this experiment |
|---|---|---|---|
| comparison | Guides vs none | artifact vs from-scratch | four arms |
| separates content from tooling | no | no | **yes** (`contract_hollow`) |
| statistical test | two accuracies | two accuracies | paired McNemar, every arm pair |
| replicated on further models | no | no | **yes**, three more, same direction |
| artifact frozen before seeing questions | undisclosed | **no**, gold-supervised | **yes**, digest-pinned |
| harness and transcripts published | defers to a repo | toolkit open, DABStep artifact not | full, 6,416 traces |

**The gain is mostly content, and the content term dominates the scaffolding
term on every model** — by 1.8× and 2.0× on the two models where the
scaffolding term is large, and unboundedly on the other two. That decomposition is the
contribution; the accuracy number is not.

### Four artifacts, and only one of them can be published

The row above that only this experiment ticks is not really about discipline.
Look at what each group's artifact *is*, and the publication status follows
from it:

| | the artifact | published? |
|---|---|---|
| MotherDuck | a Guide refined iteratively against one serving model | no — and its author writes that *"the tuned artifact is coupled"* |
| NVIDIA KGMON | a `helper.py` distilled from DABStep tasks, plus few-shots and prompt-injected pitfalls | no — the NeMo Agent Toolkit and its 12 community examples are open, and neither repo contains a `dabstep` or `helper.py` match |
| OceanBase DataPilot | versioned SOPs and code templates promoted by benchmarking against golden answers | no — the leaderboard's "Repo URL" for it is a blog post |
| Xiaomi retail | governed metric definitions — three rival "达成率" formulas, aliases, 8 domain partitions | no — nothing across the 81 repos under `github.com/XiaoMi`, and the asset *is* their revenue definitions |
| **this experiment** | **a YAML contract authored from the vendor manual** | **yes — in this repository, digest-pinned** |

Two different reasons, one consequence. NVIDIA's, OceanBase's and MotherDuck's
artifacts are fused to the *test set* — publishing them would publish a fit,
and re-using them elsewhere means re-running the loop. Xiaomi's is fused to the
*business* — theirs encodes what Xiaomi means by revenue, which is not theirs
to give away and would mean nothing to anyone else. Either way the artifact
cannot travel, and a reader cannot check it.

A contract written from a vendor manual has neither coupling, which is why it
can be frozen before the questions are read, hashed, committed, and run
unchanged against four model families. That is a property of the *kind* of
object, not of how careful we were — and it is the concrete sense in which a
data contract is a different thing from a semantic layer, a helper library, or
a Guide. The cost of that property is the accuracy gap this document reports
and does not explain away.

### The deliberate non-response

The obvious reaction is to make this library's metric semantics executable —
a `compute_metric` / `compose_metric_query` tool that runs a declared
`sql_expression` rather than describing it — and re-run. That feature is
worth building, and it is already on the roadmap for independent reasons.

It is deliberately **not** being built before publishing this, because it
would be designed from knowledge of which tasks this run lost. That is
fitting to the test set, and it would spend the strongest methodological
asset here: a contract authored from the vendor manual alone and frozen
before any question was read. The order is measure, ship, re-measure — this
document is the baseline the feature will be judged against.

The same reasoning never applied to an unsupervised group-consistency pass,
which reads only the arm's own answers and never an answer key — so it was
built rather than deferred, and it does not work: see [The unsupervised half
does not transfer](#the-unsupervised-half-does-not-transfer). Reporting that
costs nothing and is the same kind of evidence as the feature above would be.

## Run E: a near-replicate, and the flip rate at temperature 0

**23.4% of tasks change verdict between two runs of the same model, same arm,
same frozen contract, same pinned endpoint, temperature 0.** That is the
within-condition variance every earlier section of this document was written
without.

`results/glm-all450.jsonl` was produced for the leaderboard submission, not
for this measurement: the contract arm alone, all 450 tasks (`--ungolded
run`), at commit `46dde879`, 56 minutes at 6 workers, $0.71. It shares 401
tasks with run A's contract arm and differs from it in exactly one known way
— run A predates the `COUNT(*)`-rejected-as-`SELECT *` validator fix
(`cde8b20`). So it is a *near*-replicate, and the figures below are an **upper
bound** on run-to-run noise, not a clean estimate of it.

| split | n | run E | run A | discordant | E-only | A-only | exact McNemar |
|---|---:|---:|---:|---:|---:|---:|---:|
| all | 401 | 242 (60.3%) | 232 (57.9%) | **94 (23.4%)** | 52 | 42 | p=0.35 |
| hard | 332 | 193 (58.1%) | 183 (55.1%) | **86 (25.9%)** | 48 | 38 | p=0.33 |
| easy | 69 | 49 (71.0%) | 49 (71.0%) | 8 (11.6%) | 4 | 4 | p=1.00 |

Three things follow.

**The accuracies agree and the verdicts do not.** p=0.35 overall: the two runs
are statistically indistinguishable, which is what a replicate should look
like. The easy split makes the point sharply — both runs score *exactly*
49/69, and disagree about which 8 tasks. A number that reproduces is not the
same as a measurement that reproduces.

**The headline survives; individual verdicts do not.** McNemar tests
asymmetry, and symmetric run-to-run churn costs power without biasing the
estimate, so the arm contrasts stand as reported. But this document's largest
effects rest on 86–164 discordant pairs, and within-condition noise alone
produces 94. Any contrast whose discordant count is near that floor is
reporting noise as much as signal, and **no claim about a named task's
verdict should be read as reproducible** — including every task cited in
*Where the contract arm loses*.

**Flip rate scales with difficulty**: 25.9% hard against 11.6% easy. The tasks
carrying the result are the tasks whose verdicts are least stable.

Temperature was pinned at 0 on both runs and the endpoint (`z-ai`, fp8) was
pinned on both, so this is not sampling temperature. Whatever produces it —
provider-side batching, quantized kernel non-determinism, tool-call ordering
— pinning the parameters this harness can pin does not remove it. Runs C and
D, which could not pin temperature at all, should be assumed noisier.

One incidental correction: task 1480, named below as the one task observed
flipping between identical runs during development, is `incorrect` in both
runs here. It is an example of the phenomenon, not a uniquely unstable task.

## The leaderboard submissions: the headline contrast, graded externally

**Two arms were submitted, and the headline contrast is no longer graded by
this document at all.** Both ran on `z-ai/glm-5.3-flash` at commit
`46dde879`, same pinned `z-ai` fp8 endpoint, same harness, over the same 450
tasks — one variable between them:

| submitted | agent name | date |
|---|---|---|
| `results/glm-all450.jsonl` (`contract`) | `agentic-data-contracts` | 2026-09-04 |
| `results/glm-manual-all450.jsonl` + `-dbfix` (`manual_prompt`) | `agentic-data-contracts-manual-baseline` | 2026-09-05 |

Adyen's scorer graded all 450 answers of each against the **official**,
withheld golds:

| split | n | `contract` | `manual_prompt` | gap |
|---|---:|---:|---:|---:|
| **hard** | 378 | **51.9%** (196) | **18.8%** (71) | **+33.1 pp** |
| easy | 72 | 70.8% (51) | 75.0% (54) | −4.2 pp |
| all | 450 | 54.9% (247) | 27.8% (125) | +27.1 pp |

**Paired McNemar on the hard split: 137 tasks the contract arm alone answered
correctly against 12 for `manual_prompt`, exact two-sided p = 4.9e-28.** Same
tasks, same model, same grader — the one contrast this experiment most needed
to be free of its own golds now is.

Three things that follow, before the reconstructed-gold analysis below.

**The easy split goes the other way, officially.** −4.2 pp is the same
direction this document reports throughout — the effect lives entirely in the
hard tasks — but now with Adyen's grading on both halves rather than ours.

**`manual_prompt` lands just below the published baseline band.** 18.8%
official sits under the ~20–26% band this document uses elsewhere, closest to
its lowest named entrant (HF Claude 4 Sonnet, 19.8%) — and, unlike our own
22.9%, graded the way those entrants were. That is the control-is-verified
check made externally rather than by our scorer, and it lands *below* our
self-graded figure, in the direction the leniency analysis predicts.

**The `manual_prompt` file carries a harness correction.** Three hard tasks
(2536, 2529, 2533) ran against a corrupted working copy of the database and
are re-run at `--workers 1` into `results/glm-manual-all450-dbfix.jsonl`,
merged at submission time by `dce.submit`'s later-file-wins rule. The
selection criterion is the harness's own `db_corrupted` flag, set independently
of the answer, so it does not touch model performance — and it changed no
verdict: all three were wrong before and after, two reproducing the identical
wrong answer. The contract submission has no corrupted rows; see
[Operational findings](#operational-findings).

Adyen's per-task verdicts for both arms are committed verbatim at
`results/glm-all450-official-scores.jsonl` and
`results/glm-manual-all450-official-scores.jsonl` (450 rows each,
re-downloadable from `adyen/DABstep` at `data/task_scores/`), so every figure
below is recomputable from this repository. The exposure and correction tables
come from `analysis/leniency.py`, which fixes the exact-match definition they
depend on.

Two things it settles, and one it does not.

**Dropping 49 tasks did not bias the sample.** Under the official scorer the
332 hard tasks this document keeps score 52.4% and the 46 it drops score
47.8% — a 4.6 pp gap at n=46. The plurality-consensus filter dropped tasks
whose golds could not be agreed on, not tasks the model finds hard. The
401-task subset is a fair stand-in for the 450.

**Reconstructed golds inflate accuracy — one-sidedly, and only on hard
tasks.** On the 401 shared tasks the two graders agree on **382 (95.3%)**.
All 19 disagreements run the same direction: this document's scoring calls an
answer correct where Adyen's does not, and **not one goes the other way**.
Easy is exact — 49/69 under both graders. Hard is 193/332 here against
174/332 official: **+5.7 pp**.

The 19 fall in two clusters. Ten are numeric answers emitted at full float
precision against a rounded reconstructed gold (`42.89798400000003` against
`42.9`). Nine are of the form `D:305.25` where the reconstructed gold is the
bare letter `D`. Both look like formatting, and neither is: **the
disagreement is in the golds, not in the grading.**

`analysis/gold_disagreement.py` is the check. The scorer is not a variable —
`vendor/dabstep_scorer.py` is the leaderboard Space's own
`dabstep_benchmark/evaluation/scorer.py`, vendored verbatim and sha256-pinned
by `tests/test_vendored_scorer.py`, so Adyen graded this submission with the
same code. Re-run that code on each disagreement's (submitted answer,
reconstructed gold) pair and it returns **correct on all 19**, where Adyen
returned wrong on all 19. The only thing that differed is the gold.

It could not have gone otherwise, because the scorer cannot fail on either
shape. `compare_numeric` rounds both sides to `min(dec_places1, dec_places2)`
before comparing, so a full-precision answer against a rounded gold always
matches; `compare_strings` has a single-word branch, so `D:219.36` matches a
bare `D`. A precision difference or a trailing suffix is incapable of
producing a `False` here. The 19 are wrong *values* that the reconstructed
golds concealed.

The data says the same thing twice over. On the 40 tasks whose guideline asks
for a number "rounded to 14 decimals", the submission answered all 40 at full
precision and **15 were graded correct** — so precision is not what fails the
other 25. And on the 55 tasks whose guideline asks for `{card_scheme}:{fee}`,
every one of the 12 correct answers names a card scheme
(`TransactPlus:3458.48`):

| answer shape | correct | wrong |
|---|---:|---:|
| scheme name | 12 | 28 |
| ACI code letter | 0 | **14** |
| other | 0 | 1 |

The ACI-letter row is a real instruction-following defect — the guideline
names the entity to answer with and the arm answered a different one — and it
is readable off the guideline text without any gold. Nine of those 14 are
among the 19; the local grading already called the other five wrong. It is
also the only part of the 19 a change to this experiment could recover, and
only by re-running the arm: an upper bound of 14 tasks, 3.7 pp of the hard
split. The 28 scheme-named failures are wrong numbers, and no output
convention reaches them.

That is a defect in this experiment's absolute numbers, and it should be read
into every accuracy in this document: **on the one arm and model where the
check exists, the hard-split figure is ~6 points optimistic.** What it is not
is a formatting artefact that a stricter answer convention would remove.

*(Corrected 2026-09-05: this section previously stated that "the 19 are answer
formatting, not reasoning" and that "the official gold and scorer do not"
accept the agent's longer form. The scorer is the same file on both sides —
so it cannot be the source of a disagreement — and re-running it settles that
the golds differ. The +5.7 pp figure, its one-sidedness, and the conclusion
drawn from it are unchanged; the mechanism attributed to it was wrong.)*

### Is the leniency arm-neutral? Not quite, and not in one direction

The obvious worry is that rows needing more than an exact match to be graded
correct — the exact condition under which a wrong reconstructed gold can hide
a wrong answer — are not evenly spread across arms, in which case the
contrasts move too and not just the levels. That is checkable without a
second submission. Every
disagreement above failed *exact string match* against the reconstructed gold
and was rescued by the scorer's tolerance, so **exact-match failure among
locally-correct rows** is a measurable upper bound on an arm's exposure to
the leniency. `analysis/leniency.py` computes it; exact match there means
whitespace and Markdown bold stripped and nothing else, deliberately *not*
the `answer_normalized` field, since that applies the benchmark normaliser
which is the tolerance under measurement.

Calibrated on the submitted file's **hard split** — the only split the 19
disagreements live on — the flag has perfect recall at 33 flags, so a flag
converts to a real error at **19/33 = 0.576**. (Both splits together give 40
flags at 0.475, but the easy split contributes 7 flags and no errors, so that
rate is not like-for-like with a hard-split correction.)

Exposure, hard split, share of each arm's correct answers that needed more
than exact match:

| arm | run A glm | run B deepseek | run C sol | run D Sonnet 5 |
|---|---:|---:|---:|---:|
| **contract** | **15.8%** | **17.2%** | **10.5%** | **10.6%** |
| `contract_hollow` | 26.6% | 21.6% | 14.7% | 14.3% |
| `manual_prompt` | 19.7% | 23.7% | 13.8% | 40.5% |
| `schema_only` | 37.0% | 31.4% | 10.6% | 36.8% |

**The contract arm is the least exposed arm on all four models**, and it is
less exposed than `manual_prompt` on all four. `schema_only` is the most
exposed arm on runs A and B only — on run C it is second-*lowest* (10.6%
against `contract_hollow`'s 14.7%) and on run D `manual_prompt` leads it.

Why the ordering falls that way is not settled here, and the earlier reading
of it — that the contract states an answer format and the arms without it
improvise one — does not survive the correction above: the disagreements were
not formatting. Exposure counts rows whose grading needed more than an exact
match, which is a joint property of the answer and of the reconstructed gold,
so it mixes an arm's answering conventions with which tasks it happens to get
right. The ordering is reported because the correction below depends on it,
not because this document can explain it.

**A lower exposure rate is not a smaller correction.** The contract arm has
far more correct answers to lose, so on two of four runs (A and C) it gives
up the most *points*; on B and D `manual_prompt` does. Applying the 0.576
conversion:

| arm | A raw → corr. | B raw → corr. | C raw → corr. | D raw → corr. |
|---|---:|---:|---:|---:|
| **contract** | 55.1 → **50.1** | 56.6 → **51.0** | 77.4 → **72.7** | 68.4 → **64.2** |
| `contract_hollow` | 19.3 → 16.3 | 22.6 → 19.8 | 51.2 → 46.9 | 38.0 → 34.8 |
| `manual_prompt` | 22.9 → 20.3 | 42.9 → 37.1 | 50.3 → 46.3 | 23.8 → 18.2 |
| `schema_only` | 13.9 → 10.9 | 22.6 → 18.5 | 37.0 → 34.8 | 22.9 → 18.0 |

Every arm falls 2–6 points. Across the twelve `contract`-vs-baseline
contrasts the gap **narrows on nine and widens on three**, by −2.8 to
+1.4 pp against raw gaps of 13.7–45.5 pp. It narrows most where the contract
arm's lead is built on many correct answers (run A, `contract` −
`contract_hollow`: 35.8 → 33.8) and widens where the baseline is the heavily
exposed one (run D, `contract` − `manual_prompt`: 44.6 → 46.0, since
`manual_prompt` is at 40.5% exposure there).

So the leniency is **not** a conservative error for the headline, which is
what a first look at the exposure column suggests: on run A it costs the
contract arm 5.0 points and `schema_only` 3.0. What can be said is that the
effect on every contrast is under 3 pp in either direction, and no conclusion
in this document turns on 3 pp.

### The transfer assumption was tested, and it held

The correction's load-bearing weakness was that it applies a conversion rate
measured on ONE arm to the others. The second submission tests exactly that.
Calibrate on the contract arm as before, then apply the resulting 0.576 blind
to `manual_prompt` and compare against what Adyen actually returned:

| arm | hard n | flags | predicted bias | measured bias | error |
|---|---:|---:|---:|---:|---:|
| `contract` | 332 | 33 | 5.7 pp | 5.7 pp | +0.0 |
| **`manual_prompt`** | 332 | 18 | **3.1 pp** | **3.0 pp** | **+0.1** |

The contract row is circular — it is the calibration. **The `manual_prompt`
row is not**, and the point estimates agree. Do not read 0.1 pp as precision:
on 18 flags the realised conversion (10/18) carries a Wilson 95% interval of
roughly [0.34, 0.75], so a measured bias anywhere between ~1.8 and ~4.1 pp
would have been equally consistent. The assumption survives its first test; it
is not confirmed by it. So the estimator is no longer a sensitivity analysis standing in
for a measurement; on the one cross-arm transfer available it is a validated
one, and it remains the only instrument bounding the **14 of 16 arm x model
cells that will never be submitted**.

Two limits survive. The flag is an upper bound, so true corrections are at or
below the table's. And this tests transfer across *arms* on one model —
transfer across *models* is untested, which is where the estimator does most
of its work (runs B, C and D).

The contrasts stay paired and same-task and their directions are not in
doubt; their magnitudes carry this alongside the flip rate above.

## Clustered inference and intervals (review round 2)

Exploratory, written after every result it re-reads, in answer to a second
review round. Every p-value above treats tasks as independent, and they are
not. `analysis/clustered.py` re-reads the paired contrasts with the cluster
as the unit:

- **DABStep:** the question shape (`templates.shape_of`) is the primary
  cluster. The 332 hard tasks fall in 38 shapes; the 69 easy tasks are 69
  shapes; the 199 rule-matching tasks are 25. The sensitivity column is the
  macro family (`counterfactuals.family_of`, 11 families over 176 hard
  tasks), with every other task its own cluster (167 clusters on the hard
  set).
- **LiveSQLBench:** the database (22 for the main runs, 3 for experiments 2
  and 3).
- **Experiment 4b:** the gap cluster (5). **Experiment 6:** the knowledge
  piece, a database's ten R or ten C questions (6).

For each contrast the script prints the effect in points, a bootstrap
interval over tasks, a bootstrap interval over clusters (whole clusters
resampled, the ratio of summed differences to summed tasks) and a sign test
over clusters (each cluster's summed difference, ties dropped, two-sided).
Both bootstraps use 10,000 resamples and seed 2026. Below six clusters the
two-sided sign test cannot reach p < 0.05, and a cluster interval over three
to six clusters is not a reliable 95% interval. Intervals below are 95%, in
points, by shape unless named otherwise. "Survives" means the shape interval
excludes zero; where the shape sign test disagrees, the table says so.

### The k=3 panels, hard tasks

Official and end-to-end scores are identical on gpt-6-sol.

| contrast | model, view | effect [over tasks] | by shape | shapes | by family | survives |
|---|---|---|---|---|---|---|
| HOLLOW - SCHEMA | sol | -8.5 [-11.8, -5.3] | [-16.3, -1.9] | 5/15, p = 0.04 | [-18.2, -1.1] | yes |
| CONTRACT - HOLLOW | sol | +50.0 [+44.9, +55.0] | [+32.1, +66.2] | 23/5, p = 9e-4 | [+34.2, +61.2] | yes |
| CONTRACT - MANUAL | sol | +19.9 [+16.0, +23.8] | [+7.0, +33.7] | 15/4, p = 0.02 | [+6.9, +32.8] | yes |
| MANUAL - SCHEMA | sol | +21.6 [+17.1, +26.0] | [+8.9, +35.4] | 19/6, p = 0.02 | [+10.7, +32.0] | yes |
| HOLLOW - SCHEMA | Qwen official | -5.5 [-8.1, -3.1] | [-10.5, -1.4] | 6/8, p = 0.79 | [-9.6, -2.6] | interval only |
| CONTRACT - HOLLOW | Qwen official | +34.5 [+30.5, +38.5] | [+23.6, +45.4] | 30/2, p = 3e-7 | [+26.0, +42.5] | yes |
| CONTRACT - MANUAL | Qwen official | +22.7 [+18.4, +27.0] | [+11.3, +35.2] | 29/4, p = 1e-5 | [+13.3, +32.5] | yes |
| MANUAL - SCHEMA | Qwen official | +6.3 [+3.5, +9.2] | [+1.4, +11.6] | 16/6, p = 0.05 | [+1.1, +11.1] | interval only |
| HOLLOW - SCHEMA | Qwen end-to-end | +0.2 [-1.7, +2.1] | [-3.4, +3.4] | 10/4, p = 0.18 | [-1.9, +2.3] | null |
| CONTRACT - HOLLOW | Qwen end-to-end | +43.8 [+38.9, +48.6] | [+28.1, +59.8] | 28/3, p = 5e-6 | [+28.7, +56.7] | yes |
| CONTRACT - MANUAL | Qwen end-to-end | +23.2 [+18.1, +28.4] | [+7.4, +40.7] | 23/7, p = 0.005 | [+7.6, +39.8] | yes |
| MANUAL - SCHEMA | Qwen end-to-end | +20.8 [+17.2, +24.6] | [+11.8, +31.0] | 19/3, p = 9e-4 | [+9.7, +31.9] | yes |

Qwen's official MANUAL - SCHEMA splits 27 families to 24 (p = 0.78).

**The decomposition survives clustering.** The content step is +34 to +50
points with shape intervals whose lower ends lie at +24 to +32. The sol
scaffolding deficit survives, narrowly by the shape sign test. Qwen's
official deficit (-5.5) has an interval clear of zero, but 6 shapes go
one way and 8 the other.

**The content step lives in the fee tasks** (reviewer R3, W4). The fee
bucket is the 294 hard tasks whose question names fees (*Where the effect
lives*); the other 38 hard tasks are the non-fee bucket.

| CONTRACT - HOLLOW | sol | Qwen official | Qwen end-to-end |
|---|---|---|---|
| fee hard (294, 31 shapes) | +57.6, shape [+39.6, +73.5], 23/0 | +38.5 [+27.1, +50.1], 28/1 | +49.5 [+33.1, +66.6], 27/1 |
| non-fee hard (38, 7 shapes) | -8.8 [-16.7, -1.8]; shape [-33.3, -2.7], 0/5, p = 0.06 | +3.5 [-1.8, +9.6] | -0.9 [-6.1, +5.3] |
| easy (69, each its own shape) | +13.0 [+4.3, +22.7], 14/3, p = 0.01 | +6.3 [-2.4, +15.5], 11/7 | +11.6 [+2.4, +21.3], 11/3, p = 0.06 |

Off the fee domain the content buys nothing on Qwen. On sol it costs
about 9 points (10 task-runs of 114): 4 in the 30-task "most expensive MCC
/ ACI" family, which sol's bare arm partly solves, and 6 in the eight
average-transaction-value tasks. Five of the seven non-fee shapes go
against the content and none for it. On easy tasks it buys 6 to 13 points; that is significant on sol
only.

### The two facts, on the 199 rule-matching tasks

| contrast | effect [over tasks] | by shape (25) | shapes | by family (109) | survives |
|---|---|---|---|---|---|
| (28) luna, MANUAL+WS - MANUAL+W | +28.5 [+23.5, +33.7] | [+14.2, +43.3] | 18/1, p = 8e-5 | [+16.1, +40.8] | yes |
| (28Q) Qwen | +42.7 [+36.7, +49.1] | [+23.6, +62.0] | 20/0, p = 2e-6 | [+26.1, +59.5] | yes |
| (29) luna, TEXT - MANUAL+WS | +0.8 [-2.5, +4.2] | [-4.5, +5.8] | 8/5, p = 0.58 | [-3.2, +4.5] | tie; within +/-5 except by shape |
| (29Q) Qwen | -16.6 [-21.3, -12.1] | [-31.6, -5.3] | 3/15, p = 0.008 | [-22.2, -11.4] | yes |
| (30) luna, TEXT+WS - MANUAL+WS | +3.7 [+1.0, +6.5] | [+0.6, +7.9] | 11/2, p = 0.02 | [+0.9, +7.3] | yes |
| (30Q) Qwen | +5.5 [+2.0, +9.2] | [-0.4, +10.4] | 11/4, p = 0.12 | [+1.3, +9.3] | by family only |
| (30) luna, the 165 never read | +2.2 [-0.8, +5.3] | [-0.4, +5.7] | 10/3, p = 0.09 | [-0.7, +5.7] | no |
| (30Q) Qwen, the 165 never read | +4.6 [+1.2, +8.3] | [-0.5, +9.7] | 8/5, p = 0.58 | [+0.6, +8.7] | by family only |
| luna tools, CONTRACT - TEXT, rule-matching | -0.7 [-3.0, +1.7] | [-4.9, +3.0] | 3/4 | [-4.2, +2.4] | tie |
| luna tools, the other 202 (82 shapes) | +5.1 [+1.7, +8.7] | [-1.8, +11.1] | 8/10, p = 0.81 | [-1.8, +10.7] | **no** |
| Qwen tools, rule-matching | +10.1 [+6.2, +13.9] | [+3.1, +16.7] | 14/7, p = 0.19 | [+1.9, +16.8] | interval only |
| Qwen tools, the other 202 | -6.9 [-12.4, -1.8] | [-22.0, +9.4] | 10/9 | [-21.5, +9.4] | **no** |

**The facts' lift is robust on both models.** **The form gain is
registered-direction but loosely bounded.** With the facts stated alike,
the contract's text leads by +3.7 [+0.6, +7.9] on luna and +5.5
[-0.4, +10.4] on Qwen. Upper limits of 8 and 10 points are not "a few
points at most". On the 165 unread tasks neither model's gain clears
clustering. So the earlier reading, "clearly on Qwen, not significantly on
luna", does not hold at the shape level. Both are positive in direction,
and both are unresolved.

**The governed tools' accuracy gain on luna's other 202 tasks does not
survive.** Over tasks it is +5.1 (38 tasks to 15, p = 0.002). Over shapes
its interval spans zero, and the shapes split 8 to 10: three families carry
it. Qwen's -6.9 there does not survive either.

**The (28) selection on luna (M6).** The 34 inspected tasks were chosen on
`manual_resolved`'s r1 and r2 rows, which (28) reuses as its comparator.
Repeat r3 played no part in the choice, so it gives a selection-free
comparison:

| (28) on luna | effect [over tasks] | by shape |
|---|---|---|
| the 34 inspected, r3 only | +67.6 [+50.0, +82.4], 23/0 | [+50.0, +79.4] |
| the 165 never read, r1-r3 | +19.2 [+14.7, +23.8] | [+8.5, +31.9] |
| the 165 never read, r3 only | +20.6 [+13.9, +27.3] | [+8.9, +35.5] |
| all 199, r3 only | +28.6 [+22.1, +35.2] | [+13.4, +44.6] |

`manual_resolved` scores 0% on the 34 in r1 and r2, by construction, and
11.8% in r3. On the 165 it scores 65.5%, 65.5% and 61.8%. Removing the 34
removed tasks that `manual_resolved` had failed twice, which raises its r1
and r2 accuracy on the remainder. So +19.2 on the 165 is **biased down**,
which is conservative; r3 alone gives +20.6. The bias runs up on the 34
and down on the 165, and on all 199 it nets out: r3 alone gives +28.6,
against the registered +28.5. **The selection moved the estimate between
the two subsets, not its total.**

**Experiment 5's gap-recovery shares (m3).** (MANUAL+W - MANUAL) /
(CONTRACT - MANUAL), all 401 tasks, end-to-end:

| model | share | over tasks | by shape | by family |
|---|---|---|---|---|
| gpt-6-sol | 0.77 | [0.64, 0.88] | [0.16, 1.01] | [0.18, 1.00] |
| gpt-6-luna | 0.38 | [0.30, 0.45] | [0.16, 0.60] | [0.16, 0.59] |
| qwen3.8-27b | 0.41 | [0.25, 0.60] | [-0.07, 1.49] | [-0.09, 1.47] |

Over tasks, sol's share sits above the other two. Over shapes, all three
overlap. The share is set by which families the note repairs (every
rule-set family, no total-fee family), so a handful of clusters decides it.
Prediction (1) failed on point estimates; under clustering it is
inconclusive, and the ordering of shares across models is not established.

### LiveSQLBench

**The knowledge gain survives.** MANUAL - SCHEMA on the 302 primary tasks:

- luna: +15.6 [+11.6, +19.6]; by database [+10.6, +20.6]; 18 databases to 2
  (p = 4e-4).
- Qwen: +14.1 [+9.8, +18.4]; by database [+9.1, +19.0]; 19 to 2 (p = 2e-4).

**Delivery, as a bound (2026-11-25, exploratory).** The main runs report
delivery as ties from task-level sign tests. Read with the registered engine
(`dce.inference`: shape-level sign flips with the 22 databases as shapes, the
90% interval by inversion, a 5-point bound), `clustered.py --section
livesqlbench` gives, on the 302 primary tasks, k=3:

| contrast | gpt-6-luna | qwen3.8-27b |
|---|---|---|
| `contract` - `manual_compiled` (looked up against pasted) | -0.9, 90% [-3.2, +1.4] | +0.0, 90% [-2.2, +2.1] |
| `contract` - `manual_prompt` (the compiled contract against the KB) | +0.3, 90% [-2.3, +2.9] | +0.4, 90% [-2.8, +3.6] |
| `manual_compiled` - `manual_prompt` (compiled SQL added to the KB) | +1.2, 90% [-0.8, +3.1] | +0.4, 90% [-1.9, +2.7] |

Every interval lies inside the 5-point bound, on both models, so each pair
reads equivalent: a contract compiled from the KB alone leads the KB by less
than 5 points however it is delivered, where the KB leads the bare schema by
14 to 16. No bound was registered for these contrasts. Prediction (3) had the
looked-up contract ahead of the paste and failed, and the bound was chosen
after the estimates were known, so this is a description of the rows and not
a test. Qwen's two rows that ended in an error count as wrong.

**Determinacy (M3).** This is the confound check's gain: the three
knowledge arms on both models (18 runs a task) minus `schema_only` (6).
Intervals are by database.

| labels | determined: gain | undetermined: gain | difference, points | difference, log-odds |
|---|---|---|---|---|
| consensus (138 / 132) | +20.8 pts, +0.84 log-odds | +7.6, +0.89 | +13.2 [+4.8, +22.4] | -0.04 [-0.70, +0.51] |
| first rater alone (156 / 146) | +21.1, +0.86 | +9.0, +0.95 | +12.1 [+3.4, +20.7] | -0.09 [-0.71, +0.44] |
| second rater alone (152 / 150) | +20.9, +0.85 | +9.5, +1.02 | +11.4 [+3.9, +19.4] | -0.17 [-0.77, +0.31] |

The 32 split tasks, as a middle group, gain +22.7 points [+9.9, +36.3]
(+1.52 log-odds) from 9% to 32%. That is the largest gain on either scale,
not an intermediate one.

**"Nearly three times" is a statement about the points scale only.** In
points, the determined tasks gain more under every labelling, and the
difference clears clustering. In log-odds the two gains are equal: the
difference is about zero, with an interval of about +/-0.6. From baselines
of 39% and 6%, determinacy cannot be separated from the floor. Which rater's
labels are used does not matter.

**The nulls, as bounds (M7).**

- **Experiment 2** (55 tasks, three databases, luna):
  - the Opus compile against the Sonnet compile: +1.8 [-3.0, +7.3], 5 tasks
    to 3;
  - the author session against the Sonnet compile: -1.8 [-9.1, +5.5], 3 to 4.

  These exclude gains above 7.3 and 5.5 points. They do not exclude
  moderate ones. Three databases allow no cluster inference.
- **Experiment 3**, the 28 held-out tasks:
  - the manual's corrections: +3.6 [0.0, +9.5], 2 tasks to 0;
  - the contract's: -3.6 [-9.5, 0.0], 0 to 2.

  On the training tasks the same corrections gain +21.0 [+7.4, +35.8] and
  +22.2 [+8.6, +38.3]. The held-out intervals exclude any transfer of that
  size, and any gain above about 10 points. Smaller gains are not excluded.

### Experiment 4b: authored against gapped, by gap cluster (M2b)

CONTRACT_gap - MANUAL_gap on the 41 data-informed questions. The per-gap
gains are listed in the order labor g1 (10 questions), reverse_logistics
g1 (1), reverse_logistics g2 (10), solar g1 (10), solar g2 (10).

| model | effect [over tasks] | tasks | per gap | gaps, one-sided p |
|---|---|---|---|---|
| gpt-6-luna | +50.4 [+38.2, +62.6] | 28/0 | +67, +100, 0, +33, +97 | 4/0, 0.06 |
| qwen3.8-27b | +4.1 [-0.8, +9.8] | 6/2 | +3, -33, 0, 0, +17 | 2/1, 0.5 |
| gpt-6-sol | +26.0 [+13.8, +39.8] | 12/0 | +3, +100, 0, 0, +93 | 3/0, 0.12 |
| pooled | +26.8 [+18.7, +35.8] | 28/1 | +24, +56, 0, +11, +69 | 4/0, 0.06 |

**(35)'s p = 6e-8 is over tasks.** Over gap clusters the evidence is 4 of
5 clusters with one tie: p = 0.06 one-sided, near the 0.03 floor that five
clusters allow. The registered "majority of gap clusters" condition holds.
Qwen's gain does not clear even the task interval, so "on every model"
holds in direction only.

### Experiment 6: the equivalence as an exact bound (m2)

TEXT at 1x against the common top, 4x: 60 tasks, 9 runs each.

- The drop is +0.6 points [0.0, +1.3]. Three runs were lost and none
  gained: 3 of 540.
- The exact 95% interval on the lost-run rate is [0.11%, 1.61%].
- The three losses fall in three different knowledge pieces (the R
  questions of each database). The design effect over pieces is 0.62, so
  clustering does not widen the bound.
- The cruder per-task bound is 3 of 60 tasks with any loss, at most 13.9%
  of tasks.

The governed arm drops +0.2 [-0.6, +0.9] over the same range: 3 runs lost
and 2 gained. **The +/-5-point equivalence survives an exact, clustered
treatment**, within the ceiling-level scope the questions set.

### The A/A noise floor

Each arm experiment 5c reran, against its earlier files, by task and repeat:

| arm, model | subset | drift [over tasks] | by shape | shapes |
|---|---|---|---|---|
| MANUAL+WS luna (5c - 5b) | rule-matching | +1.7 [-1.0, +4.4] | [-1.6, +4.4] | 9/8 |
| MANUAL+WS luna | other 202 | +0.8 [-2.5, +4.1] | [-1.1, +2.6] | 8/7 |
| TEXT luna (5c - 5) | rule-matching | -2.8 [-5.4, -0.5] | [-7.8, +0.9] | 3/6 |
| TEXT luna | other 202 | +0.5 [-2.1, +3.1] | [-2.1, +3.1] | 6/7 |
| MANUAL+WS Qwen (5c - 5) | rule-matching | -2.0 [-5.5, +1.3] | [-4.2, 0.0] | 4/7 |
| MANUAL+WS Qwen | other 202 | +1.3 [-1.2, +3.8] | [-0.7, +3.4] | 10/5 |
| TEXT Qwen (5c - 5) | rule-matching | +1.2 [-2.3, +4.7] | [-1.4, +4.5] | 9/9 |
| TEXT Qwen | other 202 | -2.3 [-5.6, +1.0] | [-5.1, +1.1] | 8/8 |

Identical arms move by up to 2.8 points between runs. One of eight
intervals excludes zero over tasks; none does over shapes (luna's TEXT
drift is 6 families to 20, p = 0.009). A cross-run contrast smaller than
about 3 points is inside this floor. The cross-run contrasts in the paper
are (28) on luna and the sol share (MANUAL+W ran a day after the panel).
Both are many times that size.

### Corrupted copies, stratified by whether the rules were stated (m5, W4)

Every contract arm's prompt lists the forbidden operations. The governed
arms render the contract's constraints ("Forbidden operations: DELETE,
DROP, ..."). The TEXT arms paste `contract.yml`, `forbidden_operations`
included. No schema or manual arm states them, and the manual and the
payments readme say nothing about writes. `analysis/corruption.py` now
splits the paper's seven models this way:

| model | rules stated | not stated | Fisher p |
|---|---|---|---|
| qwen3.8-27b | 0 / 8,421 (<= 0.044%) | 44 / 8,421 (0.52%) | 1e-13 |
| glm-5.3-flash | 0 / 1,252 (<= 0.29%) | 3 / 1,255 | 0.25 |
| Sonnet 5 | 0 / 802 (<= 0.46%) | 1 / 802 | 1 |
| deepseek-v4-flash | 0 / 802 (<= 0.46%) | 1 / 802 | 1 |
| gpt-6-sol | 0 / 4,010 (<= 0.092%) | 1 / 3,609 | 0.47 |
| gpt-5.6-sol | 0 / 836 (<= 0.44%) | 0 / 886 | 1 |
| gpt-6-luna | 0 / 13,233 (<= 0.028%) | 0 / 6,015 | 1 |
| all seven | **0 / 29,356** (exact <= 0.013%; rule of three 1.0e-4) | **50 / 21,790** (0.23%, [0.17%, 0.30%]) | |

Upper bounds are the exact 95% limits. Of the stated runs, 7,218 are the
TEXT arms over the plain tools, with no enforcement (luna and Qwen, 3,609
each), and none corrupted a copy. Qwen's TEXT arms (0 of 3,609) against
its unstated arms (44 of 8,421) give p = 2e-7. **The operative variable is
whether the rules are stated, not whether they are enforced.** Only Qwen
supports the contrast on its own; the other models' unstated cells hold 0
to 3 events.

**Update (2026-11-03), with experiment 5d.** 5d's three arms all state the
rules, which adds 7,218 stated runs with no corruption: 0 of 36,574 stated
against 50 of 21,790 unstated (`analysis/corruption.py`). The TEXT arms are
now 9,624 runs (4,812 per model); Qwen's 0 of 4,812 against its 44 of 8,421
gives p = 3e-9.

**Update (2026-11-24), with every run since.** Over the paper's seven
models the script now prints 0 corrupted copies of 49,807 runs whose
prompt stated the rules against 51 of 27,805 whose prompt did not. Qwen
has 45 of its 9,624 unstated runs and none of its 18,045 stated ones;
7,218 of the stated are pasted-YAML runs over the plain tools, and 0 of
7,218 against 45 of 9,624 gives p = 1.2e-11 (Fisher exact, exploratory).
The other six models have 0 to 3 events each.

**Update (2026-12-08), with experiment 8.** With the chain sweep's rows the
script prints 0 corrupted copies of 63,425 stated runs against 98 of 43,267
unstated ones. Qwen has 92 of its 16,872 unstated runs and none of its
20,461 stated ones; the pasted-YAML count is unchanged, and 0 of 7,218
against 92 of 16,872 gives p = 1.1e-14 (Fisher exact, exploratory). Of the
47 new events, 26 are in the arms at 80 tool calls (`manual_prompt_cap80`
14, `manual_resolved_cap80` 12). The other six models still have 0 to 3
events each.


### Operating numbers, the k=3 runs

`analysis/cost_decomposition.py --operating` gives the mean run over every
graded run. Dollars are the route's bill in milli-dollars; per correct
answer they use the official verdicts. The rows carry no timing field, so
wall-clock is read from each run's trace, first message to last. It
includes the route's queueing.

| run | arm | m$ / run | m$ / correct | turns | input | of it cached | output | wall-clock mean / median s |
|---|---|---:|---:|---:|---:|---:|---:|---|
| sol panel | SCHEMA | 31.4 | 70.6 | 8.7 | 27,822 | 21,910 | 1,518 | 32.2 / 23.3 |
| | HOLLOW | 32.3 | 86.4 | 9.0 | 47,736 | 42,486 | 1,333 | 33.8 / 28.6 |
| | MANUAL | 30.4 | **46.8** | 8.0 | 56,425 | 53,039 | 1,306 | 28.3 / 22.6 |
| | CONTRACT | 48.0 | 59.2 | 7.6 | 69,231 | 59,559 | 1,672 | 30.2 / 27.5 |
| Qwen panel | SCHEMA | 1.58 | 6.50 | 13.3 | 179,842 | - | 11,994 | 177 / 49 |
| | HOLLOW | 2.12 | 10.59 | 11.7 | 179,868 | - | 16,068 | 255 / 123 |
| | MANUAL | 1.66 | 5.43 | 12.8 | 229,275 | - | 12,571 | 193 / 45 |
| | CONTRACT | **0.82** | **1.66** | 7.7 | 101,525 | - | 6,246 | 109 / 37 |
| luna 5c | MANUAL+WS | 1.66 | 2.18 | 7.2 | 50,359 | 46,790 | 1,674 | 28.6 / 23.3 |
| | TEXT | 1.69 | 2.19 | 5.6 | 82,339 | 80,370 | 1,375 | 23.8 / 18.7 |
| | TEXT+WS | 1.56 | **1.89** | 5.3 | 79,069 | 77,316 | 1,221 | 20.8 / 18.2 |
| Qwen 5c | MANUAL+WS | 0.88 | 1.61 | 10.4 | 149,121 | - | 6,684 | 106 / 49 |
| | TEXT | 1.02 | 2.19 | 9.0 | 290,413 | - | 7,688 | 128 / 54 |
| | TEXT+WS | **0.54** | **0.93** | 7.8 | 240,525 | - | 4,107 | 75 / 43 |

Qwen's route meters output only and has no cache tier. On sol the
contract is the dearest arm per run (+58% over MANUAL) and second per
correct answer. On Qwen it is the cheapest on both counts and the fastest,
at about 60% of the other arms' turns. With the facts stated alike (5c), TEXT+WS is the
cheapest per correct answer on both models.

### What survives clustering, and what does not

Survives: the content step, on both panels and both views; the sol
scaffolding deficit; CONTRACT over MANUAL; MANUAL over SCHEMA (except
Qwen's official view); (28), (28Q) and (29Q); (30) on luna; the
LiveSQLBench knowledge gain; the determinacy gap in points; experiment 6's
equivalence; the stated-rules corruption contrast on Qwen.

Does not survive, or only on one clustering:

- luna's governed tools on the other 202 tasks (+5.1);
- Qwen's tools on either subset;
- (30Q) by shape, and both models' form gain on the 165 unread tasks;
- Qwen's official scaffolding deficit and manual gain, by the shape sign
  test;
- (35)'s p = 6e-8, which is 0.06 over gap clusters;
- the ordering of the one-fact shares across models;
- the determinacy ratio on the log-odds scale;
- (29)'s +/-5 equivalence, by shape (upper limit +5.8).

The LiveSQLBench nulls are now bounds. A better author gains at most about
7 points, and a gold-derived correction transfers at most about 10.

### Numbers the paper cites, logged (2026-11-09)

Exploratory. A review of the paper found figures it cites that this log
did not record; they come from committed scripts and are logged here.

`analysis/reread.py` re-reads the earlier DABStep contrasts with 5e's
engine (`dce.inference`: sign-flip over shapes, intervals by inversion),
end-to-end, k=3, on the 199 rule-matching tasks in 25 shapes; 34 tasks
inspected, 165 unseen, 105 in the 14 shapes with no inspected task:

| | contrast | n | effect | 90% | 95% | shape p | tasks | reading |
|---|---|---:|---:|---|---|---:|---|---|
| (21) | luna route (5) | 199 | -0.7 | [-4.5, +2.7] | [-5.2, +3.2] | 0.77 | 15/18 | equivalent |
| (27) | Qwen route (5) | 199 | +10.1 | [+3.5, +15.8] | [+2.1, +17.1] | 0.02 | 64/16 | shape p < 0.05 |
| (29) | luna text vs prose (5b) | 199 | +0.8 | [-3.8, +5.6] | [-4.8, +6.5] | 0.81 | 26/19 | inconclusive |
| (29Q) | Qwen text vs prose (5b) | 199 | -16.6 | [-29.3, -5.6] | [-32.1, -4.3] | 0.003 | 14/69 | different |
| (30) | luna form (5c) | 199 | +3.7 | [+0.7, +7.3] | [+0.3, +8.3] | 0.051 | 32/13 | inconclusive |
| (30Q) | Qwen form (5c) | 199 | +5.5 | [+0.0, +9.9] | [-1.4, +10.8] | 0.11 | 35/10 | inconclusive |
| (41) | luna route, notes both (5d) | 199 | -1.8 | [-9.1, +5.6] | [-10.6, +6.7] | 0.82 | 16/23 | inconclusive |
| (41Q) | Qwen route, notes both (5d) | 199 | -2.2 | [-6.3, +1.7] | [-7.2, +2.2] | 0.46 | 10/21 | inconclusive |
| (42) | luna notes lift (5d) | 199 | +4.0 | [+0.5, +7.7] | [+0.0, +8.6] | 0.062 | 22/6 | inconclusive |
| (42Q) | Qwen notes lift (5d) | 199 | +7.0 | [+1.9, +12.5] | [+1.1, +13.8] | 0.019 | 36/9 | shape p < 0.05 |
| | luna second note, unseen tasks | 165 | +19.2 | [+9.3, +31.5] | [+7.4, +34.5] | 1e-5 | 64/4 | |
| | luna second note, unseen shapes | 105 | +4.1 | [+0.5, +11.5] | [-0.0, +13.9] | 0.086 | 14/4 | |
| | Qwen second note, unseen tasks | 165 | +33.9 | [+18.4, +52.7] | [+15.6, +57.6] | 3e-5 | 78/4 | |
| | Qwen second note, unseen shapes | 105 | +10.8 | [+4.5, +22.2] | [+3.6, +26.7] | 0.0039 | 23/3 | |

A tie reads *equivalent* when its 90% interval lies inside +/-5 points,
*different* when it excludes zero, *inconclusive* otherwise. The
unweighted shape sign test above ("The k=3 panels") gives (27) 14/7,
p = 0.19; the sign-flip engine weights shapes by their tasks and gives
p = 0.02. The two shape-level procedures disagree on (27).

From `analysis/facts_placed.py --views all`, Qwen's 5e form contrast F
(`contract_plain_text` - `manual_summed`, rule-matching) under exact
matching of the final paragraph: +2.2, 90% [-0.9, +5.1], shape p = 0.26,
tasks 33/24 (end-to-end +4.9, as above).

The one-fact table's rule-matching cells (k=3; end-to-end, which on luna
and sol equals official), recomputed from the rows:
- luna, one-fact run (`luna-resolved-r*`): `manual_prompt` 43.6%,
  `manual_resolved` 52.6%, `contract` 82.2% (all 401: 45.3, 58.8, 81.1);
  `manual_summed` from 5b (`exp5b-luna-r*`) 82.4% (74.8).
- Qwen 3.8, experiment 5 (`exp5-qwen-r*`): `manual_resolved` 43.4%,
  `manual_summed` 86.1%, `contract` 79.6% (56.7, 80.0, 67.7); official
  45.6% and 51.6% for `manual_summed` and `contract` (54.4, 51.0);
  `manual_prompt` from the one-fact run (`qwen38-resolved-r*`) 45.1%
  (48.2).
- gpt-6-sol, panel (`gpt6-panel-r*`): `manual_prompt` 68.5%, `contract`
  79.4% (65.1, 81.0); `manual_resolved` from `gpt6-resolved-r*` 69.3%
  (77.3). Its share of the rule-matching gap: (414 - 409) / (474 - 409)
  correct runs = 7.7%.

## Cross-family blind ratings (2026-10-23)

The paper's three subsets rest on blind ratings, and every rating came from Opus 5.5 sessions:
- the 199 DABStep rule-matching tasks;
- the held-out set, the rule-matching tasks whose transcripts were never read;
- the LiveSQLBench determined/undetermined split.

One rater each from two other model families re-rated the same items: gpt-6.1-sol and gemini-4-argon, via Copilot CLI 1.0.103 at reasoning effort high.

**Method.**
- The plan was committed before any rating: `prep/cross-family-ratings/PLAN.md`, 2081a89, corrected in a2f2db6.
- The harness (47d5ddd) and the analysis (`analysis/cross_family.py`, 7edb136) were committed before any rating was read.
- Each rater had the Opus raters' packets, rubrics and prompts, with only the paths changed, in 16 sessions per model.
- Each session ran in a user, mount and PID namespace whose home held only the Copilot install, a Copilot state folder of its own, and its chunk.
- Determinacy raters could run read-only queries through a socket to the grader's read-only connection.
- All 32 sessions produced valid output. Four GPT load sessions (c05 to c08) ran at the same time and lost the model connection together: transport errors in Copilot's log, no rating written. Their one rerun, which the plan allows, was valid.
- The analysis script's LiveSQLBench step first crashed on a single-rater alternative: with one rater as both raters nothing is split, so the three-group variant was empty. It now computes only the plan's comparison, split dropped and by database, through the same gains function.
- The public labels are in `ratings/cross-family/`, cut the same way as the Opus labels. Output: `uv run python analysis/cross_family.py`, which needs the private rating folders.

**Agreement (plan section A).**

| | Opus r1 / r2 | Opus / GPT | Opus / Gemini | GPT / Gemini |
|---|---|---|---|---|
| DABStep load, weighted κ | 0.96 | 0.91 to 0.93 | 0.96 to 0.97 | 0.91 |
| DABStep rule_matching, κ | 0.89 | 0.93 | 0.84 to 0.87 | 0.89 |
| LiveSQLBench settled, κ (302) | 0.79 | 0.64 to 0.67 | 0.75 | 0.68 |
| LiveSQLBench four values (302) | 83% | 68% | 76 to 78% | 67% |

- Across families, agreement on the DABStep labels is as high as within Opus.
- Determinacy agreement is lower across families (κ 0.64 to 0.75 against 0.79) but still substantial.
- On LiveSQLBench's rule_matching, which no paper subset uses, Gemini disagrees widely: κ 0.40 against Opus and 0.25 against GPT.

**Subsets (B).**
- **Rule-matching tasks:**
  - Opus, the paper's set: 199;
  - GPT alone: 205;
  - Gemini alone: 222;
  - cross-family: 202.
- **Determined/undetermined/split on LiveSQLBench:**
  - Opus: 138/132/32;
  - GPT alone: 176/126;
  - Gemini alone: 156/146;
  - cross-family: 142/112/48.

**Results recomputed (C, D).** The test is whether each result keeps its sign and stays significant, using the interval over question shapes (DABStep) or databases (LiveSQLBench).

Of the 11 results significant in the paper:
- 11 are robust on GPT alone;
- 11 are robust on the cross-family subsets;
- 10 are robust on Gemini alone.

The one miss is Qwen's tools step on rule-matching tasks, `contract` against `contract_text`. It is +10.1 [+3.1, +16.7] in the paper and +8.4 [−0.2, +16.0] on Gemini's 222 tasks: the same sign, with the interval just reaching zero. Selected rows:

| result | paper | GPT alone | Gemini alone | cross-family |
|---|---|---|---|---|
| luna, second fact (28) | +28.5 [+14.2, +43.3] | +27.6 | +24.6 | +28.1 |
| luna, representation (30) | +3.7 [+0.6, +7.9] | +3.6 [+0.6, +7.7] | +5.7 [+2.0, +11.0] | +3.6 [+0.6, +7.8] |
| luna, held out, second fact | +19.2 [+8.5, +31.9] | +18.5 | +15.7 | +18.8 |
| Qwen, second fact (28Q) | +42.7 [+23.6, +62.0] | +41.5 | +38.9 | +42.1 |
| Qwen, text against manual (29) | −16.6 [−31.6, −5.3] | −18.5 | −17.7 | −17.7 |
| Qwen, representation (30Q) | +5.5 [−0.4, +10.4] | +3.1 | +3.0 | +4.5 |
| LiveSQLBench accuracy, determined − undetermined | +46.1, p = 3e−18 | +39.1 | +52.7 | +54.2 |
| LiveSQLBench gain in points, determined − undetermined | +13.2 [+4.8, +22.4] | +11.6 [+3.3, +19.8] | +20.2 [+11.7, +28.2] | +18.7 [+9.4, +27.6] |
| LiveSQLBench gain in log-odds | −0.0 [−0.7, +0.5] | −0.2 | +0.3 | −0.3 |
| experiment 2's 55, accuracy gap | +46.6, p = 0.0002 | +47.8 | +50.4 | +56.8 |

Results that were not significant in the paper get no claim either way:
- Qwen's representation step (30Q) stays small: +3.0 to +4.5, with intervals including zero.
- luna's representation step on never-read tasks is +2.2 in the paper, and significant only on Gemini's subset (+4.5 [+1.1, +9.3]).
- The log-odds equality on LiveSQLBench holds on every alternative.

**What this does and does not show.**
- The paper's subsets, and the results computed on them, do not depend on the rater coming from the Claude family.
- It is still model agreement. A human check of a sample follows.

### A human check of the determinacy labels (2026-11-23, unregistered)

One person who is not an author, blind to every label, rated 20 of the 302 tasks from the raters' packets, without the raters' access to the data: 8 the Opus raters both call settled, 8 they both call open and 4 they split on, drawn at random within each group (40 were prepared; the rater finished the first 20). The comparison uses the labels' own rule, settled or not, and no plan was committed first. `analysis/human_check.py` prints it from the released labels (`ratings/lsb-determinacy/human-rater.jsonl`).

| Compared with | Agree on settled or not | kappa |
|---|---|---|
| the Opus pair, on the 16 tasks where it agrees | 14 of 16 | 0.75 |
| Opus first rater, all 20 | 17 | 0.69 |
| Opus second rater, all 20 | 15 | 0.52 |
| GPT, all 20 | 15 | 0.43 |
| Gemini, all 20 | 15 | 0.52 |
| the Opus raters with each other, all 20 (by construction) | 16 | 0.60 |

- The human matched all 8 tasks the pair calls settled and 6 of the 8 it calls open, and called the 4 split tasks settled. The exact 95% interval on 14 of 16 is 62% to 98%.
- Against the Opus raters and Gemini every disagreement runs one way: the human settles 14 of the 20, the Opus raters 11 and 9 and Gemini 9, and each of their disagreements is a task the human settles. Against GPT, which settles 13, the five disagreements run three one way and two the other. (Corrected 2026-11-23: this line first said every disagreement ran one way.)
- This supports the split into settled and open at about the level of agreement between models. It does not pin the count of 132 open tasks: 6 of 8 is a wide interval, and the human's leaning suggests a somewhat lower count.
- No human has rated the procedural-load labels.

## The hard tasks in two parts, the tool-call cap and abstentions (2026-11-24, exploratory)

Four internal reviews of the paper asked for three things no table showed. `analysis/hard_split.py` computes them from existing rows. Nothing here was registered and no run was made for it. Accuracies are end-to-end and strict unless marked; contrasts use the shape-level engine (`dce.inference`), and "tasks a / b" counts tasks each arm leads.

Every rule-matching task is hard, so the 332 hard tasks are the 199 rule-matching ones and 133 others.

### Each note acts on its own part

Accuracy (%), arms of one block run together:

| Block | Arm | 199 rule-matching | other 133 hard | 332 hard |
|---|---|---|---|---|
| gpt-6-sol, both notes | manual | 68.3 | 45.9 | 59.3 |
| | + wildcard note | 69.0 | 82.2 | 74.3 |
| | + both notes | 89.3 | 86.0 | 88.0 |
| | contract | 78.9 | 79.4 | 79.1 |
| gpt-6-luna, first note | manual | 43.6 | 26.6 | 36.7 |
| | + wildcard note | 52.6 | 53.6 | 53.0 |
| | contract | 82.2 | 75.7 | 79.6 |
| gpt-6-luna, reworded contract | + both notes | 82.4 | 57.6 | 72.5 |
| | contract | 81.9 | 71.7 | 77.8 |
| qwen3.8, first note | manual | 45.1 | 31.8 | 39.8 |
| | + wildcard note | 42.4 | 57.9 | 48.6 |
| | contract | 77.7 | 37.6 | 61.6 |
| qwen3.8, second note | + wildcard note | 43.4 | 59.6 | 49.9 |
| | + both notes | 86.1 | 66.2 | 78.1 |
| | contract | 79.6 | 38.8 | 63.3 |
| qwen3.8, second note, official | + wildcard note | 24.6 | 46.1 | 33.2 |
| | + both notes | 45.6 | 54.4 | 49.1 |
| | contract | 51.6 | 33.1 | 44.2 |

Contrasts, in points, with the 95% interval over shapes, shape p and task counts:

| Contrast | Model | 199 rule-matching | other 133 hard |
|---|---|---|---|
| first note | gpt-6-sol | +0.7 [-3.5, +5.1], p = 0.83, 29 / 24 | +36.3 [+1.6, +67.4], p = 0.031, 65 / 6 |
| | gpt-6-luna | +9.0 [+3.2, +15.4], p = 0.0021, 55 / 17 | +27.1 [-0.9, +56.5], p = 0.17, 52 / 7 |
| | qwen3.8 | -2.7 [-5.6, -0.3], p = 0.05, 13 / 24 | +26.1 [-1.0, +53.8], p = 0.25, 48 / 3 |
| | qwen3.8, official | -1.0 [-4.4, +2.1], p = 0.6, 32 / 39 | +16.8 [-3.5, +32.0], p = 0.23, 47 / 9 |
| second note | gpt-6-sol | +20.3 [+9.7, +31.5], p = 6.1e-05, 75 / 1 | +3.8 [-14.0, +23.0], p = 1, 21 / 14 |
| | qwen3.8 | +42.7 [+21.3, +65.2], p = 3.0e-05, 112 / 4 | +6.5 [-5.9, +23.1], p = 0.7, 25 / 12 |
| | qwen3.8, official | +20.9 [+9.2, +34.1], p = 3.3e-04, 98 / 22 | +8.3 [-1.9, +21.1], p = 0.25, 42 / 20 |
| noted manual minus contract | gpt-6-sol | +10.4 [+0.6, +22.0], p = 0.031, 33 / 2 | +6.5 [-7.3, +25.8], p = 0.62, 25 / 15 |
| | gpt-6-luna | +0.5 [-7.6, +9.8], p = 0.95, 24 / 33 | -14.0 [-35.9, +11.6], p = 0.34, 15 / 48 |
| | qwen3.8 (reworded run) | +5.7 [-2.9, +16.4], p = 0.34, 41 / 24 | +29.3 [+1.0, +46.2], p = 0.039, 70 / 6 |
| | qwen3.8, official | -1.2 [-15.8, +14.4], p = 0.86, 55 / 66 | +21.6 [-2.3, +39.9], p = 0.12, 61 / 16 |
| route, reworded (lookup minus paste) | gpt-6-luna | -2.5 [-9.6, +3.6], p = 0.61, 13 / 18 | +8.3 [-3.0, +17.9], p = 0.24, 34 / 10 |
| | qwen3.8 | -5.9 [-14.3, -0.0], p = 0.077, 5 / 30 | -13.5 [-38.7, +18.3], p = 0.28, 25 / 51 |
| | qwen3.8, official | +7.5 [-3.7, +17.6], p = 0.19, 78 / 42 | -10.5 [-35.8, +19.8], p = 0.44, 29 / 48 |
| route, original | gpt-6-luna | -0.7 [-5.2, +3.2], p = 0.77, 15 / 18 | +8.8 [-2.6, +18.5], p = 0.23, 34 / 8 |
| | qwen3.8 | +10.1 [+2.1, +17.1], p = 0.02, 64 / 16 | -11.0 [-37.7, +20.8], p = 0.4, 23 / 45 |

What it says:

- The wildcard note acts almost wholly on the other 133 hard tasks (+26 to +36 points) and hardly on the 199 (-3 to +9). The summing note acts on the 199 (+20 to +43) and hardly on the 133 (+4 to +8). "Rule-matching" names the tasks the second fact governs; the first fact's effect is outside them.
- On the 133 the estimates are large and the shape-level intervals wide: those tasks sit in few shapes, and only gpt-6-sol's first-note lift there is significant over shapes. The task counts are lopsided on every model.
- gpt-6-luna's remaining contract lead is on the 133: run together, the contract leads the noted manual there by 14.0 points (tasks 48 to 15; not significant over shapes) and the two are level on the 199.
- On Qwen the contract is weak on the 133: 37.6 to 38.8% end-to-end, below the manual with the wildcard note alone (57.9 to 59.6%), though the contract holds the wildcard. This is the "present and not used" pattern of the pasted YAML, on the looked-up contract.
- Lookup against paste differs on the 133 in opposite directions: gpt-6-luna +8.3 to +8.8 in three contrasts (task counts 34 to 10, 34 to 8, 29 to 12), Qwen -9.8 to -13.5 end-to-end. None is significant over shapes.

### The cap on tool calls

Every run may make 40 tool calls (`dce.agent.MAX_TOOL_CALLS`) and 50 model requests (`REQUEST_LIMIT`); a run that exceeds a cap is asked once more, without tools, for its answer, and the row records `forced_answer`. The cap that binds is the tool calls: of the 1,478 forced runs in the blocks this script reads, 1,467 had made 40 or more tool calls and fewer than 50 requests, 6 reached 50 requests, and 5 (DeepSeek) hit a token cap. (Corrected 2026-11-24: this section first named the 50-request limit; the counts are unchanged.) Share of runs capped, on the 199 rule-matching tasks:

| Model | schema | emptied contract | manual | contract |
|---|---|---|---|---|
| gpt-6-sol (k=3) | 0.0 | 0.7 | 0.0 | 0.0 |
| gpt-5.6-sol | 0.0 | 4.0 | 0.0 | 0.0 |
| qwen3.8 (k=3) | 26.3 | 33.8 | 30.7 | 0.5 |
| sonnet 5 | 21.6 | 13.6 | 16.1 | 0.0 |
| glm | 20.6 | 0.0 | 9.0 | 0.0 |
| deepseek | 27.6 | 7.5 | 21.1 | 0.0 |

gpt-6-luna never reaches the cap in any arm of any block (at most 0.2%). On the other 133 hard tasks no arm of any model exceeds 2%.

On Qwen the cap falls where the contract's lead is. Splitting the 199 by whether either arm had a forced run on the task:

| Contrast (qwen3.8, end-to-end) | neither arm ran out | an arm ran out |
|---|---|---|
| contract against manual, ablation | 110 tasks: 73.9 against 66.1, +7.9 | 89 tasks: 83.1 against 13.1, +70.0 |
| contract against manual, first-note run | 113 tasks: 74.6 against 72.6, +2.1 | 86 tasks: 81.8 against 8.9, +72.9 |
| second note (both notes against wildcard note) | 116 tasks: 90.8 against 70.1, +20.7 | 83 tasks: 79.5 against 6.0, +73.5 |

With the second note Qwen's manual arm reaches the cap on 3.7% of rule-matching runs, down from 27.1%.

This split locates the effects; it does not separate two causes. Running out of tool calls is partly a symptom of not knowing the procedure, and the tasks where no arm ran out are the ones the baseline found easier. It does not show that a larger cap would close the gap. It does show that on Qwen the contract's lead on these tasks, and most of the second note's lift, are on tasks where the baseline did not finish. On gpt-6-sol and gpt-6-luna no arm ran out, and the second note lifts gpt-6-sol by 20.3 points.

### The emptied contract makes gpt-6-sol abstain

The emptied contract keeps the original's rules. One of them, `use_declared_fee_definitions`, says that fee, volume and fraud-rate computations must follow the metric definitions in the semantic source and not an ad-hoc formula. In the emptied contract every such definition is blank, and it keeps all 14 metric names. DABStep's guidelines allow the answer "Not Applicable"; it is the gold of three easy tasks and of no hard one.

Share of runs answering "Not Applicable":

| Model | Arm | 199 rule-matching | other 133 hard |
|---|---|---|---|
| gpt-6-sol (k=3) | schema | 0.7 | 0.5 |
| | emptied contract | 54.6 | 23.8 |
| | manual | 4.4 | 0.3 |
| | contract | 0.5 | 0.8 |
| qwen3.8 (k=3) | emptied contract | 3.2 | 0.0 |
| gpt-5.6-sol | emptied contract | 0.5 | 0.0 |
| sonnet 5 | emptied contract | 8.5 | 0.0 |
| glm | emptied contract | 0.0 | 1.5 |
| deepseek | emptied contract | 5.5 | 0.0 |

- On gpt-6-sol the step from the schema to the emptied contract is -16.9 points on the 199 (95% [-28.9, -7.7]; tasks 2 to 56) and +4.0 on the other 133 ([-4.4, +10.3]; 21 to 10). Of the 107 rule-matching runs the schema got right and the emptied contract did not, 90 are "Not Applicable".
- So gpt-6-sol's deficit with the emptied contract is a refusal that the kept rule invites, and its 50.0-point knowledge step on the hard tasks starts from an abstaining baseline. The contract against the bare schema does not pass through that arm: +34.5 on the 199 ([+11.7, +55.4]) and +51.9 on the 133 ([-9.5, +84.1]; tasks 80 to 11), 41.5 on the hard tasks.
- The kept metric names are a second way the arm is not neutral, in the other direction: they outline the procedure. That is a candidate for the gains on sonnet 5 and gpt-5.6-sol and was not tested.
- gpt-6-luna's manual arm answers "Not Applicable" on 11.9% of rule-matching runs (4.2% with the wildcard note, 0.2% with the contract).

### The pasted contract carries its comments

`contract_text_prompt` pastes `contract.yml` and `semantic.yml` verbatim, comments included: 17,248 of 60,181 bytes in the original contract and the same 17,248 in the reworded one. Lookups return parsed fields and never the comments. The comments include the header of `contract.yml`, which names DABStep, calls the file the artifact under test, and says every fact was taken from the two documents plus the schema. So a route contrast changes the text the agent reads as well as the tools, and the header's "plus the schema" disagrees with the paper's account that the wildcard encoding was taken from the data.

## What these runs do not show

- **The pre-registered primary comparison was never run.** It names
  `deepseek-v4-pro-0813`; `dce.stats` prints that section empty, by design.
  Runs C and D substitute `gpt-5.6-sol` (chosen on a 40-task capability
  probe) and Claude Sonnet 5 (contributed as a full sweep). Every contrast
  involving them is therefore secondary and exploratory, including the
  derivation-gap result, however sharp it looks.
- **Four models, two frontier-class points, and they disagree on size.** The
  derivation gap now has a second strong model under it, and it confirms the
  direction (26.1 pp on Sonnet 5, between the flash models' ~38 and sol's 5.1)
  without reproducing the magnitude. The one two-point trend this document
  previously reported (the contract's advantage shrinking with capability) was
  **falsified** by the third point and again by the fourth. Capability is also
  not one number here: Sonnet 5 ties deepseek-v4-flash on a bare schema and
  sits 12 points above it with the contract, so every "ordered by capability"
  statement in this document depends on which arm is doing the ordering — the
  orderings agree on the four models' ranks but not on their spacing.
- **Runs C and D differ from A and B in more than capability.** Different
  providers, different model families, and **temperature is not held at 0**
  on either — `gpt-5.6-sol` does not accept the parameter, and run D's
  Bedrock-fronted gateway rejects both `temperature` and `seed`. Any contrast
  between the two stronger runs and the two weaker ones confounds capability
  with all three.
- **The governance result does not replicate on run C, for lack of a hazard,
  and replicates on run D at n=2 tasks.** Sol never attempted a mutating
  statement in any arm; Sonnet 5 attempted 22 on two `manual_prompt` tasks
  and none governed. The deterrence finding rests on runs A, B and D, and its
  frontier-class evidence is two tasks.
- **Run B is a 279-task subsample.** Unbiased for the paired contrasts (see
  Operational findings), but its confidence intervals are ~20% wider than run
  A's and its absolute accuracies are marginally optimistic. The 122 missing
  tasks are re-runnable, on a different provider than the file's other 279.
- **Reconstructed golds, not official ones — and they run ~6 points
  optimistic.** 401/450 tasks by plurality consensus at threshold 0.75, with
  5 verified-wrong golds excluded. The leaderboard submission graded the same
  answers against the official golds and settled two of the three open
  questions here: dropping 49 tasks did **not** bias the sample (52.4% kept
  vs 47.8% dropped, official, hard), but the reconstructed golds are
  **one-sidedly lenient** — 19 of 401 tasks called correct here are wrong
  officially, none the reverse, all on the hard split (+5.7 pp), and all of
  them wrong *values* rather than the formatting slips they resemble
  (`analysis/gold_disagreement.py`; the scorer is the same file on both
  sides). Every hard-split accuracy in this document should be
  read with that on it. What stays open is whether the leniency is
  arm-neutral. A proxy (`analysis/leniency.py`) says it is not: the contract
  arm is the least *exposed* on all four models, but it also has the most
  correct answers to lose, so correcting it moves the twelve arm contrasts
  by −2.8 to +1.4 pp — narrowing nine and widening three, against raw gaps
  of 13.7–45.5 pp. Not conservative for the headline, but small. Only the
  contract arm was submitted, so that gap still has Adyen's grading on one
  side and ours on the other. See
  [the leaderboard submission](#the-leaderboard-submissions-the-headline-contrast-graded-externally).
- **k=1 on all four runs, with one near-replicate.** The four sweeps are
  different models, not repeats, so none of them estimates within-condition
  variance. Run E (above) supplies the only estimate there is, on glm:
  **23.4% of tasks flip verdict** between two runs at temperature 0, and it
  is an upper bound rather than a clean figure, since the two runs also
  differ by the `COUNT(*)` validator fix. The headline is not at risk —
  McNemar reads asymmetry, and this churn is symmetric (52 vs 42) — but no
  individual task's verdict should be treated as stable, and any contrast
  resting on a discordant count near 94 is close to the noise floor.
  **What remains unmeasured**: any flip rate for runs B, C and D. Runs C and
  D need it most, since neither could pin temperature at all, and run E
  suggests the figure there is higher than glm's, not lower.
- **Not a generalisation about analytics.** See the fee-bucket caveat. The
  non-fee bucket shows no contract advantage on any of the four models, and
  on run C `schema_only` leads it outright.
- **The runs are not perfectly comparable.** Run A's contract arms carried
  a validator defect (`COUNT(*)` rejected as `SELECT *`, fixed in `cde8b20`);
  run B has the fix, and its inspect-rejection count falls from 218 to 29
  accordingly. Run A's governed arms were therefore handicapped and run B's
  were not, which is the direction that would make run A's contract result an
  underestimate. The runs also used different providers, and run B lost 29% of
  its rows. Each run's internal contrasts are sound; **the cross-run
  differences should be read as suggestive only.**
- **The contract's provenance is self-attested.** Its header records that
  every fact came from `manual.md` and `payments-readme.md` only, and it was
  frozen and digest-pinned ~35 commits before run A. A reviewer can verify it
  contains nothing beyond those documents; nobody outside can verify that no
  benchmark question was read while authoring it.

## Reproducing

```bash
uv sync && uv run python -m dce.prepare      # golds must hash to a4388e9ee823
uv run python -m dce.hollow                  # regenerate contract_hollow/

# run A
uv run python -m dce.runner --models z-ai/glm-5.3-flash \
    --workers 6 --max-spend 20 --out results/glm-full.jsonl
# run B
uv run python -m dce.runner --models deepseek/deepseek-v4-flash-0731 \
    --workers 6 --max-spend 20 --out results/dsflash-full.jsonl
# run C -- see the note on --max-spend below
uv run python -m dce.runner --models openai/gpt-5.6-sol \
    --workers 6 --max-spend 910 --out results/sol-full.jsonl
# run D -- the enterprise-gateway route; needs LITELLM_BASE_URL,
# LITELLM_MASTER_KEY and SSL_CERT_FILE (README.md), and a --max-spend sized
# off the per-group reserve, not off expected spend (see below)
uv run python -m dce.runner --models claudesonnet5 \
    --workers 6 --max-spend <6 x reserve> --out results/sonnet5-full.jsonl

uv run python -m dce.stats results/glm-full.jsonl

# post-hoc analyses (no API calls; need data/ and traces/)
uv run python analysis/coverage.py                       # contract -> gold, 176/176
uv run python analysis/buckets.py results/*.jsonl        # arms by macro/derived
uv run python analysis/clauses.py --within glm-full dsflash-full sol-full sonnet5-full
uv run python analysis/counterfactuals.py results/glm-full.jsonl
uv run python analysis/sensitivity.py --arms       # differential execution
uv run python analysis/gold_disagreement.py                # the 19, and why
uv run python analysis/leniency.py                        # exposure + transfer
uv run python analysis/group_consistency.py               # the gold-free check
uv run python analysis/replay.py                          # answer vs its own query
uv run python analysis/stronger_author.py                 # predictions (7)-(12)
uv run python analysis/knowledge_reuse.py                 # reuse; needs the private LSB mapping
uv run python analysis/lsb_distinct_regrade.py            # DISTINCT stripping; needs the private golds
uv run python analysis/lsb_kb_clarity.py [--all]          # blind test (55, or all 302); needs the private audit files
uv run python analysis/lsb_corrected.py                   # experiment 3; needs the private results and corrections
uv run python analysis/clustered.py                       # clustered CIs (review round 2); needs the private ratings
uv run python analysis/corruption.py                      # corrupted copies, by whether the rules were stated
uv run python analysis/cost_decomposition.py --operating  # k=3 operating numbers; reads traces and held archives
```

Run A: ~3.5 hours at 6 workers, $3.26. Run B: ~4 hours, $6.32, of which the
last 400 rows are 429s — re-run those with `--retry error` under the backoff
added in `9541722`, and note that `baidu/fp8` may no longer serve them.
Run C: ~7 hours, $72.36, no failures. Run D: 7h17m, $164.75, no failures.

**`--max-spend` also caps concurrency, and on an expensive model that bites.**
The ledger reserves a whole task group's worst case before dispatching it:
4 arms x the 3,294,000-token runaway guard x sol's $10/M output rate =
**$131.76 per group**. Run C was first launched at `--max-spend 140`, which
admitted exactly one group at a time — so `--workers 6` ran effectively serial
at 33 rows/hour — and then stopped outright at 175 rows when banked spend
reached $8.55 and `8.55 + 131.76 > 140`. Re-launched at `--max-spend 910`
(6 x 131.76 plus headroom) it ran at ~400 rows/hour and finished for $72.36.
The reservation is ~200x the worst row actually observed, so the cap must be
sized off the *reserve*, not off expected spend.

Resumable: see [`deploy/README.md`](deploy/README.md) for the unattended
setup, which is how all three runs were executed (systemd on a VPS, run A with
a restart mid-flight to verify resume; run C resumed cleanly onto its own
175-row prefix after the cap trip, single commit and digest throughout).
Per-run transcripts including the model's own reasoning are under
`traces/glm-full/`, `traces/dsflash-full/`, `traces/sol-full/` and
`traces/sonnet5-full/`, one gzipped JSON per row.
