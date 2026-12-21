# Experiment 8: the chain in one sweep

Status: third draft, 2026-11-25. The second draft followed a builder check
and an external review; this one trims sweep B to five arms on the hard
tasks and fixes the neutral note's text, both agreed with the user on
2026-11-25. Nothing is registered until the run commit.

## Why

Two cold reviews of the paper (2026-11-24) gave the same first objection:
the paper presents a decomposition of the contract's lead, and no repeated
model completes the chain of steps. gpt-6-luna never ran the emptied
contract and its manual rows come from an earlier run than its contract
row. gpt-6-sol ran no wording or route arm, and its emptied contract
abstained. Qwen 3.8 ran every step, with the tool-call cap binding on 26
to 34% of rule-matching runs in three arms without the contract. Both
reviews also object that the split of the hard tasks into 199
rule-matching and 133 other hard tasks, and every claim built on it, is
exploratory.

## What this experiment can and cannot show

It runs the chain again with every arm of a model together, and registers
the claims the paper now makes as exploratory. The tasks are the 401
golded DABStep tasks every earlier run used. The paper will call it a
registered replication on fresh runs of the same 401 tasks, with the arms,
the task labels and the hypotheses chosen from the earlier runs. A
prediction that holds shows the earlier result was not a product of one
run or of an analysis chosen afterwards. It does not validate the split on
new questions, and a prediction that fails does not erase the earlier
estimate.

It shows that the notes suffice to close the lead. It does not show that
the two facts are what the contract's lead consists of: no arm removes
them from the contract. Three versions of such an arm ran in September
(`contract_uninterpreted`; FINDINGS, "The subtraction attempts") and each
stated a reading of its own. The paper reports those attempts and keeps
the claim to sufficiency.

## Goals

1. One model (gpt-6-luna) with every step in one sweep: no cell borrowed
   from another run.
2. gpt-6-sol: the route bound on a third model, and a test of whether the
   rule the emptied contract keeps brings about its abstentions.
3. Qwen 3.8: the manual arms and the contract at the old cap and at a
   higher one, in the same sweep, so the cap's effect is measured and not
   inferred across run dates.
4. On gpt-6-luna, the two notes as a two-by-two design, and a note that
   states nothing new as a control for placement.

## Not goals

- No arm that removes the facts from the contract (see above).
- No new questions, no new model, no change to `contract/`, to the two
  notes' wording, to the scorer or to the golds.
- gpt-6-sol gets no manual arm, so no two-by-two cell and no rerun of the
  noted manual against the contract; 5g holds those.
- gpt-6-sol does not rerun the original contract, looked up or pasted, and
  runs the hard tasks only. The wording contrast and the original-wording
  route stay untested on it, and its emptied contracts are compared with
  the reworded contract in the sweep and with the original contract's
  earlier runs only descriptively.
- Qwen's emptied-contract and schema arms are not rerun at the higher
  cap. Whether the ablation on Qwen depends on the cap stays untested.

## Arms

Existing arms keep their names and prompts byte for byte.

| Arm | What the agent gets |
|---|---|
| `schema_only` | plain tools, the schema |
| `contract_hollow` | governed tools, the contract with its knowledge emptied |
| `contract_hollow_norule` (new) | as `contract_hollow`, without the rule `use_declared_fee_definitions` |
| `manual_prompt` | plain tools, the manual |
| `manual_resolved` | the manual and the wildcard note (`DATA_NOTE`) |
| `manual_sum_only` (new) | the manual and the summing note (`SUM_NOTE`) alone |
| `manual_neutral` (new) | the manual and a note that restates what the manual says |
| `manual_summed` | the manual and both notes |
| `contract` | governed tools, the original contract |
| `contract_text` | plain tools, the original contract pasted |
| `contract_plain_text` | plain tools, the reworded contract pasted |
| `contract_plain` | governed tools, the reworded contract |

`manual_sum_only` appends the summing note under the heading `## Fee note`
that `manual_summed` uses, and has no `## Data note` section.

`manual_neutral` appends, under the same heading `## Fee note`, sentences
copied word for word from the manual's own account of how a rule's fee is
computed, to within 10% of `SUM_NOTE`'s length in characters. It must not
restate the manual's rule about null fields: September's runs showed that
repeating that rule changes behaviour. The text, agreed with the user on
2026-11-25 and fixed from then on (239 characters; `SUM_NOTE` has 238):

> The fee then is provided by `fee = fixed_amount + rate * transaction_value / 10000`. Fixed amount and transaction values are given in the same currency, typically euros. Fixed amount of the fee in euros per transaction, for the given rule.

`contract_hollow_norule` is derived mechanically, as `dce.hollow` derives
`contract_hollow`: the same output with that one rule deleted from
`contract.yml`. The 14 metric names stay, so the arm differs from
`contract_hollow` in one thing. Tests assert that the files differ by
exactly the rule, and that the rule's name and text are absent from the
arm's rendered prompt and from what its tools return.

Qwen's sweep runs four arms at two caps. A cell at the higher cap is an
arm of its own (for example `manual_prompt_cap80`): the same prompt and
tools, allowed 80 tool calls and 90 requests where every other arm allows
40 and 50. Each row records the limits in force.

## Sweeps

All three: three repeats, every arm of a sweep run together in each repeat
and paired by task within it. Repeats run one after another, so a stop
leaves whole repeats. Sweeps A and C run the 401 golded tasks; sweep B runs
the 332 hard ones, since each of its predictions is on hard tasks.

| Sweep | Model | Arms | Runs | Estimate |
|---|---|---|---:|---|
| A | gpt-6-luna | all 12 | 14,436 | about $30 |
| B | gpt-6-sol | 5: `schema_only`, `contract_hollow`, `contract_hollow_norule`, `contract_plain_text`, `contract_plain`, on the 332 hard tasks | 4,980 | about $190 |
| C | qwen3.8-27b | 8: `manual_prompt`, `manual_resolved`, `manual_summed`, `contract`, each at 40 and at 80 calls | 9,624 | 9 to 13 days of cluster time |

**Spend on gpt-6-sol.** The user's ceiling is $250 of actual spend. The
estimate uses this model's earlier rows on the hard tasks, three repeats:
`schema_only` $36, `contract_hollow` $36 (the new emptied contract priced
the same), `contract` $54 for `contract_plain`. The pasted arm never ran
on this model and is priced at 55% of the looked-up one, the ratio on
gpt-6-luna: about $30. Each repeat is its own job. The second starts only
if twice the first's spend, plus the first's, stays under $250; the third
only if the spend so far plus the dearer repeat does. Otherwise the sweep stops there and the user decides. A repeat's
spend total is not a result line and may be read. Each job's `--max-spend`
is sized off the ledger's reserve, as in 5g, and is not the ceiling.

**The higher cap in sweep C.** Three things can end a run at 80 calls.
The tool-call cap and the request limit: the run is asked once more,
without tools, for its answer (`forced_answer`), or gets `hit_limit` if
that turn fails. The model's window of 262k tokens: the run gets the
existing verdict `overflow`, is not asked again and counts as wrong. A
conversation grows with its length, so a higher cap trades forced answers
for overflows. The token guard must not bind before the window does: for
the cap-80 arms it is the request limit times the window, and a test
drives a run to each limit to confirm which one ends it.

Whether 80 is workable is settled by a pilot, not by extrapolation: ten
tasks on which Qwen's manual arms were cut short in the earlier runs, run
at 80 calls in the four cap-80 arms. Only token counts and how each run
ended are read from it, never an answer or a verdict. If more than 10% of
the pilot's runs overflow, the higher cap becomes 60 and the arms are
named for it. The run commit records the number.

## Predictions, fixed in the run commit

Read with the registered engine (`dce.inference`): the task-weighted mean
difference, the two-sided shape-level sign-flip p, 90% and 95% intervals,
with the engine's seed and flip count as committed. The end-to-end strict
view decides every verdict. The official view is printed beside every
number, and where it would give the other verdict the paper says so next
to the result. 5g's conventions apply: shares are exact fractions of run
counts; an interval end within the engine's resolution of a bound is not
inside it; a run that errors, overflows or gives no answer is wrong and
stays in the denominator. "Not Applicable" is `hard_split.abstained`.

A directional prediction holds when the estimate has the predicted sign
and its p, Holm-adjusted over the directional tests of its sweep, is below
0.05. The unadjusted p is printed beside. Criteria and bounds stand
outside that family and are named as such.

The parts: the 199 rule-matching tasks (25 shapes), the 133 other hard
tasks (13 shapes), the 332 hard tasks.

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

Bounds, the upper end of the 90% interval below +5 points, the margin of
the earlier route predictions:

- **(67)** the route: `contract_plain` - `contract_plain_text` on the
  rule-matching tasks.
- **(68)** a note that states nothing new: `manual_neutral` -
  `manual_prompt` on the hard tasks.

gpt-6-sol, sweep B:

- **(69S)** the route bound, as (67).
- **(70S)** the kept rule and abstention: on the hard tasks the share of
  runs answering "Not Applicable" is lower in `contract_hollow_norule`
  than in `contract_hollow` (the engine on that indicator, p < 0.05), and
  at most half of it.

Qwen 3.8, sweep C. Directional, one Holm family of two, both at the
higher cap:

- **(71Q)** the second note: `manual_summed_cap80` beats
  `manual_resolved_cap80` on the rule-matching tasks.
- **(72Q)** the lead: `contract_cap80` beats `manual_prompt_cap80` on the
  hard tasks.

Estimates with intervals, no verdict:

- sweep A, the two-by-two design on each part: the four simple effects of
  the notes and the interaction (`manual_summed` - `manual_resolved`) -
  (`manual_sum_only` - `manual_prompt`); `manual_sum_only` -
  `manual_neutral`;
- sweep A, "its own part": each note's lift on its part minus its lift on
  the other part, with a bootstrap over shapes within each part;
- (64) again without the question shapes of the failures read before the
  summing note was written;
- every registered contrast per repeat and with each shape left out in
  turn;
- `manual_summed` - `contract` on each part (A, and C at both caps);
- `contract_hollow` - `schema_only` and `contract_hollow_norule` -
  `schema_only` on the hard tasks (A and B); the full contract minus
  `contract_hollow_norule`, where the full contract is `contract` in A and
  `contract_plain` in B;
- sweep B: of the runs `contract_hollow` abstains on, how many
  `contract_hollow_norule` gets right and how many it gets wrong some
  other way;
- the route on the other hard tasks: both wordings in A, the reworded
  contract in B;
- sweep C: each arm at 80 minus the same arm at 40; the lead and the
  second note's lift at 80 minus the same at 40; the first note on the
  other hard tasks at each cap;
- by arm: the shares of runs with `forced_answer`, `hit_limit` and
  `overflow`, and the share answering "Not Applicable".

Known weak spot, stated before the run: (63) rests on 13 shapes, and the
earlier lift of 27.1 points sat in seven of them (shape p = 0.17). It is
likely to miss for that reason. It is registered because the paper makes
the claim; the estimate and the shapes that move are reported either way.

## How the outcomes read, fixed before the run

Two statements are kept apart. "One model ran every step in one sweep" is
true if sweep A finishes. "Every step's effect was supported" is said only
if (60) to (68) all hold; otherwise the paper lists the steps that held
and the steps that did not.

- A directional prediction that fails is reported as its estimate and
  interval, as "not detectable over shapes" if the sign is as predicted,
  and as "reversed" if it is not. The exploratory label stays on that
  claim. A failure is not written up as no effect.
- (60) fails: (65) is not graded and the paper does not speak of a lead
  closed on luna.
- (62) or (65) fails: the share is reported and "the tools alone do not
  reproduce the lead" or "most of the lead" is withdrawn for luna.
- (67) or (69S) fails: the interval is reported, and the paper says
  whether it is too wide to tell or lies above the margin. The earlier
  two-model result is then cited as earlier, not as replicated.
- (68) fails: the paper says a note that states nothing new also lifts the
  manual, and each note's lift is read against `manual_neutral`.
- (70S) holds: the paper says removing the rule reduces the abstentions,
  with the size, and says separately whether accuracy came back. It fails:
  the cause stays open. If `contract_hollow` abstains on under 20% of
  hard-task runs here, the earlier figure was not reproduced; the paper
  says that and reports the difference without a verdict.
- (71Q) and (72Q) hold: the second note's lift and the lead do not depend
  on the cap of 40. Only (71Q): the lift does not, the lead is not
  detectable at the higher cap. Only (72Q): the reverse. Neither: both are
  reported as not detectable at the higher cap.
- "Largely the cap" is said of an effect only if its point estimate at 80
  is under half of its estimate at 40 in this sweep. If more than 10% of
  the rule-matching runs of a cap-80 arm are still ended by a limit, the
  paper names the limit and reads the higher cap as a second budget, not
  as no budget.
- Each sweep stands alone. A sweep that does not finish three repeats is
  reported as unfinished, with what ran, and none of its predictions is
  graded.

Comparison with earlier runs is descriptive: for each contrast an earlier
run also has, both estimates and intervals are printed side by side. No
claim rests on a difference between a new cell and an old one, with one
exception the paper marks: gpt-6-sol's emptied contracts against the
original contract, which this sweep does not rerun. That gap was about 50
points in two earlier runs.

## Blinding and order

1. Build the three arms, the cap-80 arms and the analysis script
   (`analysis/chain.py`), each with tests, on `paper-v3-review`.
2. Smokes: 6 tasks, every arm, on each model; rows not used. Qwen's pilot
   for the cap, read for tokens and endings only.
3. Run commit: the predictions above in FINDINGS, the arm lists, the
   neutral note's text, the higher cap, a local tag. The user pushes the
   tag before the jobs start, so the registration has a public timestamp.
4. Job manifests for the cluster, kept outside the repository; the user
   starts the jobs. Each records the endpoint, the model build it reports
   and the reasoning effort. Sweeps A and B can run together; C runs on
   its own endpoint.
5. No result line is read before a sweep's three repeats are archived and
   checksummed. Health is read from row counts and sizes only.
6. The analysis prints nothing unless the roster is complete: every task
   once per arm per repeat, 199 rule-matching tasks in 25 shapes, 133
   other hard tasks in 13, and 401 tasks in sweeps A and C or 332 in B.
7. No transcript of these sweeps is read before the analysis is recorded
   in FINDINGS.

## Threats that remain, to be stated in the paper

The same 401 tasks, so the adaptive-reuse threat stands. Hosted models can
change between sweeps and within one; pairing by task within a repeat does
not remove a change during a repeat. Within a task the arms run in a fixed
order. The GPT-6 endpoints fix temperature at 1; Qwen runs at 0 with a
seed and is still not deterministic. The route contrast still bundles the
tools, the validator and the instruction; the emptied contracts have
shorter prompts; a note makes a prompt longer.

## Paper

After the results: luna's row in the ablation table; luna's rows in the
two-facts table from one sweep; gpt-6-sol's column in the route table; the
two-by-two cells and the neutral note; one paragraph on the cap. The
ledger grows by 13 predictions. Independent of the runs: the validity
section and an appendix report the September removal attempts (done), and
a worst-case bound on the cap's effect from the existing rows, counting
every forced run of the weaker arm as right, can be added now.

## Left to the builder

- How the cap-80 arms carry their limits (the arm setup already carries a
  token budget for experiment 6's arms) and where the row records them.
- How `analysis/chain.py` shares code with `analysis/hard_split.py` and
  `analysis/sol_notes.py`.
- Workers per job and each job's `--max-spend`.

## Calls made here, for the user to check

- Sweep C is a cap panel (four arms at two caps), not eight arms at one
  higher cap. It measures the cap in one sweep and gives up the two-by-two
  design and the emptied contracts on Qwen.
- `manual_neutral` is added on luna, with bound (68).
- Sweep B keeps the reworded contract's two routes although the external
  review would drop them: the route result rests on two models today. It
  drops the original contract's two arms and the easy tasks (2026-11-25),
  which no prediction of the sweep uses.
- Verdicts by Holm within a sweep, as experiment 5e did.
- (63) is registered although it is likely to miss for want of shapes.
- (70S) needs the abstention share to halve, not merely to fall.
