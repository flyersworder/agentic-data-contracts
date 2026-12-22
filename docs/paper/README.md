# Paper 1 — draft

Source for the arXiv preprint (2609.22259). The PVLDB EA&B submission was
dropped on 2026-12-21; `pvldb.tex` still builds but is not submitted. The plan this
draft executes is [`../paper-plan.md`](../paper-plan.md); the numbers all come
from [`../../experiments/dabstep-contract-eval/FINDINGS.md`](../../experiments/dabstep-contract-eval/FINDINGS.md).

```bash
make            # main.pdf (extended, arXiv)
make pvldb.pdf  # the PVLDB build (not submitted): acmart sigconf, no appendix
make check      # both builds: no overfull boxes, no unresolved refs,
                # and the PVLDB build's content pages <= 12
```

Two builds share the section files and `preamble.tex` (macros, listings
style, the `\appref` switch). `main.tex` is the extended version
(stock `article`, appendices A to G, compiles on a basic TeX Live). `pvldb.tex` is the PVLDB build, kept compiling but not submitted (acmart `sigconf`,
no appendix, since PVLDB counts appendices toward its 12 content pages);
it is 12 content pages plus references. Appendix cross-references go
through `\appref`, which resolves to `Appendix X` in the extended build
and to a citation of the extended version in the PVLDB build.

## Conventions

The rewrite of 2026-09-06 fixed these; keep them.

- **Arms** are \armS{} (`schema_only`), \armM{} (`manual_prompt`),
  \armH{} (`contract_hollow`) and \armC{} (`contract`). Prose and tables
  use the macros; the artifact names appear once, in the arms table.
- **Models, not runs.** There are no run letters. Models are named by
  the \mGLM{}, \mDS{}, \mSON{} and \mGPT{} macros and appear in that
  order, which is bare-schema hard accuracy (13.9, 22.6, 22.9, 37.0), in
  every table, figure and enumeration, and wherever prose names two of
  them. "The two flash
  models" and "the two frontier models" are the only tier words.
- **Terms are defined once**, at first use, and then used unqualified:
  content, scaffolding, hollow, compiled contract, derivation gap,
  *macro* and *derived* buckets.
- **Banned**: load-bearing, deflationary, forecloses, licenses (verb),
  headline (as a noun), and any narration of the paper's own revision
  history ("an earlier version", "overturned", "we withdraw"). The
  four-model result is stated directly; the one methodological lesson
  lives in a single paragraph of Threats.
- **Numbers live in tables.** Prose states directions, ratios and the
  few numbers a reader must carry; the repeat runs planned for PVLDB
  will change table cells, not sentences.
- **Main text vs appendix.** `main.tex` builds the extended (arXiv)
  version by default; `make pvldb.pdf` builds the PVLDB version without the
  appendix, and `make check` fails if its content pages exceed 12. PVLDB
  counts appendices toward the limit, so the appendix is arXiv-only and
  the PVLDB build cites the arXiv version for it.
- **Appendix vs experiment record.** The appendix holds only what a claim
  in the body rests on and FINDINGS.md does not hold (the gold
  reconstruction, the prediction index, DataAgentBench, the arms and experiments, the
  notes, the multiplicity notes, the chain sweep). Anything else is cited
  from FINDINGS by section title: `\cite[``<heading>'']{record}`, with the
  heading copied exactly so a reader can search for it.

## acmart without admin rights

`pvldb.tex` needs the `acmart` class, which the basic TeX Live scheme does
not ship. It installs into the user tree without `sudo`:

```bash
tlmgr init-usertree
tlmgr --usermode install acmart xstring environ totpages ncctools comment \
  textcase libertine newtx inconsolata cmap draftwatermark setspace \
  caption float fancyhdr fontaxes mweights xkeyval etoolbox refcount \
  ifmtarg preprint upquote kastrup iftex xcolor trimspaces
```

`hyperxmp` is not relocatable, so `tlmgr --usermode` refuses it; copy
`hyperxmp.sty` out of the TeX Live archive tarball
(`.../tlnet/archive/hyperxmp.tar.xz`) into `~/Library/texmf/tex/latex/hyperxmp/`
and run `mktexlsr ~/Library/texmf`. A full TeX Live has all of this already.

## Second-benchmark candidates (checked 2026-09-18)

The paper states that relying on one benchmark is a limitation. A second
benchmark only counts if its domain rules are **shared across questions**
(so a contract can be written from them and frozen before any question is
read) and its **gold answers are public** (the EA&B availability rule).

| Candidate | Bib key | Verdict |
|---|---|---|
| EntSQL | `entsql` | **Ruled out.** Checked in the released data: every question carries its own `long_doc` (942 distinct documents for 942 questions outside HR; in HR, 78 documents over 124 questions, 43 with none), written from that question's own evidence. Gold answers are not in the release; `evaluate.py` expects a ground-truth file that isn't included. Cited as the contrast in the one-benchmark threat (`sections/08-threats.tex`): each question comes with its own rules document, where a contract states the rules once for every question. |
| DI-Bench | `di-bench` | **Best fit, unconfirmed.** Business rules shared across questions that change the computation; 731 tasks; models reach 32% on rule-grounded tasks. Published 2026-09-04; the paper does not say whether the data is released. Future work. |
| DataAgentBench | `dab-berkeley` | Too small: 54 queries over 12 datasets, and the leaderboard top is already 94.7% pass@1. |
| DataSpace (KDD Cup 2026 Phase 2) | `dataspace` | **Ruled out** (checked 2026-09-19). Every task has its own workspace (410 tasks, CSV/JSON/SQLite/Markdown/PDF/video, 15 GB), so no rules are shared across questions. Gold answers are public for 60 tasks; the other 350 are withheld for the official leaderboard. Cited beside EntSQL in the one-benchmark threat as the task-local contrast; its failure analysis (over half of Grok's failures are "answer materialization", right values in the wrong columns) separates output-shape errors from the rule errors we measure. |
| KDD Cup 2026 Phase 1 | — (BIRD-derived; `bird`) | **Ruled out** (checked 2026-09-19 on the 50-task demo release). The structure fits: each database has one `knowledge.md`, byte-identical across its tasks (11 guides for 50 tasks). But the questions are BIRD dev questions (one gold header is BIRD's own SQL, `COUNT(DISTINCT T1.ID)`), so BIRD's contamination and annotation errors come with them; the guides are LLM-written and incomplete (task 344 needs a normal white-blood-cell range its guide doesn't state); and only the 50 demo golds are public, the 381 hidden tasks were never released. |
| BI-Bench | `bi-bench` | **Ruled out** (checked 2026-09-26 against the paper, not the data). 100 questions over 82 public Power BI projects, so a contract written from any one project would serve one or two questions. It also targets the regime *before* a curated model exists (raw files, inferred joins), the opposite of what a contract measures. Code and data are released (`Hu-Chuxuan/bi-agent`). Cited in §2.2 (the regime before a contract) and in the one-benchmark threat (BIRD systems above 70% score 6.0–17.3% there, and its per-project questions). |
| ACME Insurance | `dbt-benchmark` | 11 questions; too few for any statistics. Already cited. |
| AgenticDataBench | `agenticdatabench` | Found but not assessed. |

## What is not finished

- **`motherduck-semantic` is dated from page metadata.** The page shows no
  byline or date, but its `datePublished` metadata says 8 June 2026, and the
  bib entry says so.
- **arXiv build.** arXiv does not run BibTeX: upload `main.bbl` alongside the
  sources. `\pdfoutput=1` is on line 1 of `main.tex` so its build picks
  pdflatex.
- **arXiv abstract field.** `abstract.txt` is the plain-text abstract for
  the submission form; regenerate it if `sections/00-abstract.tex` changes.
  `make check` fails if it exceeds arXiv's 1,920-character cap.
