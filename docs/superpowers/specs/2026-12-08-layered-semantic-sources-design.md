# Layered semantic sources (#174 Part B): design

Date: 2026-12-08. Issue: #174, Part B. Part A shipped as v0.66.0 (#175).

## Intent

A data product team will own the semantic layer and publish it as Apache Ossie
documents, one document per data product, versioned in their own repository.
Agent teams build contracts on top of those documents without editing them.
What only an agent needs stays in a file the agent team owns:
- `required_filter` and `preferred` on relationships;
- `sensitivity`, `domains` and similar annotations on metrics;
- joins *between* data products;
- extras such as `column_hints`.

A sales agent reads several data products at once (orders, customers, …).
Shared dimensions are normal: `customers` appears as a dataset in several
products.

Today a contract takes exactly one `semantic.source`, so the only option is
to put the agent team's annotations inside the data team's document. That
mixes ownership in one file.

## Goals

- **Several sources in one contract, in order:** typically several product
  documents, then one agent-team file.
- **Later sources build on earlier ones:** a later source may add entities,
  and may annotate an entity an earlier source declared, filling fields the
  earlier source left unset.
- **Owners never overwrite each other silently.** Every conflict between
  sources either has a stated rule or fails the load with a message that
  names both sources.
- **Upstream renames fail loudly.** A pinned product version bump that
  renames or removes something an annotation targets fails at load, not in
  production.
- **Everything runs on the merged result:** enforcement, staleness, drift,
  decomposition/drill-by/sensitivity validation, `freeze_semantic_source()`
  and `contract_digest`.

## Non-goals

- **No writing to the data team's documents.** This library never writes to
  them, and offers no tooling that edits them.
- **No overlay-side deletion or hiding.** An overlay cannot remove a
  product's metric, table or relationship (except by choosing one
  definition when two products conflict; see "Metric conflicts").
- **No change to how one source of each type is read.** `OssieSource`,
  `DbtSource`, `CubeSource` and `YamlSource` keep their current behaviour
  when used alone. `YamlSource` gains one internal option, used only for
  entries in a `sources` list (see Loading).
- **#176, #177, #178 stay separate.** These are the `many_to_many`
  fan-out warning, case-insensitive names, and a skipped relationship's
  payload.

## Anti-goals (failure even if it works)

- **No digest moves for an existing contract.** A contract that does not
  use `sources` must produce byte-identical `contract_canonical_bytes`.
- **No silent last-wins anywhere between owners.**
- **No path where the agent team is stuck waiting on the data team**
  because two products disagree.

## Approaches considered

- **A. A list of sources in the contract (chosen).** `semantic.sources` lists
  each source with its own settings. They are merged at load, and freezing
  writes one inline `source`.
  - For: the contract states every data product the agent depends on.
  - For: each product keeps its own loader settings (`dialect`,
    `expected_extras`).
  - Cost: one new contract field, kept out of the digest.
- **B. The overlay names its products** (`extends:` inside the overlay file).
  - For: no change to the contract schema.
  - Against: it hides the dependencies inside the overlay, and needs
    per-source settings duplicated in the overlay's format. A contract with
    two products and no annotations would still need an empty overlay.
- **C. A compile step** that merges everything into one committed YAML file.
  - Against: it adds an artifact that can drift from its inputs.
  - Against: a product bump is only checked when someone recompiles, which
    gives up the load-time rename check.

Chosen: A.

## Design

### Contract schema

```yaml
semantic:
  sources:
    - name: orders                       # required, unique in the list
      type: ossie
      path: vendor/orders-1.4.0.yaml
      dialect: DUCKDB
    - name: customers
      type: ossie
      path: vendor/customers-2.1.0.yaml
    - name: agent
      type: yaml
      path: semantic-overlay.yml
      expected_extras: [column_hints, join_paths]
```

- **`sources` reuses the `SemanticSource` model.** Each entry is today's
  `SemanticSource`, plus a `name`. `name` identifies the source in error
  messages and in conflict resolution (`use`).
- **`name` is required in `sources` and unique within it.** It is not
  defaulted to `path`: product paths carry a version
  (`vendor/orders-1.4.0.yaml`), so a defaulted name would change on every
  bump and break every `use` that names it. A missing or repeated `name` is
  a load error. On a single `source`, `name` is not used.
- **`source` and `sources` don't mix.** Setting both is a load error.
  `sources: []` is a load error.
- **A single `source` is unchanged.** It keeps meaning exactly what it means
  today, through the existing code path. It is not rewritten to a list of
  one internally. That keeps every existing contract's behaviour, and the
  single-source code path, untouched.
- **Digests.** Both `semantic.sources` and `SemanticSource.name` are added to
  `_CANONICAL_EXCLUDE`.
  - This is safe because `contract_canonical_bytes` freezes first, and
    freezing a layered contract clears `sources` (see Freezing).
  - Without the exclusion, `"sources": null` and `"name": null` would be
    added to every contract's bytes.
  - Test: the pinned round-trip digest is unchanged, and neither key appears
    in the canonical bytes.

### Loading

`DataContract.load_semantic_source()` gains a `sources` branch.
1. It loads each entry with the existing per-type loader (`ossie`, `dbt`,
   `cube`, `yaml`). Per-entry `dialect` and `expected_extras` are threaded in
   exactly as for a single source, including the existing warnings.
2. An entry may also be `inline`. That is legal, but not produced by
   freezing.
3. It passes the loaded sources, in order and with their names, to a new
   `LayeredSource` (`semantic/layered.py`). `LayeredSource` implements
   `SemanticSource` and `ExtensibleSemanticSource`.
4. Load failure of any entry fails closed with
   `SemanticSourceUnavailableError`, naming the entry.

**Layered mode for `YamlSource`.** A `yaml` entry after the first is loaded
through a private constructor option used only by `LayeredSource`. The
option does two things:
- **Defers cross-reference validation** to the merged result. Without it, an
  overlay metric that decomposes into a product's metric would fail before
  the merge.
- **Reads `annotations` as vocabulary,** not as an extra. Without it, an
  overlay that declares `expected_extras` (strict mode) refuses its own
  `annotations` section: today `YamlSource(..., expected_extras=["column_hints"])`
  on a file with `annotations:` raises `unexpected top-level keys
  ['annotations']`. `expected_extras` therefore never needs to list
  `annotations`.

A single `source` is still validated in its constructor exactly as today.

**Limit: non-`yaml` entries validate on their own.** `OssieSource`,
`DbtSource` and `CubeSource` run their own validation in their constructors.
So a later Ossie product whose vendor block decomposes a metric into another
product's metric fails before the merge. Cross-product references belong in
the agent team's `yaml` overlay, which is validated on the merged result.

`LayeredSource` merges eagerly in its constructor and stores plain lists and
dicts. Every getter then returns the merged result, the same way the
single-source classes do. After merging it runs `build_relationship_index`,
`validate_decompositions`, `validate_drill_by` and `validate_sensitivity` on
the merged data. A drill-by may point at a table another product declares.

**References into earlier sources are checked against the merged result.**
Renames must fail loudly for additions as well as annotations:
- An added relationship endpoint whose table is in the merged table schemas
  but whose column is not is a load error naming the source. A table that is
  absent from the merged schemas (e.g. a query-backed Ossie dataset) is
  skipped, as `validate_drill_by` does.
  - An Ossie dataset registers only the columns its fields read, so a
    product may not list a physical column the overlay wants to join on.
    The overlay is not stuck: it declares that column in its own `tables:`
    section, and the merged table takes the union of columns. That column is
    then the overlay's own claim and is not checked for upstream renames;
    the drift check against the live schema still covers it.
- A `metric_impacts` endpoint or decomposition operand must name a metric
  in the merged result. `validate_decompositions` already enforces this for
  operands; impacts get the same check.

### Annotations: how a later source touches an earlier one

A `yaml` source in a `sources` list may carry a new top-level section,
`annotations`. Everything else in that file is ordinary `YamlSource`
content and is an **addition**.

```yaml
# semantic-overlay.yml (owned by the agent team)
metrics:                       # additions: full YamlSource metric entries
  - name: win_rate
    sql_expression: ...

relationships:                 # additions: e.g. joins between products
  - from: sales.orders.customer_id
    to: crm.customers.customer_id
    type: many_to_one
    required_filter: "crm.customers.is_active"

annotations:
  metrics:
    orders.revenue:            # dataset.metric; must exist in an earlier source
      domains: [sales]
      sensitivity: [...]
      notes: >-                # appended to the product's description
        Refunds land as negative rows a day later; month-end figures move.
    customers.customer_count:
      use: customers           # metric-conflict resolution, see below
  relationships:
    - from: sales.orders.product_id      # either direction matches the edge
      to: sales.products.product_id
      required_filter: "sales.products.is_current"
      preferred: true

column_hints: { ... }          # extras, as today
```

- **Additions and annotations are kept apart on purpose.** If an entry
  meant whatever its name happened to match, a renamed upstream metric would
  silently turn an annotation into an addition. With separate sections, an
  annotation whose target is missing always fails.
- **Metric annotation key:** the metric's full name in the merged result.
  That is `dataset.metric` for an Ossie dataset-scoped metric, the bare name
  otherwise. On a miss, the error names the source and suggests a
  `*.name` match, as `OssieSource` already does for its vendor block.
- **Relationship annotation key:** the edge's two column references, as
  `get_relationships()` reports them, **in either order**. Which end an
  author calls `from` is a choice, not part of the join, so
  `{from: a, to: b}` matches an edge declared `b -> a`. The same identity is
  used for collisions (see below).
- **Composite joins cannot be annotated or added.** `OssieSource` skips them,
  and no source can express them: `Relationship` endpoints are single
  columns, and one single-column edge per column pair asserts joins that are
  each wrong, which is why `OssieSource` skips them in the first place. They
  stay out until `Relationship` supports several columns (out of scope). The
  skip warning in `ossie.py` currently advises declaring the join "in a
  YamlSource overlay"; that advice is corrected as part of this work.
- **Annotatable fields are an allowlist.** An annotation adds what the agent
  needs; it never changes what a product's metric computes or which rows a
  join returns.
  - On a metric: `domains`, `tier`, `indicator_kind`, `decompositions`,
    `drill_by`, `sensitivity`, and `notes`.
  - On a relationship: `required_filter`, `preferred`, and `notes`.
  - **Not annotatable, because they define the metric or the join:**
    `sql_expression`, `source_model`, `filters`, `from_sql`,
    `grain`, `untranslated`, and a relationship's `type`. Filling `filters`
    would change what a product's metric computes, and filling
    `untranslated` on a metric that has SQL would put a reason in front of
    the agent instead of the SQL. To change any of these, the overlay adds
    its own version and resolves the conflict with `use: <overlay name>`
    (see "Explicit override").
  - **Not annotatable, because the data team owns them:** `description`
    (the product's text; add to it with `notes`), `business_owner`,
    `operational_owner`, `last_reviewed`.
  - Writing a field outside the allowlist is a load error that names the
    field and, for a definitional one, points at `use`.
- **`notes` appends; it is the agent team's channel for guidance.** A
  product's description is the data team's, and fill-unset-only would let the
  agent team add guidance only where the product wrote none. `notes` is
  appended to the target's `description` as a new paragraph, after the
  product's text, in list order when several sources annotate one entity.
  No new model field: the merged `description` carries it, so the prompt,
  `lookup_metric`, the frozen form and the digest need no change. `notes` is
  exempt from the "set" rule below.
- **"Set":**
  - In an annotation, a field is set when its key is present in the YAML.
    That is read from the raw document, not from loaded values.
  - In an earlier source, a field is set when its loaded value differs from
    the `MetricDefinition` or `Relationship` default (`[]`, `None`,
    `False`). A product that writes a default explicitly (`preferred: false`)
    is read as unset; that is accepted, since the loaded value is all a
    non-`yaml` source exposes.
  - An annotation that sets a field the earlier source has set is a load
    error naming both sources and the field.
  - Otherwise the annotation's value fills the field. List fields are filled
    whole, not appended.
- **`annotations` is only read in a `sources` list,** and only on an entry
  after the first. On the first entry it is a load error, since there is
  nothing earlier to annotate. In a single `source` it stays an ordinary
  extras key, carried and warned about as today, so no existing contract
  changes.
- **An annotation may target any earlier source.** That includes an earlier
  `yaml` source, so a team can stack two overlays if it ever needs to.

### Overlap between sources: additions that collide

When two sources each *add* the same entity, the rule depends on whether
the differing data is descriptive or enforced.

**Identity.** A metric is the same entity when its merged name is the same.
A relationship is the same entity when it joins the same two columns, **in
either direction**. Two sources declaring one join in opposite directions
would otherwise become two edges with no conflict, and the join graph would
carry it twice. Before comparing, the later edge is oriented like the first
one, flipping its `type` (`many_to_one` read from the other end is
`one_to_many`). So `orders -> customers, many_to_one` and
`customers -> orders, one_to_many` are identical, while
`customers -> orders, many_to_one` is a conflict. The merged edge keeps the
first source's orientation.

**Descriptive data: the first source in list order wins, silently.** This
covers:
- table and column descriptions, column `type`, and `nullable`;
- a relationship's `description` (Ossie fills it from `ai_context`, so two
  products describing one join in different words is normal);
- extras.

None of these is enforced; they are text the agent reads. For tables, the
merged `TableSchema` takes the union of columns in first-seen order. For
extras, a top-level key present in two sources is merged one level deep
when both values are mappings, which covers Ossie's
`ossie_*: {<model name>: ...}` sections; anything else, first wins.
`get_extras()` returns the merged dict through `jsonify_extras`.

**Enforced data: a difference is a conflict.** This covers:
- a metric's definitional fields (`sql_expression`, `source_model`,
  `filters`, `from_sql`, `grain`, `untranslated`) and its checked fields
  (`sensitivity`, `decompositions`, `drill_by`). Validators read the checked
  fields: `validation/sensitivity.py`, `validation/reconciliation.py` and
  `validation/attribution.py`, plus `validate_drill_by` at load. If the
  first source won silently, a second product's checks would disappear;
- a relationship's `type` (after orienting, see "Identity"),
  `required_filter` and `preferred` (Ossie derives `type` from each
  product's own keys, so a shared dimension keyed in one product and not the
  other conflicts here);
- a metric impact's `direction` and `confidence`, which change what the agent
  concludes. Its `evidence`, `description` and `last_reviewed` are the data
  team's stewardship text, so the first source that sets each wins silently,
  as for a metric (see "Which metric fields count in a collision").

Identical entities from two sources count once. A conflict is a load error
naming both sources, unless a later source resolves it with `use`:

```yaml
annotations:
  metrics:
    customers.customer_count: {use: customers}
  relationships:
    - {from: sales.orders.customer_id, to: crm.customers.customer_id, use: orders}
  metric_impacts:
    - {from: churn_rate, to: revenue, use: customers}
```

- **`use` is the way out.** It names one of the conflicting sources;
  anything else is a load error. It is the agent team's way out of a
  disagreement between products, so they are never stuck waiting on the
  data team.
- **`use` can be combined with annotation fields.** An entry with `use` may
  also carry annotation fields from the allowlist, applied to the chosen
  definition under the normal "set" rule (`notes` appends).
- **A stale `use` is an error.** A `use` on an entity with no conflict is a
  load error, because it would hide a future conflict.

### Explicit override

The agent team may replace a product's definition with its own, but only by
saying so:
1. The overlay adds its own version of the metric, relationship or impact.
2. That conflicts with the product's.
3. The overlay resolves the conflict with `use: <its own source name>`.

```yaml
# semantic-overlay.yml, source name "agent"
relationships:
  - from: sales.orders.customer_id
    to: crm.customers.customer_id
    type: many_to_many               # Ossie cannot express this
annotations:
  relationships:
    - {from: sales.orders.customer_id, to: crm.customers.customer_id, use: agent}
```

This is the same `use` mechanism, with the overlay among the candidates.
Nothing is overwritten silently: an addition that collides with a product
and has no `use` is still a load error.

**The drift cost largely closes itself.** If a later product version comes
to match the overlay's definition, the two are identical, so there is no
conflict, and the `use` becomes stale: a load error. The agent team learns
that its override is no longer needed. What stays undetected is a product
that changes *differently*: the override keeps winning. That is the
explicit choice the agent team made.

### Freezing and the digest

`freeze_semantic_source()` on a layered contract:
1. loads and merges, as above;
2. sets `source = SemanticSource(type="yaml", inline=dump_semantic_source(merged))`;
3. sets `sources = None`.

The frozen contract is then indistinguishable from a frozen single-source
contract. It rehydrates as one `YamlSource`, and its digest covers the
merged semantics, so a product version bump changes the digest when it
changes the merged snapshot (entry paths are dropped at freezing).

`expected_extras` on the frozen `source`:
- **If any entry declared `expected_extras`:** it is the sorted list of
  extras keys actually present in the merged result. The policy has done its
  job, catching typos, at the layered load. The frozen snapshot must then
  rehydrate cleanly and strictly, including the `ossie_*` sections an Ossie
  product contributes. A plain union of the declared lists would make
  rehydrate raise on those sections.
- **Otherwise:** `None`, the warn-and-carry default, as today.

### Other readers of `semantic.source`

These currently assume one source and must handle `sources`:

- **`core/prompt.py`**: the semantic-source fallback. Render one entry per
  source, by `type` and `path`.
- **`bridge/compiler.py`**: `metadata["source_of_truth"]`. For `sources`,
  list the paths in order.
- **`core/contract.py`**: the "remove `semantic.source`" message, and the
  existing `expected_extras` / `dialect` warnings. Messages should name the
  entry.

### Errors

Every layered load error names the sources involved by `name`, the entity
(metric name or edge `from -> to`), and the field where there is one. All
are `ValueError` at construction, matching how the single-source loaders
refuse invalid content.

## Decisions

- **Approach A:** a list of sources in the contract.
- **Overlap is expected,** and shared dimensions are normal.
- **The overlay resolves conflicts with `use`,** so agent teams are never
  stuck waiting on the data team. It may also override a product's
  definition with its own (`use: <overlay>`), not only choose between
  products.
- **A stale `use` (no conflict) is an error.**
- **Annotations fill only what is unset,** from an allowlist of fields that
  add what the agent needs without changing what a metric computes or which
  rows a join returns. A conflict is an error, and an unmatched annotation is
  an error.
- **`notes` appends** to a product's description; it is the agent team's
  channel for guidance and is exempt from fill-unset.
- **Additions and annotations live in separate sections** (`annotations:`).
- **List fields are filled whole** by an annotation, not appended to.
- **A relationship is identified by its two columns, in either direction;**
  `type` is compared after orienting.
- **Composite joins stay out** of every source until `Relationship` supports
  several columns.
- **A metric collision compares** the definitional fields plus the
  validator-checked `sensitivity`, `decompositions` and `drill_by`; the
  first source wins on description, tier, domains, indicator kind, owners
  and `last_reviewed` (see "Which metric fields count in a collision").
- **Descriptive data** (table and column text, column types, `nullable`,
  relationship descriptions, extras): the first source wins, silently. So
  reordering `sources` can change that text and the digest. **Enforced data**
  (a metric's compared fields, relationship type/filter/preference, impacts): a
  difference is a conflict, resolvable with `use`.
- **A table's text is owned by the first source that declares it.** The
  overlay adds columns but does not annotate table or column text.
- **A single `source` keeps its own code path,** rather than becoming a list
  of one, and `annotations` in it stays an extras key, so no existing
  contract changes.
- **`yaml` overlay entries load in layered mode:** cross-reference
  validation is deferred to the merged result, and `annotations` is
  vocabulary. References from additions into earlier sources are checked on
  the merged result.
- **`name` is required in `sources`,** unique, and never defaulted to `path`.
- **A frozen layered contract's `expected_extras`** is the merged extras keys
  when any entry declared a policy.

## Which metric fields count in a collision

Settled on PR #179. "Every field" would make a metric that two products
share conflict whenever one of them updates `last_reviewed`, its owners or
its description wording. That would churn `use` entries on routine version
bumps. A metric's fields therefore fall into two groups:

- **Compared; a difference is a conflict, resolvable with `use`:**
  - the definitional fields: `sql_expression`, `source_model`, `filters`,
    `from_sql`, `grain`, `untranslated`;
  - the fields validators check: `sensitivity`, `decompositions`,
    `drill_by`.
- **First source in list order with a non-default value wins, silently:**
  - `description`, `tier`, `domains`, `indicator_kind`. These are only shown
    to the agent or used for filtering and prompt grouping
    (`tools/factory.py`, `core/prompt.py`); nothing enforces them.
  - `business_owner`, `operational_owner`, `last_reviewed`: the data team's
    stewardship. One consequence: `find_stale` reads `last_reviewed` from
    the first-listed product that sets it.

A `use` entry is needed only when a compared field differs, so a stale-`use`
check never fires on a stewardship-only change.

## Left to the builder

- The exact module layout inside `semantic/layered.py`, and the error
  message wording.
- Whether equality checks for "identical" compare dataclasses directly or
  through `dump_semantic_source`'s per-entity dump. The dump is preferred,
  since it is the frozen form.
- Test fixtures: two small Ossie products sharing a `customers` dataset, and
  an overlay. Fixture files go in `tests/fixtures/`; the suite in
  `tests/test_semantic/test_layered.py`.
- The docs: README section and `docs/architecture.md` entry, and the
  CHANGELOG entry for v0.67.0.
- The corrected composite-join skip warning in `semantic/ossie.py`.
