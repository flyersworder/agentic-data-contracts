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

The user chose A.

## Design

### Contract schema

```yaml
semantic:
  sources:
    - name: orders                       # optional; defaults to path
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
  `SemanticSource`, plus an optional `name`. `name` identifies the source in
  error messages and in metric-conflict resolution. It defaults to the
  entry's `path`.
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

**Deferred validation.** Entries after the first are loaded with
`YamlSource`'s cross-reference validation deferred. That is a private
constructor option used only by `LayeredSource`; without it, an overlay metric
that decomposes into a product's metric would fail before the merge. A
single `source` is still validated in its constructor exactly as today.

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
    orders.revenue:            # must exist in an earlier source
      domains: [sales]
      sensitivity: [...]
    customers.customer_count:
      use: customers           # metric-conflict resolution, see below
  relationships:
    - from: sales.orders.product_id      # must match an earlier edge exactly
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
- **Relationship annotation key:** the edge's `(from_, to)` column
  references, exactly as `get_relationships()` reports them. Ossie composite
  joins are skipped by `OssieSource` and so cannot be annotated. The overlay
  adds them as single-column edges instead, which is the advice the skip
  warning already gives.
- **Annotatable fields:**
  - on a metric: every `MetricDefinition` field except `name` and
    `sql_expression`;
  - on a relationship: `description`, `required_filter`, `preferred`;
  - `type` is not annotatable. To change a product's join type, the overlay
    adds its own version of the edge and resolves the conflict with
    `use: <overlay name>` (see "Explicit override").
  - Writing a non-annotatable field is a load error.
- **"Set":**
  - In an annotation, a field is set when its key is present in the YAML.
    That is read from the raw document, not from loaded values.
  - In an earlier source, a field is set when its loaded value differs from
    the `MetricDefinition` or `Relationship` default (`""`, `[]`, `None`,
    `False`).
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
- metric definitions (every field);
- a relationship's `type`, `required_filter` and `preferred` (Ossie derives
  `type` from each product's own keys, so a shared dimension keyed in one
  product and not the other conflicts here);
- metric impacts (every field).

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
  also carry ordinary annotation fields, applied to the chosen definition
  under the normal "set" rule.
- **A stale `use` is an error.** A `use` on an entity with no conflict is a
  load error, because it would hide a future conflict.

### Explicit override (decided by the user)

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
merged semantics, so a product version bump changes the digest.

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

## Decided by the user

- The approach: A.
- The agent team may explicitly override a product's definition with its own
  (`use: <overlay>`), not only choose between products.
- Overlap is expected, and shared dimensions are normal.
- The overlay resolves conflicting metrics, so agent teams are never stuck.
- Annotations follow the issue's rules: fill-unset-only, a conflict is an
  error, an unmatched annotation is an error.

## My calls (correct if wrong)

- First-listed source wins on descriptions, silently.
- Additions and annotations live in separate sections (`annotations:`).
- `type` on a relationship is not annotatable.
- List fields are filled whole by an annotation, not appended to.
- A single `source` keeps its own code path, rather than becoming a list of
  one.
- A stale `use` (no conflict) is an error.
- Descriptive data (descriptions, column types, `nullable`, relationship
  descriptions, extras): first source wins, silently. Enforced data (metric
  definitions, relationship type/filter/preference, impacts): conflict,
  resolvable with `use`.
- Overlay entries are loaded with cross-reference validation deferred to the
  merged result. References from additions into earlier sources are checked
  there.
- A frozen layered contract's `expected_extras` is the merged extras keys
  when any entry declared a policy.
- `annotations` in a single `source` stays an extras key, so no existing
  contract changes.
- A table's text is owned by the first source that declares the table. The
  overlay does not annotate table or column text; the issue's overlay needs
  don't include it.
- Sources are named by an optional `name`, defaulting to `path`.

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
