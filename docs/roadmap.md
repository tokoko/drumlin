# Roadmap: needed features

Features that are known to be needed but not scheduled into a stage yet.
Stage work lives in `api-evolution.md`.

## Engine-native Iceberg reads and writes

*Built in stage 8:* pyiceberg plans files, DataFusion reads them natively
(region filters and fills as expressions) and writes Parquet, which pyiceberg
commits with `add_files` (plus a delete) in one transaction, with the state
in the snapshot summary. Fallbacks to pyiceberg for delete files, evolved
schemas, non-local files, and `bucket` / `truncate` targets. Open:

* **Delete files natively:** apply position deletes / DVs in the engine
  (anti-join on (file, position), or a provider that applies them), so
  merge-on-read inputs don't fall back.
* **Schema evolution natively:** map columns by field id when reading
  Parquet (DataFusion reads by name).
* **Object stores:** register S3 / GCS / ADLS with DataFusion and read and
  write there (only `file://` today).
* **Many files:** a read is a UNION of one scan per file (datafusion-python
  can't take a file list); fine for hundreds, maybe not for tens of
  thousands. A listing provider with an explicit file list would fix it.
* **iceberg-rust's DataFusion integration:** pyiceberg-core 0.10's provider
  segfaults on DataFusion 55 (built against an older one) and can't pin a
  snapshot. `apache/datafusion-iceberg` (moved out of iceberg-rust, Sept
  2026) writes appends only, without snapshot properties. Revisit when either
  catches up.
* **History targets** keep their writers (pyiceberg, Spark).

## Parallel execution of independent models

`run()` builds models one at a time in dependency order. Models whose
upstreams are all done could run concurrently, in waves. Only the run loop
changes; decisions are already made per model from Iceberg state.

## Cross-model atomic publish

Between steps of a run, readers can see an updated model next to a stale one
downstream. (drumlin's own runs don't care: they pin input snapshots. The
problem is outside readers.) Options: multi-table commits (the Iceberg REST
spec has a transactions endpoint, and some catalogs implement it; pyiceberg
support unverified), or writing to a branch per model and publishing them
together.

### Run-level write-audit-publish on branches

Opt-in: a run writes every model (and its state) to a branch named after
the run, checks it there (signed-delta verification, data tests,
completeness gates), then publishes by fast-forwarding `main`. How atomic
the publish is depends on the catalog, and `drumlin plan` should say which
guarantee applies:

* **per-table Iceberg branches** (any catalog): one fast-forward commit per
  table; the window where readers see a mix shrinks but doesn't close;
* **catalog-level branches** (Nessie, lakeFS) or the multi-table commit
  endpoint: the whole run appears at once.

Polaris (checked Nov 2026): per-table branches only; catalog-level
branching is a feature request (apache/polaris#3469, Jan 2026). It accepts
multi-table commits, but runs each table through its own commit, and a Nov
2025 dev-list thread doesn't settle whether the whole request is
all-or-nothing: verify against the code before relying on it.

Also gives: a failed run leaves only an abandoned branch; and development
environments (a changed model runs on a branch, promotion is a
fast-forward, not a rebuild; SQLMesh's "virtual environments"), which ties
into "Model changes without full refreshes".

What does *not* need to be published with the models: stats about source
files (see "Per-file stats"). They describe immutable files, keyed by path:
a row for a file no snapshot contains yet is never looked up, a missing row
means reading the file, a duplicate is harmless. Publish them eagerly, in
their own commits.

## State advance on maintenance-only skips

Accepted gap from stage 1.1: compaction followed by snapshot expiry, with no
other change, causes one unnecessary rebuild. Planned fix: a target table
property `{"applies_to": <target snapshot id>, "inputs": {...}}`. See
`api-evolution.md`.

## Partition tracking extensions

* `bucket` partitions: the region would be "bucket(c) IN (…)", which
  pyiceberg expressions can't express. It needs either an engine-side filter
  in the Substrait plan or reading the key column of the changed files.
* String `truncate` partitions: the region is a set of prefixes (`StartsWith`).
* Position-delete files: resolve the data files they reference to get bounds.
* Sources whose metadata bounds nothing useful: read only the key column of
  the changed files.
* Window functions with `PARTITION BY` the key.
* Multiple key columns at once (a region on `(day, country)`), not just the
  single best column.

## Determinism checks

**Problem.** Append mode (2.1) and partition recompute (2.2/2.3) assume that
recomputing part of a model gives the same rows a full rebuild would. A
non-deterministic expression breaks that: `loaded_at = current_timestamp`
stamps incrementally processed rows differently from a rebuild. Today nothing
checks for it.

**What Substrait provides.** Each function implementation in an extension
YAML can declare `deterministic` and `sessionDependent`. Notes from checking
substrait-python 0.37 / substrait-extensions 0.106:

* No bundled core function sets either flag, so the defaults apply. The flags
  matter mostly for custom and engine-specific extensions.
* substrait-python parses both flags (`simple_extension_utils`), but the
  registry's `FunctionEntry` drops them. drumlin has to read them from the
  extension definitions behind the plan's extension URNs.
* `current_timestamp` / `current_date` are `execution_context_variable`
  expressions, not functions, so no flag covers them. The same goes for
  dynamic parameters. Treat both as non-deterministic.

**Plan.**

* An expression is deterministic when every function in it is
  `deterministic` and not `sessionDependent`, and it contains no context
  variables or dynamic parameters.
* Apply the check to append mode and partition recompute. A plan that fails
  falls back to `refresh`, with the offending expression named in the reason.
* Allow an explicit per-model opt-in, since "stamped at processing time" is
  often what a `loaded_at` column is meant to do. The opt-in should still be
  reported in the reasons.

## Derived keys and monotonicity

**Problem.** Partition keys must currently be bare column references. A
model grouping by `k = f(c)`, for example the month of a `day` column, is
correct to recompute partially: output rows with `k = w` depend only on input
rows with `f(c) = w`. But drumlin doesn't recognize such keys.

**Mapping a change through f.** For a changed region R on `c`:

* the target region is `f(R)`, replacing output rows with `k ∈ f(R)`;
* the source rows are the preimage `f(c) ∈ f(R)`. This is wider than R: one
  changed day means re-reading its whole month.

Requirements on f:

* **Deterministic** (see above). Enough for exact-value regions: evaluate f
  on the values, preferably with the engine itself so the semantics match.
* **Monotone in c** for range regions: `f([lo, hi]) ⊆ [f(lo), f(hi)]` (reversed
  if non-increasing). Non-strict is enough, so truncations qualify. Strict
  monotonicity implies injectivity and removes the widening.

Monotonicity alone is enough for everything else, with no inverse function:

* the preimage of an interval is an interval, so select it with an
  engine-side `FilterRel` `f(c) BETWEEN a AND b` over the `ReadRel`;
* prune source files by applying f to their stats bounds on `c`;
* derive an expression tree's direction by composition (increasing ∘
  increasing is increasing; one decreasing step flips it; constants are
  neutral).

**Monotonicity isn't in Substrait.** The scalar-function properties are
`deterministic`, `sessionDependent`, `nullability`, `variadic`, `options`
and `implementation`. The schema's `ordered` is about aggregate/window input
order, not monotonicity. This is a candidate spec proposal. A definition must
pin down:

1. per argument, with the other arguments held constant;
2. conditions on other literal arguments (`multiply(x, c)` depends on the
   sign of `c`); a first version could declare only unconditional cases;
3. dependence on function options (`overflow: SILENT` wraps and isn't
   monotone, while `SATURATE` / `ERROR` are);
4. the order per type: float NaN and `-0.0`, string byte or code-point order
   (never a collation), timestamps with time zone by instant;
5. nulls: monotone over non-null inputs, combined with the existing
   nullability handling;
6. partial functions: monotone on their domain;
7. session-dependent functions: monotone for any fixed session state;
8. conformance test cases alongside the existing per-function test cases.

Possible YAML shape, per implementation:

```yaml
monotonicity:
  - arg: x
    direction: increasing   # increasing | decreasing
    strict: true
    when:
      options: {overflow: [SATURATE, ERROR]}
```

Prior art: Calcite's `SqlOperator.getMonotonicity(binding)`, which is computed
per call so it can see literal arguments. DataFusion tracks output ordering
and interval bounds for scalar functions internally; check the current API
before citing it.

**Prototype path.** Before any spec change, read a `monotonicity` entry from
the function-level `metadata` field (free-form, per function, so keyed by
signature), or from a drumlin sidecar file, plus a curated table for the core
functions. That doubles as the reference implementation for the proposal.

**Blocked for dates today.** With substrait-python 0.37 and DataFusion 55, no
way of computing a month or year from a date runs end to end:

* `extract` and `round_temporal` build, but DataFusion's consumer rejects
  enum arguments;
* substrait-python can't resolve `extract(MONTH, date/ts)` or
  `round_calendar`;
* DataFusion's consumer doesn't implement `strftime`.

Integer keys (`floor(x / n)`, `x + c`) work, so the mechanism can be built
and tested on those first. The date gaps are candidate upstream fixes, and
the kind of thing multi-engine verification would surface.

## Range dependencies (rolling windows)

**Case.** Target date `k` depends on source dates `[k+a, k+b]`. For example, a
7-day rolling sum gives `a = −6, b = 0`. For a changed source range `[lo, hi]`:

* affected target dates: `[lo − b, hi − a]`, i.e. `[lo, hi+6]`;
* source dates to read: `[lo + a − b, hi − a + b]`, i.e. `[lo−6, hi+6]`;
* **new requirement:** filter the plan's output to the affected target dates
  before overwriting. Boundary rows computed from a partial read have
  incomplete windows. The earlier key kinds didn't need this.

Expressible as a `RANGE` window frame (value offsets). A `ROWS` frame counts
rows, so it can't be bounded from the plan. Other shapes for the same
dependency, which could be normalized to `[k+a, k+b]`: a band self-join
(`s2.d BETWEEN s1.d − 6 AND s1.d`), or fan-out to `d … d+6` followed by a group
by. Offsets compose along chains. Monotone bounds (`[month_start(k), k]`)
generalize it and tie in with the monotonicity item above. `PARTITION BY`
columns of a window stay ordinary keys.

**Blocked today:**

* substrait-python's `.over()` only accepts the bundled window functions
  (`row_number`, `lag`, …), not aggregates as windows. The low-level
  `builders.extended_expression.window_function(urn, "sum", …)` works.
* DataFusion 55 (core 55.1.0) gives **silently wrong results** for `RANGE`
  frames with integer offsets after a Substrait round trip, even its own
  producer → consumer: `[1, 11, 111, 1111]` instead of `[1, 11, 110, 1100]`,
  as if unbounded. `ROWS` and plain SQL are correct. The related
  apache/datafusion#22661 was fixed by #22664 (merged 2026-08-31, after the
  55 branch was cut on 2026-08-12). That issue is about interval offsets, and
  the consumer on `main` still turns every frame offset into a `UInt64`,
  while the SQL path converts it to the ORDER BY column's type. So the
  integer case likely remains on `main`. This comes from reading the code,
  not from running `main`. Candidate upstream issue; the repro is a
  15-line script.

## Diff before write for drumlin's own targets

When a model refreshes, diff the new result against the current target and
write only the differing rows. That's a delete of the changed rows plus an
insert, instead of an overwrite. It keeps changes small at the source, so
downstream regions stay narrow instead of relying on each consumer diffing
its input (stage 3.2.1). A zero diff has nothing to commit, so this needs the
state-advance fix (the `applies_to` table property) to record "built from
snapshot S" without a data commit. Otherwise it re-diffs every run.

## Upstream bugs found so far

* DataFusion `EXCEPT ALL` / `INTERSECT ALL` return wrong multiplicities
  (apache/datafusion#12956, #12955, open). drumlin's content diff avoids SQL
  for this, but **models using these operators get wrong results on
  DataFusion**. That's a portability-verification case.
* DataFusion Substrait consumer: integer-offset `RANGE` frames run as
  unbounded (see Range dependencies).
* DataFusion Substrait consumer: enum function arguments unsupported, and
  `strftime` unsupported (see Derived keys).
* substrait-python: `extract(MONTH, …)` / `round_calendar` don't resolve,
  `.over()` rejects aggregates as window functions, and `MIN` / `MAX` resolve
  only for numbers (not dates).
* substrait-python → DataFusion: a global aggregate (no grouping) fails to
  decode ("Expression must set rex_type"). Which side is at fault is
  unverified.
* DataFusion Substrait consumer: `ReadRel.filter` (which Substrait says must
  be applied) becomes provider scan filters, and in-memory tables don't apply
  them, so the predicate is silently lost. Plans from DataFusion's own
  optimizer contain such filters. drumlin works around it
  (`engine.explicit_read_filters`).
* DataFusion Substrait producer: extension declarations come out in a
  non-deterministic order (anchors are stable), so the same query
  serializes differently each time.
* DataFusion Substrait producer: correlated subqueries
  (`OuterReferenceColumn`) can't be produced from the unoptimized plan.
  They can from the optimized one, which decorrelates them.
* substrait-python `infer_plan_schema`: returns an empty type (no kind) for
  functions it doesn't know (`COUNT(*)` in a DataFusion plan) instead of
  failing; building a plan on that type segfaults in protobuf.

## Semi-join reduction in delta terms

In append mode (stage 3.3), each delta term reads the other reads in full,
e.g. `orders_new ⋈ Δtargets` scans every day of `orders` to match one new
`targets` day. When the term's key is bound both in the delta read and in an
other read (stage 3.2 bindings, taken per read rather than per table):

* take the distinct key values of the delta. It is read anyway, so the
  values are exact and free;
* filter each other bound read of that term to those values on its bound
  column, pushed into the Iceberg scan.

Example: two day-partitioned tables joined on day, one appended for the last
two days and the other for the last one. Term 1 reads the second table's old
snapshot for those 2 days only, and term 2 reads the first table for 1 day
only. Unlike partition recompute, where the changed days of all inputs must
be unioned, each term gets its own, tighter region.

## Completeness gating

*Built in stage 5:* `drumlin.source(as_of=...)` with snapshot- and
table-property providers, `complete_on`, has-data and as-of readiness,
pending state with release on readiness changes, never-retract, and as-of
propagation. *Stage 5.1:* as-of found without `sources=`, from the
table's `drumlin.as-of-source` property or the `drumlin.as-of` convention. Still open from the design below: `ready.custom(fn)`;
`plan()` predicting held values (it only knows them after computing);
the type-2 consistency check on the as-of; and an
explicit `ready=` override for inputs bound to the key.

**Goal.** Don't write output for a key value (typically a day) until every
input that feeds it is ready for it. That avoids publishing incomplete days,
and avoids computing a day twice: once against stale inputs, again when they
catch up. Example: `orders LEFT JOIN targets`, where a day must wait for
`targets` even though a left join would happily NULL-pad it.

**API (agreed shape).**

```python
project = drumlin.Project(catalog, models, sources=[
    drumlin.source("raw.customers", as_of=drumlin.as_of.snapshot_property("as-of")),
    drumlin.source("raw.targets",   ready=drumlin.ready.watermark("loaded_through")),
])

@drumlin.model("mart.daily_by_segment", complete_on="day")
def daily_by_segment(table): ...
```

* `complete_on` names an output key. It's a compile error if it isn't one
  (stage 3.2 bindings).
* **Inputs bound to the key** are ready for value `v` by their `ready` rule:
  * `has_data()` (default): rows with `c = v` exist. Exact and cheap from
    identity partitions; otherwise a small key-column query. Stats can't
    prove a value exists.
  * `watermark(property)`: a loader-set table property, the honest "complete
    through" signal;
  * `custom(fn)`: `fn(table, values) -> ready values`.
* **Inputs not bound to the key** (dateless dimensions) are ready for `v` when
  their **as-of** is `≥ v`. Sources of as-of, best first: a snapshot summary
  property written by the loader; a constant column, read from stats; a
  table property; the commit time minus a declared lag.
* Models propagate as-of: a model's output is as of the least fresh of its
  unbound inputs, recorded as `drumlin.as-of` in its snapshot summaries, so
  downstream gating works without declarations.

**Semantics.** Dimensions stay **type 1**: the current version is used, and
there are no point-in-time joins or history tables. Gating only decides
*when* a key value is processed, never *which version* of an input it sees.
Dimension changes affect existing output exactly as without gating (3.2 /
3.2.1).

**Execution.**

* Region to write = changed region ∪ newly released values, intersected
  with the ready values. Held-back rows are cut by the output filter (3.2).
* **Readiness is state.** Record pending values (or the ready frontier) in
  the snapshot summary. A frontier move is a change whose region is the
  released values, even with no data change: an identical reload with a
  newer as-of must still release the held-back day, although the content
  diff (3.2.1) calls the data unchanged.
* Held-back values are invisible in the target, and listed by `plan()` /
  `run()`, e.g. `holding 2026-01-05: raw.customers is as of 2026-01-04`.
* Append mode only applies when every appended row's key is ready; released
  values are written via partition recompute (rows held back from a delta
  are not in later deltas).

### Type-2 sources

*Built in stage 4.1, for copy-on-write writers:* range bindings from band
joins, the file-level changed-row diff, and validity-timeline regions. The
rest of this section (as-of, gating, filling open ends, source declarations)
is still open. Further type-2 work:

* ~~DV / merge-on-read reader~~: built in stage 4.2 (position deletes and
  deletion vectors; equality deletes still fall back).
* **`batch_column=` option:** detect changed rows from the loader's batch
  stamp plus the type-2 invariant (loads only close open rows and append
  versions), without reading old files; conservative about which columns
  changed.
* **Conjunctive multi-key regions** (`cid = 3 AND day >= Jan 6`), so
  recomputes of enriched-fact models read one customer's rows, not all open
  rows.
* **Signed deltas for linear aggregates:** see "Incremental aggregation"
  below (e.g. `facts(cid = 3, day >= Jan 6) ⋈ ΔD` with ±1 weights).

The same as-of covers type-2 (validity-range) tables. A NULL `valid_to`
means "still valid as of the last load", so an open row's interval is
really `[valid_from, as_of]`. Closed rows are settled history; only open
rows are uncertain, and only beyond the as-of.

* **Gating is unchanged:** a fact on day `v` joined on
  `valid_from ≤ v < valid_to` can only be wrong through an open row closed
  later, which only affects days after the as-of. So day `v` is ready iff
  `as_of ≥ v`, the same rule as for type-1.
* **Bounded change regions:** a change to a type-2 row (an open row closed
  at Jan 10, a new open row from Jan 10) affects the output days in the
  changed rows' validity ranges. The as-of turns the open end into a finite
  bound: `[Jan 10, as_of]`. This is the range-dependency case above
  (`day BETWEEN valid_from AND valid_to`), made finite.
* **Source declaration** must pin down: the validity columns; the open-end
  marker (NULL or a sentinel like `9999-12-31`); whether `valid_to` is
  inclusive or exclusive, since a mistake shifts regions by a day; and a
  consistency check (no `valid_from` / `valid_to` after the as-of, otherwise
  refuse to gate on it).

```python
drumlin.source("raw.customers_history",
               validity=("valid_from", "valid_to"), open_end=None, valid_to="exclusive",
               as_of=drumlin.as_of.snapshot_property("as-of"))
```

*Built in stage 6.2* (table property `drumlin.open-end` and
`source(fill_open_end=...)`). Not built: drumlin's own history targets
setting `drumlin.open-end` on themselves automatically.

**Filling open ends with the as-of.** Opt-in per source
(`fill_open_end=True`): drumlin replaces open `valid_to`s (NULL or the
declared sentinel) with the as-of, or as-of + 1 for exclusive `valid_to`,
when reading the input. Models can then write the plain
`day BETWEEN valid_from AND valid_to` with no NULL handling, and the
analysis sees a plain range dependency. Rules:

1. **Fill at read time, outside the fingerprinted plan.** It's an Arrow
   `fill_null` before execution; with engine-native reads, a projection
   injected over the `ReadRel` at execution time. The as-of is part of the
   input's recorded state. An as-of move is an input change with region
   `(old as-of, new as-of]` on the bound key, and the plan fingerprint
   doesn't change.
2. **Filled columns must not reach the output** (checked with the key
   analysis' origins at compile time). Otherwise every open row's output
   churns daily and downstream sees fake closed intervals. Models expose
   currency as a derived flag or as the as-of instead.
3. **Gating still applies.** A fact after the as-of finds no validity row:
   NULL-padded under a left join, silently dropped under an inner join.
   `complete_on` holds those days.

Days at or before the old as-of are provably unaffected by an as-of move (an
open row matched them before and still does), so the only region an as-of
move creates is the released days. The fill and gating describe the same
event. The content diff compares filled values, so an identical reload with a
newer as-of shows exactly that region instead of "unchanged".

## Type-2 targets: next steps

Built in stage 6 (`history=drumlin.scd2.snapshots/intervals`, `IcebergWriter`,
`SparkWriter`). Open:

* **Incremental snapshots.** The snapshots form computes in full. With a
  `step` (6.1), a key's versions depend only on its own rows plus the latest
  date, so while the latest date doesn't move, changed keys could be
  recomputed alone (the key-region machinery). A new latest date can still
  close any key that's missing from it.
* **Large touched-key sets.** `SparkWriter` restricts `NOT MATCHED BY SOURCE`
  with a literal `IN (...)` list. For many keys, use a key-table join.
* ~~Version comparison in the engine~~: done in 6.1 (Substrait plan on
  DataFusion; Arrow-join diff). The content diff's multiset count is still
  Python, bounded by `content_diff_max_rows`; it could move to the engine the
  same way (count per distinct row, null-safe join; not `EXCEPT ALL`).
* **Combining with `complete_on`** (a gated history model).
* **Composite keys** (`key=("tenant", "id")`).
* **Snapshot properties from DuckDB.** If DuckDB gains commit properties, a
  `DuckDBWriter` (REST catalogs) is a lighter alternative to Spark.

## Incremental aggregation: signed deltas and window shifts

*Signed deltas built in stage 9* (single-level SUM / COUNT / AVG over
select-project-join-union plans, state in a hidden table, cost-guarded);
next steps in "Signed deltas: next steps" below. The window shift isn't
built.

**Why.** In the TPC-H runs (`benchmarks/tpch`), most queries are aggregates
over the whole history with no key a change can be narrowed by, so every
refresh cycle recomputes them in full, whether the change is spread across
history (RF1/RF2) or confined to new days. Recompute strategies can't help
there; maintaining the aggregate can.

### Signed deltas

Every changed input row carries a sign: +1 added, −1 removed (an update is
both). drumlin already produces these: the content diff and the
deletion-vector reader yield exactly "rows removed" and "rows added".

1. Carry a sign column through the delta-rule terms (filters, projections,
   inner joins, UNION ALL; stage 3.3). Join terms multiply their sides'
   signs. This generalizes 3.3 from appends to any change.
2. Aggregate the signed delta per group: `SUM(sign × x)`, `COUNT` as
   `SUM(sign)`. `AVG` is kept as hidden `SUM` / `COUNT` columns and divided
   on write.
3. Merge into the target by group key: add the deltas, insert new groups,
   and delete groups whose count reaches 0. That's a row-level update; the
   Spark `MERGE` writer (stage 6) fits.
4. `MIN` / `MAX` / `COUNT DISTINCT` aren't invertible. Groups touched by a −1
   fall back to recomputing just those groups (partition machinery); inserts
   alone can still be merged with `MIN` / `MAX`.

Cost: proportional to the changed rows, wherever in history they land.
TPC-H Q1, Q6, Q12, Q14 and Q19 become incremental as soon as single-table
aggregates do, and more once joins carry signs. (This is incremental view
maintenance; DBSP calls the signed collections Z-sets.)

### Window shifts (rolling aggregates over the as-of)

For a rolling `SUM` / `COUNT` keyed by the as-of date (e.g. trailing 7-day
revenue, one row per day), a new as-of `D+1` produces a new row. Instead
of recomputing it from its window (reading `window` days of input), derive
it from the previous output row:

    row(D+1) = row(D) + day(D+1) − day(D+1−window)

That's sound for the same reason signed deltas are: the difference between
consecutive rows is a delta computed from inputs only, and the stored
output is its running total. What's new is that the base is the
**neighboring** row along the time key, not the row itself. drumlin would
derive this strategy from the plan: `SUM` / `COUNT` (and `AVG` via both) over
a `RANGE` window, or the equivalent fan-out-and-group, on the as-of/date
key. It pays off for long windows (e.g. 365 days); for short ones, reading
the window is cheap.

It needs the signed-delta half for corrections: a late change to day `X`
alters rows `X … X+window−1` that are already stored, which absorb a
fanned-out signed delta. Changes to days after the as-of are held (gating)
until the as-of reaches them.

| event | maintenance |
|---|---|
| as-of moves to `D+1` | new row via the shift |
| correction to day `X` ≤ as-of | fan-out signed delta into rows `X … min(X+window−1, as-of)` |
| change to a day after the as-of | held; picked up when the as-of reaches it |

Out of scope unless windows are long *and* hot: pre-accumulating partial
sums for unreleased days (each source day adds to all `window` rows it
belongs to, so a released row is already complete). It reads only the new
day, but needs hidden state for unreleased rows.

Not maintainable this way: `ROWS` frames (one insert shifts every later
frame), and windows relative to `current_date` rather than the as-of (the
result changes with no input change to detect).

Order: signed deltas first (corrections need them anyway, and they cover
most of TPC-H), then the window shift.

## Signed deltas: next steps

The first version (stage 9) keeps each maintained aggregate's partial state
(`__n`, and per measure `c_j` / `s_j`) in a hidden table
`<model>__drumlin_state`, and every run rewrites the whole state and the
whole output.

### Narrow the full reads of delta terms (semi-join reduction)

The biggest gap in the TPC-H runs: where two joined inputs both changed,
`Δorders ⋈ lineitem_old` reads all of lineitem, so the cost guard falls back
to recomputing (Q3, Q5, Q7–Q10, Q12). Filter each full read by the delta's
join keys (`l_orderkey IN (keys of Δorders)`), pruned by file stats where
the keys cluster. See "Semi-join reduction in delta terms" above; signed
deltas make it the deciding factor. Per-file key filters ("Per-file stats")
make the pruning work for scattered keys, and a declared many-to-one
relationship can drop the term altogether ("Declared keys and
relationships").

### Cheaper fixed costs

At local sf 0.1–1, maintained runs read ~10% of the files but take as long
as a recompute: the content diff builds Python rows, and the state is a
second commit. An Arrow-native diff, and committing state and target
together (below), are what make the reduction in reads show up as time.

### Merge only the touched groups

The real cost of v1: each run rewrites the whole state and the whole output,
O(groups). Trivial for Q1 (4 groups), wasteful for "revenue per order"
(millions rewritten to change a few). Instead: the distinct keys of the
signed delta are the touched groups; read only their state rows, merge,
and replace just those keys in the state and in the output (delete + add,
both tables partitioned alike so the deletes stay file-local). Cost becomes
O(changed rows + touched groups).

### The target as its own state, where the plan allows

A separate state table is needed when the target can't hold the state:

* the target doesn't have every group: `HAVING` drops groups whose state
  must still be tracked, and `ORDER BY ... LIMIT n` keeps n of them;
* it holds finished values: `AVG` needs its sum and count;
  `100 * sum(a) / sum(b)` can't be updated even though the sums could;
* Iceberg has no hidden columns: adding state columns changes the schema
  users query.

When the plan above the aggregate only renames or reorders columns, and
every state column is already an output (`SUM(x)` with `COUNT(*)`; a
nullable `SUM` also needs `COUNT(x)` to tell an all-NULL group from 0),
the target *is* the state: update it directly, one table, one commit.
Common shapes (daily revenue, counts per key) qualify.

### One commit for state and target

Otherwise keep the state table, but commit it and the target in one
multi-table transaction where the catalog supports it (the REST catalog's
multi-table commit endpoint), instead of detecting a half-done run by
comparing recorded inputs. Shares the mechanism with "Cross-model atomic
publish".

Without multi-table commits: attach the state to the target's own commit,
as a Puffin statistics file referencing the new snapshot (Iceberg's
`statistics` metadata; large state as blobs) or, for small markers, snapshot
summary properties. Works with any catalog; needs a check that pyiceberg can
set statistics in the same transaction as the data change.

Longer term: one table holding the state columns, with a view exposing the
query's columns (needs catalog view support; pyiceberg's SQL catalog has
none).

### Share state between measures

`sum(x)`, `avg(x)` and `count(x)` in one query each get their own `c_j` /
`s_j` today; deduplicate by argument expression so they share one count
and sum. `COUNT(*)` is `__n`.

### COUNT(DISTINCT), MIN and MAX: per-value counts, then bitmaps

A bitmap per group isn't invertible (a delete can't clear a bit another
row may share), so for changes with deletes store a count per value:
state `(group, value) -> rows`, and `COUNT(DISTINCT v)` = values with a
count above 0. That's a nested aggregate, which is what DataFusion's
optimizer already rewrites `COUNT(DISTINCT)` into; maintain the
*innermost* aggregate by signed deltas and finish the ones above it from
the state. The same multiset makes `MIN` / `MAX` maintainable under deletes.

Later, opt-in: Roaring bitmaps per group for append-only, high-cardinality
inputs (a few MB per day instead of millions of state rows; they roll up
exactly by OR). Integers only (or dictionary-encoded), no bitmap type in
Substrait / Iceberg / DataFusion: a binary column and a custom aggregate,
likely in Rust. HLL sketches are the approximate variant.

## Narrowing through joins, windows and cascades

From the TPC-H runs: 19 of 22 queries refresh in full under the spec
refresh. Besides aggregates (signed deltas, above), three causes:

### Translating a changed region through a join

"No key is bound in every changed input": Q4 groups by `o_orderpriority`
(a column of `orders`); a change to `lineitem` is confined to some
`l_orderkey` values, but which priorities that touches isn't known without
the join. The same for a dimension update in `fact ⋈ dim GROUP BY day`:
"customer 42 changed" doesn't say which days.

Translate instead of giving up: the changed input's region on its *join*
key (`l_orderkey ∈ {...}`, from the content diff or stats) is looked up in
the other side to get the region on the output key:

    SELECT DISTINCT o_orderpriority FROM orders WHERE o_orderkey IN (...changed...)

A small semi-join, not a recompute; the result is an ordinary key region,
and the rest (partition recompute) is unchanged. Chains of joins translate
step by step along the equi-join path from the changed input to an input
the key is bound in. The lookup must read the other side at the *old and
new* snapshots if it changed too (a row moving between keys touches both).
Covers Q4, Q5, Q9, Q10, Q12, Q15, Q20, Q21 and most fact-to-dimension models.

### Window functions keep their PARTITION BY keys

The key tracer drops every binding at a window function. A window
`PARTITION BY k` computes each row only from rows with the same `k`, so `k`
stays bound exactly as through a `GROUP BY k`. Cheap: a tracer rule.
(`ORDER BY` within the partition doesn't matter for this; the frame never
crosses partitions.)

### Cascades narrowed by the upstream's actual change

A model downstream of one that refreshes in full refreshes in full too,
even if the upstream's output barely changed (often it didn't change at
all). drumlin can diff the upstream's new output against its previous
snapshot (the content diff, on the columns the downstream reads) and pass
the downstream that region instead. It turns "upstream rebuilt" into
"upstream changed in these keys" (or "didn't change": skip). Pairs with
"Diff before write" above.

## OpenLineage integration

drumlin knows more than a SQL parser can: the plan says exactly which input
columns each output column comes from, and every run is pinned to Iceberg
snapshots. Emit OpenLineage run events (START / COMPLETE / FAIL) per model run:

* **datasets:** inputs and output as Iceberg tables (namespace = the
  catalog), with schema facets, and **dataset versions** = the snapshot ids
  read and written;
* **column lineage facet** from the plan: `output_origins` already gives
  direct passthroughs. Extend it to every input column an output expression
  references, and classify by OpenLineage's transformation types (IDENTITY /
  TRANSFORMATION / AGGREGATION for direct; FILTER / JOIN / GROUP_BY for
  indirect, from filters, join conditions and grouping keys; `used_columns`
  covers the latter);
* **a drumlin run facet:** the action kind, the region recomputed, files
  read / total, held values, and the reasons.

Transport via the `openlineage-python` client (HTTP, console, file).
Marquez or any OpenLineage backend then gets plan-exact column lineage, and
Airflow's OpenLineage provider would link it to the task running drumlin.

## Airflow integration

drumlin decides per model whether anything needs doing, so orchestration
only has to call it. Options, from coarse to fine:

1. **One operator:** `DrumlinRunOperator(project=..., select=...)`, a task
   that runs a project or a selection of models. Needs a stable entry point
   (`drumlin run --project ... --select ...`, and `Project.run(select=...)`).
2. **One task per model, generated from drumlin's DAG** (as Cosmos does for
   dbt): per-model retries, parallelism and visibility. Each task runs one
   model, and a model with nothing to do is a cheap skip.
3. **Data-aware scheduling:** each Iceberg table is an Airflow Dataset/Asset.
   Model tasks consume their inputs' assets and produce their targets'. The
   as-of (gating) can travel as asset-event metadata, so a model triggers
   when its inputs are *ready*, not just updated.

Pairs with OpenLineage: Airflow's OpenLineage provider would pick up
drumlin's events for the task.

## Model changes without full refreshes

Today any change of a model's fingerprint is a full refresh. Finer, by
comparing the old and new plans (this needs the old plan stored, e.g. under
the table's metadata location keyed by fingerprint, not just its hash):

* **Column-level impact:** compare the expression computing each output
  column. Columns whose expression and inputs are unchanged are unchanged.
  Downstream models that use only unchanged columns (`used_columns`) don't
  need anything, even if this one does.
* **Added output columns** (non-breaking): existing columns stay; only the
  new one needs computing. Iceberg still rewrites files to fill it, but
  downstream models that don't read it are unaffected.
* **Predicate changes on a key** (e.g. `day >= X` becoming `day >= Y`): only
  the symmetric difference of the two predicates' regions on that key
  changes, so recompute just that region.
* **Forward-only changes** (opt-in, e.g. `@model(..., on_change="forward")`):
  the new logic applies to regions recomputed from now on, history is kept,
  and an explicit backfill command restates chosen regions.

## Source columns added (and refilled) without changing existing data

Confirmed today: adding a column a model never reads makes it **fully
refresh**, DataFrame and SQL models alike, because the plan embeds the
input's full schema and the fingerprint changes. Two parts:

* **Schema:** fingerprint only what the plan depends on: each read's
  columns that are used (`used_columns`), not its full base schema. Iceberg
  appends new columns at the end, so existing field indices don't move.
  Then an unused new column is no change at all.
* **Data rewrite** (the column backfilled by rewriting every file, other
  values identical): drumlin can't tell from metadata that the other columns
  are unchanged. The content diff on used columns proves it, but reads every
  rewritten file twice (fine for small tables, costly for large).

### Declared changed columns: a generalization of `replace`

Iceberg already has one declaration of this kind: a `replace` snapshot
(compaction) says *no field of any row changed*, and drumlin skips it
without reading. A changed-columns declaration says *only fields F of
existing rows changed*; `replace` is the case F = {}. drumlin would skip a
model whose used columns (by field id) don't intersect F, read nothing.

Semantics it must carry:

* **no rows added or removed**, only values of F in existing rows. Without
  that, a merge-on-read UPDATE (deleted positions + rewritten rows) is
  indistinguishable from real deletes and inserts;
* **field ids, not names**, so it survives renames;
* **a superset is fine** (a column listed but unchanged costs only an
  unneeded recompute), an omission is not.

Which writes can declare it:

| write | F |
|---|---|
| `UPDATE ... SET a = ..., b = ...` | {a, b} |
| `MERGE` with only `WHEN MATCHED THEN UPDATE` clauses | union of assigned columns |
| full-table backfill of a new column | {the new column} |
| `MERGE` with `INSERT` / `DELETE`, `INSERT`, `DELETE` | not applicable: rows come and go |

The engine running the statement knows F trivially; nothing records it today.

**Status in Iceberg (checked Nov 2026):** no proposal declares changed
columns in a snapshot. Adjacent: the V4 *column updates* proposal
(apache/iceberg#15146, spec PR #16425, both open) writes partial updates as
**column files** aligned with a data file, each listing its `field_ids` in
the manifest, and sets `_last_updated_sequence_number` for rows that
changed. Once it lands, a column-update commit states its changed fields
structurally (a superset: unchanged values are still written), and drumlin
can skip on it with no convention.

Plan:

1. **Now (v2 / v3):** a snapshot summary convention,
   `drumlin.updated-field-ids = 7,9` (with an operation of `overwrite` and
   no added or removed rows otherwise). Free-form summary keys are ignored by
   other readers, so it's backward compatible. Writers set it explicitly;
   from Spark via `spark.sql.iceberg.snapshot-property.drumlin.updated-field-ids`.
   Trusted like the as-of: explicit writer metadata drumlin can't verify.
   Optionally, verify by sampling with the content diff.
2. **V4:** read column files' `field_ids` from the manifests; skip models
   that don't use any of them; no convention needed.
3. **Upstream:** propose standardizing the summary key for v2 / v3 on the
   Iceberg dev list, as the snapshot-level counterpart of V4 column files,
   so engines (Spark UPDATE / MERGE) set it themselves.

Not enough on its own: v3 row lineage keeps `_row_id` across a merge-on-read
UPDATE, so changed rows can be paired, but it says which *rows* changed, not
which columns. The content diff already handles that case cheaply (few
changed rows); the expensive case is the copy-on-write full rewrite, which
is what the declaration (or V4 column files) is for.

## Per-file stats

Iceberg data files are immutable and a snapshot is a set of files, so stats
computed for a file stay valid in every snapshot that contains it, and
snapshot-level figures are roll-ups over files (for mergeable stats:
counts, sketches, Bloom filters). Only files drumlin hasn't seen need
computing, usually for free: while reading appended files for a delta, or
while writing a model's files.

What `drumlin plan` would use them for, by impact:

1. **Key sets / Bloom filters on join keys.** Semi-join reduction: which
   files of `lineitem` hold the changed `o_orderkey` values. Min/max bounds
   don't help for scattered keys (every file's range overlaps). Also turns
   the cost guard's `files_read` from a worst case into the real count,
   before running anything.
2. **Row fingerprints** (sorted key + row hash). A copy-on-write rewrite is
   diffed against the old file's fingerprints, reading only the new file:
   what blocks maintaining anything under the TPC-H spec refresh. Per-column
   hashes would infer changed columns without the writer declaring them
   (see "Declared changed columns"). Prefer v3 row lineage
   (`_row_id`, `_last_updated_sequence_number`) where writers support it.
3. **Distinct-count sketches (HLL / theta) on grouping keys**: how many groups
   a delta touches vs. the total, to choose "merge only the touched groups"
   over rewriting the state; theta sketches intersect, so the overlap with
   stored groups can be estimated too.
4. **Row and distinct counts as a cost model**: estimate delta-term output
   rows, not just files read; the guard becomes a cost comparison.
5. **Value sets for low-cardinality columns**: narrowing where neither
   partitions nor min/max can.

Storage: a hidden table next to the source, like `__drumlin_state`:
`<source>__drumlin_file_stats (file_path, field_id, kind, blob)`, filled
lazily, rows for files no snapshot references dropped. Alternatives: Puffin
files in the source's metadata (Iceberg-native; custom blob types allowed;
but writes to a table drumlin may not own, and per snapshot, not per file);
Parquet Bloom filters inside files drumlin writes (nearly free, used by
DataFusion on read).

Prior art: Hudi's metadata table (column stats, Bloom index, record-level
index: key → file) is the closest; Microsoft Hyperspace's data-skipping
indexes (per-file sketches in a side store); Paimon file indexes; Iceberg
Puffin theta sketches (Trino `ANALYZE`) and partition statistics; Delta's
per-file stats and row tracking; Databricks Enzyme (cost-based choice
between incremental techniques and recompute); Snowflake's search
optimization service.

First step: the hidden table holding item 1 only, feeding semi-join
reduction. Row fingerprints next.

## Declared keys and relationships (Apache Ossie)

Apache Ossie (incubating; formerly Open Semantic Interchange, spec
0.3.0.dev0, draft) declares datasets with `primary_key` / `unique_keys`,
fields with `dimension.is_time`, `relationships` (`from` = many side, `to` =
one side, `from_columns` / `to_columns`) and metrics as SQL. No stats,
freshness, partitioning, grain, aggregation type or additivity.

What drumlin can do with it:

* **Skip join delta terms.** With `lineitem → orders` many-to-one and the
  foreign key holding, newly appended orders with new keys can't match any
  existing lineitem: `Δorders ⋈ lineitem_old` is empty. That term is the
  full scan behind the 103–106% reads in the TPC-H pipeline runs; when new
  facts arrive with their new parents, the join queries become maintainable
  with no stats. Increasing keys make the check nearly free (every new
  `o_orderkey` above the old lineitem files' max bound).
* **Bound delta sizes.** A unique key on the one side: a many-to-one join
  adds at most one output row per changed fact row; the cost guard's
  estimate becomes exact.
* **Pair diff rows.** A primary key pairs a removed and an added row into an
  update, showing which columns changed.
* **Choose stats** (below).

Declared isn't enforced: Ossie doesn't say a relationship holds. A wrong
declaration silently gives wrong output if drumlin trusts it, so verify
cheaply (the bounds check, or a semi-join on the changed keys only) or
report the assumption as unverified in `drumlin plan`. Iceberg's
`identifier-field-ids` already give a primary key without Ossie; what Ossie
adds is relationships.

Plan: keys and relationships in drumlin's own model config, verified as
above; imported from an Ossie file when present, so the dependency stays
optional while the spec is a draft.

### Choosing which stats to collect

| Declared | Per-file stat | Used for |
|---|---|---|
| relationship columns, many side | Bloom filter / key list | semi-join reduction |
| relationship columns, one side | min/max (free), key list if keys aren't increasing | proving new parent keys are new |
| `primary_key` / `unique_keys` | row fingerprints | copy-on-write diffs, update pairing |
| group-by dimensions | distinct-count sketch | touched-groups estimate |
| low-cardinality dimensions | value set | narrowing |
| `is_time` dimensions | min/max, ordering check | open-end and completeness column |
| aggregated columns | row / null counts (mostly in manifests) | cost estimates |

drumlin's compiled plans are the stronger evidence (what models actually
join, group and filter on) but only cover existing models; Ossie adds keys
and relationships no model uses yet, and how BI / AI tools query. Order:
columns the plans use always; Ossie-only columns once a model uses them, or
ahead of time if opted in. The declaration also picks the stat kind (a
relationship column gets a key filter; a grouping-only column a sketch).
Adding a column later means a one-off background backfill over existing
files.

## Per-file partial aggregates

Beyond stats: per data file, its rows grouped by some dimensions, with SUM,
COUNT, MIN/MAX and sketches per group. Immutable like the file; a
snapshot's aggregate is the merge of its files' summaries.

* **Removed files cost nothing to read**: a copy-on-write rewrite drops the
  old file's summary and reads only the new file. Makes aggregates
  maintainable under the TPC-H spec refresh without row fingerprints.
* **MIN / MAX / COUNT(DISTINCT) become maintainable**: no inversion needed,
  re-merge the current files' summaries (per-file max, per-file sketch).
* **Some models need no data reads**: grouping keys a subset of the
  summary's dimensions, mergeable measures, filters only on those
  dimensions.

Practicalities:

* **Dimension choice.** A full cube is 2ⁿ groupings; store a few fine ones
  and roll up coarser ones at query time (greedy view selection over the
  lattice, as in Calcite lattices). Candidates from Ossie dimensions and
  the plans' group-bys.
* **Joins.** For a many-to-one join on a unique key (Ossie relationships),
  aggregate the fact table by its foreign key first and join the dimension
  after: summaries need only the fact's foreign-key columns, and dimension
  changes don't touch them.
* **Size.** Groups ≈ rows means no saving; measure the ratio per file and
  stop collecting where it's poor.
* **Merge-on-read deletes.** A file with delete files no longer matches its
  summary: subtract the deleted rows (invertible measures only) or
  recompute the summary.
* **Many small files.** LSM-style: per-file summaries for recent, changing
  files, compacted into one merged state (today's `__drumlin_state`) for
  the stable rest.

Prior art: ClickHouse projections (per immutable part, merged with parts,
used by the optimizer automatically) is the closest; Pinot's star-tree
index (per-segment partial cube); Druid ingestion rollup; Kylin cube
segments; StarRocks / Doris rollups and async materialized views with
query rewrite; Calcite lattices and materialized-view rewriting (on
relational algebra, so they map onto Substrait); Cube.dev pre-aggregations
partitioned by time.

First step: per-file summaries for one model's aggregate, dimensions from
its plan, used for create and refresh: close to the signed-delta code, and
covers copy-on-write sources and MIN / MAX. Rewriting other models onto
summaries, and Ossie-driven dimension choice, later.
