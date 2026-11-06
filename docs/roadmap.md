# Roadmap: needed features

Features that are known to be needed but not scheduled into a stage yet.
Stage work lives in `api-evolution.md`.

## Engine-native Iceberg reads and writes

**Today.** Execution and Iceberg I/O are separate. pyiceberg reads each input
into an Arrow table in Python memory (`Project._materialize`).
`DataFusionEngine.execute` registers those as in-memory batches and runs the
Substrait plan. The result is collected into one Arrow table, and pyiceberg
writes and commits it. Every byte passes through Python, and everything is
materialized in memory at once.

**Wanted.** The engine reads from and writes to Iceberg itself, streaming,
with its own scan planning and predicate pushdown. drumlin still decides
*what* to read and *what* to replace.

**Reads.** pyiceberg tables expose `__datafusion_table_provider__`, which
returns an iceberg-rust table provider through `pyiceberg-core`, so
`ctx.register_table(name, iceberg_table)` should work. Not tried yet.
pyiceberg's `datafusion` extra pins `datafusion<54`, and drumlin is on 55. The
provider goes over the FFI, so a version mismatch may not load. Requirements
the native read must meet:

* **Pinned snapshot.** Reads must happen at the snapshot id recorded in the
  state, not "current at execution time".
* **Partition filters.** Rather than pre-filtering in pyiceberg, inject the
  partition predicate into the Substrait plan as a `FilterRel` over the
  `ReadRel`, and let the engine push it down. This is engine-agnostic.
* **Append deltas.** Stage 2.1 reads only the files added in a snapshot range.
  A native provider would need to accept an explicit file list or a snapshot
  range. Until it does, append mode can keep using pyiceberg.

**Writes.** The constraint is drumlin's state: every commit must carry the
`drumlin.*` snapshot summary properties, and partition replacement needs
overwrite-with-filter semantics. Engine writers are unlikely to offer both. The
likely split:

* The engine writes **data files only** (Parquet, laid out by the target's
  partition spec).
* drumlin **commits** them through pyiceberg: an append, or files-removed plus
  files-added for a partition overwrite, with the state in the snapshot
  summary.

That keeps commits, and therefore state, in one place regardless of engine.

**API impact.** `Engine.execute(plan, inputs: dict[str, pa.Table])` becomes
something like `execute(plan, inputs: dict[str, ScanSpec]) -> WriteResult`.
`ScanSpec` carries the table, snapshot range and filter. `WriteResult` is
either Arrow or a list of written data files. This refactor also helps
multi-engine support, since each engine declares which `ScanSpec`s it can
read natively and drumlin falls back to Arrow for the rest.

## Parallel execution of independent models

`run()` builds models one at a time in dependency order. Models whose
upstreams are all done could run concurrently, in waves. Only the run loop
changes; decisions are already made per model from Iceberg state.

## Cross-model atomic publish

Between steps of a run, readers can see an updated model next to a stale one
downstream. Options: multi-table commits (the Iceberg REST spec has a
transactions endpoint, and some catalogs implement it; pyiceberg support
unverified), or writing to a branch per model and publishing them together.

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
