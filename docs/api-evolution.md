# drumlin API evolution

A running log of how the API changes as features land. Each stage lists what a
user writes, what drumlin does with it, and what the stage deliberately leaves
out.

---

## Stage 1: single-input models, full refresh

### Writing a model

A model is a Python function that receives a table resolver and returns a
`substrait.dataframe` DataFrame (or a raw Substrait `Plan`). The decorator names
the Iceberg table the model materializes into.

```python
import substrait.dataframe as sub
import drumlin

@drumlin.model("mart.big_orders")
def big_orders(table):
    return (
        table("raw.orders")
        .filter(sub.col("amount") > 100.0)
        .select("id", "country", "amount")
    )

@drumlin.model("mart.revenue_by_country")
def revenue_by_country(table):
    return (
        table("mart.big_orders")
        .group_by("country")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )
```

`table(name)` is not `ref()`. All it does is supply a schema: from the Iceberg
catalog for sources, or from the upstream model's inferred output schema for
models. Dependencies come from the `ReadRel`s in the compiled plan.

### Running a project

```python
project = drumlin.Project(catalog, [big_orders, revenue_by_country])

project.compile()   # {name: CompiledModel(plan, fingerprint, inputs, schema)}, in dependency order
project.plan()      # [Action], what run() would do and why; changes nothing
project.run()       # [Action], executes on DataFusion and writes to Iceberg
```

```
== plan after appending to raw.orders
   refresh  mart.big_orders              raw.orders changed (snapshot 6520… -> 7538…)
   refresh  mart.revenue_by_country      upstream mart.big_orders will be rebuilt
```

### How change detection works

* **Code changes.** The fingerprint is a hash of the Substrait plan with the
  producer version removed. Rewriting a model's Python so that it produces the
  same plan is not a change. Changing a predicate or an aggregate is.
* **Data changes.** An input counts as changed when its Iceberg snapshot id
  differs from the one recorded at the last build, and at least one snapshot
  in between isn't a maintenance snapshot (see below).
* **State.** No separate state store. Each write records
  `drumlin.fingerprint` and `drumlin.inputs` (input → snapshot id) in the
  summary of the Iceberg snapshot it creates, so the state commits atomically
  with the data and can be read straight off the table. Inputs are scanned at
  the pinned snapshot id, so the recorded state matches what was actually read.
* **Unit of recompute.** The whole model. A refresh is an Iceberg `overwrite`.

### Maintenance snapshots (stage 1.1)

Compaction, file rewrites and manifest rewrites commit Iceberg snapshots with
operation `replace`, which by spec don't change the table's data. drumlin walks
the ancestry from the current snapshot back to the recorded one:

| History since last build | Result |
|---|---|
| only `replace` snapshots | skip, noted as `up to date (raw.orders: 1 maintenance snapshot(s) ignored)` |
| any `append` / `overwrite` / `delete` | refresh: `raw.orders changed: 1 new snapshot(s) (append), a -> b` |
| recorded snapshot not an ancestor | refresh: rollback, table recreated, or history expired |

Known gap (accepted for now): a skip doesn't advance the recorded snapshot,
because state lives only on target snapshots and a skip writes none. If a
source is compacted and the old snapshots are then expired before anything
else changes, the recorded snapshot drops out of the history and the next run
does one unnecessary rebuild.

If that cost becomes real, the planned fix is a target table property that
names the snapshot it extends, `{"applies_to": <target snapshot id>, "inputs":
{...}}`, used only while the target's current snapshot is that id. The
snapshot summary stays authoritative, and a target rollback deactivates the
property automatically.

### Deliberate limits

* Exactly one input table per model (a self-join counts as one). Anything else
  raises `CompileError`.
* If a model's output columns change, the target table is dropped and
  recreated. There's no breaking/non-breaking classification yet.
* Any new source snapshot triggers a rebuild, even one that touches no rows the
  model reads. A rebuild always triggers its downstream models, even when it
  produced identical data.
* DataFusion is the only engine, and only flat Iceberg types are mapped.

Code: `src/drumlin/`. Walkthrough: `examples/stage1_full_refresh.py`. Tests:
`tests/test_stage1.py`.

---

## Stage 2.1: append-only incremental

### What changed for users

Nothing to write or configure. The same models from stage 1 now append when
they can, and `Action.kind` has a new value:

| kind | meaning |
|---|---|
| `create` | target doesn't exist; build in full |
| `refresh` | recompute in full, overwrite the target |
| `append` | **new:** process only rows appended to the input, append the result |
| `skip` | nothing to do |

```
== plan after appending to raw.orders
   append   mart.big_orders              raw.orders changed: 1 new snapshot(s) (append), 1883… -> 8530…
   refresh  mart.revenue_by_country      upstream mart.big_orders will be appended to; recomputing in full because it contains an aggregate relation
```

`Action.inputs` (new) records the snapshot range each input is read over:
`(from_exclusive, to_inclusive)`, with `from = None` for full reads.
`CompiledModel.row_local` / `.not_row_local_because` (new) expose the plan
analysis.

### When a model appends

All of these must hold, and drumlin checks them; the user doesn't declare
them:

1. **The plan is row-local**, so `f(old ∪ new) = f(old) ∪ f(new)`. This holds
   for plans made only of named-table reads, filters and projections without
   window functions or subqueries (`drumlin.plan.row_local`). Aggregates,
   sorts, limits and joins are not row-local.
2. **Every data-changing snapshot since the last build is an `append`.** Any
   `overwrite` or `delete` in the range (including pyiceberg's copy-on-write
   row deletes, which commit as `overwrite`) falls back to `refresh`.
   Maintenance (`replace`) snapshots are still ignored, and appended files
   that were compacted away afterwards are still read correctly.
3. **The plan fingerprint is unchanged.** The fingerprint covers the read
   schema embedded in each `ReadRel`, so source schema evolution also forces a
   full refresh.

The delta is read with pyiceberg's `incremental_append_scan` over the pinned
range and appended to the target as an Iceberg `append` snapshot carrying the
new state. Because the target gets an `append` snapshot, row-local models
downstream append too, so a chain of filters and projections stays incremental
end to end. The first non-row-local model in the chain recomputes in full.

An append whose new rows are all filtered out still commits an empty
`append` snapshot, so the recorded state advances.

### Limits

* Aggregates over appended data recompute in full. Making them incremental
  needs either partition-level tracking (stage 2.2) or merging partial
  aggregates (IVM territory).
* Determinism isn't checked: a row-local plan that calls something like
  `current_timestamp` appends rows stamped at their own build time, which
  differs from a full recompute.
* Still single-input only.

Tests: `tests/test_append_only.py` (each incremental result is compared
against a from-scratch recompute).

---

## Stage 2.2: partitions tracked through the plan

### What changed for users

Still nothing to declare in models. The one thing that matters is that the
**source is identity-partitioned** in Iceberg (e.g. `spec.add_identity("day")`).
drumlin works out the rest from the plan.

New `Action.kind`, with the order drumlin tries them in:

| kind | when |
|---|---|
| `append` | only appends, and the plan is row-local (stage 2.1) |
| `partitions` | **new:** the changed partitions are known, and the plan preserves that partition column |
| `refresh` | anything else; the last reason says why nothing narrower worked |

```
append     mart.big_sales       raw.sales changed: 1 new snapshot(s) (append), …
partitions mart.daily           mart.big_sales changed: …; recomputing 1 partition(s) of day: 2026-01-02
partitions mart.daily_total     mart.daily changed: …; recomputing 1 partition(s) of day: 2026-01-02
refresh    mart.by_country      …; recomputing in full because it contains an aggregate relation,
                                and mart.big_sales isn't identity-partitioned by any of: country
```

New API surface:

* `Action.partitions: PartitionChange(source_column, target_column, values)`.
  In `plan()` output, `values` is `None` when it depends on an upstream model
  that hasn't run yet.
* `CompiledModel.partition_keys: {input column: output column}`.
* `drumlin.plan.partition_keys(plan)` and
  `drumlin.partitions.changed_partitions(table, column, since, until)`.

### How it works

1. **Plan analysis** (`partition_keys`). An input column `c` is a partition
   key when it reaches the output as a bare field reference and every output
   row with `c = v` comes only from input rows with `c = v`. Filters, sorts and
   projections preserve the columns they pass through, renames included. An
   aggregate preserves the columns it groups by in every grouping set. A
   computed column that happens to share the name doesn't count.
2. **Changed partitions** (`changed_partitions`). For each snapshot in the
   range except `replace`, every data and delete file the snapshot added or
   removed contributes its partition value. Deletes and overwrites count, not
   just appends. Values come from manifests only; no data is read. If the
   history is broken, or a file was written under a spec without that
   identity partition, the result is unknown and the model falls back to
   `refresh`.
3. **Recompute.** The full plan runs over the current snapshot of the source,
   filtered to the changed partitions. The result replaces the target rows
   with `target_column IN values` via `overwrite(overwrite_filter=…)`. A
   partition that disappeared from the source is removed from the target.
   NULL is a partition too.
4. **Target partitioning.** When drumlin creates a target, it partitions it by
   every key column whose input column is identity-partitioned. That keeps
   the next model downstream able to recompute by partition, so a change to
   one day flows through a chain of models as one day.

pyiceberg commits a filtered overwrite as two snapshots (`delete`, then
`append`) in one metadata commit, so readers never see the gap. Downstream
models see both, which is why their reasons say `(append, delete)`.

### Limits

* Only identity partition transforms. `day(ts)`, `bucket` and `truncate` would
  need the plan to prove that the model's key is a function of the transform's
  output.
* One partition column is used per model, even when several qualify.
* No cost model: recomputing 300 of 365 partitions is still `partitions`, not
  `refresh`.
* Window functions preserve nothing yet. `OVER (PARTITION BY day)` could
  preserve `day`.
* An existing target created before this stage isn't re-partitioned.
  Partition recompute still works on it, but its own downstream models fall
  back to `refresh`.

Code: `src/drumlin/plan.py` (`partition_keys`), `src/drumlin/partitions.py`.
Walkthrough: `examples/stage2_partitions.py`. Tests: `tests/test_partitions.py`
(each result is compared against a recompute from scratch).

---

## Stage 2.3: key regions from any metadata

### What changed for users

The source no longer has to be identity-partitioned. Any column the plan
preserves as a key can drive a partial recompute, as long as Iceberg's
metadata bounds which of its values changed:

```
partitions mart.revenue_by_country  …; recomputing country in 'GE' (from stats, 2 of 5 file(s))
partitions mart.clean_events        …; recomputing ts in [2026-01-02T03:00:00, 2026-01-02T15:00:00] (from stats+transform, 1 of 3 file(s))
```

API changes:

* `PartitionChange.values` → `PartitionChange.region: KeyRegion`, with
  `values` (exact, None = NULL), `ranges` (`Range(lo, hi, hi_inclusive)`),
  `sources` (`identity` / `transform` / `stats`) and `.filter(column)`.
* `PartitionChange.files = (touched, total)`: how many current input files
  the region can't rule out.
* `Project(..., max_recompute_fraction=0.8)`: above this fraction of touched
  files, drumlin does a `refresh` instead, and says why.
* `pyiceberg[pyiceberg-core]` is now a dependency. pyiceberg needs it to write
  to transform-partitioned tables.

### How the region is found

For every data and delete file added or removed since the last build
(maintenance snapshots skipped), drumlin uses the best information available
on the key column:

1. **Identity partition**: the exact value.
2. **Hidden partition** (`day`/`month`/`year`/`hour` on dates and timestamps,
   `truncate` on numbers): the range of values mapping to that partition.
3. **Column stats** (lower/upper bound, null count): a range, or an exact
   value when the bounds are equal. String bounds 16 characters or longer
   may be truncated, so for those, equal bounds still only give a range.

2 and 3 are intersected when both exist. Delete files contribute only through
their partition, since their own stats describe file paths and positions.
Overlapping ranges are merged, and more than 64 ranges collapse into their
hull.

### Choosing the column

Every key column the plan preserves is a candidate. For each, drumlin builds
the region and asks pyiceberg's scan planning how many current input files it
can't rule out. The column with the fewest wins. If even the best one touches
more than `max_recompute_fraction` of the files, the model refreshes:

```
refresh  mart.by_country  …; recomputing in full because …, and the narrowest changed region
                          (country in 'GE') still touches 4 of 4 file(s) of raw.sales
```

### Target layout

Targets drumlin creates mirror every input partition field on a key column,
**with its transform**. For example, a source partitioned by `day(ts)` gives a
target partitioned by `day(ts)`, so downstream models get regions from
partition metadata, not just stats.

### `plan()` predictions

Downstream of a model that will be partially recomputed, `plan()` predicts
`partitions` only if the upstream table is partitioned on a key column, since
stats can't be predicted before the upstream files exist. Otherwise it
predicts `refresh`, and notes that stats may still narrow it at run time.
`run()` can therefore be narrower than `plan()` said, but never wider.

### Limits

* `bucket` and string `truncate` partitions contribute nothing; stats still
  apply.
* Position-delete files (merge-on-read) have no usable bounds on the key, so
  a model with them in range falls back to `refresh` unless the key is a
  partition column.
* Counting touched files plans the scan once per candidate column. That's
  cheap for manifests in the thousands, but it's not free.

Walkthrough: `examples/stage2_key_regions.py`. Tests: `tests/test_key_regions.py`.

---

## Stage 3.1: multiple inputs

### What changed for users

Models can read any number of tables. Joins and unions just work, and
dependencies still come from the plan's `ReadRel`s:

```python
@drumlin.model("mart.orders_by_segment")
def orders_by_segment(table):
    return (
        table("raw.orders")
        .join(table("raw.customers"), on=sub.col("id") == sub.col("cid"))
        .group_by("segment")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )
```

`CompileError` for multi-input models is gone. A table read more than once (a
self-join or self-union) is one input.

### Behavior

* **State** records a snapshot per input. Each input is diffed on its own: one
  input changing, another only compacted, gives a reason for the first and a
  note for the second.
* **`UNION ALL` is row-local** when every branch is, so such models append.
  Changed inputs contribute their appended rows; unchanged inputs contribute
  nothing. A self-union gets the delta in both branches. `UNION DISTINCT`,
  `INTERSECT` and `EXCEPT` compare rows across inputs and aren't row-local.
* **Everything else with several inputs refreshes** when any input changes,
  with the reason `partial recompute across several inputs isn't supported
  yet`.
* `Action.inputs` now always lists every input, so unchanged inputs are pinned
  in the new state too.

### Bug fixed along the way

Empty inputs (a source with no snapshot, and every unchanged input in append
mode) are built from `Schema.as_arrow()`, whose fields carry Parquet field ids
as metadata. DataFusion passes that through to result columns, and pyiceberg
honors it when writing, so a result column could be written under the wrong
target field id and read back as NULL. This was present since stage 1 for
sources that were empty at build. Engine inputs and outputs now drop field
metadata. Regression test: `test_empty_input_does_not_leak_field_ids_into_results`.

Tests: `tests/test_multi_input.py`.

---

## Stage 3.2: partial recompute through joins and unions

### What changed for users

Nothing new to write. Multi-input models now get `partitions` actions when a
key can narrow the change:

```
partitions mart.vs_target          raw.targets changed: 1 new snapshot(s) (append), …;
                                   recomputing day in 2026-01-04 (from identity, 5 of 20 file(s))
refresh    mart.daily_by_segment   raw.customers changed: 1 new snapshot(s) (append), …; recomputing in full
                                   because it contains an aggregate relation, and the narrowest changed region
                                   (segment in 'smb') still touches 21 of 21 file(s) of raw.orders, raw.customers
```

API changes:

* `CompiledModel.partition_keys` / `plan.partition_keys(plan)` are now keyed
  by **output** column, with the input column each one is bound to per
  input: `{"day": {"raw.orders": "day", "raw.targets": "t_day"}}`. It was
  `{input column: output column}`, which can't express several inputs.
* `PartitionChange(target_column, source_columns, region, files)`.
  `source_columns` maps each bound input to its column. `.source_column` is
  kept as a convenience for single-input models. `files` now counts across
  all inputs.
* `KeyRegion.union(regions)` and `KeyRegion.arrow_filter(column)`.

### Bindings

Output column `k` is *bound* to column `c` of input `X` when output rows with
`k = v` come only from rows of `X` with `c = v`, plus any rows of the other
inputs. The analysis tracks, for each output field, the set of input columns
it equals:

| relation | effect |
|---|---|
| inner join with `a = b` in its (AND-ed) condition | `a` and `b` are interchangeable: each is bound wherever either was |
| `LEFT` / `RIGHT` join | the preserved side's fields are equated; the NULL-padded side's fields bind nothing, because an unmatched row lands in the NULL group whatever its key |
| `FULL OUTER` join | binds nothing |
| semi / anti join | equated like inner; only one side's fields are output |
| `UNION [ALL]` | an output field is bound in every branch where it is a bare column |
| aggregate, filter, project, sort | as before |

A table read more than once counts as bound only when every read of it is
bound to the same column.

### Recompute

A key qualifies when it is bound in **every changed input**. Then:

* each changed input's region is found as in 2.3, and the regions are united;
* bound inputs are read filtered to the region on their column, and unbound
  inputs, which must be unchanged, are read in full;
* **new:** the result is filtered to `k ∈ region` before the overwrite. An
  unbound input read in full can produce rows outside the region, for
  example a UNION branch whose `day` is computed. Without the filter, those
  rows would be written twice. `test_unbound_union_branch_is_read_in_full_and_output_filtered`
  fails without it.

Typical shapes:

* **fact ⋈ dimension, grouped by a fact column** (`day`): fact changes narrow
  by day, with the dimension read in full. Dimension changes can't narrow on
  `day`.
* **grouped by the join key** (`customer_id`): bound in both, so changes to
  either side narrow, including a dimension row update, through the stats of
  the rewritten files.
* **equi-join on the partition column** (`day = t_day`): both sides are read
  only for the changed days. A day going from unmatched to matched in a
  `LEFT JOIN` replaces its old NULL-padded row.

### Cost

The best key is the one that reads the fewest files **across all inputs**,
counting unbound inputs as read in full. `max_recompute_fraction` applies to
that total. Counting only bound inputs, which I tried first, picked a key
bound in a 5-file dimension over one that reads 6 of 21 files overall.

### Limits

* Single and mark joins bind nothing yet.
* Join keys must be bare columns on both sides (`a = b`, not `a = b + 1`);
  see derived keys in the roadmap.
* Appends through joins still recompute: an inner join with only appends
  goes through `partitions` or `refresh`. That's stage 3.3, the delta rule.

Tests: `tests/test_joins.py`.

---

## Stage 3.2.1: content diff for small inputs

### Problem

A small dimension fully reloaded every day commits `delete` + `append` with all
files new. Metadata says "everything changed", so every model joining it
refreshed daily, and so did everything downstream of those, even when the
reload was identical.

### What changed for users

`Project(..., content_diff_max_rows=100_000)`. When an input changed by
anything other than appends, and both its recorded and current snapshots have
at most this many rows (from `total-records` in the snapshot summaries),
drumlin reads both snapshots and diffs them row by row. `0` disables it.

```
skip    mart.per_customer   up to date (raw.customers: 2 new snapshot(s) (append, delete), …;
                            content unchanged in the 2 column(s) the model reads)
partitions mart.revenue_by_profile_segment  raw.profiles changed: …; 1 row(s) removed, 1 added in the
                            2 column(s) the model reads; recomputing customer_id in 3 (from diff, …)
```

New API: `CompiledModel.used_columns` / `plan.used_columns(plan)`
(`{input: columns the result can depend on}`, None = all), and
`drumlin.content.content_diff(table, columns, old, new) -> ContentDiff`.
`KeyRegion.sources` can now include `"diff"`.

### How it works

* **Only the columns the model reads are compared.** `used_columns` walks the
  plan from the output down. A column counts when it reaches the output or
  any expression references it: filter, join condition, grouping key,
  measure, sort key. Distinct set operations need whole rows. Subqueries
  and unanalyzed relations mean "all columns". A reload that only changes
  `updated_at` or an address the model never reads is no change for that
  model.
* **Multisets, not sets.** A row present twice before and once after has
  changed, since aggregates see it. This is computed in Python (counts per
  row), not with `EXCEPT ALL`: DataFusion's `EXCEPT ALL` ignores
  multiplicities (apache/datafusion#12956, open). Floats compare by bit
  pattern, so `-0.0 ≠ 0.0` and identical NaNs are equal.
* **No difference:** the input counts as unchanged, like a maintenance
  snapshot, with a note. If nothing else changed, the model skips.
* **Some difference:** the changed rows, old and new versions, give an
  **exact** region on the bound column (`sources = {"diff"}`), tighter than
  stats or partitions. It works whatever the history looks like, including
  rollbacks, as long as the recorded snapshot hasn't been expired.
* **It stops cascades.** An upstream drumlin model that refreshes but produces
  identical output looks unchanged to the model below it.

Accepted cost: a skip doesn't advance the recorded snapshot (stage 1.1's
gap). So a model whose small input was reloaded identically re-diffs it every
run until something else changes, and refreshes once if the old snapshot is
expired first.

Tests: `tests/test_content_diff.py`. Tests that cover the metadata paths
(stats, transforms, rollback without diff) now pass `content_diff_max_rows=0`.

---

## Stage 3.3: appends through joins (the delta rule)

### What changed for users

Models that join their inputs now `append` when their inputs only grew:

```
append  mart.big_orders      raw.orders changed: 1 new snapshot(s) (append), …
append  mart.big_by_segment  mart.big_orders changed: 1 new snapshot(s) (append), …
```

API: `CompiledModel.appendable` / `.not_appendable_because` (new) decide
append mode. `row_local` is kept but no longer drives it. Fallback reasons now
quote the appendability reason, e.g. `it uses a JOIN_TYPE_LEFT join`.
`drumlin.delta.appendable(plan)` and `drumlin.delta.terms(plan, changed)` are
the building blocks.

### How it works

A plan of reads, filters, projections, **inner and cross joins** and **UNION
ALL** is linear in each *read* (each occurrence of a table) taken separately.
With reads `R_1..R_n` that only grew by `Δ_i`:

    Q(new) − Q(old) = Σ_i  Q_i(N_1 … N_{i−1}, Δ_i, O_{i+1} … O_n)

* reads before `i` see the **new** snapshot, reads after `i` the **old** one
  (Iceberg time travel), and read `i` sees only its appended rows;
* in term `i`, each UNION on the path to read `i` keeps only the branch that
  contains it. The other branches would contribute the same rows to
  `Q(new)` and `Q(old)`, so they cancel;
* reads of unchanged tables have `Δ = ∅` and no term. Appending to a fact
  table joined to a static dimension costs one term, `Δfact ⋈ dimension`;
* each read is renamed (`__drumlin.read<i>`) in the term plans, so a
  self-join's two reads can see different snapshots.

The row-local appends of stages 2.1 and 3.1 are the special case with no
joins. They now go through the same code: one term per changed read, all
other union branches pruned.

Not appendable: aggregates, sorts, limits, windows, subqueries, and **outer,
semi and anti joins**. A left join can turn a NULL-padded row into a matched
one, which is an update, not an append. A semi join emits a left row once
however many matches it gains. Those fall through to `partitions` /
`refresh` as before. Any non-append snapshot (delete, overwrite) in any input
also rules out append mode.

### Verified

Every test compares against a from-scratch build, covering a fact append, a
dimension append matching old facts, both appended in one run, duplicate
dimension keys, a self-join, a union of a join and a plain branch, and a
chain of joins. Two deliberate mutations were each caught by those
comparisons: reading *old* instead of *new* for earlier reads, which double
counts or drops pairs, and not pruning unions, which re-emits the other
branches.

### Limits

* The other reads in a term are read in full (`Δfact ⋈ all of dimension`).
  When the join key is bound in both inputs (3.2), they could be filtered to
  the delta's key region first, a semi-join reduction.
* Old snapshots must still exist. If one was expired, its history is broken
  and the model doesn't append.

Tests: `tests/test_delta.py`.
