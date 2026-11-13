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

---

## Stage 4.1: type-2 dimensions (copy-on-write)

### What changed for users

Nothing to declare. A model that joins a fact table to a type-2 dimension on
its validity range gets partial recomputes over exactly the affected days:

```python
VALID = (
    (sub.col("cid") == sub.col("customer_id"))
    & (sub.col("day") >= sub.col("valid_from"))
    & (sub.col("valid_to").is_null() | (sub.col("day") < sub.col("valid_to")))
)

@drumlin.model("mart.daily_by_segment")
def daily_by_segment(table):
    return (table("raw.orders").join(table("raw.customers_history"), on=VALID)
            .group_by("day", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue")))
```

Customer 3 moving to another segment on Jan 6 (an SCD2 load: close the open
row, add a new one, copy-on-write):

```
partitions mart.daily_by_segment  raw.customers_history changed: …; 1 row(s) removed, 2 added in the
                                  4 column(s) the model reads (3 changed file(s) read);
                                  recomputing day in >= 2026-01-06 (from validity, …)
```

API changes:

* `plan.Band(lo, hi, hi_inclusive)`: a new kind of binding in
  `partition_keys`, next to column names:
  `{"day": {"raw.orders": "day", "raw.customers_history": Band("valid_from", "valid_to", False)}}`.
* `Range.hi = None` means unbounded (`>= 2026-01-06`).
* `content_diff(table, columns, old, new, max_rows)` now diffs **only the
  data files that differ** between the snapshots. `ContentDiff.files` =
  (removed, added) files read. `content_diff_max_rows` counts the rows of
  those files, not the whole table, so large tables with small changes now
  qualify. Merge-on-read tables (delete files present) fall back.
* `drumlin.validity.band_region(diff, band)` and `overlap_filter(band, region)`.

### Range bindings (from the plan)

A join condition with conjuncts `k >= lo` and `k < hi` (or `<=`, optionally
`hi IS NULL OR k < hi`, in either operand order), where `lo` and `hi` are
columns of one read on the other side than `k`, binds that read to `k`
through `Band(lo, hi)`. Output rows with `k = v` depend only on its rows
whose range contains `v`. A strict lower bound is treated as inclusive, and a
missing NULL check as open-ended; both only widen regions. Inner joins and
the preserved side of left/right joins qualify, like column bindings.

### Changed rows (copy-on-write)

Iceberg metadata says which files a copy-on-write load replaced, not which
rows changed in them. drumlin reads the removed and the added files, only
the columns the model uses, and diffs them as multisets. Rows the writer
merely copied cancel out. The cost is at most the writer's own rewrite: cheap
when the dimension is clustered by its key, large when updates are
scattered. A compaction in between cancels out too.

### From changed rows to changed days

The union of the changed rows' ranges would be far too wide: closing
`(3, A, Jan 1, NULL)` into `(3, A, Jan 1, Jan 6)` plus `(3, B, Jan 6, NULL)`
changes nothing before Jan 6. drumlin compares **what is valid** instead: the
key axis is cut at every range endpoint into points and the open pieces
between them, and for each piece the multiset of non-range columns valid
there is compared between removed and added rows. Pieces that differ form
the region. For dates and integers the open pieces are exact (`[b+1, next)`,
and empty between adjacent values), and adjacent pieces merge:

| change | region |
|---|---|
| A → B on Jan 6 | `>= 2026-01-06` |
| retroactive A → C for Jan 3–4, exclusive `valid_to` | `[2026-01-03, 2026-01-05)` |
| retroactive A → C for Jan 5–6, inclusive `valid_to` | `[2026-01-05, 2026-01-06]` |
| new customer from Jan 5 (append) | `>= 2026-01-05` |
| new version that only changes an unread column | empty |

An empty region still commits (no rows) to record the new input state, with
the reason `no value of day is affected (from validity); recording the new
input state only`. The next run skips.

### Recompute

Facts are read for the region's days. The dimension is read for rows whose
range overlaps the region's hull (`valid_to IS NULL OR valid_to >= start`,
and `valid_from <= end` when bounded). Output is filtered to the region, then
overwritten. Appends to the dimension under an inner join still use the
delta rule (3.3); aggregates and left joins use the range region, with the
changed rows read on demand.

### Limits

* Every open row overlaps every recent day, so a recompute reads all current
  dimension rows. Conjunctive regions (`cid = 3 AND day >= Jan 6`) and signed
  deltas for linear aggregates would fix that (roadmap).
* Detection reads rewritten files in full; DVs or a batch column would avoid
  that (roadmap).

Verified: every test compares with a from-scratch build. Mutating the overlap
filter to drop open rows broke 5 of those comparisons, and not marking the
open-ended piece broke 4.

Tests: `tests/test_type2.py`.

---

## Stage 4.2: merge-on-read (deletion vectors, position deletes)

### What changed for users

Inputs written with merge-on-read no longer fall back to `refresh`. A type-2
dimension maintained by Spark with v3 deletion vectors gets the same
validity-range recomputes as a copy-on-write one (4.1):

```
partitions mart.orders_with_segment  raw.customers_history changed: 2 new snapshot(s) (append, overwrite), …;
                                     1 row(s) removed, 2 added in the 4 column(s) the model reads
                                     (3 changed file(s) read); recomputing day in >= 2026-01-06 (…)
```

No API change. `content_diff` handles row-level deletes; equality deletes
still make it return None (fall back).

### How changed rows are found

For each data file in either snapshot:

| file | rows that changed |
|---|---|
| only in the old snapshot | its live rows (removed) |
| only in the new snapshot | its live rows (added) |
| in both, same delete files | none; not read |
| in both, deletes changed | the newly deleted positions (removed) |

Deleted positions come from position-delete files and v3 deletion vectors
alike (pyiceberg's `_read_deletes`). pyiceberg attaches every delete file
of a partition to each data file's scan task, so positions are matched by the
data file they reference. A data file that gained deletes is read once, to
fetch the rows at those positions. With an SCD2 `MERGE` that closes one open
row, that means one data file plus the new files: nothing was rewritten, so
nothing else is read.

### Test setup

pyiceberg can't write v3 tables (apache/iceberg-python#1551), so
`tests/test_merge_on_read.py` uses Spark 4.0 with Iceberg 1.11
(`iceberg-spark-runtime-4.0_2.13`), sharing pyiceberg's SQLite catalog
through Iceberg's JDBC catalog (`jdbc.schema-version=V0`, catalog cache off
since pyiceberg commits too). The fact table is pyiceberg-written (v2), and
the dimension is Spark-written (v3, merge-on-read, deletion vectors).
Scenarios: SCD2 `MERGE` + `INSERT`; in-place `UPDATE` of an unread column
(skip); retroactive correction via `DELETE` + `INSERT`; several merges
between runs; `rewrite_data_files` (a `replace` that applies the deletes:
maintenance, skipped). One Spark session per module, about 20 s startup.
Optional dependency group `spark`; skipped without it or without a JVM.

Verified: ignoring newly deleted positions breaks 4 of the 6 Spark tests
through their from-scratch comparisons.

---

## Stage 5: completeness gating

### What changed for users

```python
project = drumlin.Project(catalog, [revenue_by_segment], sources=[
    drumlin.source("raw.customer_history", as_of=drumlin.as_of.snapshot_property("as-of")),
])

@drumlin.model("mart.revenue_by_segment", complete_on="day")
def revenue_by_segment(table): ...
```

```
== 06:00 Jan 8: orders for Jan 8 land, the dimension is still as of Jan 7
   partitions: recomputing day in 2026-01-08 (from identity, 2 of 9 file(s))
      holding day 2026-01-08: raw.customer_history is as of 2026-01-07
== 07:00: nothing new
   skip: holding day 2026-01-08
== 09:00: the Jan 8 dimension load (customer 2 is now gov)
   partitions: releasing day 2026-01-08: inputs now ready
      recomputing day in >= 2026-01-08 (from pending+validity, 3 of 10 file(s))
```

New API:

* `drumlin.source(name, as_of=...)`, passed as `Project(..., sources=[...])`.
  As-of providers: `drumlin.as_of.snapshot_property(key)` (written by the
  loader into the summaries of its commits; the most recent snapshot carrying
  it wins, so compactions don't hide it) and
  `drumlin.as_of.table_property(key)` (a watermark). Values are ISO dates or
  timestamps.
* `@drumlin.model(name, complete_on="key")`. It's a `CompileError` if the key
  isn't one of the output's keys.
* `Action.held`: `{value: reason}` for every value still waiting after a run.
* Snapshot summaries of gated models carry `drumlin.pending` (held values)
  and `drumlin.as-of` (propagated, or `"none"`).

### Readiness of output value `v`, per input

| input | ready when |
|---|---|
| has an as-of: declared, or `drumlin.as-of` from a gated drumlin model upstream | `v <= as_of` |
| bound to the key by a column, no as-of | rows with that value exist (exact: the key column is read, filtered) |
| otherwise (unbound or range-bound, no as-of) | no information: doesn't gate |

### Behavior

* **Hold.** After computing, rows for values some input isn't ready for are
  left out of the write, and whatever was published for those values before
  stays untouched (`overwrite_filter` excludes them). They're recorded as
  pending.
* **Release.** Every run checks pending values. One that became ready is
  recomputed even with no data change, e.g. an identical dimension reload
  with a newer as-of. The release joins the change region (`from pending+…`).
* **Never retract.** If an as-of moves backwards (a re-issued load), days
  already published keep their rows; recomputed days that aren't ready are
  held, not overwritten.
* **No append mode** for gated models: rows held back from a delta wouldn't
  be in later deltas. Partition recompute along the gating key is used
  instead (the key is required to be a key, so that always applies).
* **Propagation.** A gated model writes `drumlin.as-of` = the minimum as-of
  of its inputs, but only when every input feeding the key has one, and below
  the earliest pending value. Otherwise it writes `"none"`. A `has_data`
  input can't vouch for completeness, so it rules out a claim. Downstream
  models pick it up automatically.

### Verified

Twelve tests (`tests/test_gating.py`), each comparing published rows with a
from-scratch build restricted to ready days. Three mutations were each caught:
never withholding rows (5 failures), never releasing pending values (3), and
overwriting held days' published rows (1).

Walkthrough: `examples/stage5_gating.py`.

---

## Stage 5.1: inferring where the as-of lives

### What changed for users

`sources=` is now an optional override. An input's as-of is found, most
explicit first:

1. a `drumlin.source(name, as_of=...)` passed to the Project;
2. the table's own property **`drumlin.as-of-source`**, set once by its
   owner: `"snapshot-property:<key>"` (a key the loader writes into each
   commit's summary) or `"table-property:<key>"` (a watermark property);
3. the **convention**: `drumlin.as-of` in the input's snapshot summaries, which
   drumlin models write and any loader can adopt.

```python
catalog.create_table("raw.customer_history", schema=...,
                     properties={"drumlin.as-of-source": "snapshot-property:as-of"})
project = drumlin.Project(catalog, [revenue_by_segment])   # no sources=
```

With the descriptor on the table, the knowledge lives with the table's owner,
in the catalog, and every project reading the table uses it. An unknown
descriptor format is a `ValueError` naming the table.

### Why only explicit metadata

The as-of value can't be inferred from data, and guessing it (from commit
times, say) would fail by publishing incomplete days. All three routes read
metadata someone wrote on purpose. They fail in the holding direction: a
loader that stops updating its as-of leaves days visibly held
(`holding day …: raw.customer_history is as of …`), never silently published.

Tests: 5 more in `tests/test_gating.py` (the convention key, both descriptor
kinds including propagation without `sources=`, override precedence, invalid
descriptor). The walkthrough `examples/stage5_gating.py` uses the descriptor.

---

## Stage 6: type-2 targets (`history=drumlin.scd2...`)

### What changed for users

A model whose query returns a **history** can have drumlin store it type-2
style, as versions with `valid_from` / `valid_to` (exclusive, NULL = current),
collapsing consecutive versions whose tracked values are identical. Two forms:

```python
# one row per key per date it exists; a missing row means deleted that day
@drumlin.model("dim.customer_history",
               history=drumlin.scd2.snapshots(key="customer_id", date="snapshot_date"))
def customer_history(table):
    return table("raw.customer_snapshots").select("customer_id", "segment", "snapshot_date")

# validity already given; overlapping intervals of a key are an error
@drumlin.model("dim.customer_periods",
               history=drumlin.scd2.intervals(key="customer_id", valid_from="valid_from", valid_to="valid_to"))
def customer_periods(table): ...
```

`track=[...]` narrows which columns start a new version; the others take
their latest value. The target's columns are key, attributes, `valid_from`,
`valid_to`, the convention the band joins of stage 4.1 recognize.

```python
project = drumlin.Project(catalog, models, writer=drumlin.SparkWriter.local(catalog))
```

`writer=` chooses how history targets are written. The default is
`IcebergWriter` (pyiceberg, copy-on-write); `SparkWriter` writes v3
merge-on-read. New: `drumlin.HistoryError`, `drumlin.IcebergWriter`,
`drumlin.SparkWriter`.

From `examples/stage6_history.py`:

```
== Jan 4: customer 2 is gov
   history: 1 customer_id(s) rewritten (2 version(s), 1 current)
          2  smb      2026-01-01  2026-01-04
          2  gov      2026-01-04  (current)
== Jan 5: customer 3 is gone
          3  ent      2026-01-01  2026-01-05
== Jan 2's snapshot is restated: customer 1 was vip that day
          1  smb      2026-01-01  2026-01-02
          1  vip      2026-01-02  2026-01-03
          1  smb      2026-01-03  (current)
```

### Semantics

* **A pure function of the query result.** The stored history is exactly
  what the query's rows stand for, so it can be rebuilt (dropped and
  rerun, or recreated on a column change), fingerprinted, and checked
  against a from-scratch computation like every other model.
* **Snapshots:** the dates are those present in the data. Per key, runs of
  identical tracked values on consecutive dates are one version, ending at
  the first date where the values differ or the key has no row. A gap splits
  versions. Duplicate rows for a key and date, or a NULL date, are errors.
* **Intervals:** adjacent intervals (`valid_to` = next `valid_from`) with
  identical tracked values merge; gaps are kept. Overlaps, empty intervals
  and NULL `valid_from` are errors.

### Maintenance

* **Only keys whose versions changed are rewritten.** drumlin compares the
  new versions with the stored ones, per key.
* **Intervals** recompute only changed keys (the key-region machinery, along
  the history key). **Snapshots** compute in full, since a new date can close
  any key, but still write only touched keys.
* A run with nothing to rewrite still commits (no rows) to record the state.
* No append mode. The output's `drumlin.as-of` is propagated (the inputs'
  minimum) for gating downstream.

### Writers

| | `IcebergWriter` (default) | `SparkWriter` |
|---|---|---|
| engine | pyiceberg | Spark 4.0 + Iceberg 1.11 |
| table | format v2 | format v3, merge-on-read |
| a run's write | overwrite of the touched keys' rows (copy-on-write) | one `MERGE` on (key, valid_from): changed versions updated, new inserted, vanished deleted, restricted to touched keys |
| state | snapshot summary | snapshot summary, via `spark.sql.iceberg.snapshot-property.*` |
| downstream reads | the rewritten files | the deletion vectors and the new small files |

`SparkWriter.local(sql_catalog)` builds a local Spark session sharing a
pyiceberg SQLite `SqlCatalog` through Iceberg's JDBC catalog. Whatever writer
created a history table must keep writing it: pyiceberg can't write v3.

### How we got here

The first version of this stage built history from a *current-state* table
by comparing it with the previous target. That's the wrong abstraction: the
target then isn't a function of its query, can't be rebuilt, and squashes
changes between runs. It was replaced before being committed. Writing
deletion vectors was tried with DuckDB first: it writes v3 DVs, and its
transactions are atomic and can set table properties. But it only attaches
to REST catalogs, and it can't set snapshot-summary properties (nor can
pyiceberg commit a snapshot to a v3 table). Spark can do both.

Verified: 13 tests (`tests/test_history.py`) against from-scratch
computations, and 5 Spark tests (`tests/test_history_spark.py`: one commit
per run, state in the summary, DVs only for changed versions, vanished
versions deleted, downstream reading the DVs). Mutations caught: rewriting
every key (4 failures), absence not closing versions (3), `MERGE` never
deleting versions (1).

---

## Stage 6.1: the collapse runs in the engine; snapshot steps

### What changed for users

```python
drumlin.scd2.snapshots(key="customer_id", date="snapshot_date", step="1 day")   # default
drumlin.scd2.snapshots(key="customer_id", date="snapshot_date", step="7 days")
drumlin.scd2.snapshots(key="customer_id", date="snapshot_date", step=None)      # irregular
```

* **`step`** (`"N day(s)"`, a `timedelta`, or an int for integer date
  columns): a snapshot row for `d` stands for `[d, d + step)`. Islands come
  from each key's own rows (`LAG(date) = date − step`), and the only
  table-wide input is the latest date, whose rows are current. **A missing
  step in the timeline is a `HistoryError`** naming the missing dates. Without
  the check, a skipped load would read as every key deleted and recreated.
* **`step=None`**: irregular snapshots, each valid until the next date present
  in the data.

### How the collapse runs now

Snapshots and intervals share one plan: every row gets an ordering value `n`
and the value `next` where its validity ends (`n + step`, the next distinct
date, or `valid_to`). Then gaps and islands, per key in `n` order:

1. a row continues the previous one if `LAG(next) = n` and every tracked
   column equals its `LAG` (`is_not_distinct_from`);
2. island = running `SUM` of rows that don't continue (a `ROWS` frame);
3. each island's last row is a version: `valid_from = FIRST_VALUE(n)` over the
   island, `valid_to = next`, NULL on the latest date (snapshots with a step).

`drumlin.collapse` builds this as a **Substrait plan** (substrait-python)
over the registered query result, and DataFusion runs it. Validations
(NULLs, duplicate (key, date), empty or overlapping intervals, missing steps)
are small engine queries that return at most 5 rows for the message. The
touched-key diff against the stored history is an Arrow join on
(key, valid_from). **No history rows become Python objects anymore.** The
Python `history.reference_versions()` is kept as the reference the tests
compare against.

Also: gating converts only *distinct* key values (`pc.unique`) to Python;
and pyspark 4.0 sends a pyarrow table to the JVM as Arrow record batches
(`_create_from_arrow_table`, from its source), so `SparkWriter`'s handoff is
Arrow too.

Still Python objects: the content diff's multiset count over changed files
(bounded by `content_diff_max_rows`), and the region logic built on it.

### Toolchain gaps hit (worked around)

* substrait-python resolves `MIN` / `MAX` only for numbers, not dates. The
  plan uses integer day numbers, and `FIRST_VALUE` for the island start.
* A global aggregate (no grouping) from substrait-python fails to decode in
  DataFusion ("Expression must set rex_type"). Grouping by a constant works.
* Aggregates as window functions still need the low-level
  `window_function(...)` builder (`.over()` rejects them).

Verified: the engine plan matches the Python reference on snapshots (step 1,
`track=`, `step=None`, weekly with `step="7 days"` / `None`, holes, duplicate
rows) and intervals (merge, gaps, overlaps). 16 history tests plus 5 Spark
ones pass. Mutations caught: not comparing tracked columns (7 failures),
no missing-day check (1), latest date not left open (9).

---

## Stage 6.2: filling open ends with the as-of

### What changed for users

A type-2 input can have its open ends (`valid_to IS NULL`, or a sentinel)
filled with the end its as-of implies, so models join with the plain range:

```python
catalog.create_table("raw.customer_history", schema=..., properties={
    "drumlin.as-of-source": "snapshot-property:as-of",
    "drumlin.open-end": "valid_to",            # or "valid_to:9999-12-31"
})

PLAIN = (customer == customer_id) & (day >= valid_from) & (day < valid_to)   # no NULL handling
```

`drumlin.source(name, fill_open_end="valid_to[:sentinel]")` overrides the
table property. New: `drumlin.OpenEndError`; snapshot summaries carry
`drumlin.input-as-of`, the as-of each filled input was read with.

```
partitions mart.revenue_by_segment  raw.customer_history as-of moved 2026-01-08 -> 2026-01-09
                                    (open ends of valid_to are filled with it); recomputing day in [2026-01-09, 2026-01-10)
```

### Semantics

* **The fill:** the as-of + 1 for an exclusive upper bound, the as-of
  itself for an inclusive one. Inclusiveness follows the model's band join
  on that column; exclusive if the plan doesn't use it as one. Dates or
  timestamps: a date as-of against a timestamp column means "through the end
  of that day".
* **It happens on every read** of the input (full, region, delta-rule terms,
  content diff), with the as-of of the snapshot being read, in Arrow. It's
  not in the model's plan, so the fingerprint doesn't change as the as-of
  moves.
* **An as-of move is an input change** even without new data: its recorded
  value is compared with the current one, which also catches a watermark
  table property moving without a new snapshot. The region is
  `[old fill, new fill)` on the key the column bounds. Days at or before the
  old as-of can't change: an open row matched them before and still does.
  Models don't append on an as-of move, since the change is in filled values,
  not appended rows.
* **Changes come with bounded regions:** the content diff fills removed rows
  with the old as-of and added rows with the new one. A segment change from
  Jan 6 recomputes `[Jan 6, as-of]`, not `>= Jan 6`.
* **Starting or stopping the fill** is a logic change: a full refresh.

### Rules (enforced)

* No as-of known for a filled input: `OpenEndError`. An unfilled open end
  would silently match nothing under the plain join.
* A filled column must not reach a model's output (`CompileError`, via
  `plan.output_origins`): it would change every day and look like a closed
  interval. Expressions over it in the output see filled values (`IS NULL`
  is never true), so output the as-of or a flag computed elsewhere.

Also fixed: drumlin's refresh overwrite warned "Delete operation did not
match any records" when the previous build had no rows.

Verified: 8 tests (`tests/test_open_end.py`) against from-scratch builds with
the fill applied by hand. Mutations caught: inputs not filled (7 failures),
as-of moves ignored (2), content diff comparing unfilled values (1).

---

## Stage 7: SQL models, and a TPC-H benchmark

### What changed for users

```python
daily = drumlin.sql_model("mart.daily", "SELECT day, SUM(amount) AS revenue FROM orders GROUP BY day",
                          namespace="raw")
```

`drumlin.sql_model(name, sql, namespace=None, strip_order=False,
complete_on=None, history=None)`. DataFusion plans the SQL against the tables
it names: Iceberg tables from the catalog, or other drumlin models, whose
schemas a lazy catalog provider supplies on demand. The **optimized** plan
(subqueries decorrelated into joins, columns pruned into reads) is produced
as Substrait and is the model's plan; everything else (dependencies, keys,
regions, delta terms, gating, histories) works on it as on a substrait-python
plan. Bare table names are qualified with `namespace` (default: the model's
own). `strip_order=True` drops a top-level ORDER BY / LIMIT. SQL and
DataFrame models can read each other.

`Action.seconds`: how long deciding and materializing took.

### Fixed along the way

The benchmark (`benchmarks/tpch`, see its README) found four bugs, all
specific to plans DataFusion produces:

* read filters silently dropped on execution, now made explicit FilterRels;
* non-deterministic extension order making fingerprints unstable, now
  canonicalized;
* substrait-python inferring an empty type and a later segfault, now SQL
  models use DataFusion's schema;
* read projection masks unsupported in the analysis, now supported.

### TPC-H, sf 0.01, 3 cycles

All 22 queries equal their from-scratch rebuild every cycle, and DuckDB, under
both TPC-H-style refreshes (RF1/RF2 spread over history) and pipeline-style
ones (new days plus corrections). Three skip (inputs unaffected), one to two
recompute partially, and the rest refresh: they're whole-history aggregates
with no usable key. That's the case for signed deltas (roadmap).

Tests: `tests/test_sql.py`.

---

## Stage 8: engine-native Iceberg I/O

### What changed for users

Nothing to write; `Project(..., native_io=True)` is the default
(`native_io=False` opts out). DataFusion now reads inputs and writes targets
itself:

* **Reads.** drumlin still decides *what* to read: pyiceberg plans the files
  from metadata (the pinned snapshot, files pruned to a region, the files of
  an append delta). DataFusion reads those Parquet files natively (streamed,
  with column pruning and predicate pushdown) instead of drumlin loading every
  input into an Arrow table first. Region filters and open-end fills become
  DataFusion expressions over the read (`drumlin.io.Scan`).
* **Writes.** The result stays in DataFusion: the output filter and gating
  holds are DataFusion expressions, and only gating's distinct key values come
  back to Python. DataFusion writes Parquet under the table's data location,
  one file per partition. pyiceberg commits the files with `add_files`, after
  a `delete` for refreshes and partition replaces, in **one transaction** with
  drumlin's state in the snapshot summary. Append mode registers all
  delta-rule terms in one session and unions them.

### Fallbacks (automatic)

| situation | why | path |
|---|---|---|
| input file with delete files (position deletes, DVs) | plain Parquet reads would return deleted rows | pyiceberg read |
| input table whose schema evolved | Iceberg matches columns by field id, Parquet reads by name | pyiceberg read |
| non-local or non-Parquet files | not handled yet | pyiceberg read |
| target partitioned by `bucket` / `truncate` | the engine can't compute those partitions | pyiceberg write |
| history models | their own writers (pyiceberg, Spark) | unchanged |

### Found and fixed

* **Schema evolution without a new snapshot** broke every reader of an input:
  plans are compiled against the current schema, pyiceberg reads a snapshot
  in the schema it was written with. Reads at a pinned snapshot are now
  aligned to the current schema by field id (renames followed, added columns
  NULL, promoted types cast). Present since stage 1.
* **Read projections and views:** DataFusion's consumer only applies a read's
  projection mask to plain table scans, so read projections are now made
  explicit projections before execution, as read filters already were.
* A side effect worth knowing: with native writes, a partition replace on an
  *unpartitioned* target puts the recomputed rows in their own file, so the
  model downstream can now narrow (where pyiceberg's overwrite produced one
  rewritten file spanning everything).

### Verified

* The whole suite passes on both paths (163 tests each);
  `DRUMLIN_TEST_IO=arrow` runs it on the pyiceberg/Arrow path.
* `tests/test_native_io.py`: native reads and writes are actually taken; a
  partition recompute scans only the region's files; append mode scans only
  new files; schema evolution and `bucket` targets fall back; an empty result
  still records the state.
* Mutations caught: native writes skipping the delete (54 failures), native
  reads skipping the open-end fill (6).
* TPC-H sf 0.1, all 22 queries correct either way. drumlin time native vs
  Arrow: initial build 4.3 s vs 6.9 s, a refresh cycle 9.2 s vs 12.0 s (the
  cycle's remaining time is mostly deciding, not I/O). Harness:
  `--arrow-io`.

---

## Stage 9: aggregates maintained by signed deltas

### What changed for users

Nothing to write. A model whose plan is a `SUM` / `COUNT` / `AVG` aggregate
over a select-project-join-union subplan (inner joins, UNION ALL) is now
*maintained*: changed input rows are applied to the aggregate, wherever in
history they landed, instead of recomputing. `Project(...,
maintain_aggregates=False)` opts out. A new action kind:

    aggregate  mart.by_k   raw.sales changed: 1 new snapshot(s) (delete); 1 row(s) removed, 0 added ...;
                           applying 1 changed row(s), signed, to the aggregate's state

What the plan does above the aggregate is kept: projections, `HAVING`,
`ORDER BY ... LIMIT`, expressions over measures (`100 * sum(a) / sum(b)`).
It runs over the finished state, so it always sees every group.

### How

* **Signs.** Changed rows come from the content diff (removed: −1, added:
  +1; an update is both) or from appended files (+1). The plan below the
  aggregate goes through the delta rule (stage 3.3); each term is linear in
  its one delta read, so it runs once over the added rows (+1) and once over
  the removed ones (−1). Terms with no rows are skipped.
* **State**, in a hidden table `<model>__drumlin_state`, one row per group:
  `__n` (rows), and per measure `c_j` (non-NULL arguments) and, for SUM/AVG,
  `s_j` (their sum). Finished: `SUM = s_j if c_j > 0`, `COUNT = c_j`,
  `AVG = s_j / c_j` (decimal / integer, truncating like the engine's AVG).
  A group whose `__n` reaches 0 is gone; a global aggregate keeps its row.
* **Output**: the aggregate in the plan is replaced by a read of the
  finished state, and the rest of the plan runs as written.
* **Consistency**: the state is committed first, with the input snapshots
  it reflects. If the target's write then fails, the state's inputs don't
  match the target's, and the next run rebuilds both instead of using it.
* **Cost guard**: each delta term reads every other input in full. Where
  two joined inputs both changed, that's more than a recompute, so drumlin
  recomputes when the terms would read over `max_recompute_fraction` of the
  inputs' files (as for partition recomputes), and says so.

Not maintained: `MIN` / `MAX` / `COUNT(DISTINCT)` (not invertible; DataFusion
rewrites the latter into nested aggregates), outer / semi / anti joins
below the aggregate, grouping sets, filtered measures, gated and history
models. Each says why (`CompiledModel.not_maintained_because`).

Floating-point sums maintained this way can differ from a recompute in the
last digits (addition isn't associative); decimals and integers are exact.

### Found and fixed

* **Columns used only inside a CAST were invisible.** The plan walkers
  skipped every protobuf field named `input` to avoid descending into child
  relations, but `Expression.Cast` names its operand `input` too. So
  `avg(q)` over an integer `q` (cast to float) didn't count `q` as used, and
  the content diff, which compares only used columns, could call a change to
  `q` "content unchanged". The same skip hid window functions and subqueries
  inside a CAST from the row-local and appendable checks. Present since stage
  2.3 / 3.2.1.

### Verified

* `tests/test_signed.py` (10): deletes, updates moving rows between groups,
  appends, new and vanishing groups, a global aggregate emptied, joins below
  the aggregate (both sides changing, forced past the guard; fact changes
  with a static dimension, which scans only the dimension), a stale state
  rebuilt, too many changed rows, `plan()` predicting it downstream.
* `DRUMLIN_TEST_SIGNED=verify` runs the whole suite with maintenance on and
  checks every maintained output against a recompute: 66 runs across the
  existing scenarios (type-2 dimensions, merge-on-read, rollbacks,
  compactions, open ends), no divergence. (Elsewhere the suite runs with it
  off, so the partition machinery stays covered.)
* Mutations caught: removed rows added instead of subtracted; the stored
  state ignored.
* TPC-H (`--no-signed` to compare). Pipeline refresh, sf 0.1: Q1, Q6, Q14
  and Q19 are maintained and read 12–13% of the input files (from 55–100%);
  all 22 queries still match the rebuild and DuckDB. Joins with both sides
  changing (Q3, Q5, Q7–Q10, Q12) recompute, by the guard. The spec refresh
  maintains nothing: RF2's deletes are spread over every file, and
  copy-on-write rewrites them all, so the diff would read the whole table.
  **Time: no gain at these sizes.** DataFusion recomputes a local sf 1
  lineitem in 0.2–0.5 s, comparable to drumlin's fixed costs per run (the
  diff, the state commit); the reduction in data read only pays off where
  reads cost more (object stores, larger tables).
