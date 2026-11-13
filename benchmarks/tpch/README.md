# TPC-H: how incremental can drumlin keep it?

```bash
uv run --group bench python benchmarks/tpch/harness.py --refresh spec     --sf 0.01 --cycles 3
uv run --group bench python benchmarks/tpch/harness.py --refresh pipeline --sf 0.01 --cycles 3
```

The 22 TPC-H queries (from DuckDB's `tpch` extension) become drumlin SQL
models (`drumlin.sql_model(..., strip_order=True)`: a top-level ORDER BY /
LIMIT is dropped, since a stored table has no order). Data comes from
DuckDB's `dbgen`, loaded into Iceberg with `orders` / `lineitem` partitioned
by `month()` of their dates. After an initial build, each cycle changes the
data and runs the project again.

* **spec**: TPC-H's refresh functions. RF1 inserts 0.1% new orders with
  their lineitems, RF2 deletes 0.1% existing ones. Dates are spread over the
  whole 1992-1998 range, as dbgen's are.
* **pipeline**: the initial load stops at a cutoff date. Each cycle appends
  the next day's orders and lineitems, plus a late correction to a few
  lineitems of the previous day.

Two checks per query and cycle: **= rebuild**, the stored result equals the
same plan rebuilt from scratch on the current data (exact; this tests
incrementality), and **≈ DuckDB**, it equals DuckDB running the original SQL
(4 significant digits, by column position; a cross-engine sanity check).

## Results (sf 0.01, 3 cycles)

Full output: `results/spec-sf0.01.txt`, `results/pipeline-sf0.01.txt`
(JSON alongside). Runs: C create, R refresh, P partial recompute, - skip.

| | spec (RF1/RF2) | pipeline (new days) |
|---|---|---|
| = rebuild | 22/22, every cycle | 22/22, every cycle |
| ≈ DuckDB | 22/22 | 22/22 |
| skip (input unaffected) | Q2, Q11, Q16 | Q2, Q11, Q16 |
| partial recompute | Q3, Q18 in the last cycle (89% of files read) | Q1 every cycle (57%) |
| full refresh | the other 17 | the other 18 |

## Why most queries refresh

drumlin's own reasons, grouped:

* **No key at all** ("no input column partitions the plan's computation"):
  Q6, Q7, Q8, Q13, Q14, Q17, Q19, Q22. Whole-history aggregates, or
  aggregates whose grouping comes out of an expression. No recompute
  strategy can narrow these; **signed deltas** (roadmap: "Incremental
  aggregation") would maintain them, wherever the change lands.
* **Key not bound in every changed input**: Q4, Q5, Q9, Q10, Q12, Q15, Q20,
  Q21. Groups come from a dimension (`n_name`, `o_orderpriority`,
  `l_shipmode`, …) while facts change. Again, signed deltas through joins.
* **A key, but the change spans it**: Q1 under spec (every return flag
  changes), Q3 and Q18 under pipeline. TPC-H order keys aren't time-ordered,
  so a new day's orders span most of the `o_orderkey` range, and their stats
  ranges cover almost every file.

Conclusion: TPC-H queries are whole-history reports; partition recompute and
the delta rule fit pipeline-style marts (grouped by date, row-level
enrichment), not these. The benchmark is the case for signed deltas, the
next step on the roadmap.

## Bugs it found (fixed)

1. **Filters silently dropped.** DataFusion's optimizer pushed `WHERE`
   clauses into scans (`ReadRel.filter`, with the filtered columns not even
   in the read's projection). Its Substrait consumer hands those to the
   table provider, and the in-memory tables drumlin executes on don't apply
   them. Every query with a `WHERE` was wrong (Q6 by ~90×). drumlin now
   rewrites read filters into explicit FilterRels before execution
   (`engine.explicit_read_filters`).
2. **Fingerprints changed every compile.** DataFusion's Substrait producer
   emits extension declarations in hash-map order, so every SQL model
   "changed" every run. Plans are canonicalized (declarations in anchor
   order) before fingerprinting (`plan.canonical`).
3. **A segfault.** substrait-python's schema inference returned an *empty*
   type for `COUNT(*)` in a DataFusion-produced plan, and building a plan on
   it crashed in protobuf. SQL models now take their output schema from
   DataFusion.
4. **Read projections.** Optimized plans prune columns in reads; drumlin's
   analysis gave up on those reads. It now maps outputs through the
   projection (`plan.read_columns`).

## Native vs Arrow I/O (sf 0.1, one spec cycle)

`--arrow-io` reads and writes through pyiceberg/Arrow instead of natively
(stage 8). All 22 queries are correct either way. drumlin's time for all
queries: initial build 4.3 s native vs 6.9 s Arrow; a refresh cycle 9.2 s vs
12.0 s.

## Signed deltas (stage 9)

`--no-signed` recomputes aggregates instead of maintaining them. Runs show
`S` for a maintained aggregate. Pipeline refresh, sf 0.1, 3 cycles: Q1, Q6,
Q14 and Q19 are maintained and read 12–13% of the input files (55–100%
without); joins whose both sides change recompute by the cost guard (their
delta terms would read more than a recompute). The spec refresh maintains
nothing: RF2's deletes touch every lineitem file, which copy-on-write
rewrites, so the diff would read the whole table. Times are on par with
recomputing at sf 0.1 and sf 1 (fixed per-run costs dominate locally).
