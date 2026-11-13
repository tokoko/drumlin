"""How incremental can drumlin keep TPC-H?

    uv run --group bench python benchmarks/tpch/harness.py --refresh spec --sf 0.01 --cycles 3
    uv run --group bench python benchmarks/tpch/harness.py --refresh pipeline --sf 0.01 --cycles 3

The 22 TPC-H queries become drumlin SQL models (top-level ORDER BY / LIMIT
dropped: a stored table has no order). After an initial build, each cycle
changes the data and runs the project again. Two kinds of change:

* spec: TPC-H's refresh functions. RF1 inserts 0.1% new orders with their
  lineitems, RF2 deletes 0.1% existing ones. Their dates are spread over the
  whole 1992-1998 range, as dbgen's are.
* pipeline: the initial load stops at a cutoff date; each cycle appends the
  next day's orders and lineitems, plus a late correction to some lineitems
  of the previous day.

Per query and cycle: what drumlin did, the share of input files it read, the
rows it wrote, the time, and whether the result equals DuckDB running the
original SQL on the current data (an engine independent of DataFusion).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import tempfile
import time
from collections import Counter
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import In
from pyiceberg.transforms import MonthTransform

import drumlin
from drumlin.engine import normalize

TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
PARTITIONED = {"orders": "o_orderdate", "lineitem": "l_shipdate"}


# -- data ----------------------------------------------------------------------------------


def generate(sf: float) -> dict[str, pa.Table]:
    con = duckdb.connect()
    con.sql("INSTALL tpch; LOAD tpch")
    con.sql(f"CALL dbgen(sf={sf})")
    return {t: normalize(con.sql(f"SELECT * FROM {t}").arrow().read_all()) for t in TABLES}


def queries() -> dict[int, str]:
    con = duckdb.connect()
    con.sql("INSTALL tpch; LOAD tpch")
    return dict(con.sql("SELECT query_nr, query FROM tpch_queries()").fetchall())


def sample(keys: pa.Array, bucket: int, of: int = 1000) -> pa.Array:
    """A deterministic ~1/of sample of order keys: those hashing to ``bucket``."""
    hashed = pc.bit_wise_and(pc.multiply(keys, pa.scalar(2654435761, pa.int64())), pa.scalar(0x7FFFFFFF, pa.int64()))
    return pc.equal(pc.remainder(hashed, pa.scalar(of, pa.int64())), pa.scalar(bucket, pa.int64()))


def orders_of(data: dict[str, pa.Table], mask: pa.Array) -> tuple[pa.Table, pa.Table]:
    orders = data["orders"].filter(mask)
    lines = data["lineitem"].filter(pc.is_in(data["lineitem"]["l_orderkey"], value_set=orders["o_orderkey"]))
    return orders, lines


def without(data: dict[str, pa.Table], orders: pa.Table) -> dict[str, pa.Table]:
    keys = orders["o_orderkey"]
    return {**data,
            "orders": data["orders"].filter(pc.invert(pc.is_in(data["orders"]["o_orderkey"], value_set=keys))),
            "lineitem": data["lineitem"].filter(pc.invert(pc.is_in(data["lineitem"]["l_orderkey"], value_set=keys)))}


def load(catalog, data: dict[str, pa.Table]) -> None:
    catalog.create_namespace("tpch")
    for name, table in data.items():
        t = catalog.create_table(f"tpch.{name}", schema=table.schema)
        if name in PARTITIONED:
            with t.update_spec() as spec:
                spec.add_field(PARTITIONED[name], MonthTransform())
        t.append(table)


# -- refreshes ------------------------------------------------------------------------------


class Spec:
    """RF1 / RF2: 0.1% of orders inserted, 0.1% deleted, dates all over history."""

    def __init__(self, data, cycles):
        self.batches = [orders_of(data, sample(data["orders"]["o_orderkey"], 1 + i)) for i in range(cycles)]
        held = pa.concat_tables([o for o, _ in self.batches])
        self.initial = without(data, held)

    def apply(self, catalog, cycle):
        orders, lines = self.batches[cycle]
        catalog.load_table("tpch.orders").append(orders)          # RF1
        catalog.load_table("tpch.lineitem").append(lines)
        current = catalog.load_table("tpch.orders").scan(selected_fields=("o_orderkey",)).to_arrow()
        victims = current["o_orderkey"].filter(sample(current["o_orderkey"], 500 + cycle))
        keys = set(victims.to_pylist())                           # RF2 (a few hundred keys at most)
        catalog.load_table("tpch.orders").delete(In("o_orderkey", keys))
        catalog.load_table("tpch.lineitem").delete(In("l_orderkey", keys))
        return f"RF1 +{orders.num_rows} orders / +{lines.num_rows} lineitems, RF2 -{len(keys)} orders"


class Pipeline:
    """New days arrive in order; a late correction touches the previous day."""

    def __init__(self, data, cycles):
        dates = sorted(set(data["orders"]["o_orderdate"].to_pylist()))
        self.days = dates[-cycles:]
        self.initial = without(data, data["orders"].filter(pc.is_in(data["orders"]["o_orderdate"], value_set=pa.array(self.days))))
        self.data = data

    def apply(self, catalog, cycle):
        day = self.days[cycle]
        orders, lines = orders_of(self.data, pc.equal(self.data["orders"]["o_orderdate"], pa.scalar(day)))
        catalog.load_table("tpch.orders").append(orders)
        catalog.load_table("tpch.lineitem").append(lines)
        note = f"day {day}: +{orders.num_rows} orders / +{lines.num_rows} lineitems"
        if cycle > 0:  # late correction: discounts of a few of yesterday's lineitems
            yesterday, _ = orders_of(self.data, pc.equal(self.data["orders"]["o_orderdate"], pa.scalar(self.days[cycle - 1])))
            keys = set(yesterday["o_orderkey"].to_pylist()[:3])
            lineitem = catalog.load_table("tpch.lineitem")
            fixed = lineitem.scan(row_filter=In("l_orderkey", keys)).to_arrow()
            fixed = fixed.set_column(fixed.schema.get_field_index("l_discount"), "l_discount",
                                     pc.cast(pc.multiply(pc.cast(fixed["l_discount"], pa.float64()), 0.5),
                                             fixed.schema.field("l_discount").type))
            lineitem.overwrite(normalize(fixed).cast(lineitem.schema().as_arrow()), overwrite_filter=In("l_orderkey", keys))
            note += f"; corrected {fixed.num_rows} lineitems of {self.days[cycle - 1]}"
        return note


# -- checking -------------------------------------------------------------------------------


def unordered(sql: str) -> str:
    """The query without its final ORDER BY / LIMIT, for DuckDB to match drumlin's model."""
    return re.sub(r"\border\s+by\b[^;()]*?(\blimit\s+\d+\s*)?;?\s*$", "", sql.strip(), flags=re.I | re.S)


def canonical(rows: list[dict], digits: int = 12) -> Counter:
    """Rows as a multiset; numbers to ``digits`` significant digits (engines
    disagree on decimal scales and AVG result types)."""
    def value(v):
        if isinstance(v, (float, Decimal)):
            return float(f"{float(v):.{digits}g}")
        return v
    # by position: engines name unaliased expressions differently
    # (DataFusion "sum(lineitem.l_quantity)", DuckDB "sum(l_quantity)")
    return Counter(tuple(value(v) for v in r.values()) for r in rows)


def duckdb_result(catalog, sql: str) -> Counter:
    con = duckdb.connect()
    for t in TABLES:
        con.register(t, catalog.load_table(f"tpch.{t}").scan().to_arrow())
    return canonical(con.sql(unordered(sql)).arrow().read_all().to_pylist(), digits=4)


def rebuild(project, cm, catalog) -> Counter:
    """The same plan computed from scratch on the current data."""
    inputs = {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs}
    return canonical(project.engine.execute(cm.plan, inputs).to_pylist())


# -- running ---------------------------------------------------------------------------------


def input_files(catalog, cm) -> int:
    return sum(sum(1 for _ in catalog.load_table(n).scan().plan_files()) for n in cm.inputs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--refresh", choices=["spec", "pipeline"], default="spec")
    ap.add_argument("--sf", type=float, default=0.01)
    ap.add_argument("--cycles", type=int, default=3)
    ap.add_argument("--queries", default="1-22")
    ap.add_argument("--out", default=None, help="write results JSON here")
    ap.add_argument("--no-signed", action="store_true",
                    help="don't maintain aggregates by signed deltas (recompute instead)")
    ap.add_argument("--arrow-io", action="store_true",
                    help="read inputs and write targets through pyiceberg/Arrow, not natively")
    args = ap.parse_args()
    wanted = set()
    for part in args.queries.split(","):
        lo, _, hi = part.partition("-")
        wanted |= set(range(int(lo), int(hi or lo) + 1))

    print(f"generating TPC-H sf={args.sf} ...", flush=True)
    data = generate(args.sf)
    refresh = (Spec if args.refresh == "spec" else Pipeline)(data, args.cycles)
    warehouse = tempfile.mkdtemp(prefix="drumlin-tpch-")
    catalog = SqlCatalog("tpch", uri=f"sqlite:///{warehouse}/c.db", warehouse=f"file://{warehouse}")
    load(catalog, refresh.initial)

    sql = {q: s for q, s in queries().items() if q in wanted}
    models = {q: drumlin.sql_model(f"mart.q{q:02d}", s, namespace="tpch", strip_order=True) for q, s in sql.items()}
    project = drumlin.Project(catalog, list(models.values()), native_io=not args.arrow_io,
                              maintain_aggregates=not args.no_signed)
    compiled = project.compile()

    results = {q: [] for q in sql}

    def run(label):
        actions = {a.model: a for a in project.run()}
        for q, m in models.items():
            a = actions[m.name]
            cm = compiled[m.name]
            total = input_files(catalog, cm)
            read = a.partitions.files[0] if a.kind == "partitions" and a.partitions.files else (0 if a.kind == "skip" else total)
            if a.kind == "aggregate" and a.files_read is not None:
                read = a.files_read[0]
            snap = catalog.load_table(m.name).current_snapshot().summary.additional_properties
            stored = catalog.load_table(m.name).scan().to_arrow().to_pylist()
            exact = canonical(stored) == rebuild(project, cm, catalog)
            engines = canonical(stored, digits=4) == duckdb_result(catalog, sql[q])
            why = next((r for r in reversed(a.reasons) if r.startswith("recomputing in full because")),
                       a.reasons[-1] if a.reasons else "")
            results[q].append({
                "cycle": label, "kind": a.kind, "files_read": read, "files_total": total,
                "rows_written": int(snap.get("added-records", 0)), "seconds": round(a.seconds, 3),
                "correct": exact, "duckdb": engines, "why": why,
            })

    started = time.perf_counter()
    run("initial")
    for cycle in range(args.cycles):
        print(f"cycle {cycle + 1}: {refresh.apply(catalog, cycle)}", flush=True)
        run(f"cycle {cycle + 1}")
    print(f"done in {time.perf_counter() - started:.1f}s\n")
    labels = [r["cycle"] for r in next(iter(results.values()))]
    per_run = [sum(rs[i]["seconds"] for rs in results.values()) for i in range(len(labels))]
    print("drumlin time per run (all queries): " + ", ".join(f"{label} {t:.1f}s" for label, t in zip(labels, per_run)))

    report(results, args)
    if args.out:
        Path(args.out).write_text(json.dumps(results, indent=1, default=str))


def report(results, args):
    letter = {"create": "C", "refresh": "R", "partitions": "P", "append": "A", "aggregate": "S", "skip": "-"}
    print(f"refresh={args.refresh} sf={args.sf} cycles={args.cycles}")
    print("query  runs     = rebuild  ≈ DuckDB  read   why not narrower (last cycle)")
    for q, rs in results.items():
        runs = " ".join(letter[r["kind"]] for r in rs)
        correct = "yes" if all(r["correct"] for r in rs) else "NO"
        duck = "yes" if all(r["duckdb"] for r in rs) else "no"
        cycles = rs[1:]
        frac = sum(r["files_read"] for r in cycles) / max(1, sum(r["files_total"] for r in cycles))
        why = cycles[-1]["why"] if cycles and cycles[-1]["kind"] == "refresh" else ""
        why = why.replace("recomputing in full because ", "")
        print(f"Q{q:<4} {runs:<8} {correct:<9} {duck:<9} {frac:>4.0%}   {why[:100]}")


if __name__ == "__main__":
    main()
