"""Stage 6 walkthrough: storing a history type-2 style.

    uv run python examples/stage6_history.py
    uv run --group spark python examples/stage6_history.py --spark

`raw.customer_snapshots` holds one row per customer per day it exists. The
model's query just passes those rows on; `history=drumlin.scd2.snapshots(...)`
makes drumlin store them as versions (`valid_from`, `valid_to`), collapsing
days where nothing changed. A missing row means the customer was deleted.

With --spark the history is written by Spark: a MERGE into a format-v3,
merge-on-read table, so each change is a deletion vector plus a small file.
"""

import datetime as dt
import sys
import tempfile

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

import drumlin

warehouse = tempfile.mkdtemp()
catalog = SqlCatalog("local", uri=f"sqlite:///{warehouse}/c.db", warehouse=f"file://{warehouse}")
catalog.create_namespace("raw")
J = [None] + [dt.date(2026, 1, i) for i in range(1, 32)]

schema = pa.schema([("customer_id", pa.int64()), ("segment", pa.string()), ("snapshot_date", pa.date32())])
snapshots = catalog.create_table("raw.customer_snapshots", schema=schema)
with snapshots.update_spec() as spec:
    spec.add_identity("snapshot_date")


def snapshot(day, rows):
    catalog.load_table("raw.customer_snapshots").append(pa.Table.from_pylist(
        [{"customer_id": c, "segment": s, "snapshot_date": J[day]} for c, s in rows], schema=schema
    ))


def restate(day, rows):
    catalog.load_table("raw.customer_snapshots").delete(f"snapshot_date = '{J[day].isoformat()}'")
    snapshot(day, rows)


@drumlin.model("dim.customer_history", history=drumlin.scd2.snapshots(key="customer_id", date="snapshot_date"))
def customer_history(table):
    return table("raw.customer_snapshots").select("customer_id", "segment", "snapshot_date")


writer = drumlin.SparkWriter.local(catalog) if "--spark" in sys.argv else None
project = drumlin.Project(catalog, [customer_history], writer=writer)


def step(title):
    print(f"\n== {title}")
    for action in project.run():
        print("  ", action.reasons[-1])
    history = catalog.load_table("dim.customer_history")
    deletes = len({d.file_path for t in history.scan().plan_files() for d in t.delete_files})
    print(f"   customer  segment  valid_from  valid_to      (format v{history.metadata.format_version}, {deletes} deletion vector file(s))")
    for r in sorted(history.scan().to_arrow().to_pylist(), key=lambda r: (r["customer_id"], r["valid_from"])):
        to = r["valid_to"].isoformat() if r["valid_to"] else "(current)"
        print(f"   {r['customer_id']:>8}  {r['segment']:<7}  {r['valid_from']}  {to}")


for day in (1, 2, 3):
    snapshot(day, [(1, "smb"), (2, "smb"), (3, "ent")])
step("snapshots of Jan 1-3, nothing changes")

snapshot(4, [(1, "smb"), (2, "gov"), (3, "ent")])
step("Jan 4: customer 2 is gov")

snapshot(5, [(1, "smb"), (2, "gov")])
step("Jan 5: customer 3 is gone")

restate(2, [(1, "vip"), (2, "smb"), (3, "ent")])
step("Jan 2's snapshot is restated: customer 1 was vip that day")

if writer is not None:
    writer.spark.stop()
