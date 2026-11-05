"""Stage 5 walkthrough: completeness gating.

    uv run python examples/stage5_gating.py

Today's orders often land before today's customer dimension load. Without
gating, drumlin would publish today with yesterday's segments and fix it
later. With `complete_on="day"`, today waits until the dimension says it is
as of today.
"""

import datetime as dt
import tempfile

import pyarrow as pa
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin

warehouse = tempfile.mkdtemp()
catalog = SqlCatalog("local", uri=f"sqlite:///{warehouse}/c.db", warehouse=f"file://{warehouse}")
catalog.create_namespace("raw")
day = [dt.date(2026, 1, i) for i in range(1, 11)]

orders_schema = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("customer", pa.int64()), ("amount", pa.float64())])
orders = catalog.create_table("raw.orders", schema=orders_schema)
with orders.update_spec() as spec:
    spec.add_identity("day")


def orders_for(d):
    catalog.load_table("raw.orders").append(pa.Table.from_pylist(
        [{"id": 100 * c + d.day, "day": d, "customer": c, "amount": 10.0} for c in (1, 2, 3)], schema=orders_schema
    ))


history_schema = pa.schema([("customer_id", pa.int64()), ("segment", pa.string()),
                            ("valid_from", pa.date32()), ("valid_to", pa.date32())])
# The table's owner says once, in the catalog, where its as-of lives. Every
# project reading it picks that up: no drumlin configuration needed.
history = catalog.create_table("raw.customer_history", schema=history_schema,
                               properties={"drumlin.as-of-source": "snapshot-property:as-of"})
history.append(pa.Table.from_pylist(
    [{"customer_id": c, "segment": s, "valid_from": day[0], "valid_to": None}
     for c, s in [(1, "smb"), (2, "smb"), (3, "enterprise")]], schema=history_schema,
), snapshot_properties={"as-of": "2026-01-07"})  # the loader stamps each load with its as-of


def dimension_load(as_of, change=None):
    table = catalog.load_table("raw.customer_history")
    props = {"as-of": as_of.isoformat()}
    if change is None:
        table.append(history_schema.empty_table(), snapshot_properties=props)
        return
    customer, segment = change
    *closed, current = sorted(table.scan(row_filter=f"customer_id = {customer}").to_arrow().to_pylist(),
                              key=lambda r: r["valid_from"])
    table.overwrite(pa.Table.from_pylist(
        closed + [{**current, "valid_to": as_of}, {**current, "segment": segment, "valid_from": as_of}],
        schema=history_schema), overwrite_filter=f"customer_id = {customer}", snapshot_properties=props)


VALID = ((sub.col("customer") == sub.col("customer_id"))
         & (sub.col("day") >= sub.col("valid_from"))
         & (sub.col("valid_to").is_null() | (sub.col("day") < sub.col("valid_to"))))


@drumlin.model("mart.revenue_by_segment", complete_on="day")
def revenue_by_segment(table):
    return (table("raw.orders").join(table("raw.customer_history"), on=VALID)
            .group_by("day", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue")))


project = drumlin.Project(catalog, [revenue_by_segment])


def step(title):
    print(f"\n== {title}")
    for action in project.run():
        print(f"   {action.kind}: " + "\n      ".join(r for r in action.reasons if "snapshot(s)" not in r))
    rows = catalog.load_table("mart.revenue_by_segment").scan().to_arrow().to_pylist()
    print("   published days:", ", ".join(sorted({r['day'].strftime('%b %d') for r in rows})))
    for d in sorted({r["day"] for r in rows})[-2:]:
        print(f"   {d}: " + ", ".join(f"{r['segment']}={r['revenue']:.0f}" for r in sorted(
            (r for r in rows if r["day"] == d), key=lambda r: r["segment"])))


for d in day[:7]:
    orders_for(d)
step("first run: orders and dimension both through Jan 7")

orders_for(day[7])
step("06:00 Jan 8: orders for Jan 8 land, the dimension is still as of Jan 7")

step("07:00: nothing new")

dimension_load(day[7], change=(2, "gov"))
step("09:00: the Jan 8 dimension load (customer 2 is now gov)")

orders_for(day[8])
dimension_load(day[8])
step("Jan 9: orders, then a dimension load with no changes")
