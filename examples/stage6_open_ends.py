"""Stage 6.2 walkthrough: a fact table joined to a type-2 dimension whose
open ends are filled with its as-of.

    uv run python examples/stage6_open_ends.py

The model joins with the plain `valid_from <= day < valid_to`, without any
`valid_to IS NULL` handling: drumlin replaces open ends with the end the
dimension's as-of implies, on every read.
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
J = [None] + [dt.date(2026, 1, i) for i in range(1, 32)]

orders_schema = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("customer", pa.int64()), ("amount", pa.float64())])
orders = catalog.create_table("raw.orders", schema=orders_schema)
with orders.update_spec() as spec:
    spec.add_identity("day")
orders.append(pa.Table.from_pylist(  # orders already in through Jan 10
    [{"id": 100 * c + d, "day": J[d], "customer": c, "amount": 10.0} for c in (1, 2, 3) for d in range(1, 11)],
    schema=orders_schema,
))

history_schema = pa.schema([("customer_id", pa.int64()), ("segment", pa.string()),
                            ("valid_from", pa.date32()), ("valid_to", pa.date32())])
# The table says where its as-of lives, and that its open ends may be filled with it.
history = catalog.create_table("raw.customer_history", schema=history_schema, properties={
    "drumlin.as-of-source": "snapshot-property:as-of",
    "drumlin.open-end": "valid_to",
})
history.append(pa.Table.from_pylist(
    [{"customer_id": c, "segment": s, "valid_from": J[1], "valid_to": None}
     for c, s in [(1, "smb"), (2, "smb"), (3, "enterprise")]], schema=history_schema,
), snapshot_properties={"as-of": J[7].isoformat()})


def dimension_load(as_of, change=None):
    """A daily SCD2 load stamped with its as-of; `change` = (customer, segment, since)."""
    table = catalog.load_table("raw.customer_history")
    props = {"as-of": as_of.isoformat()}
    if change is None:
        table.append(history_schema.empty_table(), snapshot_properties=props)
        return
    customer, segment, since = change
    *closed, current = sorted(table.scan(row_filter=f"customer_id = {customer}").to_arrow().to_pylist(),
                              key=lambda r: r["valid_from"])
    table.overwrite(pa.Table.from_pylist(
        closed + [{**current, "valid_to": since}, {**current, "segment": segment, "valid_from": since}],
        schema=history_schema), overwrite_filter=f"customer_id = {customer}", snapshot_properties=props)


# no NULL handling: open rows are valid through the dimension's as-of
VALID = ((sub.col("customer") == sub.col("customer_id"))
         & (sub.col("day") >= sub.col("valid_from"))
         & (sub.col("day") < sub.col("valid_to")))


@drumlin.model("mart.revenue_by_segment")
def revenue_by_segment(table):
    return (table("raw.orders").join(table("raw.customer_history"), on=VALID)
            .group_by("day", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue")))


project = drumlin.Project(catalog, [revenue_by_segment])


def step(title):
    print(f"\n== {title}")
    for action in project.run():
        print(f"   {action.kind}: " + "\n      ".join(r for r in action.reasons if "snapshot(s)" not in r))
    rows = catalog.load_table("mart.revenue_by_segment").scan().to_arrow().to_pylist()
    for d in sorted({r["day"] for r in rows})[-3:]:
        print(f"   {d}: " + ", ".join(f"{r['segment']}={r['revenue']:.0f}"
                                     for r in sorted((r for r in rows if r["day"] == d), key=lambda r: r["segment"])))
    print("   published through:", max(r["day"] for r in rows))


step("first run: orders through Jan 10, dimension as of Jan 7")
dimension_load(J[8])
step("Jan 8 load: nothing changed, the dimension is now as of Jan 8")
dimension_load(J[9], change=(2, "gov", J[6]))
step("Jan 9 load: customer 2 has been gov since Jan 6")
