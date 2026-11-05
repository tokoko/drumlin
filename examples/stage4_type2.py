"""Stage 4 walkthrough: a fact table joined to a type-2 dimension.

    uv run python examples/stage4_type2.py

Facts are day-partitioned orders. The dimension keeps every version of a
customer with a validity range [valid_from, valid_to), NULL valid_to meaning
"still current". drumlin finds from the plan that output day `d` depends only
on the dimension rows valid on `d`, and recomputes exactly the days whose
valid version changed.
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
day = [dt.date(2026, 1, i) for i in range(1, 9)]

# -- sources ----------------------------------------------------------------

orders = catalog.create_table("raw.orders", schema=pa.schema([
    ("id", pa.int64()), ("day", pa.date32()), ("customer", pa.int64()), ("amount", pa.float64()),
]))
with orders.update_spec() as spec:
    spec.add_identity("day")
orders.append(pa.Table.from_pylist(
    [{"id": 10 * c + i, "day": d, "customer": c, "amount": 10.0} for c in (1, 2, 3) for i, d in enumerate(day)],
    schema=orders.schema().as_arrow(),
))

history_schema = pa.schema([
    ("customer_id", pa.int64()), ("segment", pa.string()), ("address", pa.string()),
    ("valid_from", pa.date32()), ("valid_to", pa.date32()),
])
history = catalog.create_table("raw.customer_history", schema=history_schema)
for c, segment in [(1, "smb"), (2, "smb"), (3, "enterprise")]:
    history.append(pa.Table.from_pylist(  # one file per customer
        [{"customer_id": c, "segment": segment, "address": f"street {c}", "valid_from": day[0], "valid_to": None}],
        schema=history_schema,
    ))


def scd2_load(customer: int, on: dt.date, **changes):
    """Close the customer's current version on `on` and add the new one (copy-on-write)."""
    table = catalog.load_table("raw.customer_history")
    rows = table.scan(row_filter=f"customer_id = {customer}").to_arrow().to_pylist()
    *closed, current = sorted(rows, key=lambda r: r["valid_from"])
    new_rows = closed + [{**current, "valid_to": on}, {**current, **changes, "valid_from": on}]
    table.overwrite(pa.Table.from_pylist(new_rows, schema=history_schema), overwrite_filter=f"customer_id = {customer}")


# -- the model ----------------------------------------------------------------

# "the customer's version that was valid on the order's day"
VALID_ON_ORDER_DAY = (
    (sub.col("customer") == sub.col("customer_id"))
    & (sub.col("day") >= sub.col("valid_from"))
    & (sub.col("valid_to").is_null() | (sub.col("day") < sub.col("valid_to")))
)


@drumlin.model("mart.revenue_by_segment")
def revenue_by_segment(table):
    return (
        table("raw.orders")
        .join(table("raw.customer_history"), on=VALID_ON_ORDER_DAY)
        .group_by("day", "segment")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


project = drumlin.Project(catalog, [revenue_by_segment])


def show(title):
    print(f"\n== {title}")
    for action in project.run():
        print(f"   {action.kind}: " + "\n      ".join(action.reasons))


def revenue():
    rows = catalog.load_table("mart.revenue_by_segment").scan().to_arrow().to_pylist()
    print("   day         " + "  ".join(f"{s:>10}" for s in ("smb", "enterprise", "gov")))
    for d in day:
        by = {r["segment"]: r["revenue"] for r in rows if r["day"] == d}
        print(f"   {d}  " + "  ".join(f"{by.get(s, 0):>10.0f}" for s in ("smb", "enterprise", "gov")))


compiled = project.compile()["mart.revenue_by_segment"]
print("bindings of `day`:", {t: str(b) for t, b in compiled.partition_keys["day"].items()})

show("first run")
revenue()

scd2_load(2, on=day[5], segment="gov")
show("customer 2 moves from smb to gov on Jan 6")
revenue()

scd2_load(1, on=day[3], address="new street")
show("customer 1 moves house on Jan 4 (the model never reads `address`)")
