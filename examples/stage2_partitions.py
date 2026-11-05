"""Stage 2.2 walkthrough: changed partitions are tracked through the plan.

    uv run python examples/stage2_partitions.py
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

schema = pa.schema(
    [("id", pa.int64()), ("day", pa.date32()), ("country", pa.string()), ("amount", pa.float64())]
)
sales = catalog.create_table("raw.sales", schema=schema)
with sales.update_spec() as spec:
    spec.add_identity("day")  # the only thing drumlin needs from you: a partitioned source


def add(*rows):
    sales.append(pa.Table.from_pylist([dict(zip(schema.names, r)) for r in rows], schema=schema))


d = [dt.date(2026, 1, i) for i in range(1, 4)]
add((1, d[0], "GE", 10.0), (2, d[0], "US", 20.0), (3, d[1], "GE", 30.0), (4, d[2], "US", 40.0))


@drumlin.model("mart.big_sales")
def big_sales(table):
    return table("raw.sales").filter(sub.col("amount") > 15.0)


@drumlin.model("mart.daily")
def daily(table):
    return (
        table("mart.big_sales")
        .group_by("day", "country")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


@drumlin.model("mart.daily_total")
def daily_total(table):
    return table("mart.daily").group_by("day").agg(sub.f.sum(sub.col("revenue")).alias("total"))


@drumlin.model("mart.by_country")
def by_country(table):
    return table("mart.big_sales").group_by("country").agg(sub.f.sum(sub.col("amount")).alias("revenue"))


project = drumlin.Project(catalog, [big_sales, daily, daily_total, by_country])


def show(title, actions):
    print(f"\n== {title}")
    for a in actions:
        print("  ", a)


for name, cm in project.compile().items():
    print(f"{name:<18} partition keys {cm.partition_keys}")

project.run()
for name in ["mart.big_sales", "mart.daily", "mart.daily_total"]:
    print(f"{name} partitioned by", [f.name for f in catalog.load_table(name).spec().fields])

add((5, d[1], "US", 70.0))
show("plan after appending one row for 2026-01-02", project.plan())
show("run", project.run())

sales.delete("id = 4")
show("run after deleting the only big row of 2026-01-03", project.run())

print("\nmart.daily_total:")
for row in sorted(catalog.load_table("mart.daily_total").scan().to_arrow().to_pylist(), key=lambda r: r["day"]):
    print("  ", row)
