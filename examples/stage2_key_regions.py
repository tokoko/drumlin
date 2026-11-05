"""Stage 2.3 walkthrough: changed key regions from any metadata Iceberg keeps.

    uv run python examples/stage2_key_regions.py
"""

import datetime as dt
import tempfile

import pyarrow as pa
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import DayTransform

import drumlin

warehouse = tempfile.mkdtemp()
catalog = SqlCatalog("local", uri=f"sqlite:///{warehouse}/c.db", warehouse=f"file://{warehouse}")
catalog.create_namespace("raw")


def append(name, rows):
    table = catalog.load_table(name)
    table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))


# 1. An unpartitioned table, loaded one country at a time: `country` isn't a
#    partition, but every file's stats say it holds a single country.
catalog.create_table(
    "raw.orders",
    schema=pa.schema([("id", pa.int64()), ("country", pa.string()), ("amount", pa.float64())]),
)
for i, country in enumerate(["DE", "FR", "GE", "US"]):
    append("raw.orders", [{"id": 10 * i + j, "country": country, "amount": 1.0} for j in range(5)])

# 2. A table with a hidden partition: day(ts).
events = catalog.create_table(
    "raw.events",
    schema=pa.schema([("ts", pa.timestamp("us")), ("user", pa.string()), ("value", pa.int64())]),
)
with events.update_spec() as spec:
    spec.add_field("ts", DayTransform())
append("raw.events", [
    {"ts": dt.datetime(2026, 1, d, h), "user": u, "value": 5} for d in (1, 2, 3) for h, u in [(3, "a"), (15, "b")]
])


@drumlin.model("mart.revenue_by_country")
def revenue_by_country(table):
    return table("raw.orders").group_by("country").agg(sub.f.sum(sub.col("amount")).alias("revenue"))


@drumlin.model("mart.amount_by_id")
def amount_by_id(table):
    # Not clustered by design, but the new value (50.0) lies outside every old
    # file's bounds on `amount`, so stats still narrow it to the new file.
    return table("raw.orders").group_by("amount").agg(sub.f.count(sub.col("id")).alias("n"))


@drumlin.model("mart.clean_events")
def clean_events(table):
    return table("raw.events").filter(sub.col("user") != "bot")


@drumlin.model("mart.events_per_ts")
def events_per_ts(table):
    return table("mart.clean_events").group_by("ts").agg(sub.f.count(sub.col("user")).alias("n"))


project = drumlin.Project(catalog, [revenue_by_country, amount_by_id, clean_events, events_per_ts])
project.run()
print("mart.clean_events partitioned by",
      [str(f.transform) + "(" + f.name + ")" for f in catalog.load_table("mart.clean_events").spec().fields])

append("raw.orders", [{"id": 99, "country": "GE", "amount": 50.0}])
catalog.load_table("raw.events").delete("user = 'b' AND ts >= '2026-01-02T00:00:00' AND ts < '2026-01-03T00:00:00'")

print()
for action in project.run():
    print(action)
