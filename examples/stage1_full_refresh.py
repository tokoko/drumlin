"""Stage 1 walkthrough: single-input models, full refresh when an input changes.

    uv run python examples/stage1_full_refresh.py
"""

import tempfile

import pyarrow as pa
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin

# -- a local Iceberg catalog with one source table -------------------------

warehouse = tempfile.mkdtemp()
catalog = SqlCatalog(
    "local", uri=f"sqlite:///{warehouse}/catalog.db", warehouse=f"file://{warehouse}"
)
catalog.create_namespace("raw")
orders = catalog.create_table(
    "raw.orders",
    schema=pa.schema(
        [("id", pa.int64()), ("country", pa.string()), ("amount", pa.float64())]
    ),
)
orders.append(
    pa.table(
        {"id": [1, 2, 3], "country": ["GE", "US", "GE"], "amount": [50.0, 250.0, 400.0]}
    )
)

# -- models ----------------------------------------------------------------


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


project = drumlin.Project(catalog, [big_orders, revenue_by_country])


def show(title, actions):
    print(f"\n== {title}")
    for action in actions:
        print("  ", action)


for name, cm in project.compile().items():
    print(f"{name}: reads {cm.inputs}, fingerprint {cm.fingerprint}")

show("plan (empty warehouse)", project.plan())
show("run", project.run())
show("run again (nothing changed)", project.run())

orders.append(pa.table({"id": [4], "country": ["US"], "amount": [900.0]}))
show("plan after appending to raw.orders", project.plan())
show("run", project.run())


# Same plan written differently: no rebuild.
@drumlin.model("mart.revenue_by_country")
def revenue_by_country_reformatted(t):
    src = t("mart.big_orders")
    revenue = sub.f.sum(sub.col("amount")).alias("revenue")
    return src.group_by("country").agg(revenue)


project = drumlin.Project(catalog, [big_orders, revenue_by_country_reformatted])
show("run after rewriting the model's Python (same plan)", project.run())


# A real change: only this model rebuilds.
@drumlin.model("mart.revenue_by_country")
def revenue_by_country_v2(table):
    return (
        table("mart.big_orders")
        .filter(sub.col("country") != "XX")
        .group_by("country")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


project = drumlin.Project(catalog, [big_orders, revenue_by_country_v2])
show("run after changing the model's logic", project.run())

print("\nmart.revenue_by_country:")
print(catalog.load_table("mart.revenue_by_country").scan().to_arrow().sort_by("country"))
