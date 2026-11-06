import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin

D = [dt.date(2026, 1, i) for i in range(1, 6)]
ORDERS = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("cid", pa.int64()), ("amount", pa.float64())])
CUSTOMERS = pa.schema([("customer_id", pa.int64()), ("segment", pa.string())])


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    orders = cat.create_table("raw.orders", schema=ORDERS)
    with orders.update_spec() as spec:
        spec.add_identity("day")
    orders.append(pa.Table.from_pylist(
        [{"id": 10 * c + i, "day": d, "cid": c, "amount": float(c)} for c in (1, 2, 3) for i, d in enumerate(D)],
        schema=ORDERS))
    cat.create_table("raw.customers", schema=CUSTOMERS).append(pa.Table.from_pylist(
        [{"customer_id": 1, "segment": "smb"}, {"customer_id": 2, "segment": "ent"}, {"customer_id": 3, "segment": "smb"}],
        schema=CUSTOMERS))
    return cat


def rows(catalog, name):
    return sorted(catalog.load_table(name).scan().to_arrow().to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))


def from_scratch(catalog, *models):
    """Build every model from scratch, in order, with the engine directly."""
    project = drumlin.Project(catalog, models)
    tables = {}
    for name, cm in project.compile().items():
        inputs = {n: tables.get(n) or catalog.load_table(n).scan().to_arrow() for n in cm.inputs}
        tables[name] = project.engine.execute(cm.plan, inputs)
    return {n: sorted(t.to_pylist(), key=lambda r: tuple(str(v) for v in r.values())) for n, t in tables.items()}


daily = drumlin.sql_model("mart.daily", "SELECT day, SUM(amount) AS revenue FROM orders GROUP BY day", namespace="raw")
by_segment = drumlin.sql_model("mart.by_segment", """
    SELECT o.id, o.day, c.segment
    FROM raw.orders o JOIN raw.customers c ON o.cid = c.customer_id
""")


def test_sql_model_builds_and_names_resolve(catalog):
    project = drumlin.Project(catalog, [daily, by_segment])
    compiled = project.compile()
    assert compiled["mart.daily"].inputs == ["raw.orders"]  # bare name, qualified with the namespace
    assert set(compiled["mart.by_segment"].inputs) == {"raw.orders", "raw.customers"}
    project.run()
    expected = from_scratch(catalog, daily, by_segment)
    assert rows(catalog, "mart.daily") == expected["mart.daily"]
    assert rows(catalog, "mart.by_segment") == expected["mart.by_segment"]


def test_keys_are_found_through_projected_reads(catalog):
    cm = drumlin.Project(catalog, [daily]).compile()["mart.daily"]
    assert cm.partition_keys == {"day": {"raw.orders": "day"}}
    drumlin.Project(catalog, [daily]).run()
    catalog.load_table("raw.orders").append(pa.Table.from_pylist(
        [{"id": 99, "day": D[1], "cid": 1, "amount": 5.0}], schema=ORDERS))
    [action] = drumlin.Project(catalog, [daily]).run()
    assert action.kind == "partitions"
    assert action.partitions.region.values == {D[1]}
    assert rows(catalog, "mart.daily") == from_scratch(catalog, daily)["mart.daily"]


def test_sql_join_appends(catalog):
    project = drumlin.Project(catalog, [by_segment])
    project.run()
    catalog.load_table("raw.orders").append(pa.Table.from_pylist(
        [{"id": 98, "day": D[4], "cid": 2, "amount": 1.0}], schema=ORDERS))
    [action] = project.run()
    assert action.kind == "append"
    assert rows(catalog, "mart.by_segment") == from_scratch(catalog, by_segment)["mart.by_segment"]


def test_sql_and_dataframe_models_read_each_other(catalog):
    @drumlin.model("mart.big_orders")
    def big_orders(table):
        return table("raw.orders").filter(sub.col("amount") > 1.0)

    total = drumlin.sql_model("mart.total", "SELECT day, COUNT(*) AS n FROM mart.big_orders GROUP BY day")

    @drumlin.model("mart.total_days")
    def total_days(table):
        return table("mart.total").filter(sub.col("n") > 1)

    project = drumlin.Project(catalog, [total_days, total, big_orders])
    assert list(project.compile()) == ["mart.big_orders", "mart.total", "mart.total_days"]
    project.run()
    expected = from_scratch(catalog, big_orders, total, total_days)
    assert rows(catalog, "mart.total_days") == expected["mart.total_days"]


def test_strip_order(catalog):
    sql = "SELECT day, SUM(amount) AS revenue FROM raw.orders GROUP BY day ORDER BY revenue DESC LIMIT 2"
    limited = drumlin.Project(catalog, [drumlin.sql_model("mart.top", sql)]).compile()["mart.top"]
    stripped = drumlin.Project(catalog, [drumlin.sql_model("mart.top", sql, strip_order=True)]).compile()["mart.top"]
    assert limited.partition_keys == {}  # LIMIT: nothing can be recomputed partially
    assert stripped.partition_keys == {"day": {"raw.orders": "day"}}


def test_unknown_table_is_an_error(catalog):
    with pytest.raises(Exception, match="nope"):
        drumlin.Project(catalog, [drumlin.sql_model("mart.x", "SELECT * FROM raw.nope")]).compile()
