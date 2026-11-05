import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import DayTransform, MonthTransform

import drumlin
from drumlin.partitions import KeyRegion, Range, _merge


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    return cat


def make(catalog, name, schema, partition=None):
    table = catalog.create_table(name, schema=schema)
    if partition:
        with table.update_spec() as spec:
            for column, transform in partition:
                spec.add_field(column, transform)
    return table


def append(catalog, name, rows):
    table = catalog.load_table(name)
    table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))


def contents(catalog, name):
    return sorted(
        catalog.load_table(name).scan().to_arrow().to_pylist(),
        key=lambda r: tuple(str(v) for v in r.values()),
    )


def from_scratch(catalog, *models):
    project = drumlin.Project(catalog, models)
    tables, out = {}, {}
    for name, cm in project.compile().items():
        [src] = cm.inputs
        data = tables.get(src) or catalog.load_table(src).scan().to_arrow()
        tables[name] = project.engine.execute(cm.plan, {src: data})
        out[name] = sorted(tables[name].to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))
    return out


ORDERS = pa.schema([("id", pa.int64()), ("country", pa.string()), ("store", pa.int64()), ("amount", pa.float64())])


@drumlin.model("mart.by_country")
def by_country(table):
    return table("raw.orders").group_by("country").agg(sub.f.sum(sub.col("amount")).alias("revenue"))


@drumlin.model("mart.by_store")
def by_store(table):
    return table("raw.orders").group_by("store").agg(sub.f.count(sub.col("id")).alias("orders"))


def clustered_orders(catalog):
    """Unpartitioned, but loaded one country / store block at a time."""
    make(catalog, "raw.orders", ORDERS)
    for i, country in enumerate(["GE", "US", "FR", "DE"]):
        append(catalog, "raw.orders", [
            {"id": 10 * i + j, "country": country, "store": 10 * i + j, "amount": float(j)}
            for j in range(1, 6)
        ])


# -- column stats -------------------------------------------------------------


def test_stats_give_exact_values_for_clustered_columns(catalog):
    clustered_orders(catalog)
    project = drumlin.Project(catalog, [by_country])
    project.run()
    append(catalog, "raw.orders", [{"id": 99, "country": "GE", "store": 1, "amount": 100.0}])

    [action] = project.run()
    assert action.kind == "partitions"
    change = action.partitions
    assert change.source_column == "country"
    assert change.region == KeyRegion(frozenset({"GE"}), (), frozenset({"stats"}))
    assert change.files == (2, 5)
    assert action.reasons[-1] == "recomputing country in 'GE' (from stats, 2 of 5 file(s))"
    assert contents(catalog, "mart.by_country") == from_scratch(catalog, by_country)["mart.by_country"]


def test_stats_give_ranges(catalog):
    clustered_orders(catalog)
    project = drumlin.Project(catalog, [by_store])
    project.run()
    append(catalog, "raw.orders", [
        {"id": 100 + s, "country": "US", "store": s, "amount": 1.0} for s in (12, 13, 15)
    ])

    [action] = project.run()
    assert action.kind == "partitions"
    assert action.partitions.region.ranges == (Range(12, 15),)
    assert action.partitions.files == (2, 5)  # the 11..15 block and the new file
    assert contents(catalog, "mart.by_store") == from_scratch(catalog, by_store)["mart.by_store"]


def test_best_column_is_chosen_by_files_touched(catalog):
    clustered_orders(catalog)

    @drumlin.model("mart.by_country_store")
    def both(table):
        return table("raw.orders").group_by("country", "store").agg(
            sub.f.sum(sub.col("amount")).alias("revenue")
        )

    project = drumlin.Project(catalog, [both])
    project.run()
    # The new file holds countries GE and US, stores 2 and 3. On country its
    # stats give the range ['GE', 'US'], which also overlaps the GE and US
    # blocks: 3 files. On store they give [2, 3]: just the 1..5 block, 2 files.
    append(catalog, "raw.orders", [
        {"id": 98, "country": "GE", "store": 2, "amount": 1.0},
        {"id": 99, "country": "US", "store": 3, "amount": 1.0},
    ])
    [action] = project.run()
    assert action.kind == "partitions"
    assert action.partitions.source_column == "store"
    assert action.partitions.files == (2, 5)
    expected = from_scratch(catalog, both)["mart.by_country_store"]
    assert contents(catalog, "mart.by_country_store") == expected


def test_delete_uses_stats_of_removed_files(catalog):
    clustered_orders(catalog)
    project = drumlin.Project(catalog, [by_country])
    project.run()
    catalog.load_table("raw.orders").delete("id = 13")  # rewrites the US file only

    [action] = project.run()
    assert action.kind == "partitions"
    assert action.partitions.region.values == {"US"}
    assert contents(catalog, "mart.by_country") == from_scratch(catalog, by_country)["mart.by_country"]


def test_null_values_from_stats(catalog):
    clustered_orders(catalog)
    project = drumlin.Project(catalog, [by_country])
    project.run()
    append(catalog, "raw.orders", [{"id": 97, "country": None, "store": 1, "amount": 7.0}])

    [action] = project.run()
    assert action.kind == "partitions"
    assert action.partitions.region.values == {None}
    assert contents(catalog, "mart.by_country") == from_scratch(catalog, by_country)["mart.by_country"]


def test_truncated_string_bounds_are_ranges_not_values(catalog):
    schema = pa.schema([("customer", pa.string()), ("amount", pa.float64())])
    make(catalog, "raw.payments", schema)
    prefix = "customer-0000000000-"  # longer than the 16-character bound
    for c in ["a", "b", "c"]:
        append(catalog, "raw.payments", [{"customer": prefix + c, "amount": 1.0}])

    @drumlin.model("mart.per_customer")
    def per_customer(table):
        return table("raw.payments").group_by("customer").agg(sub.f.sum(sub.col("amount")).alias("total"))

    project = drumlin.Project(catalog, [per_customer], max_recompute_fraction=1.0)
    project.run()
    append(catalog, "raw.payments", [{"customer": prefix + "b", "amount": 5.0}])

    [action] = project.run()
    assert action.kind == "partitions"
    assert action.partitions.region.values == set()
    assert len(action.partitions.region.ranges) == 1
    assert contents(catalog, "mart.per_customer") == from_scratch(catalog, per_customer)["mart.per_customer"]


# -- hidden partitions ------------------------------------------------------------

EVENTS = pa.schema([("ts", pa.timestamp("us")), ("user", pa.string()), ("value", pa.int64())])


def at(day, hour):
    return dt.datetime(2026, 1, day, hour)


@drumlin.model("mart.big_events")
def big_events(table):
    return table("raw.events").filter(sub.col("value") > 1)


@drumlin.model("mart.events_per_ts")
def events_per_ts(table):
    return table("mart.big_events").group_by("ts").agg(sub.f.count(sub.col("user")).alias("n"))


def test_day_transform_gives_time_range(catalog):
    make(catalog, "raw.events", EVENTS, [("ts", DayTransform())])
    append(catalog, "raw.events", [
        {"ts": at(d, h), "user": u, "value": v}
        for d in (1, 2, 3) for h, u, v in [(3, "a", 5), (9, "b", 1), (15, "c", 7)]
    ])
    project = drumlin.Project(catalog, [big_events, events_per_ts], content_diff_max_rows=0)
    project.run()
    # the target mirrors the hidden partition, so the chain stays narrow
    assert [f.transform for f in catalog.load_table("mart.big_events").spec().fields] == [DayTransform()]

    catalog.load_table("raw.events").delete("user = 'c' AND ts >= '2026-01-02T00:00:00' AND ts < '2026-01-03T00:00:00'")
    actions = project.run()
    assert [a.kind for a in actions] == ["partitions", "partitions"]
    region = actions[0].partitions.region
    assert "transform" in region.sources and "stats" in region.sources
    # the day range [2026-01-02, 2026-01-03) intersected with the files' stats
    [r] = region.ranges
    assert dt.datetime(2026, 1, 2) <= r.lo and r.hi <= dt.datetime(2026, 1, 3)
    expected = from_scratch(catalog, big_events, events_per_ts)
    assert contents(catalog, "mart.big_events") == expected["mart.big_events"]
    assert contents(catalog, "mart.events_per_ts") == expected["mart.events_per_ts"]


def test_month_transform_on_date(catalog):
    schema = pa.schema([("d", pa.date32()), ("v", pa.int64())])
    make(catalog, "raw.daily", schema, [("d", MonthTransform())])
    append(catalog, "raw.daily", [{"d": dt.date(2026, m, x), "v": 1} for m in (1, 2, 3) for x in (1, 28)])

    @drumlin.model("mart.per_day")
    def per_day(table):
        return table("raw.daily").group_by("d").agg(sub.f.sum(sub.col("v")).alias("total"))

    project = drumlin.Project(catalog, [per_day])
    project.run()
    append(catalog, "raw.daily", [{"d": dt.date(2026, 2, 10), "v": 5}])

    [action] = project.run()
    assert action.kind == "partitions"
    # exact value from the new file's stats; month range [2026-02-01, 2026-03-01) is wider
    assert action.partitions.region.values == {dt.date(2026, 2, 10)}
    assert contents(catalog, "mart.per_day") == from_scratch(catalog, per_day)["mart.per_day"]


# -- region arithmetic ---------------------------------------------------------------


def test_ranges_merge():
    assert _merge([Range(5, 9), Range(1, 3), Range(2, 6)]) == [Range(1, 9)]
    assert _merge([Range(1, 2, False), Range(2, 3)]) == [Range(1, 3)]
    assert _merge([Range(1, 2), Range(4, 5)]) == [Range(1, 2), Range(4, 5)]


def test_region_filter_selects_values_nulls_and_ranges():
    region = KeyRegion(frozenset({"a", None}), (Range(1, 2, False),))
    text = repr(region.filter("c"))
    assert "In" in text or "EqualTo" in text
    assert "IsNull" in text and "LessThan" in text
