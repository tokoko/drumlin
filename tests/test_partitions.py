import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin
from drumlin.partitions import changed_partitions
from drumlin.plan import partition_keys

SALES = pa.schema(
    [("id", pa.int64()), ("day", pa.date32()), ("country", pa.string()), ("amount", pa.float64())]
)
D1, D2, D3 = dt.date(2026, 1, 1), dt.date(2026, 1, 2), dt.date(2026, 1, 3)


def test_timestamp_partitions_decode(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    schema = pa.schema([("ts", pa.timestamp("us")), ("v", pa.int64())])
    table = cat.create_table("raw.events", schema=schema)
    with table.update_spec() as spec:
        spec.add_identity("ts")
    at = dt.datetime(2026, 1, 1, 12, 30)
    table.append(pa.Table.from_pylist([{"ts": at, "v": 1}], schema=schema))
    table = table.refresh()
    region = changed_partitions(table, "ts", None, table.current_snapshot().snapshot_id)
    assert region.values == {at}


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    sales = cat.create_table("raw.sales", schema=SALES)
    with sales.update_spec() as spec:
        spec.add_identity("day")
    sales.append(rows([
        (1, D1, "GE", 10.0), (2, D1, "US", 20.0),
        (3, D2, "GE", 30.0), (4, D2, "US", 40.0),
        (5, D3, "GE", 50.0),
    ]))
    return cat


def rows(tuples):
    return pa.Table.from_pylist(
        [dict(zip(SALES.names, t)) for t in tuples], schema=SALES
    )


def sales(catalog):
    return catalog.load_table("raw.sales")


@drumlin.model("mart.daily")
def daily(table):
    return (
        table("raw.sales")
        .group_by("day", "country")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


@drumlin.model("mart.daily_total")
def daily_total(table):
    return table("mart.daily").group_by("day").agg(sub.f.sum(sub.col("revenue")).alias("total"))


@drumlin.model("mart.by_country")
def by_country(table):
    return table("raw.sales").group_by("country").agg(sub.f.sum(sub.col("amount")).alias("revenue"))


def contents(catalog, name):
    return sorted(
        catalog.load_table(name).scan().to_arrow().to_pylist(),
        key=lambda r: tuple(str(v) for v in r.values()),
    )


def from_scratch(catalog, *models):
    """Build ``models`` into a fresh copy of the catalog's sources, for comparison."""
    project = drumlin.Project(catalog, models)
    out = {}
    tables = {"raw.sales": sales(catalog).scan().to_arrow()}
    for name, cm in project.compile().items():
        result = project.engine.execute(cm.plan, {cm.inputs[0]: tables[cm.inputs[0]]})
        tables[name] = result
        out[name] = sorted(result.to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))
    return out


def test_partition_keys_follow_grouping_columns():
    src = sub.read_named_table(["raw", "sales"], {"day": sub.date, "country": sub.string, "amount": sub.fp64})
    assert partition_keys(daily(lambda n: src)) == {
        "day": {"raw.sales": "day"},
        "country": {"raw.sales": "country"},
    }
    renamed = src.select(sub.col("day").alias("d"), "amount").group_by("d").agg(
        sub.f.sum(sub.col("amount")).alias("s")
    )
    assert partition_keys(renamed.to_plan()) == {"d": {"raw.sales": "day"}}
    assert partition_keys(src.select((sub.col("amount") * 2.0).alias("day")).to_plan()) == {}


def test_target_is_partitioned_like_its_input(catalog):
    drumlin.Project(catalog, [daily]).run()
    spec = catalog.load_table("mart.daily").spec()
    assert [f.name for f in spec.fields] == ["day"]


def test_append_to_one_day_recomputes_only_that_day(catalog):
    project = drumlin.Project(catalog, [daily])
    project.run()
    sales(catalog).append(rows([(6, D2, "GE", 5.0)]))

    [action] = project.run()
    assert action.kind == "partitions"
    assert action.partitions.region.values == {D2}
    assert action.reasons[-1] == "recomputing day in 2026-01-02 (from identity, 2 of 4 file(s))"

    snap = catalog.load_table("mart.daily").current_snapshot()
    assert snap.summary["added-records"] == "2"  # (D2, GE) and (D2, US) only
    assert contents(catalog, "mart.daily") == from_scratch(catalog, daily)["mart.daily"]


def test_delete_recomputes_affected_partition(catalog):
    project = drumlin.Project(catalog, [daily])
    project.run()
    sales(catalog).delete("id = 4")  # rewrites the D2 file only

    [action] = project.run()
    assert action.kind == "partitions"
    assert len(action.partitions.region.values) == 1
    assert contents(catalog, "mart.daily") == from_scratch(catalog, daily)["mart.daily"]


def test_partition_that_disappears_is_removed_from_target(catalog):
    project = drumlin.Project(catalog, [daily])
    project.run()
    sales(catalog).delete(f"day = '{D3.isoformat()}'")

    [action] = project.run()
    assert action.kind == "partitions"
    assert D3 not in {r["day"] for r in contents(catalog, "mart.daily")}
    assert contents(catalog, "mart.daily") == from_scratch(catalog, daily)["mart.daily"]


def test_null_partition(catalog):
    project = drumlin.Project(catalog, [daily])
    project.run()
    sales(catalog).append(rows([(7, None, "GE", 1.0)]))
    [action] = project.run()
    assert action.kind == "partitions" and action.partitions.region.values == {None}
    assert "NULL" in action.reasons[-1]
    sales(catalog).append(rows([(8, None, "GE", 2.0)]))
    project.run()
    assert contents(catalog, "mart.daily") == from_scratch(catalog, daily)["mart.daily"]


def test_partitions_propagate_downstream(catalog):
    project = drumlin.Project(catalog, [daily, daily_total])
    project.run()
    sales(catalog).append(rows([(9, D1, "US", 100.0)]))

    planned = project.plan()
    assert [a.kind for a in planned] == ["partitions", "partitions"]
    assert planned[1].partitions.region is None  # known once mart.daily has run

    actions = project.run()
    assert [a.kind for a in actions] == ["partitions", "partitions"]
    assert actions[1].partitions.region.values == actions[0].partitions.region.values
    expected = from_scratch(catalog, daily, daily_total)
    assert contents(catalog, "mart.daily_total") == expected["mart.daily_total"]


def test_aggregate_not_grouped_by_partition_column_refreshes(catalog):
    project = drumlin.Project(catalog, [by_country])
    project.run()
    sales(catalog).append(rows([(10, D1, "GE", 1.0)]))
    [action] = project.run()
    assert action.kind == "refresh"
    # stats bound the change to country 'GE', but every file contains GE rows
    assert "still touches 4 of 4 file(s) of raw.sales" in action.reasons[-1]


def test_row_local_model_still_prefers_append(catalog):
    @drumlin.model("mart.big_sales")
    def big_sales(table):
        return table("raw.sales").filter(sub.col("amount") > 15.0)

    project = drumlin.Project(catalog, [big_sales, daily])
    project.run()
    sales(catalog).append(rows([(11, D3, "US", 99.0)]))
    assert [a.kind for a in project.run()] == ["append", "partitions"]


def test_changed_partitions_skip_maintenance_and_unknown_history(catalog):
    from conftest import compact

    table = sales(catalog)
    start = table.current_snapshot().snapshot_id
    table.append(rows([(12, D1, "GE", 1.0)]))
    table = compact(sales(catalog))
    end = table.current_snapshot().snapshot_id
    assert changed_partitions(table, "day", start, end).values == {D1}
    assert changed_partitions(table, "day", 123, end) is None


@pytest.mark.parametrize("native_io", [False, True])
def test_unpartitioned_target_still_gets_partition_recompute(catalog, native_io):
    # A pre-existing, unpartitioned target with the right columns: drumlin
    # keeps it (no drumlin state -> refresh, same columns -> no recreate).
    catalog.create_namespace("mart")
    catalog.create_table(
        "mart.daily",
        schema=pa.schema([("day", pa.date32()), ("country", pa.string()), ("revenue", pa.float64())]),
    )
    project = drumlin.Project(catalog, [daily, daily_total], native_io=native_io)
    assert [a.kind for a in project.run()] == ["refresh", "create"]
    assert not catalog.load_table("mart.daily").spec().fields

    sales(catalog).append(rows([(13, D2, "US", 1.0)]))
    actions = project.run()
    # The target being unpartitioned doesn't stop its own partition recompute
    # (the replace filter is a row predicate, applied copy-on-write)...
    assert actions[0].kind == "partitions"
    assert contents(catalog, "mart.daily") == from_scratch(catalog, daily)["mart.daily"]
    expected = from_scratch(catalog, daily, daily_total)["mart.daily_total"]
    assert contents(catalog, "mart.daily_total") == expected
    if not native_io:
        # pyiceberg's overwrite puts the replaced day's rows into the same rewritten
        # file as every other day: the next model can't narrow
        assert actions[1].kind == "refresh"
        assert "still touches 2 of 2 file(s) of mart.daily" in actions[1].reasons[-1]
    else:
        # native writes put the recomputed rows in a file of their own: the next
        # model's diff sees exactly the changed day
        assert actions[1].kind == "partitions"
        assert actions[1].partitions.region.values == {D2}
