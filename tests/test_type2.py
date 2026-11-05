import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin
from drumlin.plan import Band

D = [dt.date(2026, 1, i) for i in range(1, 9)]
ORDERS = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("cid", pa.int64()), ("amount", pa.float64())])
HISTORY = pa.schema([
    ("customer_id", pa.int64()), ("segment", pa.string()), ("address", pa.string()),
    ("valid_from", pa.date32()), ("valid_to", pa.date32()),
])


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    orders = cat.create_table("raw.orders", schema=ORDERS)
    with orders.update_spec() as spec:
        spec.add_identity("day")
    orders.append(pa.Table.from_pylist([
        {"id": 100 * c + i, "day": d, "cid": c, "amount": float(c)}
        for c in range(1, 9) for i, d in enumerate(D)
    ], schema=ORDERS))
    history = cat.create_table("raw.customers_history", schema=HISTORY)
    for block in range(4):  # 4 files, 2 customers each
        history.append(pa.Table.from_pylist([
            {"customer_id": c, "segment": "smb" if c % 2 else "ent", "address": f"street {c}",
             "valid_from": D[0], "valid_to": None}
            for c in (2 * block + 1, 2 * block + 2)
        ], schema=HISTORY))
    return cat


def versions(catalog, customer):
    rows = catalog.load_table("raw.customers_history").scan(row_filter=f"customer_id = {customer}").to_arrow()
    return sorted(rows.to_pylist(), key=lambda r: r["valid_from"])


def rewrite(catalog, customer, new_versions):
    """An SCD2 load under copy-on-write: replace all of one customer's versions."""
    catalog.load_table("raw.customers_history").overwrite(
        pa.Table.from_pylist(new_versions, schema=HISTORY), overwrite_filter=f"customer_id = {customer}"
    )


def change_segment(catalog, customer, on, segment):
    *closed, current = versions(catalog, customer)
    rewrite(catalog, customer, closed + [{**current, "valid_to": on}, {**current, "segment": segment, "valid_from": on}])


VALID = (
    (sub.col("cid") == sub.col("customer_id"))
    & (sub.col("day") >= sub.col("valid_from"))
    & (sub.col("valid_to").is_null() | (sub.col("day") < sub.col("valid_to")))
)


@drumlin.model("mart.orders_with_segment")
def orders_with_segment(table):
    return table("raw.orders").join(table("raw.customers_history"), on=VALID).select("id", "day", "cid", "segment")


@drumlin.model("mart.daily_by_segment")
def daily_by_segment(table):
    return (
        table("raw.orders").join(table("raw.customers_history"), on=VALID)
        .group_by("day", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


@drumlin.model("mart.daily_by_segment_left")
def daily_by_segment_left(table):
    return (
        table("raw.orders").join(table("raw.customers_history"), on=VALID, how="left")
        .group_by("day").agg(sub.f.count(sub.col("segment")).alias("matched"))
    )


def rows_of(table):
    return sorted(table.to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))


def from_scratch(catalog, model):
    project = drumlin.Project(catalog, [model])
    cm = project.compile()[model.name]
    return rows_of(project.engine.execute(cm.plan, {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs}))


def run(catalog, *models, **kw):
    actions = drumlin.Project(catalog, models, **kw).run()
    for m in models:
        assert rows_of(catalog.load_table(m.name).scan().to_arrow()) == from_scratch(catalog, m), m.name
    return actions


def test_band_binding():
    from drumlin.plan import partition_keys

    o = sub.read_named_table(["raw", "orders"], {"id": sub.i64, "day": sub.date, "cid": sub.i64, "amount": sub.fp64})
    h = sub.read_named_table(["raw", "customers_history"], {
        "customer_id": sub.i64, "segment": sub.string, "address": sub.string,
        "valid_from": sub.date, "valid_to": sub.date,
    })
    keys = partition_keys(daily_by_segment(lambda n: o if n == "raw.orders" else h))
    assert keys["day"] == {
        "raw.orders": "day",
        "raw.customers_history": Band("valid_from", "valid_to", hi_inclusive=False),
    }


def test_segment_change_recomputes_from_that_day(catalog):
    run(catalog, orders_with_segment, daily_by_segment)
    change_segment(catalog, 3, on=D[5], segment="gov")

    actions = run(catalog, orders_with_segment, daily_by_segment)
    assert [a.kind for a in actions] == ["partitions", "partitions"]
    for a in actions:
        assert a.partitions.target_column == "day"
        assert a.partitions.region.describe() == ">= 2026-01-06"
        assert a.partitions.region.sources == {"validity"}
    # only the rewritten file and the new ones were read, not the whole dimension
    assert "3 changed file(s) read" in actions[0].reasons[0]


def test_retroactive_correction_is_bounded(catalog):
    run(catalog, daily_by_segment)
    [current] = versions(catalog, 5)
    rewrite(catalog, 5, [
        {**current, "valid_to": D[2]},
        {**current, "segment": "gov", "valid_from": D[2], "valid_to": D[4]},
        {**current, "valid_from": D[4]},
    ])
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "partitions"
    assert action.partitions.region.describe() == "[2026-01-03, 2026-01-05)"


def test_change_to_an_unread_column_is_not_a_change(catalog):
    run(catalog, daily_by_segment)
    *closed, current = versions(catalog, 4)
    rewrite(catalog, 4, closed + [{**current, "valid_to": D[3]}, {**current, "address": "new street", "valid_from": D[3]}])
    # The validity columns are read, so the row diff isn't empty (the interval
    # was split in two), but no day sees a different segment: empty region.
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "partitions"
    assert action.reasons[-1] == "no value of day is affected (from validity); recording the new input state only"
    snap = catalog.load_table("mart.daily_by_segment").current_snapshot()
    assert int(snap.summary.additional_properties.get("added-records", "0")) == 0
    [again] = run(catalog, daily_by_segment)
    assert again.kind == "skip"


def test_new_customer_appended(catalog):
    catalog.load_table("raw.orders").append(pa.Table.from_pylist(
        [{"id": 900 + i, "day": d, "cid": 9, "amount": 9.0} for i, d in enumerate(D)], schema=ORDERS
    ))
    run(catalog, orders_with_segment, daily_by_segment, daily_by_segment_left)
    catalog.load_table("raw.customers_history").append(pa.Table.from_pylist([
        {"customer_id": 9, "segment": "smb", "address": "x", "valid_from": D[4], "valid_to": None}
    ], schema=HISTORY))

    actions = {a.model: a for a in run(catalog, orders_with_segment, daily_by_segment, daily_by_segment_left)}
    assert actions["mart.orders_with_segment"].kind == "append"  # delta rule: orders ⋈ Δhistory
    for name in ("mart.daily_by_segment", "mart.daily_by_segment_left"):
        assert actions[name].kind == "partitions"
        assert actions[name].partitions.region.describe() == ">= 2026-01-05"


def test_fact_and_dimension_changes_combine(catalog):
    run(catalog, daily_by_segment)
    catalog.load_table("raw.orders").append(pa.Table.from_pylist(
        [{"id": 999, "day": D[1], "cid": 1, "amount": 1.0}], schema=ORDERS
    ))
    change_segment(catalog, 7, on=D[6], segment="gov")
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "partitions"
    region = action.partitions.region
    assert D[1] in region.values and region.ranges[-1].lo == D[6] and region.ranges[-1].hi is None


def test_successive_changes_of_one_customer(catalog):
    run(catalog, orders_with_segment)
    change_segment(catalog, 2, on=D[3], segment="gov")
    run(catalog, orders_with_segment)
    change_segment(catalog, 2, on=D[6], segment="edu")
    [action] = run(catalog, orders_with_segment)
    assert action.partitions.region.describe() == ">= 2026-01-07"


def test_too_many_changed_rows_falls_back(catalog):
    run(catalog, daily_by_segment)
    change_segment(catalog, 3, on=D[5], segment="gov")
    [action] = run(catalog, daily_by_segment, content_diff_max_rows=2)
    assert action.kind == "refresh"


def test_diff_reads_only_changed_files_and_limit_counts_only_them(catalog):
    from drumlin.content import content_diff

    history = catalog.load_table("raw.customers_history")
    before = history.current_snapshot().snapshot_id
    change_segment(catalog, 3, on=D[5], segment="gov")
    history = catalog.load_table("raw.customers_history")
    after = history.current_snapshot().snapshot_id
    cols = ["customer_id", "segment", "valid_from", "valid_to"]
    # changed files: removed block (customers 3, 4), rewritten block (4), new versions (3, 3)
    assert content_diff(history, cols, before, after, max_rows=4) is None
    diff = content_diff(history, cols, before, after, max_rows=5)  # the table has 9 rows
    assert diff is not None
    assert diff.files == (1, 2)  # customer 3's block rewritten, plus the new versions
    assert len(diff.removed) == 1 and len(diff.added) == 2  # customer 4's row cancelled out


def test_compaction_between_loads_cancels_out(catalog):
    from conftest import compact

    run(catalog, daily_by_segment)
    change_segment(catalog, 3, on=D[5], segment="gov")
    compact(catalog.load_table("raw.customers_history"))
    [action] = run(catalog, daily_by_segment)
    assert action.partitions.region.describe() == ">= 2026-01-06"


# -- rolling back a day and refilling it ------------------------------------------


def test_logical_rollback_and_refill(catalog):
    original = versions(catalog, 3)
    run(catalog, daily_by_segment)
    change_segment(catalog, 3, on=D[4], segment="wrong")  # the bad load for Jan 5
    run(catalog, daily_by_segment)  # ...published

    rewrite(catalog, 3, original)  # undo: drop Jan 5's version, reopen the closed row
    change_segment(catalog, 3, on=D[4], segment="gov")  # refill Jan 5 correctly
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "partitions"
    assert action.partitions.region.describe() == ">= 2026-01-05"


def test_logical_rollback_seen_separately_from_the_refill(catalog):
    original = versions(catalog, 3)
    run(catalog, daily_by_segment)
    change_segment(catalog, 3, on=D[4], segment="wrong")
    run(catalog, daily_by_segment)
    rewrite(catalog, 3, original)
    [undo] = run(catalog, daily_by_segment)  # a run between undo and refill
    change_segment(catalog, 3, on=D[4], segment="gov")
    [refill] = run(catalog, daily_by_segment)
    assert undo.partitions.region.describe() == refill.partitions.region.describe() == ">= 2026-01-05"


def test_refill_with_the_same_data_changes_nothing(catalog):
    original = versions(catalog, 3)
    change_segment(catalog, 3, on=D[4], segment="gov")
    run(catalog, daily_by_segment)
    rewrite(catalog, 3, original)
    change_segment(catalog, 3, on=D[4], segment="gov")  # identical reload of Jan 5
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "skip"
    assert "content unchanged" in action.reasons[0]


def test_snapshot_rollback_and_refill(catalog):
    history = catalog.load_table("raw.customers_history")
    good = history.current_snapshot().snapshot_id
    run(catalog, daily_by_segment)
    change_segment(catalog, 3, on=D[4], segment="wrong")
    run(catalog, daily_by_segment)

    catalog.load_table("raw.customers_history").manage_snapshots().set_current_snapshot(good).commit()  # Iceberg rollback
    change_segment(catalog, 3, on=D[4], segment="gov")
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "partitions"
    assert "no longer in its history" in action.reasons[0]  # the diff doesn't need it
    assert action.partitions.region.describe() == ">= 2026-01-05"


def test_snapshot_rollback_after_expiring_the_bad_load(catalog):
    history = catalog.load_table("raw.customers_history")
    good = history.current_snapshot().snapshot_id
    run(catalog, daily_by_segment)
    change_segment(catalog, 3, on=D[4], segment="wrong")
    run(catalog, daily_by_segment)
    bad = catalog.load_table("raw.customers_history").current_snapshot().snapshot_id

    catalog.load_table("raw.customers_history").manage_snapshots().set_current_snapshot(good).commit()
    catalog.load_table("raw.customers_history").maintenance.expire_snapshots().by_ids([bad]).commit()
    change_segment(catalog, 3, on=D[4], segment="gov")
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "refresh"  # nothing left to diff against
