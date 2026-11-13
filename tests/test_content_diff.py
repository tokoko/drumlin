import pyarrow as pa
import substrait.dataframe as sub

import drumlin
from drumlin.plan import used_columns
from test_joins import (  # noqa: F401 (catalog is a fixture)
    CUSTOMERS, D, add, catalog, contents, daily_by_segment, from_scratch, per_customer,
)

PROFILES = pa.schema([
    ("customer_id", pa.int64()), ("segment", pa.string()),
    ("address", pa.string()), ("updated_at", pa.int64()),
])


def reload(catalog, name, rows):
    """The daily full reload: replace the whole table."""
    table = catalog.load_table(name)
    table.overwrite(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))


def current_rows(catalog, name):
    return catalog.load_table(name).scan().to_arrow().to_pylist()


def run(catalog, *models, **kw):
    actions = drumlin.Project(catalog, models, **kw).run()
    for m in models:
        assert contents(catalog, m.name) == from_scratch(catalog, m), m.name
    return actions


def profiles(catalog, updated_at=1, segment_of_3="smb"):
    rows = [
        {"customer_id": c, "segment": segment_of_3 if c == 3 else ("smb" if c % 2 else "ent"),
         "address": f"street {c}", "updated_at": updated_at}
        for c in range(1, 9)
    ]
    if not catalog.table_exists("raw.profiles"):
        catalog.create_table("raw.profiles", schema=PROFILES).append(
            pa.Table.from_pylist(rows, schema=PROFILES)
        )
    else:
        reload(catalog, "raw.profiles", rows)


@drumlin.model("mart.revenue_by_profile_segment")
def revenue_by_profile_segment(table):
    return (
        table("raw.orders")
        .join(table("raw.profiles"), on=sub.col("cid") == sub.col("customer_id"))
        .group_by("customer_id", "segment")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


def test_used_columns():
    o = sub.read_named_table(["raw", "orders"], {"id": sub.i64, "cid": sub.i64, "amount": sub.fp64, "note": sub.string})
    p = sub.read_named_table(["raw", "profiles"], {"customer_id": sub.i64, "segment": sub.string, "address": sub.string})
    joined = o.join(p, on=sub.col("cid") == sub.col("customer_id"))
    assert used_columns(joined.group_by("segment").agg(sub.f.sum(sub.col("amount")).alias("s")).to_plan()) == {
        "raw.orders": {"cid", "amount"}, "raw.profiles": {"customer_id", "segment"},
    }
    assert used_columns(o.filter(sub.col("note") != "x").select("id").to_plan()) == {"raw.orders": {"id", "note"}}
    assert used_columns(o.select("id").union(o.select("cid")).to_plan()) == {"raw.orders": {"id", "cid"}}
    assert used_columns(joined.to_plan())["raw.profiles"] == {"customer_id", "segment", "address"}


def test_identical_reload_is_not_a_change(catalog):
    run(catalog, per_customer, daily_by_segment)
    reload(catalog, "raw.customers", current_rows(catalog, "raw.customers"))

    actions = run(catalog, per_customer, daily_by_segment)
    assert [a.kind for a in actions] == ["skip", "skip"]
    assert "content unchanged in the 2 column(s) the model reads" in actions[0].reasons[0]


def test_reload_changing_only_unread_columns_is_not_a_change(catalog):
    profiles(catalog, updated_at=1)
    run(catalog, revenue_by_profile_segment)
    profiles(catalog, updated_at=2)  # every row's updated_at changes; the model never reads it

    [action] = run(catalog, revenue_by_profile_segment)
    assert action.kind == "skip"


def test_reload_changing_one_row_recomputes_just_that_key(catalog):
    profiles(catalog)
    run(catalog, revenue_by_profile_segment)
    profiles(catalog, updated_at=2, segment_of_3="gov")

    [action] = run(catalog, revenue_by_profile_segment)
    assert action.kind == "partitions"
    assert "1 row(s) removed, 1 added in the 2 column(s) the model reads" in action.reasons[0]
    assert action.partitions.target_column == "customer_id"
    assert action.partitions.region.values == {3}
    assert action.partitions.region.sources == {"diff"}


def test_duplicates_count(catalog):
    run(catalog, per_customer)
    rows = current_rows(catalog, "raw.customers")
    reload(catalog, "raw.customers", rows + [r for r in rows if r["customer_id"] == 5])

    [action] = run(catalog, per_customer)
    assert action.kind == "partitions"
    assert action.partitions.region.values == {5}


def test_row_delete_gets_an_exact_region(catalog):
    run(catalog, per_customer)
    catalog.load_table("raw.orders").delete("id = 213")  # customer 6 (block 2, c=1), D[3]
    [action] = run(catalog, per_customer)
    assert action.kind == "partitions"
    assert action.partitions.region.values == {6}


def test_rollback_is_diffed_against_the_rolled_back_snapshot(catalog):
    first = catalog.load_table("raw.customers").current_snapshot().snapshot_id
    add(catalog, "raw.customers", [{"customer_id": 2, "segment": "smb"}])
    run(catalog, per_customer)
    catalog.load_table("raw.customers").manage_snapshots().set_current_snapshot(first).commit()

    [action] = run(catalog, per_customer)
    assert action.kind == "partitions"
    assert "no longer in its history" in action.reasons[0]
    assert action.partitions.region.values == {2}


def test_large_inputs_are_not_diffed(catalog):
    run(catalog, per_customer)
    reload(catalog, "raw.customers", current_rows(catalog, "raw.customers"))
    [action] = run(catalog, per_customer, content_diff_max_rows=4)  # customers has 8 rows
    assert action.kind == "refresh"


def test_expired_old_snapshot_falls_back(catalog):
    run(catalog, per_customer)
    customers = catalog.load_table("raw.customers")
    old = customers.current_snapshot().snapshot_id
    reload(catalog, "raw.customers", current_rows(catalog, "raw.customers"))
    catalog.load_table("raw.customers").maintenance.expire_snapshots().by_ids([old]).commit()

    [action] = run(catalog, per_customer)
    assert action.kind == "refresh"
    assert "no longer in its history" in action.reasons[0]


def test_upstream_refresh_with_identical_output_stops_the_cascade(catalog):
    profiles(catalog, updated_at=1)

    @drumlin.model("mart.current_profiles")
    def current_profiles(table):
        # reads updated_at, so a reload that bumps it really changes its input...
        return table("raw.profiles").filter(sub.col("updated_at") > 0).select("customer_id", "segment")

    run(catalog, current_profiles, revenue_by_current_segment)
    profiles(catalog, updated_at=2)

    actions = drumlin.Project(catalog, [current_profiles, revenue_by_current_segment]).run()
    # ...but its output is identical, so the model downstream skips
    # every row's updated_at changed: all 8 rows differ, so it refreshes
    assert actions[0].kind == "refresh"
    assert "8 row(s) removed, 8 added" in actions[0].reasons[0]
    assert actions[1].kind == "skip"
    assert "content unchanged" in actions[1].reasons[0]


@drumlin.model("mart.revenue_by_current_segment")
def revenue_by_current_segment(table):
    return (
        table("raw.orders")
        .join(table("mart.current_profiles"), on=sub.col("cid") == sub.col("customer_id"))
        .group_by("segment")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


def test_columns_used_only_inside_a_cast_are_used(tmp_path):
    # Cast's operand is a field named "input", like a relation's input; it
    # used to be skipped, so q looked unused and a change to it invisible.
    from pyiceberg.catalog.sql import SqlCatalog

    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    cat.create_table("raw.x", schema=pa.schema([("k", pa.string()), ("amount", pa.float64()), ("q", pa.int32())]))
    model = drumlin.sql_model("mart.m", "SELECT k, sum(amount) AS s, avg(q) AS aq FROM raw.x GROUP BY k")
    cm = drumlin.Project(cat, [model]).compile()["mart.m"]
    assert cm.used_columns["raw.x"] == {"k", "amount", "q"}
