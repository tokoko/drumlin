import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin
from drumlin.history import reference_versions

J = [None] + [dt.date(2026, 1, i) for i in range(1, 32)]  # J[6] == Jan 6
SNAPSHOTS = pa.schema([
    ("customer_id", pa.int64()), ("segment", pa.string()), ("address", pa.string()), ("snapshot_date", pa.date32()),
])
INTERVALS = pa.schema([
    ("customer_id", pa.int64()), ("segment", pa.string()), ("valid_from", pa.date32()), ("valid_to", pa.date32()),
])


@drumlin.model("dim.customer_history", history=drumlin.scd2.snapshots(key="customer_id", date="snapshot_date"))
def from_snapshots(table):
    return table("raw.customer_snapshots").select("customer_id", "segment", "address", "snapshot_date")


@drumlin.model("dim.customer_periods", history=drumlin.scd2.intervals(key="customer_id"))
def from_intervals(table):
    return table("raw.customer_intervals").select("customer_id", "segment", "valid_from", "valid_to")


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    snapshots = cat.create_table("raw.customer_snapshots", schema=SNAPSHOTS)
    with snapshots.update_spec() as spec:
        spec.add_identity("snapshot_date")
    cat.create_table("raw.customer_intervals", schema=INTERVALS)
    return cat


def snapshot(catalog, day, rows):
    """One daily snapshot: (customer_id, segment, address) rows present that day."""
    catalog.load_table("raw.customer_snapshots").append(pa.Table.from_pylist(
        [{"customer_id": c, "segment": s, "address": a, "snapshot_date": J[day]} for c, s, a in rows], schema=SNAPSHOTS
    ))


def intervals(catalog, rows):
    catalog.load_table("raw.customer_intervals").append(pa.Table.from_pylist(
        [dict(zip(INTERVALS.names, r)) for r in rows], schema=INTERVALS
    ))


def stored(catalog, name):
    rows = catalog.load_table(name).scan().to_arrow().to_pylist()
    return sorted(
        (r["customer_id"], r["segment"], r.get("address"), r["valid_from"].day, r["valid_to"].day if r["valid_to"] else None)
        for r in rows
    )


def from_scratch(catalog, model):
    """What the history should be: the Python reference implementation applied
    to a from-scratch query result (drumlin itself computes it in the engine)."""
    project = drumlin.Project(catalog, [model])
    cm = project.compile()[model.name]
    query = project.engine.execute(cm.plan, {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs})
    rows = reference_versions(cm.history, query).to_pylist()
    return sorted(
        (r["customer_id"], r["segment"], r.get("address"), r["valid_from"].day, r["valid_to"].day if r["valid_to"] else None)
        for r in rows
    )


def run(catalog, model, **kw):
    [action] = drumlin.Project(catalog, [model], **kw).run()
    assert stored(catalog, model.name) == from_scratch(catalog, model)
    return action


# -- snapshots -----------------------------------------------------------------------


BASE = [(1, "smb", "a"), (2, "smb", "b"), (3, "ent", "c")]


def test_snapshots_collapse_into_versions(catalog):
    for day in (1, 2, 3):
        snapshot(catalog, day, BASE)
    action = run(catalog, from_snapshots)
    assert action.kind == "create"
    assert stored(catalog, "dim.customer_history") == [
        (1, "smb", "a", 1, None), (2, "smb", "b", 1, None), (3, "ent", "c", 1, None),
    ]


def test_change_deletion_and_gap(catalog):
    snapshot(catalog, 1, BASE)
    snapshot(catalog, 2, [(1, "smb", "a"), (2, "smb", "b")])          # 3 missing on Jan 2
    snapshot(catalog, 3, [(1, "gov", "a"), (2, "smb", "b"), (3, "ent", "c")])  # 1 changes, 3 back
    snapshot(catalog, 4, [(1, "gov", "a"), (3, "ent", "c")])          # 2 gone
    run(catalog, from_snapshots)
    assert stored(catalog, "dim.customer_history") == [
        (1, "gov", "a", 3, None), (1, "smb", "a", 1, 3),
        (2, "smb", "b", 1, 4),
        (3, "ent", "c", 1, 2), (3, "ent", "c", 3, None),
    ]


def test_new_snapshot_rewrites_only_keys_whose_versions_change(catalog):
    for day in (1, 2):
        snapshot(catalog, day, BASE)
    run(catalog, from_snapshots)
    snapshot(catalog, 3, [(1, "smb", "a"), (2, "gov", "b")])  # 2 changes, 3 gone, 1 continues
    action = run(catalog, from_snapshots)
    assert action.kind == "refresh"
    assert "a snapshot history is computed in full" in action.reasons[1]
    assert "history: 2 customer_id(s) rewritten" in action.reasons[-1]
    snap = catalog.load_table("dim.customer_history").current_snapshot()
    assert snap.summary["added-records"] == "3"  # 2's two versions and 3's closed one


def test_restated_snapshot_day(catalog):
    for day in (1, 2, 3):
        snapshot(catalog, day, BASE)
    run(catalog, from_snapshots)
    # the Jan 2 snapshot was wrong: customer 1 was gov that day only
    catalog.load_table("raw.customer_snapshots").delete(f"snapshot_date = '{J[2].isoformat()}'")
    snapshot(catalog, 2, [(1, "gov", "a"), (2, "smb", "b"), (3, "ent", "c")])
    run(catalog, from_snapshots)
    assert [v for v in stored(catalog, "dim.customer_history") if v[0] == 1] == [
        (1, "gov", "a", 2, 3), (1, "smb", "a", 1, 2), (1, "smb", "a", 3, None),
    ]


def test_untracked_columns_do_not_start_versions(catalog):
    model = drumlin.model(
        "dim.customer_history",
        history=drumlin.scd2.snapshots(key="customer_id", date="snapshot_date", track=["segment"]),
    )(from_snapshots.build)
    snapshot(catalog, 1, BASE)
    snapshot(catalog, 2, [(1, "smb", "moved"), (2, "smb", "b"), (3, "ent", "c")])
    run(catalog, model)
    assert [v for v in stored(catalog, "dim.customer_history") if v[0] == 1] == [(1, "smb", "moved", 1, None)]


def test_duplicate_snapshot_rows_are_an_error(catalog):
    snapshot(catalog, 1, BASE + [(3, "gov", "c")])
    with pytest.raises(drumlin.HistoryError, match=r"more than one row per \(customer_id, snapshot_date\): \(3, 2026-01-01\)"):
        drumlin.Project(catalog, [from_snapshots]).run()


# -- intervals ---------------------------------------------------------------------------


def test_intervals_merge_adjacent_identical_versions(catalog):
    intervals(catalog, [
        (1, "smb", J[1], J[3]), (1, "smb", J[3], J[6]), (1, "gov", J[6], None),
        (2, "smb", J[1], J[3]), (2, "smb", J[4], None),  # gap: kept apart
    ])
    run(catalog, from_intervals)
    assert stored(catalog, "dim.customer_periods") == [
        (1, "gov", None, 6, None), (1, "smb", None, 1, 6),
        (2, "smb", None, 1, 3), (2, "smb", None, 4, None),
    ]


def test_intervals_recompute_only_changed_keys(catalog):
    intervals(catalog, [(1, "smb", J[1], None), (2, "smb", J[1], None), (3, "ent", J[1], None)])
    run(catalog, from_intervals)
    # the source closes 2's interval and adds a new one (copy-on-write)
    table = catalog.load_table("raw.customer_intervals")
    table.overwrite(pa.Table.from_pylist([
        {"customer_id": 2, "segment": "smb", "valid_from": J[1], "valid_to": J[6]},
        {"customer_id": 2, "segment": "gov", "valid_from": J[6], "valid_to": None},
    ], schema=INTERVALS), overwrite_filter="customer_id = 2")
    action = run(catalog, from_intervals, max_recompute_fraction=1.0)
    assert action.kind == "partitions"
    assert action.partitions.target_column == "customer_id"
    assert action.partitions.region.values == {2}
    assert "history: 1 customer_id(s) rewritten" in action.reasons[-1]


def test_overlapping_intervals_are_an_error(catalog):
    intervals(catalog, [(1, "smb", J[1], J[5]), (1, "gov", J[4], None)])
    with pytest.raises(drumlin.HistoryError, match="overlapping intervals for customer_id 1"):
        drumlin.Project(catalog, [from_intervals]).run()


# -- as a model ------------------------------------------------------------------------


def test_spec_is_checked_at_compile_time(catalog):
    bad = drumlin.model("dim.bad", history=drumlin.scd2.snapshots(key="id", date="snapshot_date", track=["nope"]))(
        from_snapshots.build
    )
    with pytest.raises(drumlin.CompileError, match="column 'id' isn't an output column; tracked column 'nope'"):
        drumlin.Project(catalog, [bad]).compile()


def test_history_can_be_rebuilt(catalog):
    snapshot(catalog, 1, BASE)
    snapshot(catalog, 2, [(1, "gov", "a"), (2, "smb", "b")])
    run(catalog, from_snapshots)
    before = stored(catalog, "dim.customer_history")
    catalog.drop_table("dim.customer_history")
    run(catalog, from_snapshots)
    assert stored(catalog, "dim.customer_history") == before


def test_unchanged_history_records_state_and_then_skips(catalog):
    snapshot(catalog, 1, BASE)
    run(catalog, from_snapshots)
    snapshot(catalog, 2, BASE)  # nothing changed: every version just continues
    action = run(catalog, from_snapshots)
    assert "history: 0 customer_id(s) rewritten" in action.reasons[-1]
    [again] = drumlin.Project(catalog, [from_snapshots]).run()
    assert again.kind == "skip"


ORDERS = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("customer", pa.int64()), ("amount", pa.float64())])


@drumlin.model("mart.revenue_by_segment")
def revenue_by_segment(table):
    valid = (
        (sub.col("customer") == sub.col("customer_id"))
        & (sub.col("day") >= sub.col("valid_from"))
        & (sub.col("valid_to").is_null() | (sub.col("day") < sub.col("valid_to")))
    )
    return (
        table("raw.orders").join(table("dim.customer_history"), on=valid)
        .group_by("day", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


def test_downstream_join_recomputes_by_validity(catalog):
    orders = catalog.create_table("raw.orders", schema=ORDERS)
    with orders.update_spec() as spec:
        spec.add_identity("day")
    orders.append(pa.Table.from_pylist(
        [{"id": 100 * c + d, "day": J[d], "customer": c, "amount": 10.0} for c in (1, 2, 3) for d in range(1, 9)],
        schema=ORDERS,
    ))
    for day in range(1, 6):
        snapshot(catalog, day, BASE)
    project = drumlin.Project(catalog, [from_snapshots, revenue_by_segment])
    project.run()
    for day in range(6, 9):
        snapshot(catalog, day, [(1, "smb", "a"), (2, "gov", "b"), (3, "ent", "c")])
    actions = project.run()
    assert [a.kind for a in actions] == ["refresh", "partitions"]
    assert actions[1].partitions.region.describe() == ">= 2026-01-06"
    rows = catalog.load_table("mart.revenue_by_segment").scan().to_arrow().to_pylist()
    assert {(r["segment"], r["revenue"]) for r in rows if r["day"] == J[7]} == {("smb", 10.0), ("gov", 10.0), ("ent", 10.0)}


def weekly(catalog):
    for day in (1, 8, 15):
        snapshot(catalog, day, BASE[:2])
    snapshot(catalog, 22, [(1, "smb", "a")])  # 2 gone as of the Jan 22 snapshot


def with_step(step):
    return drumlin.model(
        "dim.customer_history", history=drumlin.scd2.snapshots(key="customer_id", date="snapshot_date", step=step)
    )(from_snapshots.build)


def test_weekly_snapshots_with_a_weekly_step(catalog):
    weekly(catalog)
    run(catalog, with_step("7 days"))
    assert stored(catalog, "dim.customer_history") == [(1, "smb", "a", 1, None), (2, "smb", "b", 1, 22)]


def test_irregular_snapshots_without_a_step(catalog):
    for day in (1, 2, 5, 9):  # business days, holidays, ...
        snapshot(catalog, day, BASE[:2])
    snapshot(catalog, 12, [(1, "smb", "a")])
    run(catalog, with_step(None))
    assert stored(catalog, "dim.customer_history") == [(1, "smb", "a", 1, None), (2, "smb", "b", 1, 12)]


def test_a_missing_day_is_an_error_not_a_mass_deletion(catalog):
    weekly(catalog)  # daily step (the default), weekly data
    with pytest.raises(drumlin.HistoryError, match="the snapshot timeline has no snapshot_date 2026-01-02"):
        drumlin.Project(catalog, [from_snapshots]).run()
