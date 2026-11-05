"""History targets written by Spark: MERGE into v3 merge-on-read tables.

Skipped unless pyspark is installed (`uv sync --group spark`) and Spark starts.
"""

import pyarrow as pa
import pytest

pytest.importorskip("pyspark")

import drumlin  # noqa: E402
from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402
from test_history import (  # noqa: E402
    BASE, J, ORDERS, SNAPSHOTS, from_scratch, from_snapshots, revenue_by_segment, snapshot, stored,
)


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    return tmp_path_factory.mktemp("history-spark")


@pytest.fixture(scope="module")
def writer(warehouse):
    # its own catalog name, so it doesn't clash with other modules' Spark catalogs
    catalog = SqlCatalog("hist", uri=f"sqlite:///{warehouse}/c.db", warehouse=f"file://{warehouse}")
    try:
        w = drumlin.SparkWriter.local(catalog)
    except Exception as e:  # no JVM, no network for the jars, ...
        pytest.skip(f"Spark unavailable: {e}")
    yield w
    w.spark.stop()


@pytest.fixture
def catalog(writer, warehouse):
    cat = SqlCatalog("hist", uri=f"sqlite:///{warehouse}/c.db", warehouse=f"file://{warehouse}")
    for ns in ("raw", "dim", "mart"):
        if (ns,) in cat.list_namespaces():
            for ident in cat.list_tables(ns):
                cat.drop_table(ident)
    cat.create_namespace_if_not_exists("raw")
    snapshots = cat.create_table("raw.customer_snapshots", schema=SNAPSHOTS)
    with snapshots.update_spec() as spec:
        spec.add_identity("snapshot_date")
    return cat


def run(catalog, writer, *models):
    actions = drumlin.Project(catalog, models, writer=writer).run()
    for m in models:
        if m.history is not None:
            assert stored(catalog, m.name) == from_scratch(catalog, m)
    return actions


def summary(table):
    return table.current_snapshot().summary.additional_properties


def test_created_as_v3_merge_on_read_with_state_in_the_snapshot(catalog, writer):
    snapshot(catalog, 1, BASE)
    [action] = run(catalog, writer, from_snapshots)
    assert action.kind == "create"
    history = catalog.load_table("dim.customer_history")
    assert history.metadata.format_version == 3
    assert history.properties["write.merge.mode"] == "merge-on-read"
    assert summary(history)["drumlin.fingerprint"] == drumlin.Project(catalog, [from_snapshots]).compile()[
        "dim.customer_history"].fingerprint


def test_a_change_is_one_commit_with_deletion_vectors_for_changed_versions_only(catalog, writer):
    for day in (1, 2):
        snapshot(catalog, day, BASE)
    run(catalog, writer, from_snapshots)
    before = len(catalog.load_table("dim.customer_history").snapshots())

    snapshot(catalog, 3, [(1, "smb", "a"), (2, "gov", "b"), (3, "ent", "c")])
    [action] = run(catalog, writer, from_snapshots)
    assert "history: 1 customer_id(s) rewritten" in action.reasons[-1]
    history = catalog.load_table("dim.customer_history")
    assert len(history.snapshots()) == before + 1  # one commit
    props = summary(history)
    assert props["drumlin.fingerprint"]  # state on that commit
    # customer 2's open version got closed: one row deleted by a DV, two written
    assert props["added-position-deletes"] == "1"
    assert props["added-records"] == "2"
    assert {d.file_format.value for t in history.scan().plan_files() for d in t.delete_files} == {"PUFFIN"}


def test_deleted_key_and_nothing_to_rewrite(catalog, writer):
    snapshot(catalog, 1, BASE)
    run(catalog, writer, from_snapshots)
    snapshot(catalog, 2, BASE[:2])  # customer 3 gone
    [action] = run(catalog, writer, from_snapshots)
    assert "history: 1 customer_id(s) rewritten" in action.reasons[-1]
    assert [v for v in stored(catalog, "dim.customer_history") if v[0] == 3] == [(3, "ent", "c", 1, 2)]

    snapshot(catalog, 3, BASE[:2])  # nothing changes
    [action] = run(catalog, writer, from_snapshots)
    assert "history: 0 customer_id(s) rewritten" in action.reasons[-1]
    [again] = drumlin.Project(catalog, [from_snapshots], writer=writer).run()
    assert again.kind == "skip"  # the empty commit recorded the state


def test_downstream_reads_the_deletion_vectors(catalog, writer):
    orders = catalog.create_table("raw.orders", schema=ORDERS)
    with orders.update_spec() as spec:
        spec.add_identity("day")
    orders.append(pa.Table.from_pylist(
        [{"id": 100 * c + d, "day": J[d], "customer": c, "amount": 10.0} for c in (1, 2, 3) for d in range(1, 9)],
        schema=ORDERS,
    ))
    for day in range(1, 6):
        snapshot(catalog, day, BASE)
    run(catalog, writer, from_snapshots, revenue_by_segment)
    for day in range(6, 9):
        snapshot(catalog, day, [(1, "smb", "a"), (2, "gov", "b"), (3, "ent", "c")])
    actions = run(catalog, writer, from_snapshots, revenue_by_segment)
    assert actions[1].kind == "partitions"
    assert actions[1].partitions.region.describe() == ">= 2026-01-06"
    # the history commit was a DV plus one small file: that's all downstream read
    assert "1 row(s) removed, 2 added" in actions[1].reasons[0]
    assert "2 changed file(s) read" in actions[1].reasons[0]


def test_versions_that_disappear_are_deleted(catalog, writer):
    for day in (1, 2, 3):
        snapshot(catalog, day, BASE)
    run(catalog, writer, from_snapshots)

    def restate_jan_2(segment):
        catalog.load_table("raw.customer_snapshots").delete(f"snapshot_date = '{J[2].isoformat()}'")
        snapshot(catalog, 2, [(1, segment, "a"), (2, "smb", "b"), (3, "ent", "c")])

    restate_jan_2("gov")  # customer 1 splits into three versions
    run(catalog, writer, from_snapshots)
    assert len([v for v in stored(catalog, "dim.customer_history") if v[0] == 1]) == 3
    restate_jan_2("smb")  # ...and back into one: two versions must go
    run(catalog, writer, from_snapshots)
    assert [v for v in stored(catalog, "dim.customer_history") if v[0] == 1] == [(1, "smb", "a", 1, None)]
