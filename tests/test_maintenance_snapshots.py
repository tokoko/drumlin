import drumlin
from conftest import append_orders, compact
from test_stage1 import big_orders, kinds, revenue, rows


def test_compaction_is_not_a_data_change(catalog):
    project = drumlin.Project(catalog, [big_orders, revenue])
    project.run()

    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])
    project.run()  # picks up the append
    orders = compact(catalog.load_table("raw.orders"))
    assert orders.current_snapshot().summary.operation.value == "replace"
    assert len(list(orders.scan().plan_files())) == 1

    actions = project.run()
    assert kinds(actions) == {"mart.big_orders": "skip", "mart.revenue": "skip"}
    assert actions[0].reasons == ["raw.orders: 1 maintenance snapshot(s) ignored"]


def test_compaction_followed_by_append_is_a_change(catalog):
    project = drumlin.Project(catalog, [big_orders, revenue])
    project.run()
    compact(catalog.load_table("raw.orders"))
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])

    actions = project.run()
    # the compacted-away files don't matter: only the appended one is read
    assert kinds(actions) == {"mart.big_orders": "append", "mart.revenue": "refresh"}
    assert "1 new snapshot(s) (append)" in actions[0].reasons[0]
    assert {"country": "US", "revenue": 1150.0} in rows(catalog, "mart.revenue")


def test_rollback_is_a_change(catalog):
    orders = catalog.load_table("raw.orders")
    first = orders.current_snapshot().snapshot_id
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])

    project = drumlin.Project(catalog, [big_orders, revenue], content_diff_max_rows=0)
    project.run()  # built from the snapshot that includes id 4

    catalog.load_table("raw.orders").manage_snapshots().set_current_snapshot(first).commit()
    actions = project.run()
    assert actions[0].kind == "refresh"
    assert "no longer in its history" in actions[0].reasons[0]
    assert {"country": "US", "revenue": 250.0} in rows(catalog, "mart.revenue")
