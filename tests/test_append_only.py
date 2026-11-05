import pyarrow as pa
import substrait.dataframe as sub

import drumlin
from drumlin.plan import row_local
from drumlin.state import ModelState
from conftest import ORDERS_SCHEMA, append_orders
from test_stage1 import big_orders, kinds, revenue


def table_rows(catalog, name):
    return catalog.load_table(name).scan().to_arrow().sort_by("id").to_pylist()


def recomputed_from_scratch(catalog, model):
    """What a full build of ``model`` produces right now, for comparison."""
    project = drumlin.Project(catalog, [model])
    cm = project.compile()[model.name]
    source = catalog.load_table(cm.inputs[0]).scan().to_arrow()
    return project.engine.execute(cm.plan, {cm.inputs[0]: source}).sort_by("id").to_pylist()


@drumlin.model("mart.big_orders_usd")
def big_orders_usd(table):
    return table("mart.big_orders").select(
        "id", (sub.col("amount") * 1.1).alias("amount_usd")
    )


def test_row_local_analysis():
    src = sub.read_named_table(["raw", "orders"], {"id": sub.i64, "amount": sub.fp64})
    assert row_local(src.filter(sub.col("amount") > 1.0).select("id").to_plan()) == (True, "")
    cases = {
        "an aggregate relation": src.group_by("id").agg(sub.f.sum(sub.col("amount")).alias("s")),
        "a sort relation": src.sort("id"),
        "a fetch relation": src.limit(10),
    }
    for expected, df in cases.items():
        ok, why = row_local(df.to_plan())
        assert not ok and expected in why


def test_append_processes_only_new_rows(catalog):
    project = drumlin.Project(catalog, [big_orders])
    project.run()
    before = catalog.load_table("mart.big_orders").current_snapshot().snapshot_id

    append_orders(catalog, [
        {"id": 4, "country": "US", "amount": 900.0},
        {"id": 5, "country": "GE", "amount": 10.0},  # filtered out
    ])
    [action] = project.run()
    assert action.kind == "append"

    target = catalog.load_table("mart.big_orders")
    snap = target.current_snapshot()
    assert snap.summary.operation.value == "append"
    assert snap.parent_snapshot_id == before
    assert snap.summary["added-records"] == "1"  # only id 4 was written
    assert table_rows(catalog, "mart.big_orders") == recomputed_from_scratch(catalog, big_orders)

    source_now = catalog.load_table("raw.orders").current_snapshot().snapshot_id
    assert ModelState.from_table(target).inputs == {"raw.orders": source_now}


def test_append_that_filters_to_nothing_still_advances_state(catalog):
    project = drumlin.Project(catalog, [big_orders])
    project.run()
    append_orders(catalog, [{"id": 5, "country": "GE", "amount": 10.0}])
    assert kinds(project.run()) == {"mart.big_orders": "append"}
    assert kinds(project.run()) == {"mart.big_orders": "skip"}


def test_several_appends_are_processed_together(catalog):
    project = drumlin.Project(catalog, [big_orders])
    project.run()
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])
    append_orders(catalog, [{"id": 6, "country": "US", "amount": 600.0}])
    [action] = project.run()
    assert action.kind == "append"
    assert "2 new snapshot(s) (append)" in action.reasons[0]
    assert table_rows(catalog, "mart.big_orders") == recomputed_from_scratch(catalog, big_orders)


def test_row_local_chains_append_end_to_end(catalog):
    project = drumlin.Project(catalog, [big_orders, big_orders_usd, revenue])
    project.run()
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])

    planned = {a.model: a for a in project.plan()}
    assert planned["mart.big_orders"].kind == "append"
    assert planned["mart.big_orders_usd"].kind == "append"
    assert planned["mart.revenue"].kind == "refresh"
    assert planned["mart.revenue"].reasons[-1].startswith(
        "recomputing in full because it contains an aggregate relation"
    )

    assert kinds(project.run()) == {a: p.kind for a, p in planned.items()}
    assert [r["id"] for r in table_rows(catalog, "mart.big_orders_usd")] == [2, 3, 4]


def test_delete_in_source_falls_back_to_refresh(catalog):
    # metadata only: with the content diff, this small table would get an
    # exact partial recompute instead (see test_content_diff.py)
    project = drumlin.Project(catalog, [big_orders], content_diff_max_rows=0)
    project.run()
    catalog.load_table("raw.orders").delete("id = 3")
    [action] = project.run()
    assert action.kind == "refresh"
    # pyiceberg rewrites the file (copy-on-write), which Iceberg records as
    # `overwrite`; a whole-file delete would be `delete`. Either way, not append.
    assert "(overwrite)" in action.reasons[0] or "(delete)" in action.reasons[0]
    assert [r["id"] for r in table_rows(catalog, "mart.big_orders")] == [2]


def test_append_mixed_with_overwrite_falls_back_to_refresh(catalog):
    project = drumlin.Project(catalog, [big_orders])
    project.run()
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])
    catalog.load_table("raw.orders").overwrite(
        pa.Table.from_pylist([{"id": 9, "country": "US", "amount": 999.0}], schema=ORDERS_SCHEMA)
    )
    [action] = project.run()
    assert action.kind == "refresh"
    assert [r["id"] for r in table_rows(catalog, "mart.big_orders")] == [9]


def test_plan_change_with_appends_refreshes(catalog):
    drumlin.Project(catalog, [big_orders]).run()
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])

    @drumlin.model("mart.big_orders")
    def bigger_orders(table):
        return table("raw.orders").filter(sub.col("amount") > 300.0).select("id", "country", "amount")

    [action] = drumlin.Project(catalog, [bigger_orders]).run()
    assert action.kind == "refresh"
    assert [r["id"] for r in table_rows(catalog, "mart.big_orders")] == [3, 4]


def test_source_that_was_empty_at_build_appends(catalog):
    catalog.create_table("raw.events", schema=ORDERS_SCHEMA)

    @drumlin.model("mart.big_events")
    def big_events(table):
        return table("raw.events").filter(sub.col("amount") > 100.0)

    project = drumlin.Project(catalog, [big_events])
    project.run()
    catalog.load_table("raw.events").append(
        pa.Table.from_pylist([{"id": 1, "country": "GE", "amount": 500.0}], schema=ORDERS_SCHEMA)
    )
    assert kinds(project.run()) == {"mart.big_events": "append"}
    assert table_rows(catalog, "mart.big_events") == [{"id": 1, "country": "GE", "amount": 500.0}]



def test_empty_input_does_not_leak_field_ids_into_results(catalog):
    # Empty inputs are built from the Iceberg schema, whose Arrow fields carry
    # Parquet field ids; DataFusion passes them through to result columns and
    # pyiceberg would honor them when writing. Here `amount` would carry the
    # source's field id 3 while it is field 2 of the target.
    catalog.create_table("raw.empty_orders", schema=ORDERS_SCHEMA)

    @drumlin.model("mart.amounts")
    def amounts(table):
        return table("raw.empty_orders").select("id", "amount").union(
            table("raw.orders").select("id", "amount")
        )

    project = drumlin.Project(catalog, [amounts])
    project.run()
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])
    assert kinds(project.run()) == {"mart.amounts": "append"}
    assert table_rows(catalog, "mart.amounts") == recomputed_from_scratch_all(catalog, amounts)


def recomputed_from_scratch_all(catalog, model):
    project = drumlin.Project(catalog, [model])
    cm = project.compile()[model.name]
    inputs = {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs}
    return project.engine.execute(cm.plan, inputs).sort_by("id").to_pylist()
