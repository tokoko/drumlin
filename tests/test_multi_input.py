import pyarrow as pa
import substrait.dataframe as sub

import drumlin
from conftest import ORDERS_SCHEMA, append_orders, compact

CUSTOMERS = pa.schema([("cid", pa.int64()), ("segment", pa.string())])


def customers(catalog, rows):
    table = catalog.load_table("raw.customers") if catalog.table_exists("raw.customers") \
        else catalog.create_table("raw.customers", schema=CUSTOMERS)
    table.append(pa.Table.from_pylist(rows, schema=CUSTOMERS))


@drumlin.model("mart.orders_by_segment")
def orders_by_segment(table):
    return (
        table("raw.orders")
        .join(table("raw.customers"), on=sub.col("id") == sub.col("cid"))
        .group_by("segment")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


@drumlin.model("mart.all_orders")
def all_orders(table):
    return table("raw.orders").select("id", "amount").union(
        table("raw.refunds").select("id", (sub.col("amount") * -1.0).alias("amount"))
    )


def setup(catalog):
    customers(catalog, [{"cid": 1, "segment": "smb"}, {"cid": 2, "segment": "ent"}, {"cid": 3, "segment": "smb"}])
    catalog.create_table("raw.refunds", schema=ORDERS_SCHEMA)


def contents(catalog, name, key):
    rows = catalog.load_table(name).scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda r: (r[key], tuple(str(v) for v in r.values())))


def from_scratch(catalog, model):
    project = drumlin.Project(catalog, [model])
    cm = project.compile()[model.name]
    inputs = {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs}
    return project.engine.execute(cm.plan, inputs).to_pylist()


def kinds(actions):
    return [a.kind for a in actions]


def test_join_reads_both_inputs(catalog):
    setup(catalog)
    project = drumlin.Project(catalog, [orders_by_segment])
    assert project.compile()["mart.orders_by_segment"].inputs == ["raw.orders", "raw.customers"]
    assert kinds(project.run()) == ["create"]
    # orders 1 (50) and 3 (400) are smb, 2 (250) is ent
    assert contents(catalog, "mart.orders_by_segment", "segment") == [
        {"segment": "ent", "revenue": 250.0},
        {"segment": "smb", "revenue": 450.0},
    ]
    assert kinds(project.run()) == ["skip"]


def test_state_records_every_input(catalog):
    setup(catalog)
    drumlin.Project(catalog, [orders_by_segment]).run()
    from drumlin.state import ModelState

    state = ModelState.from_table(catalog.load_table("mart.orders_by_segment"))
    assert set(state.inputs) == {"raw.orders", "raw.customers"}


def test_change_to_either_input_refreshes(catalog):
    setup(catalog)
    project = drumlin.Project(catalog, [orders_by_segment])
    project.run()

    customers(catalog, [{"cid": 4, "segment": "ent"}])
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])
    [action] = project.run()
    assert action.kind == "refresh"
    assert any(r.startswith("raw.customers changed") for r in action.reasons)
    assert any(r.startswith("raw.orders changed") for r in action.reasons)
    assert "no key is bound in every changed input" in action.reasons[-1]
    assert sorted(contents(catalog, "mart.orders_by_segment", "segment"), key=str) == sorted(
        from_scratch(catalog, orders_by_segment), key=str
    )


def test_unchanged_input_stays_unchanged_and_maintenance_is_ignored(catalog):
    setup(catalog)
    project = drumlin.Project(catalog, [orders_by_segment])
    project.run()
    compact(catalog.load_table("raw.customers"))
    [action] = project.run()
    assert action.kind == "skip"
    assert action.reasons == ["raw.customers: 1 maintenance snapshot(s) ignored"]


def test_union_all_appends_only_the_changed_branch(catalog):
    setup(catalog)
    project = drumlin.Project(catalog, [all_orders])
    assert project.compile()["mart.all_orders"].row_local
    project.run()

    catalog.load_table("raw.refunds").append(
        pa.Table.from_pylist([{"id": 2, "country": "US", "amount": 50.0}], schema=ORDERS_SCHEMA)
    )
    [action] = project.run()
    assert action.kind == "append"
    snap = catalog.load_table("mart.all_orders").current_snapshot()
    assert snap.summary["added-records"] == "1"
    assert contents(catalog, "mart.all_orders", "id") == sorted(
        from_scratch(catalog, all_orders), key=lambda r: (r["id"], tuple(str(v) for v in r.values()))
    )

    # both inputs pinned in the new state, so the next run is a skip
    assert kinds(project.run()) == ["skip"]
    append_orders(catalog, [{"id": 5, "country": "GE", "amount": 1.0}])
    assert kinds(project.run()) == ["append"]
    assert len(contents(catalog, "mart.all_orders", "id")) == 5


def test_union_distinct_is_not_row_local(catalog):
    setup(catalog)

    @drumlin.model("mart.distinct_ids")
    def distinct_ids(table):
        return table("raw.orders").select("id").union(table("raw.refunds").select("id"), distinct=True)

    cm = drumlin.Project(catalog, [distinct_ids]).compile()["mart.distinct_ids"]
    assert not cm.row_local
    assert "UNION_DISTINCT" in cm.not_row_local_because


def test_self_union_appends_delta_to_both_branches(catalog):
    @drumlin.model("mart.doubled")
    def doubled(table):
        return table("raw.orders").union(table("raw.orders"))

    project = drumlin.Project(catalog, [doubled])
    assert project.compile()["mart.doubled"].inputs == ["raw.orders"]
    project.run()
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])
    assert kinds(project.run()) == ["append"]
    ids = [r["id"] for r in contents(catalog, "mart.doubled", "id")]
    assert ids == [1, 1, 2, 2, 3, 3, 4, 4]


def test_model_reading_a_source_and_a_model(catalog):
    setup(catalog)

    @drumlin.model("mart.big_orders")
    def big_orders(table):
        return table("raw.orders").filter(sub.col("amount") > 100.0)

    @drumlin.model("mart.big_by_segment")
    def big_by_segment(table):
        return (
            table("mart.big_orders")
            .join(table("raw.customers"), on=sub.col("id") == sub.col("cid"))
            .select("id", "segment")
        )

    project = drumlin.Project(catalog, [big_by_segment, big_orders])
    assert list(project.compile()) == ["mart.big_orders", "mart.big_by_segment"]
    project.run()
    append_orders(catalog, [{"id": 3, "country": "US", "amount": 500.0}])
    planned = project.plan()
    # since 3.3 the join appends too: Δbig_orders ⋈ customers
    assert kinds(planned) == ["append", "append"]
    assert "upstream mart.big_orders will be appended to" in planned[1].reasons
    assert kinds(project.run()) == ["append", "append"]
    assert [r["id"] for r in contents(catalog, "mart.big_by_segment", "id")] == [2, 3, 3]
