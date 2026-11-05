import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin

D = [dt.date(2026, 1, i) for i in range(1, 5)]
ORDERS = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("cid", pa.int64()), ("amount", pa.float64())])
CUSTOMERS = pa.schema([("customer_id", pa.int64()), ("segment", pa.string())])
TARGETS = pa.schema([("t_day", pa.date32()), ("goal", pa.float64())])


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    orders = cat.create_table("raw.orders", schema=ORDERS)
    with orders.update_spec() as spec:
        spec.add_identity("day")
    targets = cat.create_table("raw.targets", schema=TARGETS)
    with targets.update_spec() as spec:
        spec.add_identity("t_day")
    cat.create_table("raw.customers", schema=CUSTOMERS)
    # orders: 8 customers, every day; loaded one customer block (2 ids) at a time
    for block in range(4):
        add(cat, "raw.orders", [
            {"id": 100 * block + 10 * c + d, "day": D[d], "cid": 2 * block + c + 1, "amount": float(c + d + 1)}
            for c in range(2) for d in range(4)
        ])
        add(cat, "raw.customers", [
            {"customer_id": 2 * block + c + 1, "segment": "smb" if c == 0 else "ent"} for c in range(2)
        ])
    add(cat, "raw.targets", [{"t_day": day, "goal": 10.0} for day in D[:3]])  # no target for D[3]
    return cat


def add(catalog, name, rows):
    table = catalog.load_table(name)
    table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))


def rows_of(table):
    return sorted(table.to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))


def contents(catalog, name):
    return rows_of(catalog.load_table(name).scan().to_arrow())


def from_scratch(catalog, model):
    project = drumlin.Project(catalog, [model])
    cm = project.compile()[model.name]
    return rows_of(project.engine.execute(
        cm.plan, {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs}
    ))


def run_one(catalog, model, **kw):
    [action] = drumlin.Project(catalog, [model], **kw).run()
    assert contents(catalog, model.name) == from_scratch(catalog, model)
    return action


def with_customers(table):
    return table("raw.orders").join(table("raw.customers"), on=sub.col("cid") == sub.col("customer_id"))


@drumlin.model("mart.daily_by_segment")
def daily_by_segment(table):
    return with_customers(table).group_by("day", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue"))


@drumlin.model("mart.per_customer")
def per_customer(table):
    return with_customers(table).group_by("customer_id", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue"))


@drumlin.model("mart.vs_target")
def vs_target(table):
    return (
        table("raw.orders")
        .join(table("raw.targets"), on=sub.col("day") == sub.col("t_day"), how="left")
        .group_by("day", "goal")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


def test_bindings_for_join_shapes(catalog):
    compiled = drumlin.Project(catalog, [daily_by_segment, per_customer, vs_target]).compile()
    assert compiled["mart.daily_by_segment"].partition_keys == {
        "day": {"raw.orders": "day"},
        "segment": {"raw.customers": "segment"},
    }
    assert compiled["mart.per_customer"].partition_keys["customer_id"] == {
        "raw.orders": "cid", "raw.customers": "customer_id",
    }
    assert compiled["mart.vs_target"].partition_keys == {"day": {"raw.orders": "day", "raw.targets": "t_day"}}


def test_fact_change_reads_dimension_in_full(catalog):
    run_one(catalog, daily_by_segment)
    add(catalog, "raw.orders", [{"id": 999, "day": D[1], "cid": 3, "amount": 50.0}])
    action = run_one(catalog, daily_by_segment)
    assert action.kind == "partitions"
    assert action.partitions.target_column == "day"
    assert action.partitions.source_columns == {"raw.orders": "day"}
    assert action.partitions.region.values == {D[1]}


def test_dimension_change_cannot_narrow_on_a_fact_only_key(catalog):
    run_one(catalog, daily_by_segment)
    add(catalog, "raw.customers", [{"customer_id": 9, "segment": "smb"}])
    action = run_one(catalog, daily_by_segment)
    assert action.kind == "refresh"
    # `segment` is a key bound in raw.customers, but using it means reading
    # every customers file plus all of raw.orders (which it isn't bound in)
    assert "still touches 21 of 21 file(s) of raw.orders, raw.customers" in action.reasons[-1]


def test_dimension_change_narrows_on_the_join_key(catalog):
    run_one(catalog, per_customer)
    # customer 3 moves to another segment: copy-on-write rewrite of its block
    customers = catalog.load_table("raw.customers")
    customers.overwrite(
        pa.Table.from_pylist([{"customer_id": 3, "segment": "gov"}], schema=CUSTOMERS),
        overwrite_filter="customer_id = 3",
    )
    action = run_one(catalog, per_customer)
    assert action.kind == "partitions", action.reasons
    assert action.partitions.target_column == "customer_id"
    # the rewritten block (3..4) and the new file; orders' block 3..4 too
    assert action.partitions.files[0] < action.partitions.files[1] / 2
    assert {"customer_id": 3, "segment": "gov"}.items() <= next(
        r for r in contents(catalog, "mart.per_customer") if r["customer_id"] == 3
    ).items()


def test_both_inputs_changed_regions_are_combined(catalog):
    run_one(catalog, per_customer)
    add(catalog, "raw.orders", [{"id": 998, "day": D[0], "cid": 1, "amount": 5.0}])
    add(catalog, "raw.customers", [{"customer_id": 8, "segment": "ent"}])  # duplicate key: doubles customer 8
    action = run_one(catalog, per_customer)
    assert action.kind == "partitions", action.reasons
    # customer 1 from the new orders file, customer 8 from the new customers file
    assert action.partitions.region.values == {1, 8}
    assert action.partitions.target_column == "customer_id"


def test_equi_join_on_partition_column_filters_both_sides(catalog):
    run_one(catalog, vs_target)
    add(catalog, "raw.targets", [{"t_day": D[3], "goal": 99.0}])  # D[3] goes from unmatched to matched
    action = run_one(catalog, vs_target)
    assert action.kind == "partitions"
    assert action.partitions.source_columns == {"raw.orders": "day", "raw.targets": "t_day"}
    assert action.partitions.region.values == {D[3]}
    d3 = [r for r in contents(catalog, "mart.vs_target") if r["day"] == D[3]]
    assert [r["goal"] for r in d3] == [99.0]  # the old NULL-goal row is gone


def test_unbound_union_branch_is_read_in_full_and_output_filtered(catalog):
    adjustments = pa.schema([("day_text", pa.string()), ("amount", pa.float64())])
    catalog.create_table("raw.adjustments", schema=adjustments)
    add(catalog, "raw.adjustments", [{"day_text": "2026-01-01", "amount": -1.0}, {"day_text": "2026-01-03", "amount": -2.0}])

    @drumlin.model("mart.ledger")
    def ledger(table):
        # the second branch's `day` is computed, so `day` isn't bound in raw.adjustments
        adj = table("raw.adjustments").select(sub.lit(D[2]).alias("day"), "amount")
        return (
            table("raw.orders").select("day", "amount").union(adj)
            .group_by("day").agg(sub.f.sum(sub.col("amount")).alias("total"))
        )

    run_one(catalog, ledger)
    assert drumlin.Project(catalog, [ledger]).compile()["mart.ledger"].partition_keys == {
        "day": {"raw.orders": "day"}
    }
    add(catalog, "raw.orders", [{"id": 997, "day": D[0], "cid": 1, "amount": 100.0}])
    action = run_one(catalog, ledger)
    assert action.kind == "partitions"
    assert action.partitions.region.values == {D[0]}


def test_plan_predicts_through_multi_input_downstream(catalog):
    @drumlin.model("mart.clean_orders")
    def clean_orders(table):
        return table("raw.orders").filter(sub.col("amount") > 0.0)

    @drumlin.model("mart.clean_vs_target")
    def clean_vs_target(table):
        return (
            table("mart.clean_orders")
            .join(table("raw.targets"), on=sub.col("day") == sub.col("t_day"))
            .group_by("day").agg(sub.f.sum(sub.col("amount")).alias("revenue"))
        )

    project = drumlin.Project(catalog, [clean_orders, clean_vs_target])
    project.run()
    add(catalog, "raw.orders", [{"id": 996, "day": D[2], "cid": 2, "amount": 7.0}])
    planned = project.plan()
    assert [a.kind for a in planned] == ["append", "partitions"]  # clean_orders mirrors day partitioning
    actions = project.run()
    assert [a.kind for a in actions] == ["append", "partitions"]
    assert actions[1].partitions.region.values == {D[2]}
    assert contents(catalog, "mart.clean_vs_target") == from_scratch(catalog, clean_vs_target)
