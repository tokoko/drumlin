import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin

DAY = [dt.date(2026, 1, i) for i in range(1, 13)]
ORDERS = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("customer", pa.int64()), ("amount", pa.float64())])
HISTORY = pa.schema([
    ("customer_id", pa.int64()), ("segment", pa.string()),
    ("valid_from", pa.date32()), ("valid_to", pa.date32()),
])
TARGETS = pa.schema([("t_day", pa.date32()), ("goal", pa.float64())])
DIMENSION = drumlin.source("raw.customer_history", as_of=drumlin.as_of.snapshot_property("as-of"))

VALID = (
    (sub.col("customer") == sub.col("customer_id"))
    & (sub.col("day") >= sub.col("valid_from"))
    & (sub.col("valid_to").is_null() | (sub.col("day") < sub.col("valid_to")))
)


@drumlin.model("mart.revenue_by_segment", complete_on="day")
def revenue_by_segment(table):
    return (
        table("raw.orders").join(table("raw.customer_history"), on=VALID)
        .group_by("day", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


@drumlin.model("mart.orders_with_segment", complete_on="day")
def orders_with_segment(table):
    return table("raw.orders").join(table("raw.customer_history"), on=VALID).select("id", "day", "segment")


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    orders = cat.create_table("raw.orders", schema=ORDERS)
    with orders.update_spec() as spec:
        spec.add_identity("day")
    add_orders(cat, DAY[:8])
    history = cat.create_table("raw.customer_history", schema=HISTORY)
    history.append(pa.Table.from_pylist(
        [{"customer_id": c, "segment": s, "valid_from": DAY[0], "valid_to": None}
         for c, s in [(1, "smb"), (2, "smb"), (3, "enterprise")]],
        schema=HISTORY,
    ), snapshot_properties={"as-of": DAY[7].isoformat()})
    return cat


def add_orders(catalog, days):
    catalog.load_table("raw.orders").append(pa.Table.from_pylist(
        [{"id": 1000 * c + d.day, "day": d, "customer": c, "amount": 10.0} for c in (1, 2, 3) for d in days],
        schema=ORDERS,
    ))


def dimension_load(catalog, as_of, change=None):
    """A daily SCD2 load stamped with its as-of; `change` = (customer, segment) from that day."""
    history = catalog.load_table("raw.customer_history")
    props = {"as-of": as_of.isoformat()}
    if change is None:
        history.append(HISTORY.empty_table(), snapshot_properties=props)  # nothing changed today
        return
    customer, segment = change
    rows = history.scan(row_filter=f"customer_id = {customer}").to_arrow().to_pylist()
    *closed, current = sorted(rows, key=lambda r: r["valid_from"])
    history.overwrite(
        pa.Table.from_pylist(closed + [{**current, "valid_to": as_of}, {**current, "segment": segment, "valid_from": as_of}], schema=HISTORY),
        overwrite_filter=f"customer_id = {customer}",
        snapshot_properties=props,
    )


def project(*models, sources=(DIMENSION,)):
    return drumlin.Project(_catalog[0], models, sources=sources)


_catalog: list = []


@pytest.fixture(autouse=True)
def _remember(catalog):
    _catalog[:] = [catalog]


def rows_of(table):
    return sorted(table.to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))


def published(catalog, name):
    return rows_of(catalog.load_table(name).scan().to_arrow())


def expected_through(catalog, model, last_day):
    """A from-scratch build, restricted to the days that should be released."""
    p = drumlin.Project(catalog, [model])
    cm = p.compile()[model.name]
    full = p.engine.execute(cm.plan, {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs})
    return rows_of(full.filter(pa.compute.field("day") <= last_day))


def days_in(catalog, name):
    return sorted({r["day"] for r in published(catalog, name)})


def summary(catalog, name):
    return catalog.load_table(name).current_snapshot().summary.additional_properties


def test_complete_on_must_be_a_key(catalog):
    @drumlin.model("mart.bad", complete_on="revenue")
    def bad(table):
        return revenue_by_segment.build(table)

    with pytest.raises(drumlin.CompileError, match="isn't a key"):
        project(bad).compile()


def test_days_after_the_dimension_as_of_are_held(catalog):
    add_orders(catalog, DAY[8:9])  # Jan 9 facts, dimension still as of Jan 8
    [action] = project(revenue_by_segment).run()
    assert action.kind == "create"
    assert action.held == {DAY[8]: "raw.customer_history is as of 2026-01-08"}
    assert "holding day 2026-01-09: raw.customer_history is as of 2026-01-08" in action.reasons
    assert days_in(catalog, "mart.revenue_by_segment") == DAY[:8]
    assert published(catalog, "mart.revenue_by_segment") == expected_through(catalog, revenue_by_segment, DAY[7])
    assert summary(catalog, "mart.revenue_by_segment")["drumlin.pending"] == '[{"d": "2026-01-09"}]'


def test_held_day_stays_held_while_nothing_changes(catalog):
    p = project(revenue_by_segment)
    p.run()
    add_orders(catalog, DAY[8:9])
    [first] = p.run()
    assert first.kind == "partitions" and DAY[8] in first.held
    [again] = p.run()
    assert again.kind == "skip"
    assert again.reasons == ["holding day 2026-01-09"]


def test_dimension_load_releases_the_day_even_without_data_change(catalog):
    p = project(revenue_by_segment)
    p.run()
    add_orders(catalog, DAY[8:9])
    p.run()
    dimension_load(catalog, as_of=DAY[8])  # nothing changed, but the dimension is now as of Jan 9
    [action] = p.run()
    assert action.kind == "partitions"
    assert "releasing day 2026-01-09: inputs now ready" in action.reasons
    assert action.held == {}
    assert days_in(catalog, "mart.revenue_by_segment") == DAY[:9]
    assert published(catalog, "mart.revenue_by_segment") == expected_through(catalog, revenue_by_segment, DAY[8])
    assert summary(catalog, "mart.revenue_by_segment")["drumlin.pending"] == "[]"


def test_release_with_a_dimension_change_on_that_day(catalog):
    p = project(revenue_by_segment)
    p.run()
    add_orders(catalog, DAY[8:9])
    p.run()  # Jan 9 computed with yesterday's segments: held, not published
    dimension_load(catalog, as_of=DAY[8], change=(2, "gov"))
    [action] = p.run()
    assert action.kind == "partitions"
    # the change is open-ended (customer 2 is gov from Jan 9 on); Jan 9 is the only such day
    assert action.partitions.region.describe() == ">= 2026-01-09"
    assert published(catalog, "mart.revenue_by_segment") == expected_through(catalog, revenue_by_segment, DAY[8])
    jan9 = {r["segment"] for r in published(catalog, "mart.revenue_by_segment") if r["day"] == DAY[8]}
    assert jan9 == {"smb", "enterprise", "gov"}


def test_several_days_wait_and_release_together(catalog):
    p = project(orders_with_segment)
    p.run()
    add_orders(catalog, DAY[8:11])  # Jan 9-11
    [held] = p.run()
    assert set(held.held) == set(DAY[8:11])
    dimension_load(catalog, as_of=DAY[9])  # as of Jan 10: releases Jan 9-10, Jan 11 still waits
    [action] = p.run()
    assert set(action.held) == {DAY[10]}
    assert days_in(catalog, "mart.orders_with_segment") == DAY[:10]
    assert published(catalog, "mart.orders_with_segment") == expected_through(catalog, orders_with_segment, DAY[9])


def test_gated_models_do_not_append(catalog):
    p = project(orders_with_segment)
    assert p.compile()["mart.orders_with_segment"].appendable
    p.run()
    add_orders(catalog, DAY[8:9])
    [action] = p.run()
    assert action.kind == "partitions"


def test_as_of_moving_back_leaves_published_days_alone(catalog):
    p = project(revenue_by_segment)
    p.run()
    before = published(catalog, "mart.revenue_by_segment")
    # the loader re-issues Jan 6 (as-of goes back) with a change for customer 1
    dimension_load(catalog, as_of=DAY[5], change=(1, "gov"))
    [action] = p.run()
    # Jan 6 is recomputed and ready; Jan 7-8 changed too, but aren't ready: they keep their published rows
    assert set(action.held) == set(DAY[6:8])
    after = published(catalog, "mart.revenue_by_segment")
    assert [r for r in after if r["day"] in DAY[6:8]] == [r for r in before if r["day"] in DAY[6:8]]
    assert [r for r in after if r["day"] <= DAY[5]] == expected_through(catalog, revenue_by_segment, DAY[5])


def test_undeclared_dimension_does_not_gate(catalog):
    add_orders(catalog, DAY[8:9])
    [action] = project(revenue_by_segment, sources=()).run()
    assert action.held == {}  # nothing known about the dimension's completeness
    assert summary(catalog, "mart.revenue_by_segment")["drumlin.as-of"] == "none"


# -- has-data gating (left joins) -----------------------------------------------------


@drumlin.model("mart.vs_target", complete_on="day")
def vs_target(table):
    return (
        table("raw.orders").join(table("raw.targets"), on=sub.col("day") == sub.col("t_day"), how="left")
        .group_by("day", "goal").agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


def test_left_join_waits_for_the_other_side(catalog):
    targets = catalog.create_table("raw.targets", schema=TARGETS)
    targets.append(pa.Table.from_pylist([{"t_day": d, "goal": 50.0} for d in DAY[:6]], schema=TARGETS))
    p = project(vs_target, sources=())
    [action] = p.run()
    assert set(action.held) == set(DAY[6:8])  # no target rows yet for Jan 7-8
    assert action.held[DAY[6]] == "raw.targets has no data for it"
    assert days_in(catalog, "mart.vs_target") == DAY[:6]

    targets.append(pa.Table.from_pylist([{"t_day": DAY[6], "goal": 60.0}], schema=TARGETS))
    [action] = p.run()
    assert set(action.held) == {DAY[7]}
    assert days_in(catalog, "mart.vs_target") == DAY[:7]
    assert published(catalog, "mart.vs_target") == expected_through(catalog, vs_target, DAY[6])


# -- propagation -------------------------------------------------------------------------


@drumlin.model("mart.daily_total", complete_on="day")
def daily_total(table):
    return table("mart.revenue_by_segment").group_by("day").agg(sub.f.sum(sub.col("revenue")).alias("total"))


def test_as_of_propagates_when_every_input_has_one(catalog):
    catalog.load_table("raw.orders").transaction().set_properties({"loaded-through": DAY[8].isoformat()}).commit_transaction()
    orders_source = drumlin.source("raw.orders", as_of=drumlin.as_of.table_property("loaded-through"))
    add_orders(catalog, DAY[8:10])  # facts through Jan 10, but only declared complete through Jan 9
    p = project(revenue_by_segment, daily_total, sources=(DIMENSION, orders_source))
    actions = p.run()
    # min(orders through Jan 9, dimension as of Jan 8) = Jan 8
    assert summary(catalog, "mart.revenue_by_segment")["drumlin.as-of"] == "2026-01-08"
    # the downstream model gates on the propagated as-of without any declaration
    assert set(actions[1].held) == set()  # its input only has days <= Jan 8 published
    dimension_load(catalog, as_of=DAY[9])
    actions = p.run()
    assert summary(catalog, "mart.revenue_by_segment")["drumlin.as-of"] == "2026-01-09"
    assert days_in(catalog, "mart.daily_total") == DAY[:9]
    assert summary(catalog, "mart.daily_total")["drumlin.as-of"] == "2026-01-09"


def test_no_as_of_is_claimed_when_an_input_has_none(catalog):
    project(revenue_by_segment).run()  # orders only has has-data gating
    assert summary(catalog, "mart.revenue_by_segment")["drumlin.as-of"] == "none"


# -- where the as-of comes from, without sources= ------------------------------------------


def set_table_properties(catalog, name, props):
    catalog.load_table(name).transaction().set_properties(props).commit_transaction()


def test_convention_key_needs_no_declaration(catalog):
    # the loader writes drumlin's own key instead of "as-of"
    catalog.load_table("raw.customer_history").append(
        HISTORY.empty_table(), snapshot_properties={"drumlin.as-of": DAY[6].isoformat()}
    )
    add_orders(catalog, DAY[8:9])
    [action] = project(revenue_by_segment, sources=()).run()
    assert set(action.held) == {DAY[7], DAY[8]}
    assert action.held[DAY[7]] == "raw.customer_history is as of 2026-01-07"


def test_table_describes_its_own_snapshot_property(catalog):
    set_table_properties(catalog, "raw.customer_history", {"drumlin.as-of-source": "snapshot-property:as-of"})
    add_orders(catalog, DAY[8:9])
    [action] = project(revenue_by_segment, sources=()).run()  # same as declaring DIMENSION
    assert action.held == {DAY[8]: "raw.customer_history is as of 2026-01-08"}


def test_table_describes_a_watermark_property(catalog):
    set_table_properties(catalog, "raw.customer_history", {"drumlin.as-of-source": "snapshot-property:as-of"})
    set_table_properties(catalog, "raw.orders", {
        "drumlin.as-of-source": "table-property:loaded-through",
        "loaded-through": DAY[8].isoformat(),
    })
    add_orders(catalog, DAY[8:10])
    p = project(revenue_by_segment, daily_total, sources=())
    p.run()
    # every input now has an as-of, so the output can claim one, and passes it on
    assert summary(catalog, "mart.revenue_by_segment")["drumlin.as-of"] == "2026-01-08"
    dimension_load(catalog, as_of=DAY[9])
    p.run()
    assert summary(catalog, "mart.revenue_by_segment")["drumlin.as-of"] == "2026-01-09"  # orders through Jan 9
    assert days_in(catalog, "mart.daily_total") == DAY[:9]


def test_sources_override_the_tables_description(catalog):
    set_table_properties(catalog, "raw.customer_history", {
        "drumlin.as-of-source": "snapshot-property:as-of",  # says Jan 8
        "reviewed-through": DAY[4].isoformat(),
    })
    stricter = drumlin.source("raw.customer_history", as_of=drumlin.as_of.table_property("reviewed-through"))
    [action] = project(revenue_by_segment, sources=(stricter,)).run()
    assert set(action.held) == set(DAY[5:8])
    assert action.held[DAY[5]] == "raw.customer_history is as of 2026-01-05"


def test_invalid_description_is_an_error(catalog):
    set_table_properties(catalog, "raw.customer_history", {"drumlin.as-of-source": "column:loaded_at"})
    with pytest.raises(ValueError, match="invalid drumlin.as-of-source='column:loaded_at' on raw.customer_history"):
        project(revenue_by_segment, sources=()).run()
