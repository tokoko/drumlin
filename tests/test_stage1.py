import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin
from drumlin.plan import read_tables
from drumlin.state import ModelState

from conftest import append_orders


@drumlin.model("mart.big_orders")
def big_orders(table):
    return table("raw.orders").filter(sub.col("amount") > 100.0).select("id", "country", "amount")


@drumlin.model("mart.revenue")
def revenue(table):
    return (
        table("mart.big_orders")
        .group_by("country")
        .agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


def kinds(actions):
    return {a.model: a.kind for a in actions}


def rows(catalog, name):
    return catalog.load_table(name).scan().to_arrow().sort_by("country").to_pylist()


def test_dependencies_come_from_the_plan(catalog):
    compiled = drumlin.Project(catalog, [revenue, big_orders]).compile()
    assert list(compiled) == ["mart.big_orders", "mart.revenue"]  # topological
    assert compiled["mart.revenue"].inputs == ["mart.big_orders"]
    assert read_tables(compiled["mart.big_orders"].plan) == ["raw.orders"]


def test_first_run_creates_then_skips(catalog):
    project = drumlin.Project(catalog, [big_orders, revenue])
    assert kinds(project.run()) == {"mart.big_orders": "create", "mart.revenue": "create"}
    assert rows(catalog, "mart.revenue") == [
        {"country": "GE", "revenue": 400.0},
        {"country": "US", "revenue": 250.0},
    ]
    assert kinds(project.run()) == {"mart.big_orders": "skip", "mart.revenue": "skip"}


def test_source_change_cascades(catalog):
    project = drumlin.Project(catalog, [big_orders, revenue])
    project.run()
    append_orders(catalog, [{"id": 4, "country": "US", "amount": 900.0}])

    planned = project.plan()
    # big_orders is filter+select, so since stage 2.1 it appends (see test_append_only.py)
    assert kinds(planned) == {"mart.big_orders": "append", "mart.revenue": "refresh"}
    assert "upstream mart.big_orders will be appended to" in planned[1].reasons

    project.run()
    assert {"country": "US", "revenue": 1150.0} in rows(catalog, "mart.revenue")


def test_state_lives_on_the_snapshot(catalog):
    project = drumlin.Project(catalog, [big_orders])
    project.run()
    state = ModelState.from_table(catalog.load_table("mart.big_orders"))
    source_snapshot = catalog.load_table("raw.orders").current_snapshot().snapshot_id
    assert state.inputs == {"raw.orders": source_snapshot}
    assert state.fingerprint == project.compile()["mart.big_orders"].fingerprint


def test_rewriting_python_without_changing_the_plan_is_not_a_change(catalog):
    drumlin.Project(catalog, [big_orders]).run()

    @drumlin.model("mart.big_orders")
    def rewritten(t):
        src = t("raw.orders")
        big = src.filter(sub.col("amount") > 100.0)
        return big.select("id", "country", "amount")

    assert kinds(drumlin.Project(catalog, [rewritten]).run()) == {"mart.big_orders": "skip"}


def test_plan_change_rebuilds_only_that_model_and_downstream(catalog):
    drumlin.Project(catalog, [big_orders, revenue]).run()

    @drumlin.model("mart.revenue")
    def revenue_v2(table):
        return (
            table("mart.big_orders")
            .group_by("country")
            .agg(sub.f.max(sub.col("amount")).alias("revenue"))
        )

    actions = drumlin.Project(catalog, [big_orders, revenue_v2]).run()
    assert kinds(actions) == {"mart.big_orders": "skip", "mart.revenue": "refresh"}
    assert actions[1].reasons[0].startswith("plan changed")


def test_schema_change_recreates_target(catalog):
    drumlin.Project(catalog, [big_orders]).run()

    @drumlin.model("mart.big_orders")
    def narrower(table):
        return table("raw.orders").filter(sub.col("amount") > 100.0).select("id")

    drumlin.Project(catalog, [narrower]).run()
    assert catalog.load_table("mart.big_orders").schema().column_names == ["id"]


def test_unknown_table_is_a_compile_error(catalog):
    @drumlin.model("mart.ghost")
    def ghost(table):
        return table("raw.nope")

    with pytest.raises(drumlin.CompileError, match="neither a model"):
        drumlin.Project(catalog, [ghost]).compile()


def test_cycles_are_detected(catalog):
    @drumlin.model("mart.a")
    def a(table):
        return table("mart.b")

    @drumlin.model("mart.b")
    def b(table):
        return table("mart.a")

    with pytest.raises(drumlin.CompileError, match="cycle"):
        drumlin.Project(catalog, [a, b]).compile()
