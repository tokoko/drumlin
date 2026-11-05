import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog

import drumlin
from drumlin.open_end import fill, fill_value, parse

DAY = [None] + [dt.date(2026, 1, i) for i in range(1, 32)]  # DAY[6] == Jan 6
ORDERS = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("customer", pa.int64()), ("amount", pa.float64())])
HISTORY = pa.schema([
    ("customer_id", pa.int64()), ("segment", pa.string()), ("valid_from", pa.date32()), ("valid_to", pa.date32()),
])

# no NULL handling: open ends are filled with the as-of on read
PLAIN = (
    (sub.col("customer") == sub.col("customer_id"))
    & (sub.col("day") >= sub.col("valid_from"))
    & (sub.col("day") < sub.col("valid_to"))
)


@drumlin.model("mart.revenue_by_segment")
def revenue_by_segment(table):
    return (
        table("raw.orders").join(table("raw.customer_history"), on=PLAIN)
        .group_by("day", "segment").agg(sub.f.sum(sub.col("amount")).alias("revenue"))
    )


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    orders = cat.create_table("raw.orders", schema=ORDERS)
    with orders.update_spec() as spec:
        spec.add_identity("day")
    orders.append(pa.Table.from_pylist(
        [{"id": 100 * c + d, "day": DAY[d], "customer": c, "amount": 10.0} for c in (1, 2, 3) for d in range(1, 12)],
        schema=ORDERS,
    ))
    history = cat.create_table("raw.customer_history", schema=HISTORY, properties={
        "drumlin.as-of-source": "snapshot-property:as-of",
        "drumlin.open-end": "valid_to",
    })
    history.append(pa.Table.from_pylist(
        [{"customer_id": c, "segment": s, "valid_from": DAY[1], "valid_to": None}
         for c, s in [(1, "smb"), (2, "smb"), (3, "ent")]],
        schema=HISTORY,
    ), snapshot_properties={"as-of": DAY[8].isoformat()})
    return cat


def load(catalog, as_of, change=None):
    """An SCD2 load stamped with its as-of; `change` = (customer, segment, from)."""
    history = catalog.load_table("raw.customer_history")
    props = {"as-of": as_of.isoformat()}
    if change is None:
        history.append(HISTORY.empty_table(), snapshot_properties=props)
        return
    customer, segment, since = change
    rows = history.scan(row_filter=f"customer_id = {customer}").to_arrow().to_pylist()
    *closed, current = sorted(rows, key=lambda r: r["valid_from"])
    history.overwrite(pa.Table.from_pylist(
        closed + [{**current, "valid_to": since}, {**current, "segment": segment, "valid_from": since}],
        schema=HISTORY), overwrite_filter=f"customer_id = {customer}", snapshot_properties=props)


def rows_of(table):
    return sorted(table.to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))


def expected(catalog, model, as_of, end="valid_to"):
    """A from-scratch build with the open ends filled by hand."""
    project = drumlin.Project(catalog, [model])
    cm = project.compile()[model.name]
    history = fill(catalog.load_table("raw.customer_history").scan().to_arrow(), parse(end),
                   fill_value(as_of, False, pa.date32()))
    return rows_of(project.engine.execute(cm.plan, {
        "raw.orders": catalog.load_table("raw.orders").scan().to_arrow(), "raw.customer_history": history,
    }))


def published(catalog, name="mart.revenue_by_segment"):
    return rows_of(catalog.load_table(name).scan().to_arrow())


def days(catalog):
    return sorted({r["day"] for r in published(catalog)})


def test_plain_join_sees_open_rows_up_to_the_as_of(catalog):
    [action] = drumlin.Project(catalog, [revenue_by_segment]).run()
    assert action.kind == "create"
    assert published(catalog) == expected(catalog, revenue_by_segment, DAY[8])
    assert days(catalog) == DAY[1:9]  # open rows end at Jan 9 (exclusive): orders after Jan 8 don't match
    state = catalog.load_table("mart.revenue_by_segment").current_snapshot().summary
    assert state["drumlin.input-as-of"] == '{"raw.customer_history": "2026-01-08"}'


def test_as_of_move_without_data_change_extends_the_days(catalog):
    project = drumlin.Project(catalog, [revenue_by_segment])
    project.run()
    load(catalog, as_of=DAY[9])  # nothing changed, but known one day further
    [action] = project.run()
    assert action.kind == "partitions"  # not append: the "change" is in filled values
    assert any("raw.customer_history as-of moved 2026-01-08 -> 2026-01-09" in r for r in action.reasons)
    assert action.partitions.region.describe() == "[2026-01-09, 2026-01-10)"
    assert days(catalog) == DAY[1:10]
    assert published(catalog) == expected(catalog, revenue_by_segment, DAY[9])


def test_a_change_gets_a_bounded_region(catalog):
    project = drumlin.Project(catalog, [revenue_by_segment])
    project.run()
    load(catalog, as_of=DAY[8], change=(2, "gov", DAY[6]))
    [action] = project.run()
    assert action.kind == "partitions"
    # bounded by the as-of instead of ">= 2026-01-06"
    assert action.partitions.region.describe() == "[2026-01-06, 2026-01-09)"
    assert published(catalog) == expected(catalog, revenue_by_segment, DAY[8])


def test_watermark_as_of_moves_without_a_new_snapshot(catalog):
    history = catalog.load_table("raw.customer_history")
    history.transaction().set_properties({
        "drumlin.as-of-source": "table-property:loaded-through", "loaded-through": DAY[5].isoformat(),
    }).commit_transaction()
    project = drumlin.Project(catalog, [revenue_by_segment])
    project.run()
    assert days(catalog) == DAY[1:6]
    catalog.load_table("raw.customer_history").transaction().set_properties(
        {"loaded-through": DAY[7].isoformat()}).commit_transaction()
    [action] = project.run()
    assert any("as-of moved 2026-01-05 -> 2026-01-07" in r for r in action.reasons)
    assert days(catalog) == DAY[1:8]


def test_sentinel_open_ends_via_a_sources_override(catalog):
    history = catalog.load_table("raw.customer_history")
    history.transaction().remove_properties("drumlin.open-end").commit_transaction()
    catalog.load_table("raw.customer_history").overwrite(pa.Table.from_pylist(
        [{"customer_id": c, "segment": s, "valid_from": DAY[1], "valid_to": dt.date(9999, 12, 31)}
         for c, s in [(1, "smb"), (2, "smb"), (3, "ent")]], schema=HISTORY,
    ), snapshot_properties={"as-of": DAY[8].isoformat()})
    override = drumlin.source("raw.customer_history", fill_open_end="valid_to:9999-12-31")
    drumlin.Project(catalog, [revenue_by_segment], sources=[override]).run()
    assert days(catalog) == DAY[1:9]  # without the fill, 9999-12-31 would match every day


def test_no_as_of_is_an_error(catalog):
    history = catalog.load_table("raw.customer_history")
    history.transaction().remove_properties("drumlin.as-of-source").commit_transaction()
    with pytest.raises(drumlin.OpenEndError, match="filled with the as-of, but none is known"):
        drumlin.Project(catalog, [revenue_by_segment]).run()


def test_a_filled_column_must_not_reach_the_output(catalog):
    @drumlin.model("mart.leaky")
    def leaky(table):
        return table("raw.orders").join(table("raw.customer_history"), on=PLAIN).select(
            "id", sub.col("valid_to").alias("until"))

    with pytest.raises(drumlin.CompileError, match="outputs raw.customer_history.valid_to \\(as 'until'\\)"):
        drumlin.Project(catalog, [leaky]).compile()


def test_declaring_the_fill_later_rebuilds(catalog):
    history = catalog.load_table("raw.customer_history")
    history.transaction().remove_properties("drumlin.open-end").commit_transaction()
    project = drumlin.Project(catalog, [revenue_by_segment])
    project.run()
    assert days(catalog) == []  # plain join, NULL open ends: nothing matches
    catalog.load_table("raw.customer_history").transaction().set_properties(
        {"drumlin.open-end": "valid_to"}).commit_transaction()
    [action] = project.run()
    assert action.kind == "refresh"
    assert "raw.customer_history: open ends of valid_to are now filled with the as-of" in action.reasons
    assert days(catalog) == DAY[1:9]
