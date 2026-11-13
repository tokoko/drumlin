import decimal
from collections import Counter

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

import drumlin
from drumlin import io
from drumlin.aggregate import maintainable

D = decimal.Decimal
SALES = pa.schema([("id", pa.int64()), ("k", pa.string()), ("amount", pa.decimal128(15, 2)), ("q", pa.int32())])
CUSTOMERS = pa.schema([("cid", pa.int64()), ("segment", pa.string())])
ORDERS = pa.schema([("oid", pa.int64()), ("cid", pa.int64()), ("total", pa.decimal128(15, 2))])

by_k = drumlin.sql_model("mart.by_k", """
    SELECT k, sum(amount) AS s, avg(amount) AS a, count(*) AS n, count(amount) AS na, avg(q) AS aq
    FROM raw.sales WHERE id > 1 GROUP BY k HAVING count(*) > 1""")
overall = drumlin.sql_model("mart.overall", "SELECT sum(amount * 2) AS s, count(*) AS n FROM raw.sales")
by_segment = drumlin.sql_model("mart.by_segment", """
    SELECT segment, sum(total) AS total, count(*) AS orders
    FROM raw.orders o JOIN raw.customers c ON o.cid = c.cid GROUP BY segment""")


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    cat.create_table("raw.sales", schema=SALES).append(pa.Table.from_pylist(
        [{"id": i, "k": "abc"[i % 3], "amount": D(i * 13 % 50) / 4 if i % 5 else None, "q": i} for i in range(30)],
        schema=SALES))
    cat.create_table("raw.customers", schema=CUSTOMERS).append(pa.Table.from_pylist(
        [{"cid": c, "segment": "smb" if c % 2 else "ent"} for c in range(10)], schema=CUSTOMERS))
    cat.create_table("raw.orders", schema=ORDERS).append(pa.Table.from_pylist(
        [{"oid": o, "cid": o % 10, "total": D(o) / 2} for o in range(40)], schema=ORDERS))
    return cat


def project(catalog, *models):
    return drumlin.Project(catalog, list(models), maintain_aggregates=True)


def contents(catalog, name):
    return Counter(tuple(r.values()) for r in catalog.load_table(name).scan().to_arrow().to_pylist())


def recomputed(p, catalog, name):
    cm = p.compile()[name]
    out = p.engine.execute(cm.plan, {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs})
    return Counter(tuple(r.values()) for r in out.to_pylist())


def run_and_check(p, catalog, *names):
    actions = p.run()
    for name in names:
        assert contents(catalog, name) == recomputed(p, catalog, name), name  # decimals: exact
    return actions


def test_which_plans_are_maintained(catalog):
    cms = project(catalog, by_k, overall, by_segment).compile()
    assert all(cms[n].maintained is not None for n in ("mart.by_k", "mart.overall", "mart.by_segment"))
    cases = {
        "SELECT k, min(amount) AS m FROM raw.sales GROUP BY k": "MIN, which isn't invertible",
        # (the optimizer rewrites COUNT(DISTINCT) into two nested aggregates)
        "SELECT k, count(DISTINCT q) AS d FROM raw.sales GROUP BY k": "it contains an aggregate relation",
        "SELECT segment, count(*) AS n FROM raw.customers c LEFT JOIN raw.orders o ON o.cid = c.cid "
        "GROUP BY segment": "LEFT join",
        "SELECT id, amount FROM raw.sales": "no aggregate",
    }
    for i, (sql, why) in enumerate(cases.items()):
        cm = project(catalog, drumlin.sql_model(f"mart.x{i}", sql)).compile()[f"mart.x{i}"]
        assert cm.maintained is None and why in cm.not_maintained_because, (sql, cm.not_maintained_because)


def test_deletes_updates_and_appends_anywhere_in_history(catalog):
    p = project(catalog, by_k, overall)
    assert [a.kind for a in run_and_check(p, catalog, "mart.by_k", "mart.overall")] == ["create", "create"]
    sales = catalog.load_table("raw.sales")
    sales.delete("id = 7")
    actions = run_and_check(p, catalog, "mart.by_k", "mart.overall")
    assert [a.kind for a in actions] == ["aggregate", "aggregate"]
    assert "applying 1 changed row(s), signed, to the aggregate's state" in actions[0].reasons
    # an update that moves a row to another group
    sales.overwrite(pa.Table.from_pylist([{"id": 8, "k": "c", "amount": D("100.50"), "q": 1}], schema=SALES),
                    overwrite_filter="id = 8")
    assert [a.kind for a in run_and_check(p, catalog, "mart.by_k", "mart.overall")] == ["aggregate"] * 2
    sales.append(pa.Table.from_pylist([{"id": 100, "k": "d", "amount": D(1), "q": 2},
                                       {"id": 101, "k": "d", "amount": D(3), "q": 2}], schema=SALES))
    actions = run_and_check(p, catalog, "mart.by_k", "mart.overall")
    assert "rows appended to raw.sales" in actions[0].reasons[-1]
    assert ("d",) in {r[:1] for r in contents(catalog, "mart.by_k")}  # a new group
    sales.delete("k = 'd'")
    run_and_check(p, catalog, "mart.by_k", "mart.overall")
    assert ("d",) not in {r[:1] for r in contents(catalog, "mart.by_k")}  # the group is gone


def test_global_aggregate_keeps_its_row_when_everything_is_deleted(catalog):
    p = project(catalog, overall)
    p.run()
    catalog.load_table("raw.sales").delete("id >= 0")
    [action] = run_and_check(p, catalog, "mart.overall")
    assert action.kind == "aggregate"
    assert contents(catalog, "mart.overall") == Counter({(None, 0): 1})


def test_only_changed_rows_are_read(catalog, monkeypatch):
    p = project(catalog, by_k)
    p.run()
    scans = []
    original = io.register
    monkeypatch.setattr(io, "register", lambda ctx, name, scan: (scans.append(name), original(ctx, name, scan)))
    catalog.load_table("raw.sales").delete("id = 7")
    [action] = run_and_check(p, catalog, "mart.by_k")
    assert action.kind == "aggregate"
    assert scans == []  # the diffed rows only; raw.sales itself isn't scanned


def both_sides_change(catalog):
    # a customer changes segment (every one of its orders moves) and orders arrive
    catalog.load_table("raw.customers").overwrite(
        pa.Table.from_pylist([{"cid": 3, "segment": "ent"}], schema=CUSTOMERS), overwrite_filter="cid = 3")
    catalog.load_table("raw.orders").append(pa.Table.from_pylist(
        [{"oid": 100, "cid": 3, "total": D(7)}, {"oid": 101, "cid": 4, "total": D(1)}], schema=ORDERS))


def test_join_with_both_sides_changing_recomputes(catalog):
    # Δcustomers ⋈ orders reads all of orders, customers ⋈ Δorders all of
    # customers: more than a recompute
    p = project(catalog, by_segment)
    p.run()
    both_sides_change(catalog)
    [action] = run_and_check(p, catalog, "mart.by_segment")
    assert action.kind == "refresh"
    assert "its delta terms would read raw.customers, raw.orders in full" in action.reasons[-1]


def test_join_with_both_sides_changing_when_maintained_anyway(catalog):
    # (the signs through both delta terms, old and new contents)
    p = drumlin.Project(catalog, [by_segment], maintain_aggregates=True, max_recompute_fraction=2.0)
    p.run()
    both_sides_change(catalog)
    [action] = run_and_check(p, catalog, "mart.by_segment")
    assert action.kind == "aggregate"


def test_fact_changes_with_a_static_dimension_are_maintained(catalog, monkeypatch):
    p = drumlin.Project(catalog, [by_segment], maintain_aggregates=True, native_io=True)  # (counts native scans)
    p.run()
    orders = catalog.load_table("raw.orders")
    orders.append(pa.Table.from_pylist([{"oid": 100, "cid": 3, "total": D(7)}], schema=ORDERS))
    orders.delete("oid = 5")
    scans = []
    original = io.register
    monkeypatch.setattr(io, "register", lambda ctx, name, scan: (scans.append(scan), original(ctx, name, scan)))
    [action] = run_and_check(p, catalog, "mart.by_segment")
    assert action.kind == "aggregate"
    # Δorders ⋈ customers: the dimension is read, orders only as diffed rows
    customers = {t.file.file_path[len("file://"):] for t in catalog.load_table("raw.customers").scan().plan_files()}
    assert scans and all(set(scan.files) <= customers for scan in scans)


def test_a_stale_state_is_rebuilt(catalog):
    p = project(catalog, by_k)
    p.run()
    # a run that wrote the state but not the target (failed in between)
    state = catalog.load_table("mart.by_k__drumlin_state")
    state.append(state.scan().to_arrow().slice(0, 0), snapshot_properties={
        "drumlin.fingerprint": p.compile()["mart.by_k"].fingerprint, "drumlin.inputs": '{"raw.sales": 1}'})
    catalog.load_table("raw.sales").delete("id = 7")
    [action] = run_and_check(p, catalog, "mart.by_k")
    assert action.kind == "refresh"
    assert "not maintained: its stored state isn't that of the last build" in action.reasons[-1]
    catalog.load_table("raw.sales").delete("id = 8")
    assert [a.kind for a in run_and_check(p, catalog, "mart.by_k")] == ["aggregate"]  # rebuilt


def test_too_many_changed_rows_fall_back(catalog):
    p = drumlin.Project(catalog, [by_k], maintain_aggregates=True, content_diff_max_rows=0)
    p.run()
    catalog.load_table("raw.sales").delete("id = 7")
    [action] = run_and_check(p, catalog, "mart.by_k")
    assert action.kind == "refresh"
    assert "the changed rows of raw.sales aren't known" in action.reasons[-1]


def test_plan_predicts_maintenance_downstream(catalog):
    p = project(catalog, by_k, drumlin.sql_model("mart.top", "SELECT k, n FROM mart.by_k WHERE n > 2"))
    p.run()
    catalog.load_table("raw.sales").delete("id = 7")
    assert [a.kind for a in p.plan()] == ["aggregate", "refresh"]
    assert [a.kind for a in p.run()] == ["aggregate", "refresh"]
