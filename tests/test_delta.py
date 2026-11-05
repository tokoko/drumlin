import pyarrow as pa
import substrait.dataframe as sub

import drumlin
from drumlin.delta import appendable, terms
from test_joins import (  # noqa: F401 (catalog is a fixture)
    D, ORDERS, add, catalog, contents, from_scratch,
)


def run(catalog, *models):
    actions = drumlin.Project(catalog, models).run()
    for m in models:
        assert contents(catalog, m.name) == from_scratch(catalog, m), m.name
    return actions


def added_records(catalog, name):
    return int(catalog.load_table(name).current_snapshot().summary["added-records"])


@drumlin.model("mart.order_segments")
def order_segments(table):
    return (
        table("raw.orders")
        .join(table("raw.customers"), on=sub.col("cid") == sub.col("customer_id"))
        .select("id", "day", "segment", "amount")
    )


@drumlin.model("mart.same_customer_pairs")
def same_customer_pairs(table):
    other = table("raw.orders").select(sub.col("id").alias("other_id"), sub.col("cid").alias("other_cid"))
    return (
        table("raw.orders")
        .join(other, on=(sub.col("cid") == sub.col("other_cid")) & (sub.col("id") < sub.col("other_id")))
        .select("id", "other_id")
    )


def test_appendable_shapes():
    o = sub.read_named_table(["raw", "o"], {"id": sub.i64, "cid": sub.i64})
    c = sub.read_named_table(["raw", "c"], {"customer_id": sub.i64, "seg": sub.string})
    on = sub.col("cid") == sub.col("customer_id")
    assert appendable(o.join(c, on=on).to_plan()) == (True, "")
    assert appendable(o.cross_join(c).to_plan()) == (True, "")
    assert appendable(o.join(c, on=on).select("id").union(o.select("id")).to_plan()) == (True, "")
    assert appendable(o.join(c, on=on, how="left").to_plan()) == (False, "it uses a JOIN_TYPE_LEFT join")
    assert appendable(o.join(c, on=on, how="left_semi").to_plan())[0] is False
    ok, why = appendable(o.join(c, on=on).group_by("seg").agg(sub.f.count(sub.col("id")).alias("n")).to_plan())
    assert not ok and why == "it contains an aggregate relation"


def test_terms_of_a_self_join_read_new_then_old():
    o = sub.read_named_table(["raw", "o"], {"id": sub.i64, "cid": sub.i64})
    other = o.select(sub.col("id").alias("i2"), sub.col("cid").alias("c2"))
    plan = o.join(other, on=sub.col("cid") == sub.col("c2")).to_plan()
    t = terms(plan, {"raw.o"})
    assert [sorted(term.reads.values()) for term in t] == [
        [("raw.o", "delta"), ("raw.o", "old")],
        [("raw.o", "delta"), ("raw.o", "new")],
    ]
    assert terms(plan, set()) == []


def test_terms_prune_union_branches_on_the_path():
    a = sub.read_named_table(["raw", "a"], {"x": sub.i64})
    b = sub.read_named_table(["raw", "b"], {"x": sub.i64})
    [t] = terms(a.union(b).to_plan(), {"raw.b"})
    assert list(t.reads.values()) == [("raw.b", "delta")]


def test_appended_facts_join_the_dimension(catalog):
    run(catalog, order_segments)
    add(catalog, "raw.orders", [
        {"id": 900, "day": D[0], "cid": 3, "amount": 5.0},
        {"id": 901, "day": D[1], "cid": 99, "amount": 5.0},  # no such customer
    ])
    [action] = run(catalog, order_segments)
    assert action.kind == "append"
    assert added_records(catalog, "mart.order_segments") == 1


def test_appended_dimension_matches_existing_facts(catalog):
    add(catalog, "raw.orders", [{"id": 902, "day": D[2], "cid": 42, "amount": 1.0}])
    run(catalog, order_segments)
    add(catalog, "raw.customers", [{"customer_id": 42, "segment": "gov"}])
    [action] = run(catalog, order_segments)
    assert action.kind == "append"
    assert added_records(catalog, "mart.order_segments") == 1


def test_both_sides_appended_in_one_run_count_once(catalog):
    run(catalog, order_segments)
    add(catalog, "raw.orders", [{"id": 903, "day": D[3], "cid": 77, "amount": 1.0}])
    add(catalog, "raw.customers", [{"customer_id": 77, "segment": "new"}])
    # also an old order matched by a new customer row, and a new order of an old customer
    add(catalog, "raw.orders", [{"id": 904, "day": D[3], "cid": 1, "amount": 1.0}])
    [action] = run(catalog, order_segments)  # from_scratch comparison catches double counting
    assert action.kind == "append"
    assert added_records(catalog, "mart.order_segments") == 2


def test_duplicate_dimension_keys_multiply(catalog):
    run(catalog, order_segments)
    add(catalog, "raw.customers", [{"customer_id": 1, "segment": "dup"}])  # customer 1 twice now
    [action] = run(catalog, order_segments)
    assert action.kind == "append"
    assert added_records(catalog, "mart.order_segments") == 4  # customer 1 has 4 orders


def test_self_join_appends(catalog):
    run(catalog, same_customer_pairs)
    add(catalog, "raw.orders", [
        {"id": 905, "day": D[0], "cid": 2, "amount": 1.0},
        {"id": 906, "day": D[1], "cid": 2, "amount": 1.0},
    ])
    [action] = run(catalog, same_customer_pairs)
    assert action.kind == "append"
    # customer 2 had 4 orders; 2 new ones pair with those 4 and with each other
    assert added_records(catalog, "mart.same_customer_pairs") == 4 * 2 + 1


def test_union_of_a_join_and_a_plain_branch(catalog):
    catalog.create_table("raw.manual", schema=pa.schema([("id", pa.int64()), ("segment", pa.string())]))

    @drumlin.model("mart.labelled")
    def labelled(table):
        joined = table("raw.orders").join(
            table("raw.customers"), on=sub.col("cid") == sub.col("customer_id")
        ).select("id", "segment")
        return joined.union(table("raw.manual"))

    run(catalog, labelled)
    add(catalog, "raw.manual", [{"id": 1, "segment": "vip"}])
    [action] = run(catalog, labelled)
    assert action.kind == "append"
    assert added_records(catalog, "mart.labelled") == 1
    add(catalog, "raw.orders", [{"id": 907, "day": D[0], "cid": 5, "amount": 1.0}])
    add(catalog, "raw.manual", [{"id": 2, "segment": "vip"}])
    [action] = run(catalog, labelled)
    assert action.kind == "append"
    assert added_records(catalog, "mart.labelled") == 2


def test_not_appendable_falls_back(catalog):
    @drumlin.model("mart.left_joined")
    def left_joined(table):
        return table("raw.orders").join(
            table("raw.customers"), on=sub.col("cid") == sub.col("customer_id"), how="left"
        ).select("id", "segment")

    run(catalog, left_joined)
    add(catalog, "raw.customers", [{"customer_id": 1, "segment": "dup"}])
    [action] = run(catalog, left_joined)
    # a LEFT join can turn a NULL-padded row into a matched one: that's an update,
    # not an append. `segment` is on the padded side, so it binds nothing either.
    assert action.kind == "refresh"
    assert "it uses a JOIN_TYPE_LEFT join" in action.reasons[-1]
    assert "keys: id (bound in raw.orders)" in action.reasons[-1]


def test_delete_in_one_input_is_not_an_append(catalog):
    run(catalog, order_segments)
    add(catalog, "raw.orders", [{"id": 908, "day": D[0], "cid": 3, "amount": 5.0}])
    catalog.load_table("raw.customers").delete("customer_id = 8")
    [action] = run(catalog, order_segments)
    assert action.kind != "append"


def test_chain_of_joins_stays_incremental(catalog):
    @drumlin.model("mart.segment_targets")
    def segment_targets(table):
        return table("mart.order_segments").join(
            table("raw.targets"), on=sub.col("day") == sub.col("t_day")
        ).select("id", "segment", "goal")

    project_models = (order_segments, segment_targets)
    run(catalog, *project_models)
    add(catalog, "raw.orders", [{"id": 909, "day": D[1], "cid": 4, "amount": 2.0}])
    actions = run(catalog, *project_models)
    assert [a.kind for a in actions] == ["append", "append"]
