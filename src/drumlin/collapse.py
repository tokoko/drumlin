"""History collapse as a Substrait plan, run by the engine.

The query result of a history model is registered as ``__drumlin.history_query``
and a second plan turns it into versions, so no rows pass through Python.
Every row gets an ordering value ``n`` and the value ``next`` where its
validity ends:

* snapshots with a step:  ``n`` = the date as an integer (days for dates),
  ``next = n + step``; rows on the latest date are current;
* snapshots, ``step=None``: ``next`` = the next distinct date in the data
  (``LEAD`` over the distinct dates, joined back; NULL for the latest);
* intervals: ``n`` = valid_from, ``next`` = valid_to.

Then, per key in ``n`` order (gaps and islands):

1. a row *continues* the previous one if ``LAG(next) = n`` and every tracked
   column equals its ``LAG`` (null-safe);
2. ``island`` = running sum of rows that don't continue;
3. each island's last row (the next row doesn't continue, or there is none)
   becomes one version: ``valid_from = FIRST_VALUE(n)`` over the island, ``valid_to =
   next`` (NULL if open), untracked columns from that last row.

Validations run as small engine queries too; only up to 5 offending rows come
back, for the error message.
"""

from __future__ import annotations

import datetime as dt

import pyarrow as pa
import substrait.dataframe as sub
from substrait import type_pb2 as stt
from substrait.builders.extended_expression import column, window_function
from substrait.dataframe.expr import Expr

from drumlin.history import HistoryError, Snapshots, Spec, _holes_message, attribute_columns

QUERY = "__drumlin.history_query"
_ARITH = "extension:io.substrait:functions_arithmetic"


def collapse(spec: Spec, query: pa.Table, schema: stt.NamedStruct, engine) -> pa.Table:
    """The versions ``query`` stands for, computed by ``engine``."""
    inputs = {QUERY: query}
    for check in _checks(spec, schema):
        bad = engine.execute(check.plan, inputs)
        if bad.num_rows:
            raise HistoryError(check.message(bad.to_pylist()))
    if isinstance(spec, Snapshots) and spec.step is not None:
        _check_timeline(spec, schema, engine, inputs)
    return engine.execute(plan(spec, schema), inputs)


def plan(spec: Spec, schema: stt.NamedStruct):
    names = list(schema.names)
    attrs = attribute_columns(spec, names)
    tracked = list(spec.track) if spec.track is not None else attrs
    key = spec.key
    src = sub.read_named_table(QUERY.split("."), schema)

    keep = [key, *attrs]
    if isinstance(spec, Snapshots) and spec.step is not None:
        as_int = _int_type(schema, spec.date)
        rows = src.select(*keep, _as_int(spec.date, as_int).alias("__n"))
        rows = rows.select(*keep, "__n",
                           (sub.col("__n") + sub.lit(spec.step, as_int)).alias("__next"),
                           _wagg("max", "__n").over().alias("__last"))
    elif isinstance(spec, Snapshots):
        dates = src.group_by(spec.date).agg(sub.f.count(sub.col(key)).alias("__count"))
        dates = dates.select(sub.col(spec.date).alias("__d"),
                             sub.f.lead(sub.col(spec.date)).over(order_by=spec.date).alias("__next"))
        rows = src.join(dates, on=sub.col(spec.date) == sub.col("__d")).select(
            *keep, sub.col(spec.date).alias("__n"), "__next")
    else:
        rows = src.select(*keep, sub.col(spec.valid_from).alias("__n"), sub.col(spec.valid_to).alias("__next"))
    carry = [*keep, "__n", "__next"] + (["__last"] if "__last" in _names(rows) else [])

    lag = lambda c: sub.f.lag(sub.col(c)).over(partition_by=key, order_by="__n")  # noqa: E731
    continues = sub.f.is_not_distinct_from(lag("__next"), sub.col("__n"))
    for c in tracked:
        continues = continues & sub.f.is_not_distinct_from(lag(c), sub.col(c))
    one, zero = sub.lit(1, sub.i64), sub.lit(0, sub.i64)
    rows = rows.select(*carry, sub.when(continues).then(zero).otherwise(one).alias("__starts"))
    rows = rows.select(*carry, "__starts", _wagg("sum", "__starts").over(
        partition_by=key, order_by="__n", rows=(None, 0)).alias("__island"))
    rows = rows.select(*carry,
                       sub.f.coalesce(sub.f.lead(sub.col("__starts")).over(partition_by=key, order_by="__n"),
                                      one).alias("__ends"),
                       # the island's first n (no arithmetic: works for any orderable type)
                       sub.f.first_value(sub.col("__n")).over(partition_by=[key, "__island"], order_by="__n")
                       .alias("__first"))
    rows = rows.filter(sub.col("__ends") == one)

    valid_to = sub.col("__next")
    if "__last" in carry:
        valid_to = sub.when(sub.col("__n") == sub.col("__last")).then(
            sub.lit(None, _int_type(schema, spec.date))).otherwise(sub.col("__next"))
    first = sub.col("__first")
    if isinstance(spec, Snapshots) and spec.step is not None and _kind(schema, spec.date) == "date":
        first, valid_to = first.cast(sub.date), valid_to.cast(sub.date)
    return rows.select(*keep, first.alias(spec.valid_from), valid_to.alias(spec.valid_to)).to_plan()


# -- validations ------------------------------------------------------------------------


class _Check:
    def __init__(self, df, message):
        self.plan = df.limit(5).to_plan()
        self.message = message


def _checks(spec: Spec, schema: stt.NamedStruct) -> list[_Check]:
    key = spec.key
    src = sub.read_named_table(QUERY.split("."), schema)
    show = lambda rows, cols: ", ".join(  # noqa: E731
        "(" + ", ".join(str(r[c]) for c in cols) + ")" for r in rows)
    if isinstance(spec, Snapshots):
        return [
            _Check(src.filter(sub.col(spec.date).is_null()).select(key),
                   lambda rows: f"{spec.date} is NULL for {key} {show(rows, [key])}"),
            _Check(src.group_by(key, spec.date).agg(sub.f.count(sub.col(key)).alias("__count"))
                   .filter(sub.col("__count") > sub.lit(1, sub.i64)),
                   lambda rows: f"more than one row per ({key}, {spec.date}): {show(rows, [key, spec.date])}"),
        ]
    vf, vt = spec.valid_from, spec.valid_to
    ordered = src.select(key, vf, vt,
                         sub.f.lag(sub.col(vf)).over(partition_by=key, order_by=vf).alias("__prev_from"),
                         sub.f.lag(sub.col(vt)).over(partition_by=key, order_by=vf).alias("__prev_to"))
    overlap = sub.col("__prev_from").is_not_null() & (
        sub.col("__prev_to").is_null() | (sub.col("__prev_to") > sub.col(vf)))
    return [
        _Check(src.filter(sub.col(vf).is_null()).select(key),
               lambda rows: f"{vf} is NULL for {key} {show(rows, [key])}"),
        _Check(src.filter(sub.col(vt).is_not_null() & (sub.col(vt) <= sub.col(vf))).select(key, vf, vt),
               lambda rows: f"empty or inverted interval(s): {show(rows, [key, vf, vt])}"),
        _Check(ordered.filter(overlap).select(key, "__prev_from", "__prev_to", vf),
               lambda rows: f"overlapping intervals for {key} "
                            + ", ".join(f"{r[key]}: [{r['__prev_from']}, {r['__prev_to']}) and from {r[vf]}" for r in rows)),
    ]


def _check_timeline(spec: Snapshots, schema: stt.NamedStruct, engine, inputs) -> None:
    """With a step, every step between the first and last date needs a snapshot."""
    as_int = _int_type(schema, spec.date)
    days = sub.read_named_table(QUERY.split("."), schema).select(_as_int(spec.date, as_int).alias("__n"))
    distinct = days.group_by("__n").agg(sub.f.count(sub.col("__n")).alias("__c"))
    # (grouped by a constant: substrait-python's global aggregate doesn't decode in DataFusion)
    stats = engine.execute(distinct.select(sub.lit(1, sub.i64).alias("__all"), "__n").group_by("__all").agg(
        sub.f.count(sub.col("__n")).alias("dates"), sub.f.min(sub.col("__n")).alias("lo"),
        sub.f.max(sub.col("__n")).alias("hi")).to_plan(), inputs).to_pylist()
    if not stats:
        return
    stats = stats[0]
    expected = (stats["hi"] - stats["lo"]) // spec.step + 1
    if stats["dates"] != expected:
        present = engine.execute(distinct.select("__n").to_plan(), inputs).column("__n").to_pylist()  # dates: small
        missing = [n for n in range(stats["lo"], stats["hi"] + 1, spec.step) if n not in set(present)]
        if _kind(schema, spec.date) == "date":
            missing = [dt.date(1970, 1, 1) + dt.timedelta(days=n) for n in missing]
        raise HistoryError(_holes_message(spec, missing))


# -- helpers ------------------------------------------------------------------------------


def _wagg(fn: str, col: str) -> Expr:
    """An aggregate used as a window function (``.over()`` only takes the
    registry's window functions)."""
    return Expr(window_function(_ARITH, fn, [column(col)]))


def _kind(schema: stt.NamedStruct, name: str) -> str:
    return schema.struct.types[list(schema.names).index(name)].WhichOneof("kind")


def _int_type(schema: stt.NamedStruct, name: str):
    kind = _kind(schema, name)
    if kind == "date":
        return sub.i32  # days since the epoch
    if kind in ("i8", "i16", "i32", "i64"):
        return sub.i64
    raise HistoryError(f"step needs a date or integer {name!r} column, got {kind}; use step=None")


def _as_int(name: str, as_int):
    return sub.col(name).cast(as_int)


def _names(df) -> list[str]:
    return list(df.to_plan().relations[0].root.names)
