"""Maintaining aggregates with signed deltas.

A model whose plan ends in a ``SUM`` / ``COUNT`` / ``AVG`` aggregate over a
select-project-join-union subplan (the *inner* plan, see ``drumlin.delta``)
can be kept up to date from the rows that changed, wherever in history they
landed, instead of recomputing:

* every changed input row carries a sign: +1 added, −1 removed (an update
  is both). They come from the content diff, or from appended files;
* the delta rule turns them into signed rows of the inner plan: each term is
  linear in its one delta read, so a term over the added rows counts +1 and
  the same term over the removed rows −1;
* the signed rows are aggregated per group into *partial state*, and added
  to the stored state (a hidden table next to the target);
* the output is the finished state run through what the plan does above the
  aggregate (projections, HAVING, ORDER BY / LIMIT, ...).

Partial state per group: ``__n`` = rows in the group; per measure ``c_j`` =
its non-NULL arguments and, for SUM / AVG, ``s_j`` = their sum. Finishing:
``SUM = s_j if c_j > 0 else NULL``, ``COUNT = c_j``, ``AVG = s_j / c_j``.
A group whose ``__n`` reaches 0 is gone (a global aggregate keeps its one
row). Everything here is invertible; MIN / MAX / COUNT DISTINCT aren't, so
plans using them aren't maintained this way.

Floating-point sums maintained like this can differ from a recompute in the
last digits (addition isn't associative); decimals and integers are exact.
"""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa
from datafusion import col, lit
from datafusion import functions as F
from substrait import algebra_pb2 as stalg
from substrait import plan_pb2 as stp

from drumlin.delta import appendable
from drumlin.plan import _expression_kinds, _Unanalyzed, _Usage
from drumlin.types import arrow_to_named_struct

SUPPORTED = ("sum", "count", "avg")
_DISTINCT = stalg.AggregateFunction.AGGREGATION_INVOCATION_DISTINCT
AGG_TABLE = "__drumlin.agg"


@dataclass(frozen=True)
class Maintained:
    inner: stp.Plan  # the rows the aggregate consumes: g0..gk (keys), a0..am (arguments)
    groups: int
    measures: tuple[str, ...]  # "sum" | "count" | "avg", per measure
    path: tuple[int, ...]  # where the aggregate is: single-input steps down from the root
    plan: stp.Plan  # the model's plan

    @property
    def keys(self) -> list[str]:
        return [f"g{i}" for i in range(self.groups)]

    def top(self, finished: pa.Schema) -> stp.Plan:
        """The model's plan with its aggregate replaced by a read of the
        finished state (``finished``: its schema, in the aggregate's output
        order)."""
        plan = stp.Plan()
        plan.CopyFrom(self.plan)
        rel = _at(plan.relations[0].root.input, self.path)
        common = stalg.RelCommon()
        common.CopyFrom(rel.aggregate.common)
        read = stalg.ReadRel(base_schema=arrow_to_named_struct(finished), common=common)
        read.named_table.names.extend(AGG_TABLE.split("."))
        rel.ClearField("aggregate")
        rel.read.CopyFrom(read)
        return plan


def maintainable(plan: stp.Plan) -> tuple[Maintained | None, str]:
    """The plan as an aggregate over a delta-rule subplan, or why it isn't one."""
    if len(plan.relations) != 1 or not plan.relations[0].HasField("root"):
        return None, "it has more than one root relation"
    names = {e.extension_function.function_anchor: e.extension_function.name.split(":")[0]
             for e in plan.extensions if e.HasField("extension_function")}
    rel, path = plan.relations[0].root.input, []
    while True:  # down single-input relations to the aggregate
        kind = rel.WhichOneof("rel_type")
        inner = getattr(rel, kind)
        if "subquery" in set(_expression_kinds(inner)):
            return None, "it uses a subquery above its aggregate"
        if kind == "aggregate":
            break
        if kind not in ("project", "filter", "sort", "fetch"):
            return None, f"it has no aggregate below single-input relations (found {kind})"
        rel, path = inner.input, path + [0]
    agg = rel.aggregate
    if len(agg.groupings) > 1:
        return None, "it uses grouping sets"
    n = len(agg.grouping_expressions)
    if agg.groupings and list(agg.groupings[0].expression_references) != list(range(n)):
        return None, "its grouping keys aren't in order"
    measures, args = [], []
    for m in agg.measures:
        name = names.get(m.measure.function_reference, "?")
        if name not in SUPPORTED:
            return None, f"its aggregate uses {name.upper()}, which isn't invertible"
        if m.measure.invocation == _DISTINCT:
            return None, f"its aggregate uses {name.upper()}(DISTINCT ...)"
        if m.HasField("filter") or len(m.measure.arguments) > 1 or m.measure.sorts:
            return None, f"its aggregate uses a filtered or ordered {name.upper()}"
        measures.append(name)
        if m.measure.arguments:
            args.append(m.measure.arguments[0].value)
        else:  # COUNT(*)
            args.append(stalg.Expression(literal=stalg.Expression.Literal(i64=1)))
    try:
        width = _Usage(plan).width(agg.input)
    except _Unanalyzed:
        return None, "its aggregate's input can't be analyzed"
    project = stalg.ProjectRel(input=agg.input, expressions=[*agg.grouping_expressions, *args])
    project.common.emit.output_mapping.extend(range(width, width + n + len(args)))
    inner = stp.Plan()
    inner.CopyFrom(plan)
    root = inner.relations[0].root
    root.input.Clear()
    root.input.project.CopyFrom(project)
    del root.names[:]
    root.names.extend([f"g{i}" for i in range(n)] + [f"a{j}" for j in range(len(args))])
    ok, why = appendable(inner)
    if not ok:
        return None, f"below its aggregate {why}"
    return Maintained(inner, n, tuple(measures), tuple(path), plan), ""


def _at(rel: stalg.Rel, path) -> stalg.Rel:
    for _ in path:
        kind = rel.WhichOneof("rel_type")
        rel = getattr(rel, kind).input
    return rel


# -- state, in DataFusion ------------------------------------------------------------------


def partial(m: Maintained, signed):
    """Partial state of signed inner rows (a DataFrame with a ``__sign``
    column): one row per group."""
    sign = col("__sign")
    exprs = [F.coalesce(F.sum(sign), lit(0)).alias("__n")]
    for j, kind in enumerate(m.measures):
        a = col(f"a{j}")
        exprs.append(F.coalesce(F.sum(F.when(a.is_null(), lit(0)).otherwise(sign)), lit(0)).alias(f"c{j}"))
        if kind != "count":
            exprs.append(F.sum(F.when(sign > lit(0), a).otherwise(lit(0) - a)).alias(f"s{j}"))
    return signed.aggregate([col(k) for k in m.keys], exprs)


def merge(m: Maintained, frames, schema: pa.Schema | None):
    """Sum partial states (DataFrames with the same columns) per group, cast
    to ``schema`` (the stored state's), dropping groups that are gone."""
    union = frames[0]
    for f in frames[1:]:
        union = union.union(f)
    # (summed under other names: DataFusion rejects an aggregate named like its input)
    sums = [F.coalesce(F.sum(col(c)), lit(0)).alias(f"_m{c}") for c in ("__n", *_counts(m))]
    sums += [F.sum(col(c)).alias(f"_m{c}") for c in _sums(m)]
    out = union.aggregate([col(k) for k in m.keys], sums)
    if m.groups:
        out = out.filter(col("_m__n") != lit(0))
    order = [*m.keys, "__n", *[c for j in range(len(m.measures)) for c in _columns(m, j)]]
    source = {c: col(c) if c in m.keys else col(f"_m{c}") for c in order}
    if schema is None:
        return out.select(*[source[c].alias(c) for c in order])
    return out.select(*[source[c].cast(schema.field(c).type).alias(c) for c in order])


def finish(m: Maintained, state, inner_schema: pa.Schema):
    """The aggregate's output, from state: keys, then each measure finished."""
    ctx_types = _result_types(m, inner_schema)
    exprs = [col(k).alias(f"f{i}") for i, k in enumerate(m.keys)]
    for j, kind in enumerate(m.measures):
        c, kind_type = col(f"c{j}"), ctx_types[j]
        if kind == "count":
            value = c
        elif kind == "sum":
            value = F.when(c > lit(0), col(f"s{j}")).otherwise(lit(None))
        else:  # avg
            s = col(f"s{j}")
            if pa.types.is_decimal(kind_type):
                quotient = s / c  # decimal / integer truncates, as the engine's AVG does
            else:
                quotient = s.cast(pa.float64()) / c.cast(pa.float64())
            value = F.when(c > lit(0), quotient).otherwise(lit(None))
        exprs.append(value.cast(kind_type).alias(f"f{m.groups + j}"))
    return state.select(*exprs)


def _result_types(m: Maintained, inner_schema: pa.Schema) -> list[pa.DataType]:
    """What the engine's own SUM / COUNT / AVG return for these arguments."""
    from datafusion import SessionContext

    empty = SessionContext().from_arrow(inner_schema.empty_table())
    fns = {"sum": F.sum, "count": F.count, "avg": F.avg}
    frame = empty.aggregate([], [fns[kind](col(f"a{j}")).alias(f"r{j}") for j, kind in enumerate(m.measures)])
    schema = frame.schema()
    return [schema.field(f"r{j}").type for j in range(len(m.measures))]


def _columns(m: Maintained, j: int) -> list[str]:
    return [f"c{j}"] + ([f"s{j}"] if m.measures[j] != "count" else [])


def _counts(m: Maintained) -> list[str]:
    return [f"c{j}" for j in range(len(m.measures))]


def _sums(m: Maintained) -> list[str]:
    return [f"s{j}" for j, kind in enumerate(m.measures) if kind != "count"]
