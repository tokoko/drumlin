"""Helpers that treat a compiled Substrait plan as the model artifact."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from google.protobuf.message import Message
from substrait import algebra_pb2 as stalg
from substrait import plan_pb2 as stp
from substrait import type_pb2 as stt
from substrait.type_inference import infer_plan_schema


def fingerprint(plan: stp.Plan) -> str:
    """Hash of the plan itself, so changes that leave the plan the same don't count.

    Reformatting the model's Python code, renaming local variables, etc. produce
    the same plan and therefore the same fingerprint. The producer version is
    excluded so that upgrading substrait-python alone doesn't trigger rebuilds.
    """
    normalized = canonical(plan)
    normalized.ClearField("version")
    return hashlib.sha256(normalized.SerializeToString(deterministic=True)).hexdigest()[:16]


def canonical(plan: stp.Plan) -> stp.Plan:
    """A copy with extension declarations in anchor order. Producers may emit
    them in hash-map order (DataFusion's does), which would make the same
    query hash differently from one compile to the next."""
    out = stp.Plan()
    out.CopyFrom(plan)

    def anchor(decl):
        kind = decl.WhichOneof("mapping_type")
        inner = getattr(decl, kind)
        return (kind, getattr(inner, "function_anchor", None) or getattr(inner, "type_anchor", None)
                or getattr(inner, "type_variation_anchor", 0))

    for field, key in (("extensions", anchor),
                       ("extension_urns", lambda u: u.extension_urn_anchor),
                       ("extension_uris", lambda u: u.extension_uri_anchor)):
        if not hasattr(out, field):
            continue
        items = sorted((type(i).FromString(i.SerializeToString()) for i in getattr(out, field)), key=key)
        del getattr(out, field)[:]
        getattr(out, field).extend(items)
    return out


def read_tables(plan: stp.Plan) -> list[str]:
    """Names of every table the plan reads (each ReadRel with a named_table).

    This is where the DAG comes from: no ref() macros, just the plan.
    """
    found: list[str] = []

    def visit(msg: Message) -> None:
        if isinstance(msg, stalg.ReadRel) and msg.HasField("named_table"):
            name = ".".join(msg.named_table.names)
            if name not in found:
                found.append(name)
        for field, value in msg.ListFields():
            if field.message_type is None:
                continue
            if field.is_repeated:
                if field.message_type.GetOptions().map_entry:
                    continue
                for item in value:
                    visit(item)
            else:
                visit(value)

    visit(plan)
    return found


def output_schema(plan: stp.Plan) -> stt.NamedStruct:
    return infer_plan_schema(plan)


_ROW_LOCAL_RELS = {"read", "filter", "project", "set"}
_NON_LOCAL_EXPRESSIONS = {
    "window_function": "a window function",
    "subquery": "a subquery",
}


def row_local(plan: stp.Plan) -> tuple[bool, str]:
    """Is every output row computed from exactly one input row, on its own?

    For such plans f(old ∪ new) = f(old) ∪ f(new), so rows appended to the
    input can be processed alone and appended to the output. That holds for
    plans built only from named-table reads, filters, projections and UNION ALL,
    without window functions or subqueries. Returns (ok, reason-if-not).
    """
    for rel_root in plan.relations:
        rel = rel_root.root.input if rel_root.HasField("root") else rel_root.rel
        ok, why = _rel_row_local(rel)
        if not ok:
            return False, why
    return True, ""


def _rel_row_local(rel: stalg.Rel) -> tuple[bool, str]:
    kind = rel.WhichOneof("rel_type")
    if kind not in _ROW_LOCAL_RELS:
        article = "an" if kind[0] in "aeiou" else "a"
        return False, f"it contains {article} {kind} relation"
    inner = getattr(rel, kind)
    if kind == "read" and not inner.HasField("named_table"):
        return False, f"it reads {inner.WhichOneof('read_type')}, not a named table"
    for expr_kind in _expression_kinds(inner):
        if expr_kind in _NON_LOCAL_EXPRESSIONS:
            return False, f"it uses {_NON_LOCAL_EXPRESSIONS[expr_kind]}"
    if kind == "read":
        return True, ""
    if kind == "set":
        # UNION ALL passes every input row through on its own; the other set
        # operations compare rows across inputs.
        if inner.op != stalg.SetRel.SET_OP_UNION_ALL:
            return False, f"it uses {stalg.SetRel.SetOp.Name(inner.op)}"
        for branch in inner.inputs:
            ok, why = _rel_row_local(branch)
            if not ok:
                return False, why
        return True, ""
    return _rel_row_local(inner.input)


# fields through which a relation refers to its input relations

def _expression_kinds(msg: Message):
    """Every rex_type used in the expressions of one relation (not its inputs)."""
    for field, value in msg.ListFields():
        if field.message_type is None:
            continue
        items = value if field.is_repeated else [value]
        if field.is_repeated and field.message_type.GetOptions().map_entry:
            continue
        for item in items:
            if isinstance(item, stalg.Rel):
                continue  # an input relation (or a subquery's): not this relation's expressions
            if isinstance(item, stalg.Expression):
                kind = item.WhichOneof("rex_type")
                if kind:
                    yield kind
            yield from _expression_kinds(item)


def partition_keys(plan: stp.Plan) -> dict[str, dict[str, "str | Band"]]:
    """Output columns that partition the computation, with the input column
    each one is bound to in each input table.

    Output column ``k`` is *bound* to column ``c`` of input ``X`` when every
    output row with ``k = v`` is computed only from rows of ``X`` with
    ``c = v`` (and any rows of the other inputs). A change to ``X`` confined to
    ``c ∈ R`` then only affects output rows with ``k ∈ R``. Inputs ``k`` isn't
    bound in are absent from its map; they have to be read in full.

    Filters, sorts and projections keep the bindings of the columns they pass
    through unchanged, renames included. An aggregate keeps the bindings of
    the columns it groups by (in every grouping set). An equi-join condition
    ``a = b`` makes the two columns interchangeable: each is bound wherever
    either was. Outer joins only keep bindings on their preserved side's
    columns. UNION combines the bindings of each output column's branches.
    A band join condition ``lo <= k AND (hi IS NULL OR k < hi)``, with ``lo``
    and ``hi`` from one input, binds that input through a ``Band``: output
    rows with ``k = v`` depend only on its rows whose range contains ``v``.
    Window functions, subqueries and limits keep nothing.
    """
    if len(plan.relations) != 1 or not plan.relations[0].HasField("root"):
        return {}
    root = plan.relations[0].root
    ctx = _TraceContext(plan)
    traced = ctx.trace(root.input)
    if traced is None:
        return {}
    origins, preserved = traced
    keys: dict[str, dict[str, str]] = {}
    for i, origin in enumerate(origins):
        name = root.names[i]
        if name in keys:
            continue
        bound = {pair for pair in origin if pair in preserved}
        binding = ctx.per_table(bound)
        if binding:
            keys[name] = binding
    return keys


@dataclass(frozen=True)
class Band:
    """A binding through a validity range: output rows with key ``v`` depend
    only on rows of the input with ``lo <= v`` and ``v < hi`` (``<=`` when
    ``hi_inclusive``); a NULL ``hi`` means open-ended."""

    lo: str
    hi: str
    hi_inclusive: bool

    def __str__(self) -> str:
        return f"[{self.lo}, {self.hi}{']' if self.hi_inclusive else ')'}"


# A column of one read occurrence: (occurrence index, column name). Reading
# the same table twice gives two occurrences.
_Col = tuple[int, str]
# For one relation: for each output field, the input columns it is equal to on
# every output row; and the input columns the relation is partition-preserving
# for.
_Trace = tuple[list[frozenset], set]

_JOIN = stalg.JoinRel
_OUTPUT_SIDES = {  # join type -> (keeps left fields, keeps right fields)
    _JOIN.JOIN_TYPE_INNER: (True, True),
    _JOIN.JOIN_TYPE_LEFT: (True, True),
    _JOIN.JOIN_TYPE_RIGHT: (True, True),
    _JOIN.JOIN_TYPE_OUTER: (True, True),
    _JOIN.JOIN_TYPE_LEFT_SEMI: (True, False),
    _JOIN.JOIN_TYPE_LEFT_ANTI: (True, False),
    _JOIN.JOIN_TYPE_RIGHT_SEMI: (False, True),
    _JOIN.JOIN_TYPE_RIGHT_ANTI: (False, True),
}
# Sides whose output fields can be equated with the other side through the
# join condition: the side whose rows survive unconditionally (or both, for
# inner and semi/anti). An outer side's fields are NULL for unmatched rows,
# which puts rows from every key value into the NULL group.
_EQUATING_SIDES = {
    _JOIN.JOIN_TYPE_INNER: (True, True),
    _JOIN.JOIN_TYPE_LEFT: (True, False),
    _JOIN.JOIN_TYPE_RIGHT: (False, True),
    _JOIN.JOIN_TYPE_OUTER: (False, False),
    _JOIN.JOIN_TYPE_LEFT_SEMI: (True, False),
    _JOIN.JOIN_TYPE_LEFT_ANTI: (True, False),
    _JOIN.JOIN_TYPE_RIGHT_SEMI: (False, True),
    _JOIN.JOIN_TYPE_RIGHT_ANTI: (False, True),
}


class _TraceContext:
    def __init__(self, plan: stp.Plan):
        self.functions = {
            e.extension_function.function_anchor: e.extension_function.name.split(":")[0]
            for e in plan.extensions
            if e.HasField("extension_function")
        }
        self.occurrences: list[str] = []  # occurrence index -> table name

    def per_table(self, bound: set) -> dict[str, "str | Band"]:
        """Bindings by table: a table counts as bound only when every one of
        its occurrences is bound, all to the same column."""
        result: dict[str, str] = {}
        for table in dict.fromkeys(self.occurrences):
            occs = [i for i, t in enumerate(self.occurrences) if t == table]
            columns = {c for (i, c) in bound if i in occs}
            covered = {i for (i, _) in bound if i in occs}
            if len(columns) == 1 and covered == set(occs):
                result[table] = columns.pop()
        return result

    def trace(self, rel: stalg.Rel) -> _Trace | None:
        kind = rel.WhichOneof("rel_type")
        inner = getattr(rel, kind)

        if kind == "read":
            if not inner.HasField("named_table"):
                return None
            occ = len(self.occurrences)
            self.occurrences.append(".".join(inner.named_table.names))
            cols = [(occ, n) for n in read_columns(inner)]
            traced: _Trace = ([frozenset([c]) for c in cols], set(cols))
        elif kind in ("filter", "sort"):
            traced = self.trace(inner.input)
            if traced is None:
                return None
            if self._non_local(inner):
                traced = (traced[0], set())
        elif kind == "project":
            traced = self.trace(inner.input)
            if traced is None:
                return None
            origins, preserved = traced
            if self._non_local(inner):
                preserved = set()
            traced = (origins + [_field_origin(e, origins) for e in inner.expressions], preserved)
        elif kind == "aggregate":
            traced = self.trace(inner.input)
            if traced is None or not inner.grouping_expressions or not inner.groupings:
                return None  # global aggregate, or the legacy grouping encoding
            origins, preserved = traced
            grouped = [_field_origin(e, origins) for e in inner.grouping_expressions]
            for grouping in inner.groupings:
                in_set = set().union(*(grouped[i] for i in grouping.expression_references))
                preserved = preserved & in_set
            extra = 1 if len(inner.groupings) > 1 else 0  # grouping-set id column
            traced = (grouped + [frozenset()] * (len(inner.measures) + extra), preserved)
        elif kind == "join":
            traced = self._trace_join(inner)
            if traced is None:
                return None
        elif kind == "set":
            if inner.op not in (stalg.SetRel.SET_OP_UNION_ALL, stalg.SetRel.SET_OP_UNION_DISTINCT):
                return None
            branches = [self.trace(b) for b in inner.inputs]
            if any(b is None for b in branches):
                return None
            width = len(branches[0][0])
            origins = [frozenset().union(*(b[0][i] for b in branches)) for i in range(width)]
            traced = (origins, set().union(*(b[1] for b in branches)))
        else:
            return None

        common = getattr(inner, "common", None)
        if common is not None and common.HasField("emit"):
            origins, preserved = traced
            traced = ([origins[i] for i in common.emit.output_mapping], preserved)
        return traced

    def _trace_join(self, join: stalg.JoinRel) -> _Trace | None:
        if join.type not in _OUTPUT_SIDES:
            return None  # single / mark joins: not analyzed yet
        left, right = self.trace(join.left), self.trace(join.right)
        if left is None or right is None:
            return None
        origins = list(left[0]) + list(right[0])
        n_left = len(left[0])
        equate_left, equate_right = _EQUATING_SIDES[join.type]
        joined = list(origins)
        band_preserved: set = set()
        if join.HasField("expression"):
            for a, b in self._equalities(join.expression):
                if (a < n_left) == (b < n_left):
                    continue  # both on one side: a filter, not a join key
                merged = origins[a] | origins[b]
                for i in (a, b):
                    if (equate_left and i < n_left) or (equate_right and i >= n_left):
                        joined[i] = joined[i] | merged
            for k, lo, hi, inclusive in self._bands(join.expression):
                if (lo < n_left) != (hi < n_left) or (k < n_left) == (lo < n_left):
                    continue  # the range must come from the other side than the key
                if not ((equate_left and k < n_left) or (equate_right and k >= n_left)):
                    continue
                lo_cols, hi_cols = origins[lo], origins[hi]
                occs = {o for o, _ in lo_cols} & {o for o, _ in hi_cols}
                if len(lo_cols) != 1 or len(hi_cols) != 1 or len(occs) != 1:
                    continue
                [(occ, lo_col)], [(_, hi_col)] = lo_cols, hi_cols
                pair = (occ, Band(lo_col, hi_col, inclusive))
                joined[k] = joined[k] | {pair}
                band_preserved.add(pair)
        # An outer side's fields can be NULL-padded; they bind nothing.
        if join.type in (_JOIN.JOIN_TYPE_LEFT, _JOIN.JOIN_TYPE_OUTER):
            joined[n_left:] = [frozenset()] * (len(joined) - n_left)
        if join.type in (_JOIN.JOIN_TYPE_RIGHT, _JOIN.JOIN_TYPE_OUTER):
            joined[:n_left] = [frozenset()] * n_left
        preserved = left[1] | right[1] | band_preserved
        if self._non_local(join):
            preserved = set()
        keep_left, keep_right = _OUTPUT_SIDES[join.type]
        out = (joined[:n_left] if keep_left else []) + (joined[n_left:] if keep_right else [])
        return out, preserved

    def _equalities(self, expr: stalg.Expression):
        """(field, field) pairs equated by top-level AND-ed conjuncts of ``expr``."""
        if expr.WhichOneof("rex_type") != "scalar_function":
            return
        fn = expr.scalar_function
        name = self.functions.get(fn.function_reference)
        args = [a.value for a in fn.arguments if a.HasField("value")]
        if name == "and":
            for a in args:
                yield from self._equalities(a)
        elif name == "equal" and len(args) == 2:
            a, b = (_field_index(x) for x in args)
            if a is not None and b is not None:
                yield a, b

    def _conjuncts(self, expr: stalg.Expression):
        if expr.WhichOneof("rex_type") == "scalar_function":
            fn = expr.scalar_function
            if self.functions.get(fn.function_reference) == "and":
                for a in fn.arguments:
                    if a.HasField("value"):
                        yield from self._conjuncts(a.value)
                return
        yield expr

    def _comparison(self, expr: stalg.Expression):
        """(smaller field, larger field, strict) for ``a <= b``-like comparisons
        of two bare fields, normalized so the first is the smaller side."""
        if expr.WhichOneof("rex_type") != "scalar_function":
            return None
        fn = expr.scalar_function
        name = self.functions.get(fn.function_reference)
        args = [a.value for a in fn.arguments if a.HasField("value")]
        if name not in ("lt", "lte", "gt", "gte") or len(args) != 2:
            return None
        a, b = (_field_index(x) for x in args)
        if a is None or b is None:
            return None
        if name in ("gt", "gte"):
            a, b = b, a
        return a, b, name in ("lt", "gt")

    def _bands(self, expr: stalg.Expression):
        """(key, lo, hi, hi_inclusive) for conjunct pairs ``key >= lo`` and
        ``key < hi`` (or ``<=``, optionally ``hi IS NULL OR ...``). A strict
        lower bound is treated as inclusive and an upper bound without NULL
        handling as open-ended on NULL: both only widen the regions derived
        from it, which is safe."""
        lowers, uppers = [], []
        for c in self._conjuncts(expr):
            comparisons = [self._comparison(c)]
            if c.WhichOneof("rex_type") == "scalar_function" and self.functions.get(
                c.scalar_function.function_reference
            ) == "or":
                # hi IS NULL OR key < hi
                args = [a.value for a in c.scalar_function.arguments if a.HasField("value")]
                comparisons = [self._comparison(a) for a in args]
                nulls = {self._is_null_field(a) for a in args} - {None}
                comparisons = [x for x in comparisons if x is not None and x[1] in nulls]
                if len(comparisons) != 1 or len(args) != 2:
                    continue
            for cmp in comparisons:
                if cmp is None:
                    continue
                small, big, strict = cmp
                lowers.append((big, small))  # key=big >= lo=small
                uppers.append((small, big, not strict))  # key=small <(=) hi=big
        for k, lo in lowers:
            for k2, hi, inclusive in uppers:
                if k == k2 and lo != hi:
                    yield k, lo, hi, inclusive

    def _is_null_field(self, expr: stalg.Expression) -> int | None:
        if expr.WhichOneof("rex_type") != "scalar_function":
            return None
        fn = expr.scalar_function
        args = [a.value for a in fn.arguments if a.HasField("value")]
        if self.functions.get(fn.function_reference) != "is_null" or len(args) != 1:
            return None
        return _field_index(args[0])

    def _non_local(self, rel_inner: Message) -> bool:
        return any(k in _NON_LOCAL_EXPRESSIONS for k in _expression_kinds(rel_inner))


def _field_index(expr: stalg.Expression) -> int | None:
    """The field index ``expr`` references, if it is a bare field reference."""
    if expr.WhichOneof("rex_type") != "selection":
        return None
    sel = expr.selection
    if not (sel.HasField("root_reference") and sel.HasField("direct_reference")):
        return None
    ref = sel.direct_reference
    if not ref.HasField("struct_field") or ref.struct_field.HasField("child"):
        return None
    return ref.struct_field.field


def _field_origin(expr: stalg.Expression, origins: list) -> frozenset:
    """The input columns ``expr`` is equal to, if it is a bare field reference."""
    index = _field_index(expr)
    return origins[index] if index is not None else frozenset()


def used_columns(plan: stp.Plan) -> dict[str, set[str] | None]:
    """The columns of each input table the plan's result can depend on.

    A column is used when it reaches the output, or any expression references
    it: a filter, join condition, grouping key, measure, sort key. A table read
    more than once gets the union over its reads. None means "all columns":
    for relations or expressions not analyzed (subqueries, for instance),
    every column of every read below them counts as used.
    """
    analysis = _Usage(plan)
    for rel_root in plan.relations:
        if rel_root.HasField("root"):
            rel = rel_root.root.input
            analysis.walk(rel, set(range(analysis.width(rel))))
        else:
            analysis.walk_all(rel_root.rel)
    return analysis.result


class _Usage:
    def __init__(self, plan: stp.Plan):
        self.result: dict[str, set[str] | None] = {}

    def width(self, rel: stalg.Rel) -> int:
        kind = rel.WhichOneof("rel_type")
        inner = getattr(rel, kind)
        common = getattr(inner, "common", None)
        if common is not None and common.HasField("emit"):
            return len(common.emit.output_mapping)
        return self._direct_width(kind, inner)

    def _direct_width(self, kind: str, inner) -> int:
        if kind == "read":
            return len(read_columns(inner))
        if kind in ("filter", "sort", "fetch"):
            return self.width(inner.input)
        if kind == "project":
            return self.width(inner.input) + len(inner.expressions)
        if kind == "aggregate":
            extra = 1 if len(inner.groupings) > 1 else 0
            return len(inner.grouping_expressions) + len(inner.measures) + extra
        if kind == "join":
            left, right = self.width(inner.left), self.width(inner.right)
            keep_left, keep_right = _OUTPUT_SIDES.get(inner.type, (True, True))
            mark = 1 if inner.type in (_JOIN.JOIN_TYPE_LEFT_MARK, _JOIN.JOIN_TYPE_RIGHT_MARK) else 0
            if inner.type == _JOIN.JOIN_TYPE_LEFT_MARK:
                return left + mark
            if inner.type == _JOIN.JOIN_TYPE_RIGHT_MARK:
                return right + mark
            return (left if keep_left else 0) + (right if keep_right else 0)
        if kind == "set":
            return self.width(inner.inputs[0])
        raise _Unanalyzed

    def walk(self, rel: stalg.Rel, needed: set[int]) -> None:
        """Mark the input columns needed to produce output fields ``needed``."""
        kind = rel.WhichOneof("rel_type")
        inner = getattr(rel, kind)
        if "subquery" in set(_expression_kinds(inner)):
            return self.walk_all(rel)  # outer references aren't tracked
        common = getattr(inner, "common", None)
        if common is not None and common.HasField("emit"):
            needed = {common.emit.output_mapping[i] for i in needed}
        try:
            if kind == "read":
                if not inner.HasField("named_table"):
                    return
                names, outputs = list(inner.base_schema.names), read_columns(inner)
                # output fields map through the projection; read filters refer
                # to the base schema
                columns = {outputs[i] for i in needed}
                columns |= {names[i] for i in _field_refs(inner.filter) | _field_refs(inner.best_effort_filter)}
                self._mark(".".join(inner.named_table.names), columns)
            elif kind in ("filter", "sort", "fetch"):
                self.walk(inner.input, needed | _field_refs(inner))
            elif kind == "project":
                n_in = self.width(inner.input)
                refs = {i for i in needed if i < n_in}
                for i in needed:
                    if i >= n_in:
                        refs |= _field_refs(inner.expressions[i - n_in])
                self.walk(inner.input, refs)
            elif kind == "aggregate":
                # every grouping key and measure shapes the result, used or not
                self.walk(inner.input, _field_refs(inner))
            elif kind == "join":
                if inner.type not in _OUTPUT_SIDES:
                    return self.walk_all(rel)  # single / mark joins
                n_left = self.width(inner.left)
                keep_left, _ = _OUTPUT_SIDES[inner.type]
                # output field -> index in the concatenated left+right fields;
                # right-only joins (right semi/anti) output just the right side
                concat = needed if keep_left else {i + n_left for i in needed}
                concat |= _field_refs(inner.expression) | _field_refs(inner.post_join_filter)
                self.walk(inner.left, {i for i in concat if i < n_left})
                self.walk(inner.right, {i - n_left for i in concat if i >= n_left})
            elif kind == "set":
                width = self.width(inner.inputs[0])
                # distinct set operations compare whole rows
                if inner.op != stalg.SetRel.SET_OP_UNION_ALL:
                    needed = set(range(width))
                for branch in inner.inputs:
                    self.walk(branch, needed)
            else:
                self.walk_all(rel)
        except _Unanalyzed:
            self.walk_all(rel)

    def walk_all(self, rel: Message) -> None:
        """Every column of every named-table read under ``rel`` is used."""
        if isinstance(rel, stalg.ReadRel) and rel.HasField("named_table"):
            self.result[".".join(rel.named_table.names)] = None
        for field, value in rel.ListFields():
            if field.message_type is None or (field.is_repeated and field.message_type.GetOptions().map_entry):
                continue
            for item in value if field.is_repeated else [value]:
                self.walk_all(item)

    def _mark(self, table: str, columns: set[str]) -> None:
        if table in self.result and self.result[table] is None:
            return
        self.result[table] = self.result.get(table, set()) | columns


class _Unanalyzed(Exception):
    pass


def read_columns(read: stalg.ReadRel) -> list[str]:
    """The columns a read outputs, in order: its base schema, narrowed by its
    projection mask if it has one (optimizers push column pruning into reads)."""
    names = list(read.base_schema.names)
    if not read.HasField("projection"):
        return names
    return [names[item.field] for item in read.projection.select.struct_items]


def _field_refs(msg: Message) -> set[int]:
    """Top-level field indices referenced by expressions directly in ``msg``
    (not inside nested relations)."""
    refs: set[int] = set()

    def visit(m: Message) -> None:
        if isinstance(m, stalg.Rel):
            return
        if isinstance(m, stalg.Expression.FieldReference):
            if m.HasField("root_reference") and m.HasField("direct_reference"):
                if m.direct_reference.HasField("struct_field"):
                    refs.add(m.direct_reference.struct_field.field)
            return
        for field, value in m.ListFields():
            # (child relations are skipped by the Rel check above; a field named
            # "input" can also be an expression's operand, e.g. Cast.input)
            if field.message_type is None:
                continue
            if field.is_repeated and field.message_type.GetOptions().map_entry:
                continue
            for item in value if field.is_repeated else [value]:
                visit(item)

    visit(msg)
    return refs


def output_origins(plan: stp.Plan) -> list[set[tuple[str, str]]] | None:
    """For each output column, the (input table, column) pairs it passes
    through unchanged (bare references, through renames, joins and unions).
    None if the plan can't be analyzed."""
    if len(plan.relations) != 1 or not plan.relations[0].HasField("root"):
        return None
    ctx = _TraceContext(plan)
    traced = ctx.trace(plan.relations[0].root.input)
    if traced is None:
        return None
    return [{(ctx.occurrences[o], c) for o, c in origin if isinstance(c, str)} for origin in traced[0]]
