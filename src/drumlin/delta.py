"""Append-only incremental evaluation of select-project-join-union plans.

A plan built from reads, filters, projections, inner/cross joins and
UNION ALL is linear in each of its *reads* (occurrences of a table) taken
separately: a join is a product, a union a sum. For such a plan Q with reads
R_1..R_n, when every R_i only grew by Δ_i:

    Q(new) − Q(old) = Σ_i  Q_i(N_1, …, N_{i−1}, Δ_i, O_{i+1}, …, O_n)

where N is a read's new contents, O its old contents, and Q_i is Q with every
UNION on the path to R_i reduced to the branch containing R_i. (Branches that
don't contain R_i would contribute the same rows to Q(new) and Q(old); in a
sum they cancel.) For a join A ⋈ B this is the familiar
ΔA ⋈ B_old ∪ A_new ⋈ ΔB. Reads of unchanged tables have Δ = ∅, so their
terms vanish: an appended fact table joined to a static dimension costs one
term, Δfact ⋈ dimension.

Each read is renamed to its own table name in the term plans, so the same
table read twice (a self-join) can see different contents in different reads.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from substrait import algebra_pb2 as stalg
from substrait import plan_pb2 as stp

from drumlin.plan import _NON_LOCAL_EXPRESSIONS, _expression_kinds

Contents = Literal["delta", "new", "old"]
_SCHEMA = "__drumlin"


@dataclass(frozen=True)
class Term:
    plan: stp.Plan
    # registered name -> (input table, which contents to read)
    reads: dict[str, tuple[str, Contents]]


def appendable(plan: stp.Plan) -> tuple[bool, str]:
    """Can appends to the inputs be turned into appends to the output by the
    delta rule? Returns (ok, reason-if-not)."""
    if len(plan.relations) != 1 or not plan.relations[0].HasField("root"):
        return False, "it has more than one root relation"
    return _check(plan.relations[0].root.input)


def _check(rel: stalg.Rel) -> tuple[bool, str]:
    kind = rel.WhichOneof("rel_type")
    inner = getattr(rel, kind)
    if kind not in ("read", "filter", "project", "set", "join", "cross"):
        article = "an" if kind[0] in "aeiou" else "a"
        return False, f"it contains {article} {kind} relation"
    for expr_kind in _expression_kinds(inner):
        if expr_kind in _NON_LOCAL_EXPRESSIONS:
            return False, f"it uses {_NON_LOCAL_EXPRESSIONS[expr_kind]}"
    if kind == "read":
        if not inner.HasField("named_table"):
            return False, f"it reads {inner.WhichOneof('read_type')}, not a named table"
        return True, ""
    if kind == "set" and inner.op != stalg.SetRel.SET_OP_UNION_ALL:
        return False, f"it uses {stalg.SetRel.SetOp.Name(inner.op)}"
    if kind == "join" and inner.type != stalg.JoinRel.JOIN_TYPE_INNER:
        return False, f"it uses a {stalg.JoinRel.JoinType.Name(inner.type)} join"
    for child in _children(rel):
        ok, why = _check(child)
        if not ok:
            return False, why
    return True, ""


def terms(plan: stp.Plan, changed: set[str]) -> list[Term]:
    """One term per read of a changed table (see the module docstring)."""
    numbered = stp.Plan()
    numbered.CopyFrom(plan)
    reads = _number_reads(numbered.relations[0].root.input)
    result = []
    for i, (_, table) in enumerate(reads):
        if table not in changed:
            continue
        term = stp.Plan()
        term.CopyFrom(numbered)
        _prune_unions(term.relations[0].root.input, _name(i))
        contents: dict[str, tuple[str, Contents]] = {}
        for j, (_, t) in enumerate(reads):
            contents[f"{_SCHEMA}.{_name(j)}"] = (t, "delta" if j == i else "new" if j < i else "old")
        # reads pruned away don't need contents
        present = {f"{_SCHEMA}.{n}" for n in _read_names(term.relations[0].root.input)}
        result.append(Term(term, {k: v for k, v in contents.items() if k in present}))
    return result


def _children(rel: stalg.Rel) -> list[stalg.Rel]:
    kind = rel.WhichOneof("rel_type")
    inner = getattr(rel, kind)
    if kind == "set":
        return list(inner.inputs)
    if kind in ("join", "cross"):
        return [inner.left, inner.right]
    if kind == "read":
        return []
    return [inner.input]


def _name(i: int) -> str:
    return f"read{i}"


def _number_reads(rel: stalg.Rel) -> list[tuple[str, str]]:
    """Rename every read to ``__drumlin.read<i>``, in a fixed traversal order.
    Returns [(new name, original table)]."""
    out: list[tuple[str, str]] = []

    def visit(r: stalg.Rel) -> None:
        if r.WhichOneof("rel_type") == "read":
            table = ".".join(r.read.named_table.names)
            name = _name(len(out))
            del r.read.named_table.names[:]
            r.read.named_table.names.extend([_SCHEMA, name])
            out.append((name, table))
            return
        for child in _children(r):
            visit(child)

    visit(rel)
    return out


def _read_names(rel: stalg.Rel) -> set[str]:
    if rel.WhichOneof("rel_type") == "read":
        return {rel.read.named_table.names[-1]}
    return set().union(*(_read_names(c) for c in _children(rel))) if _children(rel) else set()


def _prune_unions(rel: stalg.Rel, read: str) -> bool:
    """Reduce every UNION on the path to ``read`` to its branch containing it.
    Returns whether ``rel`` contains ``read``."""
    kind = rel.WhichOneof("rel_type")
    if kind == "read":
        return rel.read.named_table.names[-1] == read
    if kind == "set":
        keep = [b for b in rel.set.inputs if read in _read_names(b)]
        if not keep:
            return False
        branch = stalg.Rel()
        branch.CopyFrom(keep[0])
        _prune_unions(branch, read)
        # a one-branch union is that branch; keep the set's emit, if any
        emit = rel.set.common
        if emit.HasField("emit"):
            rel.set.ClearField("inputs")
            rel.set.inputs.append(branch)
        else:
            rel.CopyFrom(branch)
        return True
    found = False
    for child in _children(rel):
        found = _prune_unions(child, read) or found
    return found


def relabel(term: Term, tag: str) -> Term:
    """The term with its reads renamed ``__drumlin.<tag>read<i>``, so several
    terms can be registered in one engine session."""
    plan = stp.Plan()
    plan.CopyFrom(term.plan)

    def visit(r: stalg.Rel) -> None:
        if r.WhichOneof("rel_type") == "read" and r.read.HasField("named_table"):
            names = list(r.read.named_table.names)
            if names[0] == _SCHEMA:
                del r.read.named_table.names[:]
                r.read.named_table.names.extend([_SCHEMA, tag + names[1]])
            return
        for child in _children(r):
            visit(child)

    visit(plan.relations[0].root.input)
    reads = {f"{_SCHEMA}.{tag}{name.split('.', 1)[1]}": v for name, v in term.reads.items()}
    return Term(plan, reads)
