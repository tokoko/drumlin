"""Type-2 targets: storing a history the query already expresses.

A model with ``history=...`` has a query that *is* a history, in one of two
forms, and drumlin stores it type-2 style (``valid_from``, ``valid_to``
exclusive, NULL = current), collapsing consecutive versions whose tracked
values are identical:

* ``drumlin.scd2.snapshots(key, date, step="1 day")``: one row per key per
  date it exists. A row for ``d`` stands for ``[d, d + step)``; a key without
  a row on the next date was deleted. A missing date in the timeline is an
  error (rather than everyone deleted and recreated). With ``step=None`` the
  timeline is irregular: ``d`` stands for ``[d, next date in the data)``.
* ``drumlin.scd2.intervals(key, valid_from, valid_to)``: versions with their
  validity already given. Overlapping intervals of a key are an error.

The target is a pure function of the query result, so it can be rebuilt, and
is maintained by rewriting only the keys whose versions changed.
"""

from __future__ import annotations

import datetime as dt
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from drumlin.content import _key


class HistoryError(Exception):
    pass


@dataclass(frozen=True)
class Snapshots:
    key: str
    date: str
    valid_from: str = "valid_from"
    valid_to: str = "valid_to"
    track: tuple[str, ...] | None = None
    step: int | None = 1  # in days for date columns, in units for integer ones

    form = "snapshots"

    def input_columns(self) -> list[str]:
        return [self.key, self.date]

    def __str__(self) -> str:
        return (f"scd2.snapshots(key={self.key!r}, date={self.date!r}, valid_from={self.valid_from!r}, "
                f"valid_to={self.valid_to!r}, track={self.track!r}, step={self.step!r})")


@dataclass(frozen=True)
class Intervals:
    key: str
    valid_from: str = "valid_from"
    valid_to: str = "valid_to"
    track: tuple[str, ...] | None = None

    form = "intervals"

    def input_columns(self) -> list[str]:
        return [self.key, self.valid_from, self.valid_to]

    def __str__(self) -> str:
        return f"scd2.intervals(key={self.key!r}, valid_from={self.valid_from!r}, valid_to={self.valid_to!r}, track={self.track!r})"


class scd2:  # noqa: N801 (namespace: drumlin.scd2.snapshots(...))
    @staticmethod
    def snapshots(key: str, date: str, *, step: Any = "1 day", valid_from: str = "valid_from",
                  valid_to: str = "valid_to", track: list[str] | None = None) -> Snapshots:
        """The query returns one row per ``key`` per ``date`` the key exists.
        The target replaces ``date`` with ``valid_from`` / ``valid_to``.

        ``step``: the snapshot interval (``"1 day"``, ``"7 days"``, a
        ``timedelta`` or, for integer date columns, an int). Every step of the
        timeline must have a snapshot. ``None``: irregular snapshots, each
        valid until the next date present in the data."""
        return Snapshots(key, date, valid_from, valid_to, tuple(track) if track is not None else None,
                         _parse_step(step))

    @staticmethod
    def intervals(key: str, valid_from: str = "valid_from", valid_to: str = "valid_to", *,
                  track: list[str] | None = None) -> Intervals:
        """The query returns versions with ``valid_from`` / ``valid_to``
        (exclusive, NULL = current)."""
        return Intervals(key, valid_from, valid_to, tuple(track) if track is not None else None)


Spec = Snapshots | Intervals


def _parse_step(step: Any) -> int | None:
    if step is None:
        return None
    if isinstance(step, dt.timedelta):
        if step.seconds or step.microseconds or step.days < 1:
            raise ValueError(f"step must be a whole number of days, got {step}")
        return step.days
    if isinstance(step, int) and not isinstance(step, bool) and step > 0:
        return step
    if isinstance(step, str):
        number, _, unit = step.strip().partition(" ")
        if number.isdigit() and int(number) > 0 and unit.strip() in ("day", "days"):
            return int(number)
    raise ValueError(f"step must be like '1 day', '7 days', a timedelta, a positive int or None; got {step!r}")


def attribute_columns(spec: Spec, columns: list[str]) -> list[str]:
    """The query's columns that are stored per version (all but key and time)."""
    return [c for c in columns if c not in spec.input_columns()]


def target_schema(spec: Spec, query: pa.Schema) -> pa.Schema:
    time = query.field(spec.date if isinstance(spec, Snapshots) else spec.valid_from).type
    fields = [query.field(spec.key)] + [query.field(c) for c in attribute_columns(spec, query.names)]
    return pa.schema(fields + [pa.field(spec.valid_from, time), pa.field(spec.valid_to, time)])


def reference_versions(spec: Spec, query: pa.Table) -> pa.Table:
    """The type-2 rows the query result stands for, computed in Python.

    The reference implementation: drumlin computes histories in the engine
    (``drumlin.collapse``); tests compare against this."""
    attrs = attribute_columns(spec, query.column_names)
    tracked = list(spec.track) if spec.track is not None else attrs
    schema = target_schema(spec, query.schema)
    rows = query.to_pylist()
    out = _from_snapshots(spec, rows, tracked) if isinstance(spec, Snapshots) else _from_intervals(spec, rows, tracked)
    return pa.Table.from_pylist([{c: r.get(c) for c in schema.names} for r in out], schema=schema)


def touched(spec: Spec, new: pa.Table, old: pa.Table | None) -> pa.Array:
    """Keys whose stored versions differ between ``old`` and ``new`` (Arrow).

    Versions are matched on (key, valid_from); a key is touched when any of
    its versions is missing on one side or differs in any column."""
    from drumlin.engine import normalize

    key, start = spec.key, spec.valid_from
    if old is None or old.num_rows == 0:
        return pc.unique(new.column(key))
    new, old = normalize(new), normalize(old).select(new.column_names)
    left = new.append_column("__new", _all_true(new.num_rows))
    right = old.append_column("__old", _all_true(old.num_rows))
    joined = left.join(right, keys=[key, start], join_type="full outer", left_suffix="__n", right_suffix="__o")
    same = pc.and_(pc.is_valid(joined.column("__new")), pc.is_valid(joined.column("__old")))
    for c in new.column_names:
        if c in (key, start):
            continue
        a, b = joined.column(c + "__n"), joined.column(c + "__o")
        equal = pc.or_kleene(pc.equal(a, b), pc.and_(pc.is_null(a), pc.is_null(b)))
        same = pc.and_(same, pc.fill_null(equal, False))
    return pc.unique(pc.filter(joined.column(key), pc.invert(same)))


def _all_true(n: int) -> pa.Array:
    return pc.fill_null(pa.nulls(n, pa.bool_()), True)


def describe(spec: Spec, new: pa.Table, keys: pa.Array) -> str:
    mine = pc.is_in(new.column(spec.key), value_set=keys)
    versions_ = pc.sum(mine).as_py() or 0
    current = pc.sum(pc.and_(mine, pc.is_null(new.column(spec.valid_to)))).as_py() or 0
    return f"history: {len(keys)} {spec.key}(s) rewritten ({versions_} version(s), {current} current)"


# -- the two forms ----------------------------------------------------------------------


def _from_snapshots(spec: Snapshots, rows: list[dict], tracked: list[str]) -> list[dict]:
    """A snapshot row for date ``d`` is the interval ``[d, next)``: ``d + step``,
    or with ``step=None`` the next date present in the data; NULL for the
    latest date (that row is current). The intervals then collapse like any
    others: identical consecutive snapshots become adjacent identical
    intervals and merge, and a key missing on a date leaves a gap there,
    which ends its version."""
    if any(r[spec.date] is None for r in rows):
        bad = [r[spec.key] for r in rows if r[spec.date] is None][:5]
        raise HistoryError(f"{spec.date} is NULL for {spec.key} {bad}")
    seen = set()
    for r in rows:
        if (r[spec.key], r[spec.date]) in seen:
            raise HistoryError(f"more than one row for {spec.key} {r[spec.key]!r} on {r[spec.date]}")
        seen.add((r[spec.key], r[spec.date]))
    dates = sorted({r[spec.date] for r in rows})
    if spec.step is None:
        following = dict(zip(dates, dates[1:] + [None]))
    else:
        missing = missing_steps(dates, spec.step)
        if missing:
            raise HistoryError(_holes_message(spec, missing))
        following = {d: (_plus(d, spec.step) if d != dates[-1] else None) for d in dates}
    as_intervals = [
        {**{c: v for c, v in r.items() if c != spec.date},
         spec.valid_from: r[spec.date], spec.valid_to: following[r[spec.date]]}
        for r in rows
    ]
    return _collapse(spec, as_intervals, tracked)


def _from_intervals(spec: Intervals, rows: list[dict], tracked: list[str]) -> list[dict]:
    for r in rows:
        if r[spec.valid_from] is None:
            raise HistoryError(f"{spec.valid_from} is NULL for {spec.key} {r[spec.key]!r}")
        if r[spec.valid_to] is not None and r[spec.valid_to] <= r[spec.valid_from]:
            raise HistoryError(f"empty or inverted interval for {spec.key} {r[spec.key]!r}: "
                               f"[{r[spec.valid_from]}, {r[spec.valid_to]})")
    return _collapse(spec, rows, tracked)


def _collapse(spec: Spec, rows: list[dict], tracked: list[str]) -> list[dict]:
    """Per key, in valid_from order: merge intervals that touch and have
    identical tracked values (the later one's untracked values win); keep
    gaps; reject overlaps."""
    by_key: dict[Any, list] = defaultdict(list)
    for r in rows:
        by_key[r[spec.key]].append(dict(r))

    out = []
    for key, vs in by_key.items():
        vs.sort(key=lambda r: r[spec.valid_from])
        merged = [vs[0]]
        for v in vs[1:]:
            last = merged[-1]
            if last[spec.valid_to] is None or last[spec.valid_to] > v[spec.valid_from]:
                raise HistoryError(f"overlapping intervals for {spec.key} {key!r}: "
                                   f"[{last[spec.valid_from]}, {last[spec.valid_to]}) and "
                                   f"[{v[spec.valid_from]}, {v[spec.valid_to]})")
            if last[spec.valid_to] == v[spec.valid_from] and _same(v, last, tracked):
                # adjacent and identical: one version; untracked values from the later one
                last.update({c: x for c, x in v.items() if c not in (spec.key, spec.valid_from)})
            else:
                merged.append(v)
        out.extend(merged)
    return out


def missing_steps(dates: list, step: int) -> list:
    """Dates absent from an every-``step`` timeline between the first and last."""
    if not dates:
        return []
    present, out, d = set(dates), [], dates[0]
    while d < dates[-1]:
        d = _plus(d, step)
        if d not in present:
            out.append(d)
    return out


def _plus(d, step: int):
    return d + dt.timedelta(days=step) if isinstance(d, dt.date) else d + step


def _holes_message(spec: Snapshots, missing: list) -> str:
    shown = ", ".join(str(d) for d in missing[:5]) + (f", +{len(missing) - 5} more" if len(missing) > 5 else "")
    return (f"the snapshot timeline has no {spec.date} {shown}: with step={spec.step}, every step needs a "
            "snapshot (otherwise every key would look deleted and recreated). Use step=None for irregular snapshots.")


def _same(a: dict, b: dict, columns: list[str]) -> bool:
    return all(_key(a.get(c)) == _key(b.get(c)) for c in columns)
