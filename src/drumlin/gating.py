"""Completeness gating: don't write output for a key value until every input
feeding it is ready for it.

Whether data is *complete* can't be derived from data: a missing row for
today looks the same whether it's not loaded yet or there was nothing. So
readiness comes from:

* an **as-of** declared on a source (``drumlin.source(..., as_of=...)``), or
  propagated by a drumlin model upstream (``drumlin.as-of`` in its snapshot
  summaries): ready for ``v`` iff ``v <= as_of``;
* for inputs bound to the key by a column and with no as-of, **has data**:
  rows with that value exist;
* otherwise nothing is known, and the input doesn't gate.

Which inputs feed a key value comes from the plan's bindings (stage 3.2): a
dateless dimension that isn't bound to the key gates only through its as-of.
"""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from typing import Any

from pyiceberg.expressions import In
from pyiceberg.table import Table
from pyiceberg.table.snapshots import ancestors_of

PROPAGATED_KEY = "drumlin.as-of"
# A table property describing where a table's as-of lives:
# "snapshot-property:<key>" or "table-property:<key>".
DESCRIPTOR_KEY = "drumlin.as-of-source"


# -- as-of providers ----------------------------------------------------------------


@dataclass(frozen=True)
class SnapshotProperty:
    """The as-of a loader writes into the summary of the snapshots it commits.

    The most recent snapshot carrying the property wins, so maintenance
    snapshots (compactions, which don't carry it) don't hide it."""

    key: str

    def read(self, table: Table, snapshot_id: int | None) -> Any:
        snapshot = table.metadata.snapshot_by_id(snapshot_id) if snapshot_id is not None else None
        for snap in ancestors_of(snapshot, table.metadata) if snapshot else []:
            props = snap.summary.additional_properties if snap.summary else {}
            if self.key in props:
                value = props[self.key]
                return None if value == "none" else parse(value)
        return None

    def __str__(self) -> str:
        return f"snapshot property {self.key!r}"


@dataclass(frozen=True)
class TableProperty:
    """A watermark kept in a table property (current value only, no history)."""

    key: str

    def read(self, table: Table, snapshot_id: int | None) -> Any:
        value = table.properties.get(self.key)
        return parse(value) if value is not None else None

    def __str__(self) -> str:
        return f"table property {self.key!r}"


class as_of:  # noqa: N801 (namespace: drumlin.as_of.snapshot_property(...))
    snapshot_property = SnapshotProperty
    table_property = TableProperty


@dataclass(frozen=True)
class Source:
    name: str
    as_of: SnapshotProperty | TableProperty | None = None
    fill_open_end: str | None = None


def source(
    name: str,
    *,
    as_of: SnapshotProperty | TableProperty | None = None,
    fill_open_end: str | None = None,
) -> Source:
    """Declare what drumlin should know about an input table it doesn't build.

    ``fill_open_end``: ``"valid_to"`` (or ``"valid_to:9999-12-31"``) to fill
    open ends of that column with the as-of on read (see drumlin.open_end).
    Overrides the table's ``drumlin.open-end`` property."""
    return Source(name, as_of, fill_open_end)


def provider_for(table: Table, snapshot_id: int | None, declared: Source | None):
    """Where an input's as-of comes from, most explicit first:

    1. a ``drumlin.source(...)`` declaration passed to the Project (override);
    2. the table's own ``drumlin.as-of-source`` property, set once by its owner;
    3. the convention: ``drumlin.as-of`` in its snapshot summaries, as written
       by drumlin models and by any loader that adopts it.

    None when there's no as-of (the input gates by has-data, or not at all).
    Only explicit metadata is trusted: guessing from commit times would
    publish incomplete days instead of holding them.
    """
    if declared is not None and declared.as_of is not None:
        return declared.as_of
    descriptor = table.properties.get(DESCRIPTOR_KEY)
    if descriptor is not None:
        return parse_descriptor(descriptor, table)
    if carries(table, snapshot_id, PROPAGATED_KEY):
        return SnapshotProperty(PROPAGATED_KEY)
    return None


def parse_descriptor(text: str, table: Table | None = None):
    kind, _, key = text.partition(":")
    if kind == "snapshot-property" and key:
        return SnapshotProperty(key)
    if kind == "table-property" and key:
        return TableProperty(key)
    where = f" on {'.'.join(table.name())}" if table is not None else ""
    raise ValueError(
        f"invalid {DESCRIPTOR_KEY}={text!r}{where}: expected "
        "'snapshot-property:<key>' or 'table-property:<key>'"
    )


def carries(table: Table, snapshot_id: int | None, key: str) -> bool:
    """Does the snapshot, or an ancestor, have summary property ``key``?"""
    snapshot = table.metadata.snapshot_by_id(snapshot_id) if snapshot_id is not None else None
    return any(
        snap.summary is not None and key in snap.summary.additional_properties
        for snap in (ancestors_of(snapshot, table.metadata) if snapshot else [])
    )


# -- readiness ----------------------------------------------------------------------


@dataclass(frozen=True)
class Rule:
    """How one input gates key values."""

    input: str
    kind: str  # "as_of" | "has_data"
    as_of: Any = None  # for "as_of": the value (None = nothing is ready)
    column: str | None = None  # for "has_data": the bound column
    snapshot: int | None = None  # for "has_data": the pinned snapshot

    def describe(self) -> str:
        if self.kind == "as_of":
            return f"{self.input} as of {show(self.as_of)}" if self.as_of is not None else f"{self.input} has no as-of yet"
        return f"{self.input} must have data"


def ready(rules: list[Rule], values: set, tables: dict[str, Table]) -> tuple[set, dict]:
    """Split ``values`` into ready ones and {held value: reason}."""
    held: dict[Any, str] = {}
    for rule in rules:
        if rule.kind == "as_of":
            for v in values:
                if v is None:
                    continue
                if rule.as_of is None or not before_or_on(v, rule.as_of):
                    held.setdefault(v, f"{rule.input} is {'not dated' if rule.as_of is None else 'as of ' + show(rule.as_of)}")
        else:
            present = has_data(tables[rule.input], rule.column, rule.snapshot, values)
            for v in values - present - {None}:  # NULL keys aren't gated
                held.setdefault(v, f"{rule.input} has no data for it")
    return {v for v in values if v not in held}, held


def has_data(table: Table, column: str, snapshot_id: int | None, values: set) -> set:
    """Which of ``values`` occur in ``column`` (exact: reads the column, filtered)."""
    candidates = {v for v in values if v is not None}
    if snapshot_id is None or not candidates:
        return set()
    data = table.scan(snapshot_id=snapshot_id, row_filter=In(column, candidates), selected_fields=(column,)).to_arrow()
    import pyarrow.compute as pc

    return set(pc.unique(data.column(column)).to_pylist())  # distinct values only


def propagated(rules: list[Rule], ungated_inputs: list[str], pending: set) -> Any:
    """The as-of a gated model's output can honestly claim, or None.

    Only when every input feeding the key has an as-of (has-data inputs and
    inputs without information can't vouch for completeness), and below the
    earliest value still held back."""
    if ungated_inputs or any(r.kind != "as_of" or r.as_of is None for r in rules) or not rules:
        return None
    value = min(r.as_of for r in rules)
    if pending:
        earliest = min(pending)
        if not before(value, earliest):
            value = predecessor(earliest)
    return value


# -- values ---------------------------------------------------------------------------


def parse(text: str) -> Any:
    try:
        return dt.date.fromisoformat(text)
    except ValueError:
        return dt.datetime.fromisoformat(text)


def show(v: Any) -> str:
    return v.isoformat() if isinstance(v, (dt.date, dt.datetime)) else str(v)


def before_or_on(v: Any, as_of: Any) -> bool:
    """``v <= as_of``, comparing a timestamp key with a date as-of by day."""
    if isinstance(v, dt.datetime) and not isinstance(as_of, dt.datetime):
        return v.date() <= as_of
    if isinstance(as_of, dt.datetime) and not isinstance(v, dt.datetime) and isinstance(v, dt.date):
        return v <= as_of.date()
    return v <= as_of


def before(a: Any, b: Any) -> bool:
    return before_or_on(a, b) and a != b


def predecessor(v: Any) -> Any:
    if isinstance(v, dt.datetime):
        return v - dt.timedelta(microseconds=1)
    if isinstance(v, dt.date):
        return v - dt.timedelta(days=1)
    if isinstance(v, int):
        return v - 1
    return v


def encode(values) -> str:
    def one(v):
        if isinstance(v, dt.datetime):
            return {"t": v.isoformat()}
        if isinstance(v, dt.date):
            return {"d": v.isoformat()}
        return v

    return json.dumps(sorted((one(v) for v in values), key=json.dumps))


def decode(text: str) -> set:
    def one(v):
        if isinstance(v, dict) and "t" in v:
            return dt.datetime.fromisoformat(v["t"])
        if isinstance(v, dict) and "d" in v:
            return dt.date.fromisoformat(v["d"])
        return v

    return {one(v) for v in json.loads(text)}
