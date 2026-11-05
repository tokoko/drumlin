"""Row-level diff of an input between two snapshots, on the columns a model uses.

Metadata can't tell a full reload of a table apart from a real change: every
file is new either way. For small inputs it's cheap to look at the rows
instead. Only the columns the model's plan can depend on are compared, so a
reload that only touches other columns (an `updated_at`, an address the
model never reads) is no change at all for that model.

The comparison is of multisets: a row that appears twice before and once
after has changed, since aggregates see the difference. It is computed here
rather than with SQL `EXCEPT ALL`, which DataFusion gets wrong for
duplicates (apache/datafusion#12956).
"""

from __future__ import annotations

import struct
from collections import Counter
from dataclasses import dataclass
from typing import Any

from pyiceberg.table import Table


@dataclass(frozen=True)
class ContentDiff:
    columns: tuple[str, ...]
    removed: tuple[dict, ...]  # rows only in the old snapshot (with multiplicity)
    added: tuple[dict, ...]  # rows only in the new snapshot

    @property
    def unchanged(self) -> bool:
        return not self.removed and not self.added

    def values(self, column: str) -> set:
        """Values of ``column`` in every changed row, old and new versions."""
        return {row[column] for row in (*self.removed, *self.added)}

    def describe(self) -> str:
        n = len(self.columns)
        if self.unchanged:
            return f"content unchanged in the {n} column(s) the model reads"
        return (
            f"{len(self.removed)} row(s) removed, {len(self.added)} added "
            f"in the {n} column(s) the model reads"
        )


def records(table: Table, snapshot_id: int | None) -> int | None:
    """Row count of a snapshot, from its summary."""
    if snapshot_id is None:
        return 0
    snapshot = table.metadata.snapshot_by_id(snapshot_id)
    if snapshot is None or snapshot.summary is None:
        return None
    total = snapshot.summary.additional_properties.get("total-records")
    return int(total) if total is not None else None


def content_diff(
    table: Table, columns: list[str], old: int | None, new: int | None
) -> ContentDiff | None:
    """Rows of ``columns`` that differ between snapshots ``old`` and ``new``,
    or None when the old snapshot can't be read (expired)."""
    if old is not None and table.metadata.snapshot_by_id(old) is None:
        return None
    columns = sorted(columns)
    rows: dict[tuple, dict] = {}  # equality key -> one original row
    before = _counts(table, columns, old, rows)
    after = _counts(table, columns, new, rows)
    removed = before - after
    added = after - before
    return ContentDiff(
        tuple(columns),
        tuple(rows[key] for key, n in removed.items() for _ in range(n)),
        tuple(rows[key] for key, n in added.items() for _ in range(n)),
    )


def _counts(table: Table, columns: list[str], snapshot_id: int | None, rows: dict) -> Counter:
    if snapshot_id is None:
        return Counter()
    data = table.scan(snapshot_id=snapshot_id, selected_fields=tuple(columns)).to_arrow()
    counts: Counter = Counter()
    for row in data.select(columns).to_pylist():
        key = tuple(_key(row[c]) for c in columns)
        rows.setdefault(key, row)
        counts[key] += 1
    return counts


def _key(value: Any) -> Any:
    """A hashable, exact equality key. Floats compare by their bits, so -0.0
    and 0.0 differ (1/x tells them apart) while identical NaNs are equal."""
    if isinstance(value, float):
        return ("f", struct.pack(">d", value))
    if isinstance(value, list):
        return ("l", tuple(_key(v) for v in value))
    if isinstance(value, dict):
        return ("d", tuple(sorted((k, _key(v)) for k, v in value.items())))
    return value
