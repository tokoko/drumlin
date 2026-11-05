"""Row-level diff of an input between two snapshots, on the columns a model uses.

Metadata can't tell a full reload of a table apart from a real change, and
under copy-on-write it says which files were rewritten, not which rows in
them changed. So drumlin reads the rows themselves, but only of the files that
differ between the two snapshots: those removed and those added. Unchanged
files are never read, so the cost follows the size of the change (at most
what the writer itself just rewrote), not the size of the table.

Only the columns the model's plan can depend on are compared, so a rewrite
that only touches other columns (an `updated_at`, an address the model never
reads) is no change at all for that model.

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

import pyarrow as pa
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.io.pyarrow import ArrowScan, _read_deletes
from pyiceberg.manifest import DataFileContent
from pyiceberg.table import FileScanTask, Table


@dataclass(frozen=True)
class ContentDiff:
    columns: tuple[str, ...]
    removed: tuple[dict, ...]  # rows only in the old snapshot (with multiplicity)
    added: tuple[dict, ...]  # rows only in the new snapshot
    files: tuple[int, int] = (0, 0)  # (removed, added) data files read

    @property
    def unchanged(self) -> bool:
        return not self.removed and not self.added

    def values(self, column: str) -> set:
        """Values of ``column`` in every changed row, old and new versions."""
        return {row[column] for row in (*self.removed, *self.added)}

    def describe(self) -> str:
        n = len(self.columns)
        read = f"{self.files[0] + self.files[1]} changed file(s) read"
        if self.unchanged:
            return f"content unchanged in the {n} column(s) the model reads ({read})"
        return (
            f"{len(self.removed)} row(s) removed, {len(self.added)} added "
            f"in the {n} column(s) the model reads ({read})"
        )


def content_diff(
    table: Table, columns: list[str], old: int | None, new: int | None, max_rows: int,
    fills: tuple = (None, None),
) -> ContentDiff | None:
    """Rows of ``columns`` that differ between snapshots ``old`` and ``new``.

    Only data files that differ between the snapshots are read: files present
    in just one of them, and files whose row-level deletes changed (position
    delete files or deletion vectors, under merge-on-read). For the latter
    the newly deleted positions are the removed rows. None when that can't be
    done: the old snapshot is gone (expired), a snapshot has equality deletes,
    or the files to read hold more than ``max_rows`` rows.

    ``fills``: functions applied to rows read for the old / new snapshot
    (open-end filling with that snapshot's as-of), so the diff compares
    what the model sees.
    """
    if old is not None and table.metadata.snapshot_by_id(old) is None:
        return None
    before, after = _files(table, old), _files(table, new)
    if before is None or after is None:
        return None
    deletes = _DeleteCache(table)

    # (task, positions to take or None for all live rows, removed?) per read
    reads: list[tuple] = []
    for path in before.keys() | after.keys():
        b, a = before.get(path), after.get(path)
        if b is not None and a is not None:
            if _delete_paths(b) == _delete_paths(a):
                continue  # same file, same deletes
            gone = deletes.of(a) - deletes.of(b)
            back = deletes.of(b) - deletes.of(a)  # un-deleted (rewritten delete files)
            if gone:
                reads.append((a, gone, True))
            if back:
                reads.append((a, back, False))
        elif b is not None:
            reads.append((b, None, True))  # all live rows of a removed file
        else:
            reads.append((a, None, False))  # all live rows of an added file
    if sum(t.file.record_count for t, _, _ in reads) > max_rows:
        return None

    columns = sorted(columns)
    rows: dict[tuple, dict] = {}  # equality key -> one original row
    old_counts: Counter = Counter()
    new_counts: Counter = Counter()
    for task, positions, removed in reads:
        data = _rows_at(table, task, columns, positions, deletes)
        fill = fills[0] if removed else fills[1]
        if fill is not None:
            data = fill(data)
        (old_counts if removed else new_counts).update(_counts(data, columns, rows))
    gone_rows, came_rows = old_counts - new_counts, new_counts - old_counts
    removed_files = len({t.file.file_path for t, _, r in reads if r})
    added_files = len({t.file.file_path for t, _, r in reads if not r})
    return ContentDiff(
        tuple(columns),
        tuple(rows[key] for key, n in gone_rows.items() for _ in range(n)),
        tuple(rows[key] for key, n in came_rows.items() for _ in range(n)),
        (removed_files, added_files),
    )


def _files(table: Table, snapshot_id: int | None) -> dict | None:
    """Scan tasks of a snapshot by data file path, or None with equality deletes."""
    if snapshot_id is None:
        return {}
    tasks = list(table.scan(snapshot_id=snapshot_id).plan_files())
    if any(d.content == DataFileContent.EQUALITY_DELETES for t in tasks for d in t.delete_files):
        return None
    return {t.file.file_path: t for t in tasks}


def _delete_paths(task) -> frozenset[str]:
    return frozenset(d.file_path for d in task.delete_files)


class _DeleteCache:
    """Deleted positions per data file, reading each delete file once.

    pyiceberg attaches every delete file of a partition to each of its tasks;
    a delete file (or deletion vector blob) names the data file it applies to.
    """

    def __init__(self, table: Table):
        self.table = table
        self._read: dict[str, dict] = {}

    def of(self, task) -> set[int]:
        positions: set[int] = set()
        for delete_file in task.delete_files:
            if delete_file.file_path not in self._read:
                self._read[delete_file.file_path] = _read_deletes(self.table.io, delete_file)
            hits = self._read[delete_file.file_path].get(task.file.file_path)
            if hits is not None:
                positions.update(hits.to_pylist())
        return positions


def _rows_at(table: Table, task, columns: list[str], positions, deletes: "_DeleteCache") -> pa.Table:
    """Rows of one data file: those at ``positions``, or all live ones if None."""
    schema = table.schema().select(*columns)
    raw = ArrowScan(table.metadata, table.io, schema, AlwaysTrue()).to_table([FileScanTask(task.file)])
    if positions is None:
        positions = set(range(raw.num_rows)) - deletes.of(task)
    return raw.take(pa.array(sorted(positions), pa.int64()))


def _counts(data: pa.Table, columns: list[str], rows: dict) -> Counter:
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
