"""Which values of a key column changed between two snapshots, from metadata.

A *key region* is a set of exact values plus a set of ranges of one column. It
is derived per changed file, from the best information Iceberg keeps about
that file, without reading any data:

1. an identity partition on the column: the exact value;
2. a transform partition on the column (``day(ts)``, ``month``, ``year``,
   ``hour``, ``truncate`` on numbers): the range of values mapping to that
   partition;
3. the file's column stats (lower/upper bounds, null count): a range, or an
   exact value when the bounds are equal and not truncated.

2 and 3 are intersected when both exist. Recomputing "rows whose key is in the
region" is correct for any region that covers every changed row, so all of
these are safe; they differ only in how much gets recomputed.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from typing import Any

from pyiceberg.conversions import from_bytes
from pyiceberg.expressions import (
    AlwaysFalse,
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    In,
    IsNull,
    LessThan,
    LessThanOrEqual,
    Or,
)
from pyiceberg.manifest import DataFile, DataFileContent, ManifestEntryStatus
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation, ancestors_of
from pyiceberg.transforms import (
    DayTransform,
    HourTransform,
    IdentityTransform,
    MonthTransform,
    TruncateTransform,
    YearTransform,
)
from pyiceberg.types import (
    BinaryType,
    DateType,
    IcebergType,
    StringType,
    TimestampType,
    TimestamptzType,
)

# Iceberg truncates string/binary bounds to this many characters by default
# (write.metadata.metrics.default = truncate(16)); a bound this long may be a
# truncated prefix, so equal bounds don't prove a single value.
_TRUNCATE_LENGTH = 16
# More ranges than this are merged into their hull to keep filters small.
_MAX_RANGES = 64


@dataclass(frozen=True)
class Range:
    """``lo <= v <= hi`` (or ``< hi``); ``hi = None`` means no upper bound."""

    lo: Any
    hi: Any
    hi_inclusive: bool = True

    def describe(self) -> str:
        if self.hi is None:
            return f">= {_show(self.lo)}"
        return f"[{_show(self.lo)}, {_show(self.hi)}{']' if self.hi_inclusive else ')'}"

    def above(self, v: Any) -> bool:
        """Is ``v`` beyond the upper end?"""
        if self.hi is None:
            return False
        return v > self.hi if self.hi_inclusive else v >= self.hi


@dataclass(frozen=True)
class KeyRegion:
    """Values of one column: exact ``values`` (None = NULL) plus ``ranges``."""

    values: frozenset = frozenset()
    ranges: tuple[Range, ...] = ()
    # where the information came from: identity, transform, stats
    sources: frozenset[str] = frozenset()

    def describe(self) -> str:
        shown = sorted(self.values, key=lambda v: (v is None, str(v)))
        parts = ["NULL" if v is None else _show(v) for v in shown[:5]]
        if len(shown) > 5:
            parts.append(f"+{len(shown) - 5} more values")
        parts += [r.describe() for r in self.ranges[:3]]
        if len(self.ranges) > 3:
            parts.append(f"+{len(self.ranges) - 3} more ranges")
        return ", ".join(parts)

    def contains(self, v: Any) -> bool:
        return v in self.values or any(_contains(r, v) for r in self.ranges)

    @staticmethod
    def union(regions: list["KeyRegion"]) -> "KeyRegion":
        builder = _Builder()
        for r in regions:
            builder.values.update(r.values)
            builder.ranges.extend(r.ranges)
            builder.sources.update(r.sources)
        return builder.build()

    def arrow_filter(self, column: str):
        """The same selection as ``filter``, as a pyarrow compute expression."""
        import pyarrow.compute as pc

        field = pc.field(column)
        parts = []
        non_null = [v for v in self.values if v is not None]
        if non_null:
            parts.append(field.isin(non_null))
        if None in self.values:
            parts.append(field.is_null())
        for r in self.ranges:
            if r.hi is None:
                parts.append(field >= r.lo)
                continue
            upper = field <= r.hi if r.hi_inclusive else field < r.hi
            parts.append((field >= r.lo) & upper)
        if not parts:
            return pc.scalar(False)
        expr = parts[0]
        for p in parts[1:]:
            expr = expr | p
        return expr

    def filter(self, column: str) -> BooleanExpression:
        """Row filter selecting this region of ``column``."""
        parts: list[BooleanExpression] = []
        non_null = {v for v in self.values if v is not None}
        if non_null:
            parts.append(In(column, non_null))
        if None in self.values:
            parts.append(IsNull(column))
        for r in self.ranges:
            if r.hi is None:
                parts.append(GreaterThanOrEqual(column, r.lo))
                continue
            upper = LessThanOrEqual if r.hi_inclusive else LessThan
            parts.append(And(GreaterThanOrEqual(column, r.lo), upper(column, r.hi)))
        if not parts:
            return AlwaysFalse()
        return parts[0] if len(parts) == 1 else Or(*parts)


@dataclass
class _Builder:
    values: set = field(default_factory=set)
    ranges: list[Range] = field(default_factory=list)
    sources: set[str] = field(default_factory=set)

    def build(self) -> KeyRegion:
        # merge first, so points adjacent to ranges join them; single points
        # that remain are exact values
        merged = _merge(self.ranges)
        points = [r for r in merged if r.hi_inclusive and r.lo == r.hi]
        self.values.update(r.lo for r in points)
        ranges = [r for r in merged if r not in points]
        # exact values already inside a range add nothing
        values = {v for v in self.values if v is None or not any(_contains(r, v) for r in ranges)}
        return KeyRegion(frozenset(values), tuple(ranges), frozenset(self.sources))


def changed_files(table: Table, since: int | None, until: int | None) -> list[DataFile] | None:
    """Every data and delete file added or removed after ``since``, up to ``until``.

    `replace` (maintenance) snapshots are skipped: they change no data. Returns
    None if ``since`` isn't an ancestor of ``until``.
    """
    if until is None:
        return []
    current = table.metadata.snapshot_by_id(until)
    if current is None:
        return None
    files: list[DataFile] = []
    for snap in ancestors_of(current, table.metadata):
        if snap.snapshot_id == since:
            return files
        if snap.summary is not None and snap.summary.operation == Operation.REPLACE:
            continue
        for manifest in snap.manifests(table.io):
            if manifest.added_snapshot_id != snap.snapshot_id:
                continue
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False):
                if entry.snapshot_id == snap.snapshot_id and entry.status != ManifestEntryStatus.EXISTING:
                    files.append(entry.data_file)
    return files if since is None else None


def key_region(table: Table, column: str, files: list[DataFile]) -> KeyRegion | None:
    """The region of ``column`` covering every row in ``files``, or None if
    some file has no usable information about ``column``."""
    nested = table.schema().find_field(column)
    builder = _Builder()
    specs = table.specs()
    for data_file in files:
        if not _add_file(builder, data_file, specs[data_file.spec_id], nested.field_id, nested.field_type):
            return None
    return builder.build()


def changed_partitions(table: Table, column: str, since: int | None, until: int | None) -> KeyRegion | None:
    """Convenience: ``key_region`` over ``changed_files``."""
    files = changed_files(table, since, until)
    return None if files is None else key_region(table, column, files)


def files_matching(table: Table, snapshot_id: int | None, row_filter: BooleanExpression) -> tuple[int, int]:
    """(files the filter can't rule out, total files) in a snapshot."""
    if snapshot_id is None:
        return 0, 0
    scan = table.scan(snapshot_id=snapshot_id)
    total = sum(1 for _ in scan.plan_files())
    matching = sum(1 for _ in scan.filter(row_filter).plan_files())
    return matching, total


def partition_fields_on(table: Table, column: str) -> list[Any]:
    """Partition fields of the current spec whose source is ``column``."""
    field_id = table.schema().find_field(column).field_id
    return [f for f in table.spec().fields if f.source_id == field_id]


# -- per-file region ----------------------------------------------------------


def _add_file(
    builder: _Builder, data_file: DataFile, spec: PartitionSpec, field_id: int, field_type: IcebergType
) -> bool:
    partition_range: Range | None = None
    partition_null = False
    for i, pf in enumerate(spec.fields):
        if pf.source_id != field_id:
            continue
        value = data_file.partition[i]
        if value is None:
            partition_null = True
            continue
        if isinstance(pf.transform, IdentityTransform):
            builder.values.add(_to_python(value, field_type))
            builder.sources.add("identity")
            return True
        r = _transform_range(pf.transform, value, field_type)
        if r is not None:
            partition_range = r if partition_range is None else _intersect(partition_range, r)

    if partition_null and partition_range is None:
        # a null transform result means the column itself is null
        builder.values.add(None)
        builder.sources.add("identity")
        return True

    stats = _stats_region(data_file, field_id, field_type) if data_file.content == DataFileContent.DATA else None
    if stats is None and partition_range is None:
        return False
    if partition_range is not None:
        builder.sources.add("transform")
    if stats is not None:
        builder.sources.add("stats")
        values, stats_range, has_null = stats
        if has_null:
            builder.values.add(None)
        if values is not None:
            builder.values.update(values)
            return True
        if partition_range is None:
            builder.ranges.append(stats_range)
        elif stats_range is not None:
            builder.ranges.append(_intersect(partition_range, stats_range))
        else:
            builder.ranges.append(partition_range)
        return True
    builder.ranges.append(partition_range)
    return True


def _stats_region(data_file: DataFile, field_id: int, field_type: IcebergType):
    """(exact values | None, range | None, may contain null) from column stats,
    or None when the file has no usable stats for the column."""
    nulls = (data_file.null_value_counts or {}).get(field_id)
    counts = (data_file.value_counts or {}).get(field_id)
    lower = (data_file.lower_bounds or {}).get(field_id)
    upper = (data_file.upper_bounds or {}).get(field_id)
    has_null = nulls is None or nulls > 0
    if lower is None or upper is None:
        if counts is not None and nulls is not None and nulls == counts:
            return set(), None, True  # every value is null
        return None
    lo = _to_python(from_bytes(field_type, lower), field_type)
    hi = _to_python(from_bytes(field_type, upper), field_type)
    truncatable = isinstance(field_type, (StringType, BinaryType))
    if lo == hi and not (truncatable and len(lo) >= _TRUNCATE_LENGTH):
        return {lo}, None, has_null
    return None, Range(lo, hi), has_null


def _transform_range(transform, value: int, field_type: IcebergType) -> Range | None:
    """Values of the source column that map to partition ``value``."""
    if isinstance(transform, TruncateTransform):
        if isinstance(value, int):
            return Range(value, value + transform.width, hi_inclusive=False)
        return None  # truncate on strings: a prefix, not expressible as a range here
    if not isinstance(transform, (YearTransform, MonthTransform, DayTransform, HourTransform)):
        return None  # bucket, void, ...
    if isinstance(transform, HourTransform):
        lo = _EPOCH + dt.timedelta(hours=value)
        hi = lo + dt.timedelta(hours=1)
    elif isinstance(transform, DayTransform):
        lo = _EPOCH + dt.timedelta(days=value)
        hi = lo + dt.timedelta(days=1)
    else:
        months = value * 12 if isinstance(transform, YearTransform) else value
        step = 12 if isinstance(transform, YearTransform) else 1
        lo = _add_months(_EPOCH, months)
        hi = _add_months(_EPOCH, months + step)
    if isinstance(field_type, DateType):
        if isinstance(transform, DayTransform):
            return Range(lo.date(), lo.date())
        return Range(lo.date(), hi.date(), hi_inclusive=False)
    if isinstance(field_type, TimestamptzType):
        lo, hi = lo.replace(tzinfo=dt.timezone.utc), hi.replace(tzinfo=dt.timezone.utc)
    elif not isinstance(field_type, TimestampType):
        return None
    return Range(lo, hi, hi_inclusive=False)


# -- range arithmetic -----------------------------------------------------------


def _contains(r: Range, v: Any) -> bool:
    try:
        return r.lo <= v and not r.above(v)
    except TypeError:
        return False


def _intersect(a: Range, b: Range) -> Range:
    lo = max(a.lo, b.lo)
    if b.hi is None or (a.hi is not None and a.hi < b.hi):
        hi, inclusive = a.hi, a.hi_inclusive
    elif a.hi is None or b.hi < a.hi:
        hi, inclusive = b.hi, b.hi_inclusive
    else:
        hi, inclusive = a.hi, a.hi_inclusive and b.hi_inclusive
    return Range(lo, hi, inclusive)


def _merge(ranges: list[Range]) -> list[Range]:
    merged: list[Range] = []
    for r in sorted(ranges, key=lambda r: r.lo):
        last = merged[-1] if merged else None
        # overlapping or adjacent: no gap between them either way (for dates
        # and integers, [a, b] and [b + 1, c] are adjacent too)
        if last is not None and (
            last.hi is None or r.lo <= last.hi or (last.hi_inclusive and successor(last.hi) == r.lo)
        ):
            if last.hi is not None and (
                r.hi is None or r.hi > last.hi or (r.hi == last.hi and r.hi_inclusive)
            ):
                merged[-1] = Range(last.lo, r.hi, r.hi_inclusive)
        else:
            merged.append(r)
    if len(merged) > _MAX_RANGES:
        if any(r.hi is None for r in merged):
            merged = [Range(merged[0].lo, None)]
        else:
            hull_hi = max(merged, key=lambda r: (r.hi, r.hi_inclusive))
            merged = [Range(merged[0].lo, hull_hi.hi, hull_hi.hi_inclusive)]
    return merged


def successor(v: Any) -> Any:
    """The next value after ``v`` for discrete types (dates, integers), else None."""
    if isinstance(v, dt.datetime):
        return None
    if isinstance(v, dt.date):
        return v + dt.timedelta(days=1)
    if isinstance(v, int) and not isinstance(v, bool):
        return v + 1
    return None


# -- value decoding -------------------------------------------------------------

_EPOCH_DAY = dt.date(1970, 1, 1)
_EPOCH = dt.datetime(1970, 1, 1)


def _add_months(d: dt.datetime, months: int) -> dt.datetime:
    year, month = divmod(d.month - 1 + months, 12)
    return d.replace(year=d.year + year, month=month + 1)


def _to_python(value: Any, field_type) -> Any:
    """Decode Iceberg's physical encoding of temporal values."""
    if value is None or not isinstance(value, int) or isinstance(value, bool):
        return value
    if isinstance(field_type, DateType):
        return _EPOCH_DAY + dt.timedelta(days=value)
    if isinstance(field_type, TimestampType):
        return _EPOCH + dt.timedelta(microseconds=value)
    if isinstance(field_type, TimestamptzType):
        return (_EPOCH + dt.timedelta(microseconds=value)).replace(tzinfo=dt.timezone.utc)
    return value


def _show(v: Any) -> str:
    if isinstance(v, dt.datetime) and v.time() == dt.time(0):
        return v.date().isoformat() + (" UTC" if v.tzinfo else "")
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    return repr(v) if isinstance(v, str) else str(v)
