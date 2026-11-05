"""Which key values changed, for an input bound to the key through a range.

For an input joined on ``lo <= k AND (hi IS NULL OR k < hi)`` (a type-2
dimension's validity range, typically), output rows with ``k = v`` depend on
the input rows whose range contains ``v``. Given the rows that changed
between two snapshots, the affected values are those where *what is valid*
differs: compare, at every point of the key axis, the multiset of the other
columns' values over the removed rows and over the added rows.

Taking the union of the changed rows' ranges instead would be far too wide:
closing an open row ``(3, A, Jan 1, NULL)`` into ``(3, A, Jan 1, Jan 10)``
plus a new ``(3, B, Jan 10, NULL)`` changes nothing before Jan 10.

Coverage can only change at range endpoints, so the axis is cut at every
endpoint into points ``{b}`` and the open pieces between them, and each piece
is compared once.
"""

from __future__ import annotations

from collections import Counter

from drumlin.content import ContentDiff, _key
from drumlin.partitions import KeyRegion, Range, _Builder, successor
from drumlin.plan import Band


def band_region(diff: ContentDiff, band: Band) -> KeyRegion | None:
    """Key values whose valid rows differ between the old and new snapshot,
    or None if some changed row has no lower bound (NULL ``lo``)."""
    attrs = [c for c in diff.columns if c not in (band.lo, band.hi)]
    removed = [_interval(r, band) + (_attrs(r, attrs),) for r in diff.removed]
    added = [_interval(r, band) + (_attrs(r, attrs),) for r in diff.added]
    if any(lo is None for lo, _, _ in removed + added):
        return None
    bounds = sorted({lo for lo, _, _ in removed + added} | {hi for _, hi, _ in removed + added if hi is not None})

    builder = _Builder(sources={"validity"})
    for i, b in enumerate(bounds):
        # the point {b}
        if _valid(removed, lambda lo, hi: lo <= b and _below(b, hi, band)) != _valid(
            added, lambda lo, hi: lo <= b and _below(b, hi, band)
        ):
            builder.ranges.append(Range(b, b))
        # the open piece (b, next): covered by ranges starting at or before b
        # and ending at or after next (or not at all)
        nxt = bounds[i + 1] if i + 1 < len(bounds) else None

        def covers(lo, hi, b=b, nxt=nxt):
            return lo <= b and (hi is None or (nxt is not None and hi >= nxt))

        start = successor(b)
        if nxt is not None and start is not None and start >= nxt:
            continue  # nothing lies strictly between two adjacent dates / integers
        if _valid(removed, covers) != _valid(added, covers):
            # (b, nxt): exactly [b + 1, nxt) for discrete types, else the
            # superset [b, nxt) (b itself is compared on its own above)
            builder.ranges.append(Range(start if start is not None else b, nxt, hi_inclusive=False))
    return builder.build()


def overlap_filter(band: Band, region: KeyRegion):
    """Rows whose range can contain a value of ``region``: a superset, from
    the region's hull."""
    from pyiceberg.expressions import (
        AlwaysTrue,
        And,
        GreaterThanOrEqual,
        IsNull,
        LessThanOrEqual,
        Or,
    )

    los = [v for v in region.values if v is not None] + [r.lo for r in region.ranges]
    if not los:
        return ~AlwaysTrue()
    his = [v for v in region.values if v is not None] + [r.hi for r in region.ranges]
    lo = min(los)
    upper = None if any(h is None for h in his) else max(his)
    # rows that end at or after the region starts (NULL = open-ended) ...
    expr = Or(IsNull(band.hi), GreaterThanOrEqual(band.hi, lo))
    # ... and start at or before it ends
    if upper is not None:
        expr = And(expr, Or(IsNull(band.lo), LessThanOrEqual(band.lo, upper)))
    return expr


def _interval(row: dict, band: Band) -> tuple:
    return row[band.lo], row[band.hi]


def _attrs(row: dict, attrs: list[str]) -> tuple:
    return tuple(_key(row[a]) for a in attrs)


def _below(v, hi, band: Band) -> bool:
    """Is ``v`` inside the upper end of a range ending at ``hi``?"""
    if hi is None:
        return True
    return v <= hi if band.hi_inclusive else v < hi


def _valid(rows: list, covers) -> Counter:
    return Counter(attrs for lo, hi, attrs in rows if covers(lo, hi))
