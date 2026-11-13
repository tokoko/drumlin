"""Engine-native Iceberg reads.

drumlin decides *what* to read: the snapshot it's pinned to, the files a
region or append delta needs (pyiceberg plans them from metadata), the rows
that matter, and how open ends are filled. The engine reads it: a ``Scan``
names Parquet files, and DataFusion reads them itself, streaming, with column
pruning and predicate pushdown, instead of drumlin loading every input into
an Arrow table first.

Not every table can be read that way. ``plan_scan`` returns None, and the
caller falls back to pyiceberg's reader, when:

* a planned file has row-level deletes (position deletes, deletion vectors,
  equality deletes): plain Parquet reads would return deleted rows;
* the table's schema has evolved (more than one schema in its history):
  Iceberg resolves columns by field id, a Parquet read by name;
* a file isn't local Parquet.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
from datafusion import col, lit
from datafusion import functions as F
from pyiceberg.expressions import AlwaysTrue, BooleanExpression
from pyiceberg.manifest import FileFormat
from pyiceberg.table import Table

from drumlin.engine import normalize


@dataclass
class Scan:
    """Parquet files the engine reads natively, as one input table."""

    files: list[str]
    schema: pa.Schema
    # rows to keep, as a DataFusion expression built against ``schema``
    where: Callable[[], Any] | None = None
    # open ends to fill: (column, value, sentinel or None)
    fill: tuple | None = None


def plan_scan(table: Table, snapshot_id: int | None, row_filter: BooleanExpression | None = None,
              tasks=None) -> Scan | None:
    """A native scan of ``table`` at ``snapshot_id`` (files pruned by
    ``row_filter``), or of the given planned ``tasks``; None if the table
    can't be read natively."""
    if len(table.metadata.schemas) > 1:
        return None
    schema = normalize(table.schema().as_arrow().empty_table()).schema
    if tasks is None:
        if snapshot_id is None:
            return Scan([], schema)
        tasks = table.scan(snapshot_id=snapshot_id, row_filter=row_filter or AlwaysTrue()).plan_files()
    files = []
    for task in tasks:
        if task.delete_files or task.file.file_format != FileFormat.PARQUET:
            return None
        if not task.file.file_path.startswith("file://"):
            return None
        files.append(task.file.file_path[len("file://"):])
    return Scan(files, schema)


def register(ctx, name: str, scan: Scan) -> None:
    """Register ``scan`` with a DataFusion session under ``name``."""
    if not scan.files:
        ctx.register_record_batches(name, [[pa.RecordBatch.from_pylist([], schema=scan.schema)]])
        return
    frame = None
    for path in scan.files:
        part = ctx.read_parquet(path, schema=scan.schema)
        frame = part if frame is None else frame.union(part)
    if scan.where is not None:
        frame = frame.filter(scan.where())
    if scan.fill is not None:
        column, value, sentinel = scan.fill
        frame = frame.select(*[
            fill_expr(name_, value, sentinel, scan.schema.field(name_).type).alias(name_) if name_ == column else col(name_)
            for name_ in scan.schema.names
        ])
    ctx.register_view(name, frame)


# -- expressions ------------------------------------------------------------------------


def literal(value: Any, arrow_type: pa.DataType):
    return lit(pa.scalar(value, arrow_type))


def region_expr(region, column: str, arrow_type: pa.DataType):
    """``region`` (a KeyRegion) on ``column`` as a DataFusion predicate."""
    c = col(column)
    parts = []
    values = [v for v in region.values if v is not None]
    if values:
        parts.append(F.in_list(c, [literal(v, arrow_type) for v in values]))
    if None in region.values:
        parts.append(c.is_null())
    for r in region.ranges:
        part = c >= literal(r.lo, arrow_type)
        if r.hi is not None:
            part = part & (c <= literal(r.hi, arrow_type) if r.hi_inclusive else c < literal(r.hi, arrow_type))
        parts.append(part)
    if not parts:
        return lit(False)
    out = parts[0]
    for p in parts[1:]:
        out = out | p
    return out


def overlap_expr(band, region, schema: pa.Schema):
    """Rows whose [band.lo, band.hi] range can contain a value of ``region``
    (a superset, from the region's hull), as a DataFusion predicate."""
    los = [v for v in region.values if v is not None] + [r.lo for r in region.ranges]
    if not los:
        return lit(False)
    his = [v for v in region.values if v is not None] + [r.hi for r in region.ranges]
    lo_t, hi_t = schema.field(band.lo).type, schema.field(band.hi).type
    expr = col(band.hi).is_null() | (col(band.hi) >= literal(min(los), hi_t))
    if all(h is not None for h in his):
        expr = expr & (col(band.lo).is_null() | (col(band.lo) <= literal(max(his), lo_t)))
    return expr


def fill_expr(column: str, value: Any, sentinel: Any, arrow_type: pa.DataType):
    c = col(column)
    is_open = c.is_null()
    if sentinel is not None:
        is_open = is_open | (c == literal(sentinel, arrow_type))
    return F.when(is_open, literal(value, arrow_type)).otherwise(c)


def partition_columns(spec, schema) -> list | None:
    """Computed columns that split a write into one file per partition of
    ``spec``, or None if a transform can't be expressed (bucket, truncate).
    Each is (name, expression)."""
    from pyiceberg.transforms import (
        DayTransform, HourTransform, IdentityTransform, MonthTransform, YearTransform,
    )

    out = []
    for i, field in enumerate(spec.fields):
        source = schema.find_column_name(field.source_id)
        c = col(source)
        t = field.transform
        if isinstance(t, IdentityTransform):
            expr = c.cast(pa.string())  # any type: only the grouping matters
        elif isinstance(t, YearTransform):
            expr = F.date_part("year", c)
        elif isinstance(t, MonthTransform):
            expr = F.date_part("year", c) * lit(12) + F.date_part("month", c)
        elif isinstance(t, DayTransform):
            expr = F.date_trunc("day", c).cast(pa.date32()).cast(pa.int32())
        elif isinstance(t, HourTransform):
            expr = F.date_trunc("hour", c).cast(pa.int64())
        else:
            return None
        if not isinstance(t, IdentityTransform):
            expr = expr.cast(pa.int64())
        out.append((f"__drumlin_part_{i}", expr))
    return out




# -- writes ---------------------------------------------------------------------------------


def write(frame, table: Table) -> list[str] | None:
    """Write ``frame`` as Parquet files under ``table``'s data location, one
    file per partition of its spec (so ``add_files`` can record each file's
    partition). Returns file URIs, or None if the spec can't be written
    natively (bucket / truncate transforms)."""
    import glob
    import uuid

    from datafusion import DataFrameWriteOptions

    partitions = partition_columns(table.spec(), table.schema())
    if partitions is None or not table.location().startswith("file://"):
        return None
    out = f"{table.location()[len('file://'):]}/data/drumlin-{uuid.uuid4()}"
    if partitions:
        for name, expr in partitions:
            frame = frame.with_column(name, expr)
        frame.write_parquet(out, write_options=DataFrameWriteOptions(partition_by=[n for n, _ in partitions]))
    else:
        frame.write_parquet(out)
    files = sorted(glob.glob(f"{out}/**/*.parquet", recursive=True)) or sorted(glob.glob(f"{out}*.parquet"))
    return ["file://" + f for f in files]


def schema_of(frame) -> pa.Schema:
    """``frame``'s output schema with plain types and no metadata."""
    return normalize(frame.schema().empty_table()).schema
