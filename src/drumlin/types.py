"""Type conversions between Iceberg schemas and Substrait schemas."""

from __future__ import annotations

import pyarrow as pa
from pyiceberg import types as it
from pyiceberg.schema import Schema
from substrait import type_pb2 as stt
from substrait.builders import type as sb


def iceberg_to_substrait_type(t: it.IcebergType, nullable: bool) -> stt.Type:
    match t:
        case it.BooleanType():
            return sb.boolean(nullable)
        case it.IntegerType():
            return sb.i32(nullable)
        case it.LongType():
            return sb.i64(nullable)
        case it.FloatType():
            return sb.fp32(nullable)
        case it.DoubleType():
            return sb.fp64(nullable)
        case it.StringType():
            return sb.string(nullable)
        case it.BinaryType():
            return sb.binary(nullable)
        case it.UUIDType():
            return sb.uuid(nullable)
        case it.FixedType():
            return sb.fixed_binary(len(t), nullable)
        case it.DateType():
            return sb.date(nullable)
        case it.TimeType():
            return sb.precision_time(6, nullable)
        case it.TimestampType():
            return sb.precision_timestamp(6, nullable)
        case it.TimestamptzType():
            return sb.precision_timestamp_tz(6, nullable)
        case it.DecimalType():
            # note: the substrait builder takes (scale, precision)
            return sb.decimal(t.scale, t.precision, nullable)
    raise NotImplementedError(f"Iceberg type {t} is not supported yet")


def iceberg_to_named_struct(schema: Schema) -> stt.NamedStruct:
    names, types = [], []
    for field in schema.fields:
        names.append(field.name)
        types.append(iceberg_to_substrait_type(field.field_type, not field.required))
    return sb.named_struct(names, sb.struct(types, nullable=False))


# -- Arrow <-> Substrait ------------------------------------------------------------------


def arrow_to_substrait_type(t: pa.DataType, nullable: bool = True) -> stt.Type:
    if pa.types.is_boolean(t):
        return sb.boolean(nullable)
    for width, build in ((8, sb.i8), (16, sb.i16), (32, sb.i32), (64, sb.i64)):
        if pa.types.is_integer(t) and t.bit_width == width:
            return build(nullable)
    if pa.types.is_float32(t):
        return sb.fp32(nullable)
    if pa.types.is_float64(t):
        return sb.fp64(nullable)
    if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t):
        return sb.string(nullable)
    if pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_binary_view(t):
        return sb.binary(nullable)
    if pa.types.is_date32(t):
        return sb.date(nullable)
    if pa.types.is_timestamp(t):
        precision = {"s": 0, "ms": 3, "us": 6, "ns": 9}[t.unit]
        if t.tz is not None:
            return sb.precision_timestamp_tz(precision, nullable)
        return sb.precision_timestamp(precision, nullable)
    if pa.types.is_decimal(t):
        return sb.decimal(t.scale, t.precision, nullable)
    raise NotImplementedError(f"Arrow type {t} is not supported yet")


def arrow_to_named_struct(schema: pa.Schema) -> stt.NamedStruct:
    return sb.named_struct(
        list(schema.names),
        sb.struct([arrow_to_substrait_type(f.type, f.nullable) for f in schema], nullable=False),
    )


def substrait_to_arrow_type(t: stt.Type) -> pa.DataType:
    kind = t.WhichOneof("kind")
    simple = {
        "bool": pa.bool_(), "i8": pa.int8(), "i16": pa.int16(), "i32": pa.int32(), "i64": pa.int64(),
        "fp32": pa.float32(), "fp64": pa.float64(), "string": pa.string(), "binary": pa.binary(),
        "date": pa.date32(),
    }
    if kind in simple:
        return simple[kind]
    if kind in ("precision_timestamp", "precision_timestamp_tz"):
        p = getattr(t, kind).precision
        unit = {0: "s", 3: "ms", 6: "us", 9: "ns"}[p]
        return pa.timestamp(unit, tz="UTC" if kind == "precision_timestamp_tz" else None)
    if kind == "decimal":
        return pa.decimal128(t.decimal.precision, t.decimal.scale)
    raise NotImplementedError(f"Substrait type {kind} is not supported yet")


def named_struct_to_arrow(schema: stt.NamedStruct) -> pa.Schema:
    return pa.schema([
        pa.field(n, substrait_to_arrow_type(t),
                 getattr(t, t.WhichOneof("kind")).nullability != stt.Type.NULLABILITY_REQUIRED)
        for n, t in zip(schema.names, schema.struct.types)
    ])
