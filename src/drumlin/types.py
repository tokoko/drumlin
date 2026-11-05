"""Type conversions between Iceberg schemas and Substrait schemas."""

from __future__ import annotations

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
