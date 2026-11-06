"""Executing Substrait plans. DataFusion is the only engine for now."""

from __future__ import annotations

import pyarrow as pa
from datafusion import SessionContext
from datafusion.substrait import Consumer, Serde
from substrait import algebra_pb2 as stalg
from substrait import plan_pb2 as stp


class DataFusionEngine:
    name = "datafusion"

    def execute(self, plan: stp.Plan, inputs: dict[str, pa.Table]) -> pa.Table:
        ctx = SessionContext()
        for name, table in inputs.items():
            namespace, _, _ = name.rpartition(".")
            if namespace:
                ctx.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
            table = normalize(table)
            batches = table.to_batches() or [pa.RecordBatch.from_pylist([], schema=table.schema)]
            ctx.register_record_batches(name, [batches])
        logical = Consumer.from_substrait_plan(
            ctx, Serde.deserialize_bytes(explicit_read_filters(plan).SerializeToString())
        )
        result = ctx.create_dataframe_from_logical_plan(logical).to_arrow_table()
        return normalize(result)


def explicit_read_filters(plan: stp.Plan) -> stp.Plan:
    """The plan with every ``ReadRel.filter`` made an explicit FilterRel.

    Optimizers push predicates into scans (``ReadRel.filter``, which Substrait
    says must be applied). DataFusion's consumer hands them to the table
    provider as scan filters, and an in-memory table doesn't apply them, so
    the predicate silently disappears. Moving it out keeps the plan's meaning
    on any provider: read all base columns, filter (the predicate refers to
    the base schema), then project back to what the read output.
    """
    out = stp.Plan()
    out.CopyFrom(plan)

    def visit(msg):
        if isinstance(msg, stalg.Rel) and msg.WhichOneof("rel_type") == "read" and msg.read.HasField("filter"):
            read = msg.read
            outputs = (
                [item.field for item in read.projection.select.struct_items]
                if read.HasField("projection") else list(range(len(read.base_schema.names)))
            )
            if read.common.HasField("emit"):
                outputs = [outputs[i] for i in read.common.emit.output_mapping]
            bare = stalg.ReadRel()
            bare.CopyFrom(read)
            bare.ClearField("filter")
            bare.ClearField("projection")
            bare.ClearField("common")
            filtered = stalg.Rel(filter=stalg.FilterRel(input=stalg.Rel(read=bare), condition=read.filter))
            project = stalg.ProjectRel(input=filtered)
            project.common.emit.output_mapping.extend(outputs)
            msg.CopyFrom(stalg.Rel(project=project))
            return
        for field, value in msg.ListFields():
            if field.message_type is None or (field.is_repeated and field.message_type.GetOptions().map_entry):
                continue
            for item in value if field.is_repeated else [value]:
                visit(item)

    visit(out)
    return out


def plain_type(t: pa.DataType) -> pa.DataType:
    """The plain Arrow type for large/view variants.

    Substrait's string/binary map to Arrow's plain types in DataFusion, while
    pyiceberg returns large or view variants depending on the read path, and
    DataFusion results can be views, which Iceberg can't store.
    """
    if pa.types.is_large_string(t) or pa.types.is_string_view(t):
        return pa.string()
    if pa.types.is_large_binary(t) or pa.types.is_binary_view(t):
        return pa.binary()
    return t


def normalize(table: pa.Table) -> pa.Table:
    """Plain types, and no field metadata.

    Arrow schemas derived from Iceberg schemas (``Schema.as_arrow()``, used for
    empty inputs) carry Parquet field ids as field metadata, and DataFusion
    passes it through to result columns. pyiceberg honors those ids when
    writing, so a result column inheriting an input's id can land in the wrong
    target column. Inputs are stripped, and results are new tables: drop it.
    """
    schema = pa.schema(
        [pa.field(f.name, plain_type(f.type), f.nullable) for f in table.schema]
    )
    if schema.equals(table.schema, check_metadata=True):
        return table
    return table.cast(schema).replace_schema_metadata(None)
