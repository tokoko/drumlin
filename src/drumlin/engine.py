"""Executing Substrait plans. DataFusion is the only engine for now."""

from __future__ import annotations

import pyarrow as pa
from datafusion import SessionConfig, SessionContext
from datafusion.substrait import Consumer, Serde
from substrait import algebra_pb2 as stalg
from substrait import plan_pb2 as stp


class DataFusionEngine:
    name = "datafusion"

    def execute(self, plan: stp.Plan, inputs: dict) -> pa.Table:
        """Run ``plan``; ``inputs`` maps table names to Arrow tables or to
        ``drumlin.io.Scan`` descriptions, which DataFusion reads itself."""
        _, frame = self.frame(plan, inputs)
        return normalize(frame.to_arrow_table())

    def session(self):
        return SessionContext(SessionConfig().set("datafusion.execution.parquet.schema_force_view_types", "false"))

    def frame(self, plan: stp.Plan, inputs: dict, ctx=None):
        """The plan as a DataFusion DataFrame (not yet executed), and its
        session (``ctx``, to build several plans in one session)."""
        from drumlin import io

        ctx = ctx or self.session()
        for name, data in inputs.items():
            namespace, _, _ = name.rpartition(".")
            if namespace:
                ctx.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
            if isinstance(data, io.Scan):
                io.register(ctx, name, data)
                continue
            table = normalize(data)
            batches = table.to_batches() or [pa.RecordBatch.from_pylist([], schema=table.schema)]
            ctx.register_record_batches(name, [batches])
        logical = Consumer.from_substrait_plan(
            ctx, Serde.deserialize_bytes(explicit_read_filters(plan).SerializeToString())
        )
        return ctx, ctx.create_dataframe_from_logical_plan(logical)


def explicit_read_filters(plan: stp.Plan) -> stp.Plan:
    """The plan with every ``ReadRel.filter`` made an explicit FilterRel, and
    every read projection mask an explicit projection.

    Optimizers push predicates into scans (``ReadRel.filter``, which Substrait
    says must be applied). DataFusion's consumer hands them to the table
    provider as scan filters, and an in-memory table doesn't apply them, so
    the predicate silently disappears. Likewise the consumer applies a read's
    projection mask only to plain table scans, not to views (native reads).
    Moving both out keeps the plan's meaning on any provider: read all base
    columns, filter (the predicate refers to the base schema), then project
    back to what the read output.
    """
    out = stp.Plan()
    out.CopyFrom(plan)

    def visit(msg):
        if isinstance(msg, stalg.Rel) and msg.WhichOneof("rel_type") == "read" and (
            msg.read.HasField("filter") or msg.read.HasField("projection")
        ):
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
            source = stalg.Rel(read=bare)
            if read.HasField("filter"):
                source = stalg.Rel(filter=stalg.FilterRel(input=source, condition=read.filter))
            project = stalg.ProjectRel(input=source)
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
