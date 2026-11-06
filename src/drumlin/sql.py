"""Models written in SQL.

The SQL is planned by DataFusion against the tables it names: Iceberg tables
from the catalog, or other drumlin models, whose schemas a lazy catalog
provider hands DataFusion on demand. The optimized logical plan (subqueries
decorrelated into joins, columns pruned into reads) is produced as Substrait
and becomes the model's plan like any other. drumlin's analysis then works on
it exactly as on a substrait-python plan.
"""

from __future__ import annotations

from collections.abc import Callable

import pyarrow as pa
import pyarrow.dataset as ds
from datafusion import SessionConfig, SessionContext
from datafusion.catalog import CatalogProvider, SchemaProvider, Table
from datafusion.substrait import Producer
from substrait import algebra_pb2 as stalg
from substrait import plan_pb2 as stp

from drumlin.model import Model
from drumlin.plan import canonical

_CATALOG = "drumlin"

# "namespace.table" -> its Arrow schema, or None if there's no such table
SchemaLookup = Callable[[str], "pa.Schema | None"]


def sql_model(
    name: str,
    sql: str,
    *,
    namespace: str | None = None,
    strip_order: bool = False,
    complete_on: str | None = None,
    history=None,
) -> Model:
    """A model whose query is SQL.

    ``namespace``: where unqualified table names are looked up (default: the
    model's own namespace). ``strip_order``: drop a top-level ORDER BY / LIMIT
    (a materialized table has no order; LIMIT changes what is stored).
    """
    if name.count(".") != 1:
        raise ValueError(f"model name must look like 'namespace.table', got {name!r}")
    return Model(name=name, build=None, complete_on=complete_on, history=history,
                 sql=sql, namespace=namespace or name.split(".")[0], strip_order=strip_order)


def plan_sql(model: Model, lookup: SchemaLookup) -> tuple[stp.Plan, pa.Schema]:
    """The model's Substrait plan, and its output schema as DataFusion sees it."""
    ctx = SessionContext(SessionConfig().with_default_catalog_and_schema(_CATALOG, model.namespace))
    ctx.register_catalog_provider(_CATALOG, _Catalog(lookup, model.namespace))
    frame = ctx.sql(model.sql)
    produced = Producer.to_substrait_plan(frame.optimized_logical_plan(), ctx)
    plan = stp.Plan()
    plan.ParseFromString(produced.encode())
    _qualify_reads(plan, model.namespace)
    if model.strip_order:
        _strip_order(plan)
    return canonical(plan), frame.schema()


def _qualify_reads(plan: stp.Plan, namespace: str) -> None:
    """Read names as drumlin knows tables: ``[namespace, table]``."""
    def visit(msg):
        if isinstance(msg, stalg.ReadRel) and msg.HasField("named_table"):
            names = list(msg.named_table.names)
            if names and names[0] == _CATALOG:
                names = names[1:]
            if len(names) == 1:
                names = [namespace, names[0]]
            del msg.named_table.names[:]
            msg.named_table.names.extend(names)
        for field, value in msg.ListFields():
            if field.message_type is None or (field.is_repeated and field.message_type.GetOptions().map_entry):
                continue
            for item in value if field.is_repeated else [value]:
                visit(item)

    visit(plan)


def _strip_order(plan: stp.Plan) -> None:
    root = plan.relations[0].root
    while root.input.WhichOneof("rel_type") in ("sort", "fetch"):
        inner = getattr(root.input, root.input.WhichOneof("rel_type"))
        if inner.common.HasField("emit"):
            break  # a remapping sort/fetch: leave it
        child = stalg.Rel()
        child.CopyFrom(inner.input)
        root.input.CopyFrom(child)


class _Catalog(CatalogProvider):
    def __init__(self, lookup: SchemaLookup, default: str):
        self.lookup, self.default = lookup, default

    def schema_names(self) -> set[str]:
        return {self.default}

    def schema(self, name: str):
        return _Schema(self.lookup, name)

    def register_schema(self, name, schema):
        raise NotImplementedError

    def deregister_schema(self, name, cascade=True):
        raise NotImplementedError


class _Schema(SchemaProvider):
    def __init__(self, lookup: SchemaLookup, namespace: str):
        self.lookup, self.namespace = lookup, namespace

    def table_names(self) -> set[str]:
        return set()

    def table(self, name: str) -> Table | None:
        schema = self.lookup(f"{self.namespace}.{name}")
        if schema is None:
            return None
        return Table(ds.dataset(schema.empty_table()))

    def table_exist(self, name: str) -> bool:
        return self.lookup(f"{self.namespace}.{name}") is not None

    def register_table(self, name, table):
        raise NotImplementedError

    def deregister_table(self, name, cascade=True):
        raise NotImplementedError

    def owner_name(self) -> str | None:
        return _CATALOG
