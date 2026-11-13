"""Model definitions."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

import substrait.dataframe as sub

from drumlin.history import Spec as SCD2
from substrait import plan_pb2 as stp
from substrait import type_pb2 as stt

# A model receives a resolver that turns a table name into a substrait
# DataFrame reading that table. The resolver only supplies the schema; the
# model's dependencies come from the ReadRels in the compiled plan.
TableResolver = Callable[[str], sub.DataFrame]
ModelFn = Callable[[TableResolver], "sub.DataFrame | stp.Plan"]


@dataclass(frozen=True)
class Model:
    name: str
    build: ModelFn
    # output key whose values are only written once every input feeding them
    # is ready (see drumlin.gating)
    complete_on: str | None = None
    # materialize the current state as type-2 history (see drumlin.history)
    history: "SCD2 | None" = None
    # SQL models (drumlin.sql_model): the query, where bare names resolve,
    # and whether a top-level ORDER BY / LIMIT is dropped
    sql: str | None = None
    namespace: str | None = None
    strip_order: bool = False

    def __call__(self, table: TableResolver) -> stp.Plan:
        result = self.build(table)
        if isinstance(result, sub.DataFrame):
            return result.to_plan()
        if isinstance(result, stp.Plan):
            return result
        raise TypeError(
            f"model {self.name!r} must return a substrait DataFrame or Plan, "
            f"got {type(result).__name__}"
        )


def model(
    name: str, *, complete_on: str | None = None, history: "SCD2 | None" = None
) -> Callable[[ModelFn], Model]:
    """Declare a model that materializes into the Iceberg table ``name``.

    ::

        @drumlin.model("mart.big_orders")
        def big_orders(table):
            return table("raw.orders").filter(sub.col("amount") > 100.0)

    ``complete_on``: an output key (typically a day). Rows for a value of it
    are held back until every input feeding that value is ready for it.

    ``history``: ``drumlin.scd2.snapshots(...)`` or ``drumlin.scd2.intervals(...)``.
    The query returns a history; drumlin stores it type-2 style.
    """
    if name.count(".") != 1:
        raise ValueError(f"model name must look like 'namespace.table', got {name!r}")

    def decorator(fn: ModelFn) -> Model:
        return Model(name=name, build=fn, complete_on=complete_on, history=history)

    return decorator


@dataclass(frozen=True)
class CompiledModel:
    name: str
    plan: stp.Plan
    fingerprint: str
    inputs: list[str]
    schema: stt.NamedStruct
    # f(old ∪ new) = f(old) ∪ f(new): appended input rows can be processed alone
    row_local: bool = False
    # why the plan isn't row-local, when it isn't
    not_row_local_because: str = ""
    # appends to the inputs can be applied as appends by the delta rule
    # (row-local plans, plus inner/cross joins); see drumlin.delta
    appendable: bool = False
    not_appendable_because: str = ""
    # output column -> {input table: column it is bound to}; see plan.partition_keys
    partition_keys: dict[str, dict[str, str]] = field(default_factory=dict)
    # input table -> columns the result can depend on (None = all)
    used_columns: dict[str, set[str] | None] = field(default_factory=dict)
    complete_on: str | None = None
    history: "SCD2 | None" = None
    # history models: the query's own output schema (``schema`` is the target's)
    query_schema: stt.NamedStruct | None = None
    # an aggregate maintained by signed deltas (drumlin.aggregate), if it is one
    maintained: "Maintained | None" = None
    not_maintained_because: str = ""

    @property
    def recompute_key(self) -> str | None:
        """The key partial recomputes must run along, if the model has one."""
        return self.complete_on or (self.history.key if self.history else None)
