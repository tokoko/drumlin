"""Model definitions."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

import substrait.dataframe as sub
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


def model(name: str) -> Callable[[ModelFn], Model]:
    """Declare a model that materializes into the Iceberg table ``name``.

    ::

        @drumlin.model("mart.big_orders")
        def big_orders(table):
            return table("raw.orders").filter(sub.col("amount") > 100.0)
    """
    if name.count(".") != 1:
        raise ValueError(f"model name must look like 'namespace.table', got {name!r}")

    def decorator(fn: ModelFn) -> Model:
        return Model(name=name, build=fn)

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
