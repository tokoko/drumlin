"""A project: a set of models plus the catalog they read from and write to."""

from __future__ import annotations

import time
import warnings
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Literal

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.expressions import AlwaysFalse, AlwaysTrue, And, BooleanExpression, In, Not
import substrait.dataframe as sub
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import Table

from drumlin import gating, history, io, open_end
from drumlin.engine import DataFusionEngine, normalize, plain_type
from drumlin.sql import plan_sql
from drumlin.collapse import collapse
from drumlin.writers import IcebergWriter
from drumlin.model import CompiledModel, Model
from drumlin.partitions import (
    Range,
    KeyRegion,
    changed_files,
    files_matching,
    key_region,
    partition_fields_on,
)
from datafusion import col as df_col
from datafusion import lit
from datafusion import functions as df_functions

from drumlin import aggregate
from drumlin.delta import appendable
from drumlin.delta import relabel as relabel_term
from drumlin.delta import terms as delta_terms
from drumlin.content import ContentDiff, content_diff
from drumlin.validity import band_region, overlap_filter
from drumlin.plan import (
    Band,
    fingerprint,
    output_schema,
    partition_keys,
    read_tables,
    row_local,
    output_origins,
    used_columns,
)
from drumlin.state import ModelState, diff_input, snapshot_id
from drumlin.types import arrow_to_named_struct, iceberg_to_named_struct, named_struct_to_arrow


class CompileError(Exception):
    pass


@dataclass(frozen=True)
class PartitionChange:
    """What to recompute: output rows with ``target_column`` in ``region``.

    ``source_columns`` maps each input the key is bound in to its column; those
    inputs are read only where that column is in ``region``, every other input
    is read in full. ``region`` is None in plan() output when it depends on an
    upstream model that hasn't run yet. ``files`` is (input files read, total
    input files), across all inputs.
    """

    target_column: str
    source_columns: dict[str, str]
    region: KeyRegion | None
    files: tuple[int, int] | None = None

    @property
    def source_column(self) -> str:
        """The bound input column, for single-input models."""
        [column] = set(self.source_columns.values())
        return column

    def describe(self) -> str:
        if self.region is None:
            return f"region of {self.target_column} changed upstream (known after it runs)"
        how = "+".join(sorted(self.region.sources)) or "metadata"
        if not self.region.values and not self.region.ranges:
            return (
                f"no value of {self.target_column} is affected (from {how}); "
                "recording the new input state only"
            )
        touched = f", {self.files[0]} of {self.files[1]} file(s)" if self.files else ""
        return f"recomputing {self.target_column} in {self.region.describe()} (from {how}{touched})"


@dataclass
class Action:
    """What run() does (or plan() would do) to one model, and why.

    kind:
        create   target doesn't exist; build it in full
        refresh  recompute in full and overwrite the target
        append   process only rows appended to the input, append the result
        partitions  recompute only the changed partitions, replace them in the target
        aggregate   apply the changed input rows, signed, to the aggregate's stored state
        skip     nothing to do
    """

    model: str
    kind: Literal["create", "refresh", "append", "partitions", "aggregate", "skip"]
    reasons: list[str] = field(default_factory=list)
    # input name -> (from snapshot exclusive, to snapshot inclusive) to read
    inputs: dict[str, tuple[int | None, int | None]] = field(default_factory=dict)
    partitions: PartitionChange | None = None
    # aggregate: changed input -> its ContentDiff, or "appended" (new files' rows)
    signed: dict | None = None
    # gated models, after run(): key values held back, with the reason
    held: dict = field(default_factory=dict)
    # after run(): how long deciding and materializing took
    seconds: float = 0.0
    # after run(), aggregate: (input data files read, files of the inputs in all)
    files_read: tuple[int, int] | None = None

    def __str__(self) -> str:
        why = "; ".join(self.reasons)
        if self.kind == "skip":
            why = f"up to date ({why})" if why else "up to date"
        return f"{self.kind:<10} {self.model:<28} {why}"


class Project:
    def __init__(
        self,
        catalog: Catalog,
        models: Iterable[Model],
        engine=None,
        max_recompute_fraction: float = 0.8,
        content_diff_max_rows: int = 100_000,
        sources: Iterable[gating.Source] = (),
        writer=None,
        native_io: bool = True,
        maintain_aggregates: bool = True,
    ):
        """``max_recompute_fraction``: when the changed region still touches more
        than this fraction of an input's files, recompute in full instead.

        ``content_diff_max_rows``: inputs changed by anything but appends are
        diffed row by row (on the columns the model reads, over only the files
        that changed) when those files hold at most this many rows. 0 disables
        it.

        ``native_io``: let the engine read inputs and write targets itself
        (drumlin.io); tables it can't handle natively fall back to pyiceberg.

        ``writer``: how history targets are written, e.g.
        ``drumlin.SparkWriter.local(catalog)`` for merge-on-read with
        deletion vectors (default: pyiceberg, copy-on-write).

        ``sources``: optional overrides for input tables drumlin doesn't
        build, e.g. ``drumlin.source("raw.customers", as_of=...)``. Usually
        not needed: a table can describe its as-of itself (table property
        ``drumlin.as-of-source``), or its loader can write ``drumlin.as-of``
        into snapshot summaries, as drumlin models do."""
        self.sources = {s.name: s for s in sources}
        # read inputs (and write targets) with the engine itself, where tables allow
        self.native_io = native_io
        self.maintain_aggregates = maintain_aggregates
        # writes history targets; IcebergWriter (pyiceberg, copy-on-write) by default
        self.writer = writer or IcebergWriter()
        self.max_recompute_fraction = max_recompute_fraction
        self.content_diff_max_rows = content_diff_max_rows
        self.catalog = catalog
        self.models = {m.name: m for m in models}
        self.engine = engine or DataFusionEngine()

    # -- compile ---------------------------------------------------------

    def compile(self) -> dict[str, CompiledModel]:
        """Compile every model to a Substrait plan, in dependency order."""
        compiled: dict[str, CompiledModel] = {}
        in_progress: list[str] = []

        def compile_one(name: str) -> CompiledModel:
            if name in compiled:
                return compiled[name]
            if name in in_progress:
                cycle = " -> ".join([*in_progress[in_progress.index(name):], name])
                raise CompileError(f"dependency cycle: {cycle}")
            in_progress.append(name)

            def table(ref: str) -> sub.DataFrame:
                if ref in self.models:
                    schema = compile_one(ref).schema
                else:
                    schema = iceberg_to_named_struct(self._load_source(ref, name).schema())
                return sub.read_named_table(ref.split("."), schema)

            model = self.models[name]
            arrow_schema = None
            if model.sql is not None:
                plan, arrow_schema = plan_sql(model, lambda ref: self._arrow_schema(ref, name, compile_one))
            else:
                plan = model(table)
            inputs = read_tables(plan)
            # The plan is the source of truth for dependencies. Upstream models
            # it reads must be compiled first, even if the resolver wasn't used.
            for dep in inputs:
                if dep in self.models:
                    compile_one(dep)
            in_progress.pop()
            local, why_not = row_local(plan)
            delta_ok, why_not_delta = appendable(plan)
            spec = self.models[name].history
            query_schema = _output_schema(plan, arrow_schema)
            maintained, why_not_maintained = aggregate.maintainable(plan)
            if spec is not None or self.models[name].complete_on is not None:
                maintained, why_not_maintained = None, "it is gated or a history"
            if spec is not None:
                _check_history(name, spec, self.models[name].complete_on, query_schema)
            compiled[name] = CompiledModel(
                name=name,
                plan=plan,
                # how the output is materialized is part of the model's logic
                fingerprint=fingerprint(plan) if spec is None else _combined(fingerprint(plan), str(spec)),
                inputs=inputs,
                # a history table's columns: key, attributes, valid_from, valid_to
                schema=query_schema if spec is None else _history_schema(query_schema, spec),
                row_local=local,
                not_row_local_because=why_not,
                appendable=delta_ok,
                not_appendable_because=why_not_delta,
                partition_keys=partition_keys(plan),
                used_columns=used_columns(plan),
                complete_on=self.models[name].complete_on,
                history=spec,
                query_schema=query_schema if spec is not None else None,
                maintained=maintained,
                not_maintained_because=why_not_maintained,
            )
            self._check_open_ends(compiled[name])
            key = compiled[name].complete_on
            if key is not None and key not in compiled[name].partition_keys:
                raise CompileError(
                    f"model {name!r} is complete_on={key!r}, but {key!r} isn't a key of its output "
                    f"(keys: {', '.join(compiled[name].partition_keys) or 'none'})"
                )
            return compiled[name]

        for name in self.models:
            compile_one(name)
        return compiled

    # -- plan / run ------------------------------------------------------

    def plan(self) -> list[Action]:
        """What `run` would do right now, and why. Changes nothing."""
        compiled = self.compile()
        actions: list[Action] = []
        upstream: dict[str, str] = {}
        for cm in compiled.values():
            action = self._decide(cm, upstream)
            upstream[cm.name] = action.kind
            actions.append(action)
        return actions

    def run(self) -> list[Action]:
        """Bring every model up to date with its plan and its inputs."""
        compiled = self.compile()
        actions: list[Action] = []
        for cm in compiled.values():
            # Upstream models have already been written at this point, so the
            # decision is made from their real new snapshots.
            started = time.perf_counter()
            action = self._decide(cm, upstream={})
            if action.kind != "skip":
                self._materialize(cm, action)
            action.seconds = time.perf_counter() - started
            actions.append(action)
        return actions

    def _decide(self, cm: CompiledModel, upstream: dict[str, str]) -> Action:
        """Decide what to do with one model.

        ``upstream`` holds planned kinds for models that plan() hasn't really
        run; run() passes it empty because upstream writes have happened.
        """
        full = {name: (None, self._current_snapshot(name)) for name in cm.inputs}
        target = self._try_load(cm.name)
        if target is None:
            return Action(cm.name, "create", ["target table does not exist"], full)
        state = ModelState.from_table(target)
        if state is None:
            return Action(cm.name, "refresh", ["target has no drumlin state"], full)

        reasons: list[str] = []
        notes: list[str] = []
        # True while every change seen so far is "rows were appended"
        only_appends = True
        # False once a change rules out anything narrower than a full refresh
        narrowable = True
        # changed inputs -> (recorded snapshot, current snapshot)
        incremental: dict[str, tuple[int | None, int | None]] = {}
        # every input -> (recorded, current); unchanged inputs read as empty deltas
        ranges: dict[str, tuple[int | None, int | None]] = {}
        # changed inputs that were diffed row by row
        content: dict[str, ContentDiff] = {}
        # changed inputs that only had rows appended (and weren't diffed)
        appended: set[str] = set()
        if state.fingerprint != cm.fingerprint:
            reasons.append(f"plan changed ({state.fingerprint} -> {cm.fingerprint})")
            only_appends = narrowable = False

        for name in cm.inputs:
            recorded = state.inputs.get(name)
            planned = upstream.get(name)
            if planned in ("create", "refresh"):
                reasons.append(f"upstream {name} will be rebuilt")
                only_appends = narrowable = False
                continue
            if planned in ("append", "partitions", "aggregate"):
                verb = {"append": "appended to", "partitions": "partially recomputed",
                        "aggregate": "maintained"}[planned]
                reasons.append(f"upstream {name} will be {verb}")
                only_appends = only_appends and planned == "append"
                incremental[name] = ranges[name] = (recorded, None)
                continue
            table = self.catalog.load_table(name)
            diff = diff_input(table, recorded)
            ranges[name] = (recorded, diff.current)
            if diff.changed and not diff.appends_only:
                cd = self._content_diff(cm, name, table, recorded, diff.current)
                if cd is not None and cd.unchanged:
                    notes.append(f"{name}: {diff.detail}; {cd.describe()}")
                    continue
                if cd is not None:
                    # the diff names exactly which rows changed: no history needed
                    reasons.append(f"{name} changed: {diff.detail}; {cd.describe()}")
                    only_appends = False
                    incremental[name] = (recorded, diff.current)
                    content[name] = cd
                    continue
            if diff.changed and diff.appends_only:
                appended.add(name)
            if diff.changed:
                reasons.append(f"{name} changed: {diff.detail}")
                only_appends = only_appends and diff.appends_only
                narrowable = narrowable and diff.in_history
                incremental[name] = (recorded, diff.current)
            elif diff.detail:
                notes.append(f"{name}: {diff.detail}")

        # inputs whose open ends are filled with the as-of: an as-of move changes
        # what the model sees even without new data
        moved: dict[str, KeyRegion] = {}
        ends = self._open_ends(cm)
        for name, (end, inclusive) in ends.items():
            if name in upstream or name not in ranges:
                continue
            table = self.catalog.load_table(name)
            now = self._as_of_at(name, table, ranges[name][1])
            if name not in state.input_as_of:
                reasons.append(f"{name}: open ends of {end} are now filled with the as-of")
                only_appends = narrowable = False
                continue
            before = gating.parse(state.input_as_of[name])
            if now != before:
                reasons.append(f"{name} as-of moved {gating.show(before)} -> {gating.show(now)} "
                               f"(open ends of {end.column} are filled with it)")
                only_appends = False
                incremental[name] = ranges[name]
                if now is None:
                    narrowable = False
                    continue
                kind = table.schema().as_arrow().field(end.column).type
                lo, hi = sorted([open_end.fill_value(before, inclusive, kind), open_end.fill_value(now, inclusive, kind)])
                moved[name] = KeyRegion((), (Range(lo, hi, hi_inclusive=inclusive),), frozenset({"as-of"}))
        for name in state.input_as_of:
            if name not in ends:
                reasons.append(f"{name}: open ends are no longer filled")
                only_appends = narrowable = False

        release: set = set()
        if cm.complete_on is not None and state.pending:
            release = self._releasable(cm, state.pending, ranges)
            if release:
                reasons.append(f"releasing {cm.complete_on} {_values(release)}: inputs now ready")
            if state.pending - release:
                notes.append(f"holding {cm.complete_on} {_values(state.pending - release)}")

        if not reasons:
            return Action(cm.name, "skip", notes)
        # Gated models don't append (rows held back from a delta wouldn't be in
        # later deltas), and history models never write the query's rows as such.
        if only_appends and cm.appendable and cm.recompute_key is None:
            return Action(cm.name, "append", reasons, ranges)
        if not narrowable:
            return Action(cm.name, "refresh", reasons, full)
        signed, why_not_signed = self._signed(cm, target, state, incremental, content, appended, upstream, moved)
        if signed is not None:
            rows = sum(len(d.added) + len(d.removed) for d in signed.values() if isinstance(d, ContentDiff))
            appends = [n for n, d in signed.items() if d == "appended"]
            what = f"{rows} changed row(s)" + (f" and the rows appended to {', '.join(appends)}" if appends else "")
            reasons.append(f"applying {what}, signed, to the aggregate's state")
            return Action(cm.name, "aggregate", reasons, ranges, signed=signed)

        change, why_not = self._changed_partitions(cm, incremental, upstream, ranges, content, release, moved)
        if change is not None:
            reasons.append(change.describe())
            pinned = {n: (None, end) for n, (_, end) in ranges.items()}
            return Action(cm.name, "partitions", reasons, pinned, change)
        if only_appends:
            why_not = f"{cm.not_appendable_because}, and {why_not}"
        if why_not_signed:
            why_not = f"{why_not}; not maintained: {why_not_signed}"
        reasons.append(f"recomputing in full because {why_not}")
        return Action(cm.name, "refresh", reasons, full)

    def _changed_partitions(
        self,
        cm: CompiledModel,
        incremental: dict,
        planned_upstream: dict[str, str],
        ranges: dict,
        content: dict[str, ContentDiff],
        release: set = frozenset(),
        moved: dict | None = None,
    ) -> tuple[PartitionChange | None, str]:
        """The narrowest key region to recompute, or why there is none.

        A key qualifies when it is bound in every *changed* input; unchanged
        inputs it isn't bound in are read in full.
        """
        if cm.history is not None and cm.history.form == "snapshots":
            return None, "a snapshot history is computed in full (a new date can close any key)"
        if not cm.partition_keys:
            return None, "no input column partitions the plan's computation"
        changed = list(incremental)
        usable = {
            out: binding for out, binding in cm.partition_keys.items()
            if all(name in binding for name in changed)
            # gated and history models recompute along their key (pending values
            # and per-key history updates fit in)
            and (cm.recompute_key is None or out == cm.recompute_key)
        }
        if not usable:
            keys = "; ".join(f"{out} (bound in {', '.join(b)})" for out, b in cm.partition_keys.items())
            return None, f"no key is bound in every changed input ({', '.join(changed)}); keys: {keys}"
        tables = {name: self.catalog.load_table(name) for name in cm.inputs}

        if any(name in planned_upstream for name in changed):
            # Only promise a narrow recompute when partition metadata will
            # support it; column stats might narrow it too, but can't be
            # predicted before the upstream model has written its files.
            for out, binding in usable.items():
                if all(
                    isinstance(binding[n], str) and partition_fields_on(tables[n], binding[n])
                    for n in changed
                ):
                    return PartitionChange(out, binding, None), ""
            names = ", ".join(n for n in changed if n in planned_upstream)
            return None, (
                f"{names} isn't partitioned on any key column (column stats may "
                "still narrow this once it has run)"
            )

        files: dict = {}
        for name in changed:
            if name in content:
                continue
            since, until = incremental[name]
            if any(isinstance(b.get(name), Band) for b in usable.values()):
                # range-bound inputs need their changed rows, even after appends
                cd = self._content_diff(cm, name, tables[name], since, until)
                if cd is not None:
                    content[name] = cd
            if name in content:
                continue
            files[name] = changed_files(tables[name], since, until)
            if files[name] is None:
                return None, f"the history of {name} since the last build can't be read"

        best: PartitionChange | None = None
        for out, binding in usable.items():
            regions = [self._region(tables[n], binding[n], content.get(n), files.get(n)) for n in changed]
            for n, region in (moved or {}).items():
                # an as-of move only narrows along the range the filled column bounds
                end = self._open_ends(cm)[n][0]
                regions.append(region if isinstance(binding.get(n), Band) and binding[n].hi == end.column else None)
            if any(r is None for r in regions):
                continue
            if release:
                regions.append(KeyRegion(frozenset(release), (), frozenset({"pending"})))
            region = KeyRegion.union(regions)
            # Cost: files read across all inputs. Inputs the key isn't bound
            # in are read in full.
            touched, total = 0, 0
            for name in cm.inputs:
                row_filter = _input_filter(binding[name], region) if name in binding else AlwaysTrue()
                m, t = files_matching(tables[name], ranges[name][1], row_filter)
                touched, total = touched + m, total + t
            change = PartitionChange(out, binding, region, (touched, total))
            if best is None or touched < best.files[0]:
                best = change
        if best is None:
            keys = ", ".join(usable)
            return None, f"no metadata of {', '.join(changed)} bounds the changed values of: {keys}"
        matching, total = best.files
        if total and matching > self.max_recompute_fraction * total:
            inputs = ", ".join(cm.inputs)
            return None, (
                f"the narrowest changed region ({best.target_column} in "
                f"{best.region.describe()}) still touches {matching} of {total} file(s) of {inputs}"
            )
        return best, ""

    def _materialize(self, cm: CompiledModel, action: Action) -> None:
        pinned = {name: end for name, (_, end) in action.inputs.items()}
        ends = self._open_ends(cm)
        # the result stays in the engine (a DataFrame) unless something needs it
        # in Arrow: history models, or the pyiceberg fallback
        native = self.native_io and cm.history is None
        maintained = cm.maintained is not None and self.maintain_aggregates and action.kind in (
            "create", "refresh", "aggregate")
        if maintained:
            result = self._maintain(cm, action, ends)
        elif action.kind == "append":
            result = self._appended_rows(cm, action, native)
        else:
            inputs: dict = {}
            for name, (_, end) in action.inputs.items():
                table = self.catalog.load_table(name)
                if action.kind == "partitions" and name in action.partitions.source_columns:
                    change = action.partitions
                    inputs[name] = self._input(cm, name, table, end, ends,
                                               binding=change.source_columns[name], region=change.region)
                else:
                    inputs[name] = self._input(cm, name, table, end, ends)
            if native:
                result = _Result(self.engine.frame(cm.plan, inputs)[1])
            else:
                result = _Result(self.engine.execute(cm.plan, inputs))
        if action.kind == "partitions":
            # Inputs the key isn't bound in were read in full, so the result can
            # hold rows outside the region; those must not be written.
            result = result.within(action.partitions.region, action.partitions.target_column)

        target = self._try_load(cm.name)
        if cm.history is not None:
            return self._write_history(cm, action, result.arrow(), target, pinned)
        keep: BooleanExpression | None = None  # target rows to leave untouched
        state = ModelState(fingerprint=cm.fingerprint, inputs=pinned,
                           input_as_of=self._fill_state(cm, pinned, ends))
        if cm.complete_on is not None:
            result, keep, state = self._gate(cm, action, result, target, pinned)
        props = state.to_properties()

        if action.kind == "append":
            return self._write(target, result, None, props)
        if action.kind == "aggregate":  # the whole (small) output, from the state
            return self._write(target, result, AlwaysTrue(), props)
        if action.kind == "partitions":
            replace = action.partitions.region.filter(action.partitions.target_column)
            return self._write(target, result, And(replace, Not(keep)) if keep is not None else replace, props)

        if target is not None and not _same_columns(target, result.schema):
            # An incompatible output schema means the table is dropped and
            # recreated. Breaking-change handling comes later.
            self.catalog.drop_table(cm.name)
            target = None
        if target is None:
            namespace = cm.name.split(".")[0]
            self.catalog.create_namespace_if_not_exists(namespace)
            target = self._create_target(cm, result.schema)
        if target.current_snapshot() is None:
            return self._write(target, result, None, props)
        return self._write(target, result, Not(keep) if keep is not None else AlwaysTrue(), props)

    def _write(self, target: Table, result: "_Result", replace: BooleanExpression | None, props: dict) -> None:
        """Commit ``result`` to ``target``: delete the rows ``replace`` selects
        (if any) and add the result, in one transaction. Native results are
        written as Parquet by the engine and committed with ``add_files``."""
        with warnings.catch_warnings():
            # replacing a region the target has no rows in yet; expected
            warnings.filterwarnings("ignore", "Delete operation did not match any records")
            if result.native:
                files = io.write(result.data, target)
                if files is not None:
                    with target.transaction() as tx:
                        if replace is not None and target.current_snapshot() is not None:
                            tx.delete(replace, snapshot_properties=props)
                        if files:
                            tx.add_files(files, snapshot_properties=props)
                        else:  # nothing to add: an empty commit still records the state
                            tx.append(_empty(target), snapshot_properties=props)
                    return
                result = _Result(result.arrow())  # a spec the engine can't write: pyiceberg
            if replace is None or target.current_snapshot() is None:
                target.append(result.data, snapshot_properties=props)
            else:
                target.overwrite(result.data, overwrite_filter=replace, snapshot_properties=props)

    # -- maintained aggregates -------------------------------------------------

    @staticmethod
    def _state_name(name: str) -> str:
        return f"{name}__drumlin_state"

    def _signed(self, cm, target, state, incremental, content, appended, upstream, moved):
        """Changed inputs as signed rows ({name: ContentDiff or "appended"}),
        if the model's aggregate can absorb them; else (None, why not)."""
        if cm.maintained is None or not self.maintain_aggregates:
            return None, ""
        if moved:
            return None, "open ends moved with the as-of"
        stored = self._try_load(self._state_name(cm.name))
        stored_state = ModelState.from_table(stored) if stored is not None else None
        if stored_state is None or stored_state.fingerprint != cm.fingerprint \
                or stored_state.inputs != state.inputs:
            return None, "its stored state isn't that of the last build"
        signed = {}
        for name in incremental:
            if name in content:
                signed[name] = content[name]
            elif name in appended or upstream.get(name) in ("append", "partitions", "aggregate"):
                # (plan(): an upstream model's write is assumed diffable)
                signed[name] = "appended" if name in appended or upstream.get(name) == "append" else None
            else:
                return None, f"the changed rows of {name} aren't known (too many to diff, or history gone)"
        # Each delta term reads its changed input's rows, and every other read
        # in full: where two joined inputs both changed, that's more than a
        # recompute. (Narrowing those reads by the delta's join keys is next.)
        files = {n: len(self.catalog.load_table(n).inspect.files()) for n in cm.inputs if n not in upstream}
        total = sum(files.values())
        scanned: set[str] = set()
        for term in delta_terms(cm.maintained.inner, set(signed)):
            scanned |= {n for n, which in term.reads.values() if which != "delta"}
        read = sum(files.get(n, 0) for n in scanned)
        if total and read > self.max_recompute_fraction * total:
            return None, (f"its delta terms would read {', '.join(sorted(scanned))} in full "
                          f"({read} of {total} file(s))")
        return signed, ""

    def _maintain(self, cm: CompiledModel, action: Action, ends: dict) -> "_Result":
        """The output of a maintained aggregate: its state brought up to date
        (from all input rows, or from the signed changed rows), stored, and
        finished through the rest of the plan."""
        m = cm.maintained
        ctx = self.engine.session()
        pinned = {name: end for name, (_, end) in action.inputs.items()}
        stored = self._try_load(self._state_name(cm.name))
        frames = []  # (DataFrame of inner rows, sign; 0 = no rows, for the schema only)
        scanned: set[str] = set()
        if action.kind != "aggregate":
            inputs = {n: self._input(cm, n, self.catalog.load_table(n), end, ends)
                      for n, (_, end) in action.inputs.items()}
            frames.append((self.engine.frame(m.inner, inputs, ctx)[1], 1))
        else:
            cache: dict = {}

            def contents(name: str, which: str, sign: int):
                start, end = action.inputs[name]
                table = self.catalog.load_table(name)
                if which != "delta":
                    if which not in cache.setdefault(name, {}):
                        cache[name][which] = self._input(cm, name, table, end if which == "new" else start, ends)
                    return cache[name][which]
                change = action.signed[name]
                if change == "appended":
                    return self._input(cm, name, table, end, ends, delta_from=start) if sign > 0 else _empty(table)
                rows = change.added if sign > 0 else change.removed
                return _rows_table(table, rows)

            def empty(name: str, sign: int) -> bool:
                change = action.signed[name]
                if change == "appended":
                    return sign < 0
                return not (change.added if sign > 0 else change.removed)

            terms = delta_terms(m.inner, set(action.signed))
            for k, term in enumerate(terms):
                delta = next(n for n, which in term.reads.values() if which == "delta")
                for sign in (1, -1):
                    # a term over no rows contributes nothing; it's still built
                    # (lazily, nothing is read) if it's the only one, for the schema
                    last = k == len(terms) - 1 and sign < 0 and not frames
                    if empty(delta, sign) and not last:
                        continue
                    t = relabel_term(term, f"t{k}{'p' if sign > 0 else 'm'}_")
                    inputs = {reg: contents(n, which, sign) for reg, (n, which) in t.reads.items()}
                    frames.append((self.engine.frame(t.plan, inputs, ctx)[1], 0 if empty(delta, sign) else sign))
                    for value in inputs.values():
                        if isinstance(value, io.Scan) and sign != 0 and not empty(delta, sign):
                            scanned.update(value.files)
            diffed = sum(sum(d.files) for d in action.signed.values() if isinstance(d, ContentDiff))
            total = sum(len(self.catalog.load_table(n).inspect.files()) for n in action.inputs)
            action.files_read = (len(scanned) + diffed, total)
        inner_schema = io.schema_of(frames[0][0])
        frames = [(f, sign) for f, sign in frames if sign != 0]
        signed = [frame.with_column("__sign", lit(pa.scalar(sign, pa.int64()))) for frame, sign in frames]
        parts = [aggregate.partial(m, f) for f in signed]
        schema = None
        if action.kind == "aggregate":
            prior = stored.scan().to_arrow()
            schema = prior.schema
            parts.insert(0, ctx.from_arrow(prior))
        new_state = normalize(aggregate.merge(m, parts, schema).to_arrow_table())

        # the state first: if the target's write fails, the state is ahead of
        # it and isn't used (its inputs differ); the next run rebuilds both
        props = ModelState(fingerprint=cm.fingerprint, inputs=pinned).to_properties()
        if stored is not None and not _same_columns(stored, new_state.schema):
            self.catalog.drop_table(self._state_name(cm.name))
            stored = None
        if stored is None:
            self.catalog.create_namespace_if_not_exists(cm.name.split(".")[0])
            stored = self.catalog.create_table(self._state_name(cm.name), schema=new_state.schema)
        if stored.current_snapshot() is None:
            stored.append(new_state, snapshot_properties=props)
        else:
            stored.overwrite(new_state, snapshot_properties=props)

        finished = aggregate.finish(m, ctx.from_arrow(new_state), inner_schema)
        finished_arrow = normalize(finished.to_arrow_table())
        top = m.top(finished_arrow.schema)
        frame = self.engine.frame(top, {aggregate.AGG_TABLE: finished_arrow})[1]
        return _Result(frame) if self.native_io else _Result(normalize(frame.to_arrow_table()))

    # -- history -----------------------------------------------------------

    def _write_history(self, cm: CompiledModel, action: Action, query: pa.Table, target, pinned: dict) -> None:
        """Store the history the query result stands for; rewrite only touched keys."""
        spec = cm.history
        new = collapse(spec, query, cm.query_schema, self.engine)  # in the engine
        if target is not None and not _same_columns(target, new.schema):
            # a history target is a function of its query: rebuild it like any model
            self.catalog.drop_table(cm.name)
            target = None
        old = None
        if target is not None and target.current_snapshot() is not None:
            scan = target.scan()
            if action.kind == "partitions":
                scan = target.scan(row_filter=action.partitions.region.filter(spec.key))
            old = scan.to_arrow()
        keys = history.touched(spec, new, old)  # Arrow join, no Python rows
        action.reasons.append(history.describe(spec, new, keys))
        rows = new.filter(pc.is_in(new.column(spec.key), value_set=keys))
        state = ModelState(fingerprint=cm.fingerprint, inputs=pinned, gated=True,
                           as_of=self._inputs_as_of(cm, pinned),
                           input_as_of=self._fill_state(cm, pinned, self._open_ends(cm)))
        self.writer.write_history(self.catalog, cm.name, spec.key, spec.valid_from, rows,
                                  set(keys.to_pylist()),  # the touched keys only
                                  state.to_properties())

    def _inputs_as_of(self, cm: CompiledModel, pinned: dict):
        """The minimum as-of of all inputs, or None unless every one has one."""
        values = []
        for name in cm.inputs:
            table = self.catalog.load_table(name)
            provider = gating.provider_for(table, pinned.get(name), self.sources.get(name))
            value = provider.read(table, pinned.get(name)) if provider is not None else None
            if value is None:
                return None
            values.append(value)
        return min(values) if values else None

    def _arrow_schema(self, ref: str, referenced_by: str, compile_one) -> pa.Schema | None:
        """What a SQL model sees of ``ref``: a model's output, or a catalog table."""
        if ref in self.models:
            return named_struct_to_arrow(compile_one(ref).schema)
        table = self._try_load(ref)
        if table is None:
            return None
        return normalize(table.schema().as_arrow().empty_table()).schema

    # -- open ends ---------------------------------------------------------

    def _open_ends(self, cm: CompiledModel) -> dict:
        """Inputs whose open ends are filled: name -> (OpenEnd, inclusive).
        ``inclusive`` follows the model's band join on that column (exclusive
        if the plan doesn't use it as a range's upper bound)."""
        out = {}
        for name in cm.inputs:
            table = self._try_load(name)
            if table is None:
                continue
            end = open_end.declared(table, self.sources.get(name))
            if end is None:
                continue
            inclusive = any(
                isinstance(b.get(name), Band) and b[name].hi == end.column and b[name].hi_inclusive
                for b in cm.partition_keys.values()
            )
            out[name] = (end, inclusive)
        return out

    def _as_of_at(self, name: str, table: Table, snapshot_id: int | None):
        provider = gating.provider_for(table, snapshot_id, self.sources.get(name))
        return provider.read(table, snapshot_id) if provider is not None else None

    def _input(self, cm: CompiledModel, name: str, table: Table, snapshot_id: int | None, ends: dict, *,
               binding=None, region: KeyRegion | None = None, delta_from: int | None = "none"):
        """What the engine reads for input ``name`` at ``snapshot_id``: a
        native ``io.Scan`` when the table allows it, else an Arrow table read
        by pyiceberg. ``region`` restricts it to rows that can contribute to
        that region (``binding``: the column or Band the input is bound by);
        ``delta_from`` reads only rows appended after that snapshot."""
        delta = delta_from != "none"
        if snapshot_id is None:
            return _empty(table)
        fill = self._fill_spec(cm, name, table, snapshot_id, ends)
        row_filter = _input_filter(binding, region) if region is not None else None
        if self.native_io:
            tasks = None
            if delta:
                tasks = table.incremental_append_scan(
                    from_snapshot_id_exclusive=delta_from, to_snapshot_id_inclusive=snapshot_id).plan_files()
            scan = io.plan_scan(table, snapshot_id, row_filter, tasks=tasks)
            if scan is not None:
                if region is not None:
                    schema = scan.schema
                    scan.where = (lambda: io.overlap_expr(binding, region, schema)) if isinstance(binding, Band) \
                        else (lambda: io.region_expr(region, binding, schema.field(binding).type))
                scan.fill = fill
                return scan
        if delta:
            data = table.incremental_append_scan(
                from_snapshot_id_exclusive=delta_from, to_snapshot_id_inclusive=snapshot_id).to_arrow()
        elif row_filter is not None:
            data = table.scan(snapshot_id=snapshot_id, row_filter=row_filter).to_arrow()
        else:
            data = table.scan(snapshot_id=snapshot_id).to_arrow()
        data = _as_current_schema(table, data, snapshot_id)
        if fill is not None:
            column, value, sentinel = fill
            data = open_end.fill(data, open_end.OpenEnd(column, sentinel), value)
        return data

    def _fill_spec(self, cm: CompiledModel, name: str, table: Table, snapshot_id: int | None, ends: dict):
        """(column, fill value, sentinel) for ``name``'s open ends at
        ``snapshot_id``, or None if it isn't filled."""
        if name not in ends or snapshot_id is None:
            return None
        end, inclusive = ends[name]
        as_of = self._as_of_at(name, table, snapshot_id)
        if as_of is None:
            raise open_end.OpenEndError(
                f"{name}: open ends of {end.column} are filled with the as-of, but none is known "
                "(give it drumlin.as-of-source or drumlin.as-of)"
            )
        kind = normalize(table.schema().as_arrow().empty_table()).schema.field(end.column).type
        return end.column, open_end.fill_value(as_of, inclusive, kind), end.sentinel

    def _filler(self, cm: CompiledModel, name: str, table: Table, snapshot_id: int | None, ends: dict):
        """A function filling ``name``'s open ends (in an Arrow table) with its
        as-of at ``snapshot_id``."""
        spec = self._fill_spec(cm, name, table, snapshot_id, ends)
        if spec is None:
            return lambda data: data
        column, value, sentinel = spec

        def apply(data: pa.Table) -> pa.Table:
            if data.schema.get_field_index(column) < 0:
                return data
            return open_end.fill(data, open_end.OpenEnd(column, sentinel), value)

        return apply

    def _fill_state(self, cm: CompiledModel, pinned: dict, ends: dict) -> dict:
        state = {}
        for name in ends:
            if pinned.get(name) is None:
                continue
            as_of = self._as_of_at(name, self.catalog.load_table(name), pinned[name])
            if as_of is not None:
                state[name] = gating.show(as_of)
        return state

    def _check_open_ends(self, cm: CompiledModel) -> None:
        """A filled column must not reach the output: its value moves with the as-of."""
        ends = self._open_ends(cm)
        if not ends:
            return
        origins = output_origins(cm.plan)
        if origins is None:
            raise CompileError(
                f"model {cm.name!r} reads filled open ends ({', '.join(ends)}) but its plan can't be "
                "analyzed to check they don't reach the output"
            )
        for name, (end, _) in ends.items():
            for i, origin in enumerate(origins):
                if (name, end.column) in origin:
                    raise CompileError(
                        f"model {cm.name!r} outputs {name}.{end.column} (as {cm.schema.names[i]!r}), whose "
                        "open ends are filled with the as-of: it would change every day. Output the as-of "
                        "or a flag instead."
                    )

    # -- gating ----------------------------------------------------------

    def _rules(self, cm: CompiledModel, snapshots: dict) -> tuple[list[gating.Rule], list[str], dict]:
        """Readiness rules per input, at the given snapshots; plus the inputs
        that can't gate (no information) and the loaded tables."""
        binding = cm.partition_keys.get(cm.complete_on, {})
        rules, ungated, tables = [], [], {}
        for name in cm.inputs:
            table = tables[name] = self.catalog.load_table(name)
            snapshot = snapshots.get(name)
            provider = gating.provider_for(table, snapshot, self.sources.get(name))
            if provider is not None:
                rules.append(gating.Rule(name, "as_of", as_of=provider.read(table, snapshot)))
            elif isinstance(binding.get(name), str):
                rules.append(gating.Rule(name, "has_data", column=binding[name], snapshot=snapshot))
            else:
                ungated.append(name)
        return rules, ungated, tables

    def _releasable(self, cm: CompiledModel, pending: frozenset, ranges: dict) -> set:
        rules, _, tables = self._rules(cm, {n: current for n, (_, current) in ranges.items()})
        released, _ = gating.ready(rules, set(pending), tables)
        return released

    def _gate(self, cm: CompiledModel, action: Action, result: "_Result", target, pinned: dict):
        """Hold back result rows for key values some input isn't ready for."""
        key = cm.complete_on
        rules, ungated, tables = self._rules(cm, pinned)
        computed = result.values(key)  # distinct values only
        # values pending from earlier runs that this run didn't recompute
        old = ModelState.from_table(target) if target is not None else None
        kept = set()
        if old is not None and action.kind == "partitions":
            kept = {p for p in old.pending if not action.partitions.region.contains(p)}
        _, held = gating.ready(rules, computed | kept, tables)
        pending = frozenset(held)

        keep = None
        withheld = set(held) & computed
        if withheld:
            result = result.without(key, withheld)
        if held:
            keep = In(key, set(held))  # previously published rows stay as they were
            by_reason: dict[str, list] = {}
            for value, reason in held.items():
                by_reason.setdefault(reason, []).append(value)
            for reason, values in by_reason.items():
                action.reasons.append(f"holding {key} {_values(values)}: {reason}")
        action.held = dict(held)
        state = ModelState(
            fingerprint=cm.fingerprint,
            inputs=pinned,
            gated=True,
            pending=pending,
            as_of=gating.propagated(rules, ungated, pending),
            input_as_of=self._fill_state(cm, pinned, self._open_ends(cm)),
        )
        return result, keep, state

    @staticmethod
    def _region(table: Table, binding, diff: ContentDiff | None, files) -> KeyRegion | None:
        """The changed region of one input on the column (or range) it is bound by."""
        if isinstance(binding, Band):
            return band_region(diff, binding) if diff is not None else None
        if diff is not None:
            return KeyRegion(frozenset(diff.values(binding)), (), frozenset({"diff"}))
        return key_region(table, binding, files)

    def _appended_rows(self, cm: CompiledModel, action: Action, native: bool) -> "_Result":
        """New output rows for appended inputs, by the delta rule (drumlin.delta)."""
        changed = {n for n, (start, end) in action.inputs.items() if start != end}
        cache: dict[tuple[str, str], pa.Table] = {}
        ends = self._open_ends(cm)

        def contents(name: str, which: str):
            if (name, which) not in cache:
                table = self.catalog.load_table(name)
                start, end = action.inputs[name]
                if which == "delta":
                    cache[(name, which)] = self._input(cm, name, table, end, ends, delta_from=start)
                else:
                    cache[(name, which)] = self._input(cm, name, table, end if which == "new" else start, ends)
            return cache[(name, which)]

        terms = delta_terms(cm.plan, changed)
        if not terms:
            # nothing appended anywhere: commit an empty append to advance the state
            return _Result(_empty(self.catalog.load_table(cm.name)))
        if native:  # every term in one session, unioned
            ctx, frames = self.engine.session(), []
            for k, term in enumerate(terms):
                term = relabel_term(term, f"t{k}_")
                inputs = {reg: contents(t, which) for reg, (t, which) in term.reads.items()}
                frames.append(self.engine.frame(term.plan, inputs, ctx)[1])
            frame = frames[0]
            for f in frames[1:]:
                frame = frame.union(f)
            return _Result(frame)
        results = [
            self.engine.execute(term.plan, {reg: contents(t, which) for reg, (t, which) in term.reads.items()})
            for term in terms
        ]
        return _Result(pa.concat_tables(results, promote_options="permissive"))

    def _content_diff(
        self, cm: CompiledModel, name: str, table: Table, old: int | None, new: int | None
    ) -> ContentDiff | None:
        """Row-level diff of the files that changed, on the columns ``cm`` reads."""
        if self.content_diff_max_rows <= 0:
            return None
        columns = cm.used_columns.get(name)
        if columns is None:
            columns = table.schema().column_names
        ends = self._open_ends(cm)
        fills = (self._filler(cm, name, table, old, ends), self._filler(cm, name, table, new, ends))
        return content_diff(table, list(columns), old, new, self.content_diff_max_rows, fills)

    def _create_target(self, cm: CompiledModel, schema: pa.Schema) -> Table:
        """Create the target, partitioned like its input on every key column.

        Each partition field of the input whose source column is a partition
        key is mirrored onto the matching output column, with the same
        transform. That keeps the next model downstream able to recompute
        regions from partition metadata instead of falling back to stats.
        """
        target = self.catalog.create_table(cm.name, schema=schema)
        mirrored: dict = {}
        for out, binding in cm.partition_keys.items():
            for name, column in binding.items():
                if not isinstance(column, str):
                    continue  # range bindings don't map to a partition of the target
                source = self._try_load(name)
                for pf in partition_fields_on(source, column) if source is not None else []:
                    mirrored[(out, str(pf.transform))] = (out, pf.transform)
        mirrored = list(mirrored.values())
        if mirrored:
            with target.update_spec() as spec:
                for out, transform in mirrored:
                    spec.add_field(out, transform)
        return target

    # -- helpers ---------------------------------------------------------

    def _try_load(self, name: str) -> Table | None:
        try:
            return self.catalog.load_table(name)
        except NoSuchTableError:
            return None

    def _current_snapshot(self, name: str) -> int | None:
        table = self._try_load(name)
        return snapshot_id(table) if table is not None else None

    def _load_source(self, name: str, referenced_by: str) -> Table:
        table = self._try_load(name)
        if table is None:
            raise CompileError(
                f"model {referenced_by!r} reads {name!r}, which is neither a model "
                "nor an existing table in the catalog"
            )
        return table


def _output_schema(plan, arrow_schema: pa.Schema | None):
    """The plan's output schema. For SQL models, the Arrow schema DataFusion
    planned is authoritative: substrait-python can't infer types of functions
    it doesn't know, and may return an empty type instead of failing (which
    later crashes plan building on it)."""
    if arrow_schema is not None:
        return arrow_to_named_struct(arrow_schema)
    return output_schema(plan)


def _combined(*parts: str) -> str:
    import hashlib

    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:16]


def _history_schema(query, spec):
    """The history table's schema: key, attributes, valid_from, valid_to (the
    time type of the date / valid_from column, nullable)."""
    from substrait import type_pb2 as stt

    names = list(query.names)
    time = spec.date if spec.form == "snapshots" else spec.valid_from
    columns = [spec.key] + history.attribute_columns(spec, names)
    out = stt.NamedStruct()
    out.struct.nullability = query.struct.nullability
    for column in columns:
        out.names.append(column)
        out.struct.types.append(query.struct.types[names.index(column)])
    for column in (spec.valid_from, spec.valid_to):
        t = stt.Type()
        t.CopyFrom(query.struct.types[names.index(time)])
        getattr(t, t.WhichOneof("kind")).nullability = stt.Type.NULLABILITY_NULLABLE
        out.names.append(column)
        out.struct.types.append(t)
    return out


def _check_history(model: str, spec, complete_on: str | None, query) -> None:
    names = list(query.names)
    problems = []
    if complete_on is not None:
        problems.append("history= can't be combined with complete_on= yet")
    for column in spec.input_columns():
        if column not in names:
            problems.append(f"column {column!r} isn't an output column")
    if spec.form == "snapshots":
        for column in (spec.valid_from, spec.valid_to):
            if column in names:
                problems.append(f"{column!r} is already an output column (drumlin adds it)")
    attrs = history.attribute_columns(spec, names)
    for column in spec.track or ():
        if column not in attrs:
            problems.append(f"tracked column {column!r} isn't an attribute column")
    if problems:
        raise CompileError(f"model {model!r}: " + "; ".join(problems))


def _values(values) -> str:
    shown = sorted(values, key=lambda v: (v is None, str(v)))
    text = ", ".join(gating.show(v) for v in shown[:5])
    return text + (f", +{len(shown) - 5} more" if len(shown) > 5 else "")


def _input_filter(binding, region: KeyRegion):
    """Rows of an input that can contribute to output rows in ``region``."""
    if isinstance(binding, Band):
        return overlap_filter(binding, region)
    return region.filter(binding)


class _Result:
    """A model's computed rows: a DataFusion DataFrame not yet executed
    (native) or an Arrow table."""

    def __init__(self, data):
        self.data = data

    @property
    def native(self) -> bool:
        return not isinstance(self.data, pa.Table)

    @property
    def schema(self) -> pa.Schema:
        return io.schema_of(self.data) if self.native else self.data.schema

    def arrow(self) -> pa.Table:
        return normalize(self.data.to_arrow_table()) if self.native else self.data

    def within(self, region: KeyRegion, column: str) -> "_Result":
        if self.native:
            return _Result(self.data.filter(io.region_expr(region, column, self.schema.field(column).type)))
        return _Result(self.data.filter(region.arrow_filter(column)))

    def values(self, column: str) -> set:
        if self.native:
            distinct = self.data.select(df_col(column)).distinct().to_arrow_table()
            return set(pc.unique(distinct.column(0)).to_pylist())
        return set(pc.unique(self.data.column(column)).to_pylist())

    def without(self, column: str, values: set) -> "_Result":
        if self.native:
            kind = self.schema.field(column).type
            return _Result(self.data.filter(~df_functions.in_list(
                df_col(column), [io.literal(v, kind) for v in values])))
        return _Result(self.data.filter(~pc.field(column).isin(list(values))))


def _as_current_schema(table: Table, data: pa.Table, snapshot_id: int | None) -> pa.Table:
    """``data`` read at an older snapshot, in the table's current schema.

    pyiceberg reads a snapshot in the schema it was written with, but plans
    are compiled against the current one. Columns are matched by field id
    (renames), added columns are NULL for old data, promoted types are cast."""
    snapshot = table.metadata.snapshot_by_id(snapshot_id) if snapshot_id is not None else None
    current = table.schema()
    if snapshot is None or snapshot.schema_id is None or snapshot.schema_id == current.schema_id:
        return data
    old = table.schemas()[snapshot.schema_id]
    target = normalize(current.as_arrow().empty_table()).schema
    columns = []
    for field, arrow_field in zip(current.fields, target):
        try:
            name = old.find_column_name(field.field_id)
        except ValueError:
            name = None
        if name is not None and name in data.column_names:
            columns.append(data.column(name).cast(arrow_field.type))
        else:
            columns.append(pa.nulls(data.num_rows, arrow_field.type))
    return pa.Table.from_arrays(columns, schema=target)


def _rows_table(table: Table, rows) -> pa.Table:
    """Diffed rows (dicts of the columns a model uses) as a table in
    ``table``'s schema; columns the model doesn't use are NULL."""
    schema = normalize(table.schema().as_arrow().empty_table()).schema
    if not rows:
        return schema.empty_table()
    present = set(rows[0])
    return pa.Table.from_arrays(
        [pa.array([r[f.name] for r in rows], f.type) if f.name in present else pa.nulls(len(rows), f.type)
         for f in schema],
        schema=schema,
    )


def _empty(table: Table) -> pa.Table:
    return table.schema().as_arrow().empty_table()


def _same_columns(table: Table, schema: pa.Schema) -> bool:
    existing = [(f.name, plain_type(f.type)) for f in table.schema().as_arrow()]
    incoming = [(f.name, plain_type(f.type)) for f in schema]
    return existing == incoming
