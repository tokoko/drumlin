"""Run state, stored on the Iceberg snapshot each run produces.

There is no separate state database. Every snapshot drumlin writes records the
plan fingerprint and the input snapshots it was computed from, so "what was
this data built from" is answered by the table itself, and the state commits
atomically with the data.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation, ancestors_of

FINGERPRINT_KEY = "drumlin.fingerprint"
INPUTS_KEY = "drumlin.inputs"
PENDING_KEY = "drumlin.pending"
INPUT_AS_OF_KEY = "drumlin.input-as-of"
AS_OF_KEY = "drumlin.as-of"


@dataclass(frozen=True)
class ModelState:
    fingerprint: str
    # input table name -> snapshot id it was read at (None = table was empty)
    inputs: dict[str, int | None]
    # gated models only: key values held back, and the as-of the output can claim
    gated: bool = False
    pending: frozenset = frozenset()
    as_of: object = None
    # inputs whose open ends were filled: the as-of the fill used (ISO text)
    input_as_of: dict = field(default_factory=dict)

    def to_properties(self) -> dict[str, str]:
        from drumlin.gating import encode, show

        props = {
            FINGERPRINT_KEY: self.fingerprint,
            INPUTS_KEY: json.dumps(self.inputs, sort_keys=True),
        }
        if self.input_as_of:
            props[INPUT_AS_OF_KEY] = json.dumps(self.input_as_of, sort_keys=True)
        if self.gated:
            props[PENDING_KEY] = encode(self.pending)
            # "none" (not absent) so readers don't fall back to an older snapshot's value
            props[AS_OF_KEY] = show(self.as_of) if self.as_of is not None else "none"
        return props

    @classmethod
    def from_table(cls, table: Table) -> ModelState | None:
        snapshot = table.current_snapshot()
        if snapshot is None or snapshot.summary is None:
            return None
        props = snapshot.summary.additional_properties
        if FINGERPRINT_KEY not in props:
            return None
        from drumlin.gating import decode

        return cls(
            fingerprint=props[FINGERPRINT_KEY],
            inputs=json.loads(props.get(INPUTS_KEY, "{}")),
            gated=PENDING_KEY in props,
            pending=frozenset(decode(props[PENDING_KEY])) if PENDING_KEY in props else frozenset(),
            input_as_of=json.loads(props.get(INPUT_AS_OF_KEY, "{}")),
        )


def snapshot_id(table: Table) -> int | None:
    snapshot = table.current_snapshot()
    return snapshot.snapshot_id if snapshot else None


@dataclass(frozen=True)
class InputDiff:
    changed: bool
    detail: str
    # snapshot id the diff was computed up to; reads should pin to this
    current: int | None
    # every data-changing snapshot in the range is an append
    appends_only: bool = False
    # the recorded snapshot is an ancestor of the current one, so the range
    # between them can be inspected
    in_history: bool = True


def diff_input(table: Table, recorded: int | None) -> InputDiff:
    """Has ``table``'s data changed since snapshot ``recorded``?

    Snapshots whose operation is ``replace`` (compaction, file rewrites,
    manifest rewrites) don't change table data by definition, so a history made
    up only of those counts as unchanged. If ``recorded`` isn't an ancestor of
    the current snapshot (rollback, table recreated, history expired), the
    answer is conservatively "changed".
    """
    current = table.current_snapshot()
    current_id = current.snapshot_id if current else None
    if current_id == recorded:
        return InputDiff(False, "", current_id)

    since: list = []
    found = recorded is None
    for snap in ancestors_of(current, table.metadata):
        if snap.snapshot_id == recorded:
            found = True
            break
        since.append(snap)
    if not found:
        return InputDiff(
            True,
            f"snapshot {recorded} is no longer in its history "
            f"(rollback, recreated or expired); now at {current_id}",
            current_id,
            in_history=False,
        )

    data_changes = [s for s in since if _operation(s) != Operation.REPLACE]
    if data_changes:
        ops = ", ".join(sorted({_operation(s).value if _operation(s) else "unknown" for s in data_changes}))
        return InputDiff(
            True,
            f"{len(data_changes)} new snapshot(s) ({ops}), {recorded} -> {current_id}",
            current_id,
            appends_only=all(_operation(s) == Operation.APPEND for s in data_changes),
        )
    return InputDiff(False, f"{len(since)} maintenance snapshot(s) ignored", current_id)


def _operation(snapshot) -> Operation | None:
    return snapshot.summary.operation if snapshot.summary else None
