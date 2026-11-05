"""Run state, stored on the Iceberg snapshot each run produces.

There is no separate state database. Every snapshot drumlin writes records the
plan fingerprint and the input snapshots it was computed from, so "what was
this data built from" is answered by the table itself, and the state commits
atomically with the data.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation, ancestors_of

FINGERPRINT_KEY = "drumlin.fingerprint"
INPUTS_KEY = "drumlin.inputs"


@dataclass(frozen=True)
class ModelState:
    fingerprint: str
    # input table name -> snapshot id it was read at (None = table was empty)
    inputs: dict[str, int | None]

    def to_properties(self) -> dict[str, str]:
        return {
            FINGERPRINT_KEY: self.fingerprint,
            INPUTS_KEY: json.dumps(self.inputs, sort_keys=True),
        }

    @classmethod
    def from_table(cls, table: Table) -> ModelState | None:
        snapshot = table.current_snapshot()
        if snapshot is None or snapshot.summary is None:
            return None
        props = snapshot.summary.additional_properties
        if FINGERPRINT_KEY not in props:
            return None
        return cls(
            fingerprint=props[FINGERPRINT_KEY],
            inputs=json.loads(props.get(INPUTS_KEY, "{}")),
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
