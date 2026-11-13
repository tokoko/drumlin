import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

ORDERS_SCHEMA = pa.schema(
    [("id", pa.int64()), ("country", pa.string()), ("amount", pa.float64())]
)


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog(
        "test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}"
    )
    cat.create_namespace("raw")
    orders = cat.create_table("raw.orders", schema=ORDERS_SCHEMA)
    orders.append(
        pa.table(
            {"id": [1, 2, 3], "country": ["GE", "US", "GE"], "amount": [50.0, 250.0, 400.0]},
            schema=ORDERS_SCHEMA,
        )
    )
    return cat


def append_orders(catalog, rows):
    catalog.load_table("raw.orders").append(pa.Table.from_pylist(rows, schema=ORDERS_SCHEMA))


def compact(table):
    """Rewrite all data files into one, committing a `replace` snapshot.

    pyiceberg has no compaction of its own (Spark etc. do this in practice),
    so this uses its internal snapshot producer to make one the way they would.
    """
    import uuid
    from unittest import mock

    from pyiceberg.io.pyarrow import _dataframe_to_data_files
    from pyiceberg.table.snapshots import Operation, Summary
    from pyiceberg.table.update import snapshot as snapshot_module
    from pyiceberg.table.update.snapshot import _OverwriteFiles

    # pyiceberg refuses to compute totals for `replace` summaries; compute them
    # as for an overwrite (same file accounting) and relabel the result.
    original = snapshot_module.update_snapshot_summaries

    def summaries(summary, previous_summary=None):
        if summary.operation != Operation.REPLACE:
            return original(summary, previous_summary)
        as_overwrite = Summary(Operation.OVERWRITE, **summary.additional_properties)
        totals = original(as_overwrite, previous_summary)
        return Summary(Operation.REPLACE, **totals.additional_properties)

    old_files = [task.file for task in table.scan().plan_files()]
    data = table.scan().to_arrow()
    with mock.patch.object(snapshot_module, "update_snapshot_summaries", summaries), \
            table.transaction() as tx:
        producer = _OverwriteFiles(
            operation=Operation.REPLACE, transaction=tx, io=table.io, branch="main"
        )
        for f in old_files:
            producer.delete_data_file(f)
        for f in _dataframe_to_data_files(
            table_metadata=tx.table_metadata, df=data, io=table.io, write_uuid=uuid.uuid4()
        ):
            producer.append_data_file(f)
        producer.commit()
    return table.refresh()


# Test-suite switches (Project's own defaults are native I/O, signed deltas on):
#
# DRUMLIN_TEST_IO=arrow     run everything on the pyiceberg/Arrow I/O path.
# DRUMLIN_TEST_SIGNED=verify
#     maintain aggregates by signed deltas (drumlin.aggregate) in every test,
#     and check each maintained output against a recompute from scratch. Kind
#     assertions written for the partition machinery fail in this mode; a
#     wrong result fails with "signed deltas diverged".
# Otherwise tests run with maintain_aggregates=False, so the partition
# machinery stays covered; tests/test_signed.py turns it on explicitly.
import os as _os

import drumlin as _drumlin

_IO = _os.environ.get("DRUMLIN_TEST_IO")
_SIGNED = _os.environ.get("DRUMLIN_TEST_SIGNED")
_original_init = _drumlin.Project.__init__


def _test_init(self, *args, native_io=_IO != "arrow", maintain_aggregates=bool(_SIGNED), **kwargs):
    _original_init(self, *args, native_io=native_io, maintain_aggregates=maintain_aggregates, **kwargs)


_drumlin.Project.__init__ = _test_init

if _SIGNED == "verify":
    from collections import Counter as _Counter

    _original_materialize = _drumlin.Project._materialize
    _VERIFIED: list = []

    def pytest_terminal_summary(terminalreporter):
        terminalreporter.write_line(f"signed-delta runs verified against a recompute: {len(_VERIFIED)}")

    def _rounded(rows):
        def value(v):
            return float(f"{v:.10g}") if isinstance(v, float) else v
        return _Counter(tuple(value(v) for v in r.values()) for r in rows)

    def _verified_materialize(self, cm, action):
        _original_materialize(self, cm, action)
        if action.kind != "aggregate":
            return
        ends = self._open_ends(cm)  # read as drumlin reads: open ends filled
        inputs = {n: self._input(cm, n, self.catalog.load_table(n), end, ends)
                  for n, (_, end) in action.inputs.items()}
        expected = _rounded(self.engine.execute(cm.plan, inputs).to_pylist())
        got = _rounded(self.catalog.load_table(cm.name).scan().to_arrow().to_pylist())
        _VERIFIED.append(cm.name)
        assert got == expected, f"signed deltas diverged for {cm.name}: {got - expected} vs {expected - got}"

    _drumlin.Project._materialize = _verified_materialize
