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
