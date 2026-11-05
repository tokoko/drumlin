"""Type-2 dimensions written by Spark with merge-on-read (format v3, deletion vectors).

pyiceberg can't write v3 tables, so Spark writes the dimension, through an
Iceberg JDBC catalog on the same SQLite file pyiceberg uses. Skipped when
pyspark isn't installed (`uv sync --group spark`) or Spark can't start.
"""

import datetime as dt

import pyarrow as pa
import pytest

pyspark = pytest.importorskip("pyspark")

import drumlin  # noqa: E402
from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402
from test_type2 import (  # noqa: E402
    D, ORDERS, daily_by_segment, from_scratch, orders_with_segment, rows_of,
)

PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.11.0,org.xerial:sqlite-jdbc:3.46.1.3"
HISTORY = "local.raw.customers_history"


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    return tmp_path_factory.mktemp("mor")


@pytest.fixture(scope="module")
def spark(warehouse):
    from pyspark.sql import SparkSession

    SqlCatalog("local", uri=f"sqlite:///{warehouse}/c.db", warehouse=f"file://{warehouse}")  # creates the tables
    try:
        session = (
            SparkSession.builder.master("local[1]").appName("drumlin-tests")
            .config("spark.jars.packages", PACKAGES)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "jdbc")
            .config("spark.sql.catalog.local.uri", f"jdbc:sqlite:{warehouse}/c.db")
            .config("spark.sql.catalog.local.jdbc.schema-version", "V0")
            .config("spark.sql.catalog.local.warehouse", f"file:{warehouse}")
            .config("spark.sql.catalog.local.cache-enabled", "false")  # pyiceberg commits too
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as e:  # no JVM, no network for the jars, ...
        pytest.skip(f"Spark unavailable: {e}")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def catalog(spark, warehouse):
    cat = SqlCatalog("local", uri=f"sqlite:///{warehouse}/c.db", warehouse=f"file://{warehouse}")
    for ns in ("raw", "mart"):
        if (ns,) in cat.list_namespaces():
            for ident in cat.list_tables(ns):
                cat.drop_table(ident)
        else:
            cat.create_namespace(ns)
    orders = cat.create_table("raw.orders", schema=ORDERS)
    with orders.update_spec() as spec:
        spec.add_identity("day")
    orders.append(pa.Table.from_pylist([
        {"id": 100 * c + i, "day": d, "cid": c, "amount": float(c)}
        for c in range(1, 9) for i, d in enumerate(D)
    ], schema=ORDERS))
    spark.sql(f"""CREATE TABLE {HISTORY} (
        customer_id BIGINT, segment STRING, address STRING, valid_from DATE, valid_to DATE
      ) USING iceberg TBLPROPERTIES (
        'format-version'='3', 'write.delete.mode'='merge-on-read',
        'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')""")
    for block in range(4):  # 4 data files, 2 customers each
        values = ", ".join(
            f"({c}, '{'smb' if c % 2 else 'ent'}', 'street {c}', DATE'{D[0]}', NULL)"
            for c in (2 * block + 1, 2 * block + 2)
        )
        spark.sql(f"INSERT INTO {HISTORY} VALUES {values}")
    return cat


def change_segment(spark, customer, on: dt.date, segment):
    """An SCD2 step: close the open row (MERGE, merge-on-read), add the new version."""
    spark.sql(f"""MERGE INTO {HISTORY} t
        USING (SELECT {customer} AS customer_id) s
        ON t.customer_id = s.customer_id AND t.valid_to IS NULL
        WHEN MATCHED THEN UPDATE SET valid_to = DATE'{on}'""")
    spark.sql(f"""INSERT INTO {HISTORY}
        SELECT customer_id, '{segment}', address, DATE'{on}', NULL FROM {HISTORY}
        WHERE customer_id = {customer} AND valid_to = DATE'{on}'""")


def run(catalog, *models, **kw):
    actions = drumlin.Project(catalog, models, **kw).run()
    for m in models:
        assert rows_of(catalog.load_table(m.name).scan().to_arrow()) == from_scratch(catalog, m), m.name
    return actions


def test_dimension_really_uses_deletion_vectors(spark, catalog):
    change_segment(spark, 3, D[5], "gov")
    history = catalog.load_table("raw.customers_history")
    assert history.metadata.format_version == 3
    formats = {d.file_format.value for t in history.scan().plan_files() for d in t.delete_files}
    assert formats == {"PUFFIN"}


def test_segment_change_via_merge(spark, catalog):
    run(catalog, orders_with_segment, daily_by_segment)
    change_segment(spark, 3, D[5], "gov")

    actions = run(catalog, orders_with_segment, daily_by_segment)
    assert [a.kind for a in actions] == ["partitions", "partitions"]
    for a in actions:
        assert a.partitions.region.describe() == ">= 2026-01-06"
    # the deletion vector names the closed row; only its data file and the
    # two new files are read, no file was rewritten
    assert "1 row(s) removed, 2 added" in actions[0].reasons[0]
    assert "3 changed file(s) read" in actions[0].reasons[0]


def test_in_place_update_of_an_unread_column(spark, catalog):
    run(catalog, daily_by_segment)
    spark.sql(f"UPDATE {HISTORY} SET address = 'moved' WHERE customer_id = 4")
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "skip"
    assert "content unchanged" in action.reasons[0]


def test_retroactive_correction_via_merge(spark, catalog):
    run(catalog, daily_by_segment)
    # customer 6 was really 'gov' on Jan 3-4: split its open row in three
    spark.sql(f"DELETE FROM {HISTORY} WHERE customer_id = 6")
    spark.sql(f"""INSERT INTO {HISTORY} VALUES
        (6, 'ent', 'street 6', DATE'{D[0]}', DATE'{D[2]}'),
        (6, 'gov', 'street 6', DATE'{D[2]}', DATE'{D[4]}'),
        (6, 'ent', 'street 6', DATE'{D[4]}', NULL)""")
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "partitions"
    assert action.partitions.region.describe() == "[2026-01-03, 2026-01-05)"


def test_compaction_is_maintenance(spark, catalog):
    run(catalog, daily_by_segment)
    change_segment(spark, 2, D[3], "gov")
    run(catalog, daily_by_segment)
    spark.sql("CALL local.system.rewrite_data_files(table => 'raw.customers_history', options => map('rewrite-all', 'true'))")
    history = catalog.load_table("raw.customers_history")
    assert history.current_snapshot().summary.operation.value == "replace"
    assert not any(t.delete_files for t in history.scan().plan_files())  # deletes applied
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "skip"
    assert "maintenance snapshot(s) ignored" in action.reasons[0]


def test_several_merges_between_runs(spark, catalog):
    run(catalog, orders_with_segment)
    change_segment(spark, 1, D[2], "gov")
    change_segment(spark, 1, D[6], "edu")
    change_segment(spark, 8, D[4], "gov")
    # >= Jan 3 is 6 of 8 days: over the default cost limit, so lift it to see the region
    [action] = run(catalog, orders_with_segment, max_recompute_fraction=1.0)
    assert action.kind == "partitions"
    assert action.partitions.region.describe() == ">= 2026-01-03"


def test_snapshot_rollback_and_refill_with_deletion_vectors(spark, catalog):
    good = catalog.load_table("raw.customers_history").current_snapshot().snapshot_id
    run(catalog, daily_by_segment)
    change_segment(spark, 3, D[4], "wrong")
    run(catalog, daily_by_segment)
    spark.sql(f"CALL local.system.rollback_to_snapshot('raw.customers_history', {good})")
    change_segment(spark, 3, D[4], "gov")
    [action] = run(catalog, daily_by_segment)
    assert action.kind == "partitions"
    assert action.partitions.region.describe() == ">= 2026-01-05"
