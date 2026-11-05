"""How history targets are written.

A history update replaces the stored versions of a set of touched keys. How
that lands in Iceberg matters to the models downstream, which find out what
changed by looking at the files a commit added and removed:

* ``IcebergWriter`` (default, pyiceberg): copy-on-write. The data files holding
  touched keys are rewritten.
* ``SparkWriter``: a ``MERGE`` into a format-v3, merge-on-read table. Only the
  versions that actually changed get a deletion vector, and new versions land
  in small new files, so downstream reads only those (stage 4.2).

Both put drumlin's state in the summary of the snapshot they commit.
"""

from __future__ import annotations

import datetime as dt
import warnings
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import AlwaysFalse, In


class IcebergWriter:
    """Copy-on-write through pyiceberg."""

    def write_history(self, catalog: Catalog, name: str, key: str, valid_from: str, rows: pa.Table,
                      touched: set, properties: dict[str, str]) -> None:
        try:
            table = catalog.load_table(name)
        except NoSuchTableError:
            catalog.create_namespace_if_not_exists(name.split(".")[0])
            table = catalog.create_table(name, schema=rows.schema)
        if table.current_snapshot() is None:
            table.append(rows, snapshot_properties=properties)
            return
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", "Delete operation did not match any records")
            table.overwrite(
                rows,
                overwrite_filter=In(key, touched) if touched else AlwaysFalse(),
                snapshot_properties=properties,
            )


V3_MERGE_ON_READ = {
    "format-version": "3",
    "write.delete.mode": "merge-on-read",
    "write.update.mode": "merge-on-read",
    "write.merge.mode": "merge-on-read",
}


class SparkWriter:
    """``MERGE`` into a v3 merge-on-read table, through a Spark session whose
    Iceberg catalog ``catalog`` is the same catalog drumlin reads."""

    def __init__(self, session, catalog: str):
        self.spark = session
        self.catalog = catalog

    @classmethod
    def local(cls, sql_catalog, *, iceberg: str = "1.11.0", packages: tuple[str, ...] = ()) -> SparkWriter:
        """A local Spark session sharing a pyiceberg ``SqlCatalog`` (SQLite)
        through Iceberg's JDBC catalog. Downloads the Iceberg Spark runtime and
        SQLite JDBC driver on first use."""
        from pyspark.sql import SparkSession

        uri = sql_catalog.properties["uri"]
        if not uri.startswith("sqlite:///"):
            raise ValueError(f"SparkWriter.local needs a SQLite SqlCatalog, got {uri!r}")
        path = uri[len("sqlite:///"):]
        warehouse = sql_catalog.properties["warehouse"].replace("file://", "file:", 1)
        name = sql_catalog.name
        jars = ",".join((f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{iceberg}",
                         "org.xerial:sqlite-jdbc:3.46.1.3", *packages))
        session = (
            SparkSession.builder.master("local[1]").appName("drumlin")
            .config("spark.jars.packages", jars)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(f"spark.sql.catalog.{name}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{name}.type", "jdbc")
            .config(f"spark.sql.catalog.{name}.uri", f"jdbc:sqlite:{path}")
            .config(f"spark.sql.catalog.{name}.jdbc.schema-version", "V0")
            .config(f"spark.sql.catalog.{name}.warehouse", warehouse)
            .config(f"spark.sql.catalog.{name}.cache-enabled", "false")  # drumlin commits too
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        session.sparkContext.setLogLevel("ERROR")
        return cls(session, name)

    def write_history(self, catalog: Catalog, name: str, key: str, valid_from: str, rows: pa.Table,
                      touched: set, properties: dict[str, str]) -> None:
        table = f"{self.catalog}.{name}"
        source = self.spark.createDataFrame(rows)
        snapshot_props = {f"snapshot-property.{k}": v for k, v in properties.items()}
        try:
            catalog.load_table(name)
            exists = True
        except NoSuchTableError:
            exists = False
        if not exists:
            catalog.create_namespace_if_not_exists(name.split(".")[0])
            writer = source.writeTo(table).using("iceberg").options(**snapshot_props)
            for k, v in V3_MERGE_ON_READ.items():
                writer = writer.tableProperty(k, v)
            writer.create()
            return
        if not touched:
            # nothing changed: an empty append still records the new state
            source.limit(0).writeTo(table).options(**snapshot_props).append()
            return

        view = f"drumlin_versions_{abs(hash(name))}"
        source.createOrReplaceTempView(view)
        columns = rows.column_names
        differs = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in columns)
        keys = ", ".join(_literal(k) for k in sorted(touched, key=str))
        conf = {f"spark.sql.iceberg.snapshot-property.{k}": v for k, v in properties.items()}
        for k, v in conf.items():
            self.spark.conf.set(k, v)
        try:
            self.spark.sql(f"""
                MERGE INTO {table} t USING {view} s
                ON t.`{key}` = s.`{key}` AND t.`{valid_from}` = s.`{valid_from}`
                WHEN MATCHED AND ({differs}) THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                WHEN NOT MATCHED BY SOURCE AND t.`{key}` IN ({keys}) THEN DELETE
            """)
        finally:
            for k in conf:
                self.spark.conf.unset(k)
            self.spark.catalog.dropTempView(view)


def _literal(value: Any) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, dt.datetime):
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, dt.date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise TypeError(f"unsupported history key value {value!r}")
