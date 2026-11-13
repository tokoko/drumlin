import datetime as dt

import pyarrow as pa
import pytest
import substrait.dataframe as sub
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import BucketTransform

import drumlin
from drumlin import io

D = [dt.date(2026, 1, i) for i in range(1, 6)]
SALES = pa.schema([("id", pa.int64()), ("day", pa.date32()), ("amount", pa.float64())])


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw")
    sales = cat.create_table("raw.sales", schema=SALES)
    with sales.update_spec() as spec:
        spec.add_identity("day")
    sales.append(pa.Table.from_pylist([{"id": i, "day": D[i % 5], "amount": float(i)} for i in range(20)], schema=SALES))
    return cat


@drumlin.model("mart.daily")
def daily(table):
    return table("raw.sales").group_by("day").agg(sub.f.sum(sub.col("amount")).alias("revenue"))


@drumlin.model("mart.big")
def big(table):
    return table("raw.sales").filter(sub.col("amount") > 5.0)


def rows(catalog, name):
    return sorted(catalog.load_table(name).scan().to_arrow().to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))


def expected(catalog, model):
    p = drumlin.Project(catalog, [model])
    cm = p.compile()[model.name]
    out = p.engine.execute(cm.plan, {n: catalog.load_table(n).scan().to_arrow() for n in cm.inputs})
    return sorted(out.to_pylist(), key=lambda r: tuple(str(v) for v in r.values()))


@pytest.fixture
def scans(monkeypatch):
    """Counts native registrations, and records each scan."""
    seen = []
    original = io.register

    def register(ctx, name, scan):
        seen.append((name, scan))
        return original(ctx, name, scan)

    monkeypatch.setattr(io, "register", register)
    return seen


def data_files(catalog, name):
    return [t.file.file_path for t in catalog.load_table(name).scan().plan_files()]


def test_reads_and_writes_are_native(catalog, scans):
    drumlin.Project(catalog, [daily, big], native_io=True).run()
    assert [n for n, _ in scans] == ["raw.sales", "raw.sales"]
    assert all("/data/drumlin-" in f for f in data_files(catalog, "mart.daily"))  # written by the engine
    assert rows(catalog, "mart.daily") == expected(catalog, daily)
    assert catalog.load_table("mart.daily").current_snapshot().summary["drumlin.fingerprint"]


def test_partition_recompute_reads_only_the_region(catalog, scans):
    project = drumlin.Project(catalog, [daily], native_io=True)
    project.run()
    scans.clear()
    catalog.load_table("raw.sales").append(pa.Table.from_pylist([{"id": 99, "day": D[2], "amount": 1.0}], schema=SALES))
    [action] = project.run()
    assert action.kind == "partitions"
    [(name, scan)] = scans
    assert len(scan.files) == 2 and scan.where is not None  # D[2]'s two files, filtered to D[2]
    assert rows(catalog, "mart.daily") == expected(catalog, daily)


def test_append_reads_only_new_files(catalog, scans):
    project = drumlin.Project(catalog, [big], native_io=True)
    project.run()
    scans.clear()
    catalog.load_table("raw.sales").append(pa.Table.from_pylist([{"id": 98, "day": D[0], "amount": 50.0}], schema=SALES))
    [action] = project.run()
    assert action.kind == "append"
    [(_, scan)] = scans
    assert len(scan.files) == 1
    assert rows(catalog, "mart.big") == expected(catalog, big)


def test_schema_evolution_falls_back_to_pyiceberg(catalog, scans):
    from pyiceberg.types import StringType

    with catalog.load_table("raw.sales").update_schema() as update:
        update.add_column("note", StringType())
        update.rename_column("amount", "value")

    @drumlin.model("mart.evolved")
    def evolved(table):
        return table("raw.sales").group_by("day").agg(sub.f.sum(sub.col("value")).alias("revenue"))

    # the schema changed with no new snapshot: the plan (current schema) must
    # still bind to data read at the pinned snapshot (old schema)
    drumlin.Project(catalog, [evolved], native_io=True).run()
    assert scans == []  # read by pyiceberg (field ids), not by name
    assert rows(catalog, "mart.evolved") == expected(catalog, evolved)


def test_bucket_partitioned_target_falls_back_to_pyiceberg_writes(catalog):
    sales = catalog.load_table("raw.sales")
    with sales.update_spec() as spec:
        spec.add_field("id", BucketTransform(4))  # mirrored onto mart.big's id
    drumlin.Project(catalog, [big], native_io=True).run()
    assert BucketTransform(4) in [f.transform for f in catalog.load_table("mart.big").spec().fields]
    assert not any("/data/drumlin-" in f for f in data_files(catalog, "mart.big"))
    assert rows(catalog, "mart.big") == expected(catalog, big)


def test_empty_result_still_records_the_state(catalog):
    @drumlin.model("mart.none")
    def none(table):
        return table("raw.sales").filter(sub.col("amount") > 1000.0)

    project = drumlin.Project(catalog, [none], native_io=True)
    project.run()
    catalog.load_table("raw.sales").delete(f"day = '{D[1].isoformat()}'")
    [action] = project.run()
    assert action.kind != "skip"
    [again] = project.run()
    assert again.kind == "skip"
    assert rows(catalog, "mart.none") == []
