# drumlin

Data transformations where the compiled Substrait plan is the model.
Models are written with substrait-python, run on DataFusion, and materialize
into Iceberg tables via pyiceberg.

```bash
uv sync
uv run pytest
uv run python examples/stage1_full_refresh.py
```

Merge-on-read tests (`tests/test_merge_on_read.py`) need Spark, since pyiceberg
can't write Iceberg v3 tables. They're skipped unless the `spark` group is
installed (`uv sync --group spark`) and a Java 17+ runtime is available. The
first run downloads the Iceberg Spark runtime and the SQLite JDBC driver from
Maven into `~/.ivy2`.

See `docs/api-evolution.md` for how the API develops stage by stage, and
`docs/roadmap.md` for needed features not yet scheduled.

`benchmarks/tpch` runs the 22 TPC-H queries as SQL models through refresh
cycles and reports what stays incremental (`uv run --group bench python
benchmarks/tpch/harness.py`; see its README).
