# drumlin

Data transformations where the compiled Substrait plan is the model.
Models are written with substrait-python, run on DataFusion, and materialize
into Iceberg tables via pyiceberg.

```bash
uv sync
uv run pytest
uv run python examples/stage1_full_refresh.py
```

See `docs/api-evolution.md` for how the API develops stage by stage, and
`docs/roadmap.md` for needed features not yet scheduled.
