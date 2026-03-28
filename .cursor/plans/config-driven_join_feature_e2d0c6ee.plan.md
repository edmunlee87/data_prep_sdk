---
name: Config-driven join feature
overview: Implement a fully wired config-driven join stage with auto lineage capture, lineage-driven reproducibility, and Sphinx documentation. `StepType.JOIN` already exists; `JoinConfig`/`JoinsConfig` already model the spec; only the runtime engine, runner stage, and reproducer handler are missing.
todos:
  - id: join-engine
    content: Create src/data_prep_sdk/transform/join.py with run_join, apply_joins, _load_right, coverage check, LineageSession capture
    status: completed
  - id: join-validator
    content: Add field_validator for join_type in JoinConfig (schemas.py)
    status: completed
  - id: join-runner
    content: Add _stage_joins helper and wire into RunOrchestrator.run() in runner.py
    status: completed
  - id: join-reproducer
    content: Add StepType.JOIN to _REQUIRED_PARAMS and _execute_join handler in reproducer.py
    status: completed
  - id: join-transform-init
    content: Re-export run_join, apply_joins from transform/__init__.py
    status: completed
  - id: join-tests
    content: Write tests/unit/transform/test_join.py covering all join types, coverage check, lineage capture, reproducer replay
    status: completed
  - id: join-docs
    content: Create docs/user_guide/joins.rst, update index.rst toctree, update changelog.rst v0.4.0, rebuild Sphinx
    status: completed
isProject: false
---

# Config-Driven Join Feature

## What already exists (no changes needed)

- `JoinConfig` / `JoinsConfig` in `[src/data_prep_sdk/config/schemas.py](src/data_prep_sdk/config/schemas.py)` (lines 172-189): `join_id`, `left_dataset`, `right_dataset`, `join_type`, `on_keys`, `left_keys`, `right_keys`, `referential_check`, `coverage_threshold`
- `SDKConfig.joins: JoinsConfig` in `[src/data_prep_sdk/config/loader.py](src/data_prep_sdk/config/loader.py)` (line 150)
- `StepType.JOIN = "join"` in `[src/data_prep_sdk/contracts/enums.py](src/data_prep_sdk/contracts/enums.py)` (line 230)

## What is missing (must build)

```mermaid
flowchart LR
    yaml["pipeline.yaml\njoins:"] --> runner["RunOrchestrator._stage_joins"]
    runner --> engine["transform/join.py\napply_joins + run_join"]
    engine --> session["LineageSession.capture_step\nStepType.JOIN"]
    session --> reproducer["LineageReproducer\n_execute_join"]
```



## New file: `src/data_prep_sdk/transform/join.py`

Supported join types:

- `left`, `right`, `inner`, `outer` — pandas `pd.merge(how=...)` / Spark `df.join(how=...)`
- `anti` — pandas: `pd.merge(indicator=True)` → keep `left_only`; Spark: `df.join(how="left_anti")`
- `semi` — pandas: inner join on deduplicated right keys; Spark: `df.join(how="left_semi")`
- `cross` — pandas: `assign(__k=1)` merge; Spark: `crossJoin()`
- `append` — `pd.concat([left, right])` / `left.union(right)` (Spark `unionByName`)

Key functions:

```python
def run_join(
    left: AnyDataFrame,
    right: AnyDataFrame,
    join_cfg: JoinConfig,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame: ...

def apply_joins(
    primary_df: AnyDataFrame,
    joins_cfg: JoinsConfig,
    catalog: "DatasetCatalog | None" = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame: ...
```

`apply_joins` iterates `joins_cfg.joins` sequentially; for each join:

1. Resolves `right_dataset` — if URI-like (`s3://`, `gs://`, ends `.parquet/.csv/.json`), calls `read_dataset`; otherwise loads from `catalog`.
2. Calls `run_join`.
3. Calls `LineageSession.get().capture_step(...)` with params: `join_id`, `join_type`, `right_dataset` (resolved URI), `on_keys`, `left_keys`, `right_keys`.

Coverage check in `run_join`: after any join except `append`/`cross`, if `referential_check=True`, validates `len(result) / len(left) >= coverage_threshold`; raises `ValueError` if below.

LineageSession capture passes the **resolved URI** as `right_dataset` in params so the reproducer can reload it deterministically.

`_load_right` helper detects URI vs catalog ID and raises a clear `ValueError` if resolution fails.

## Modify `src/data_prep_sdk/execution/runner.py`

Add `_stage_joins` helper and insert it between `_stage_standardize` and `_stage_validate(pre)`:

```python
def run(self, df=None):
    ...
    df = self._stage_ingest(df)
    df = self._stage_standardize(df)
    df = self._stage_joins(df)        # NEW — after standardize, before validate
    df = self._stage_validate(df, stage="pre")
    ...

def _stage_joins(self, df):
    if not self.config.joins.joins:
        return df
    from data_prep_sdk.transform.join import apply_joins
    from data_prep_sdk.lineage.catalog import DatasetCatalog
    from pathlib import Path

    store_path = getattr(self.config.output, "dataset_store_path", None) or str(
        Path(self.config.output.base_uri) / "datasets"
    )
    catalog = DatasetCatalog(store_path=store_path)
    return apply_joins(df, self.config.joins, catalog=catalog, backend=self.backend)
```

## Modify `src/data_prep_sdk/lineage/reproducer.py`

Add to `_REQUIRED_PARAMS`:

```python
StepType.JOIN: ["join_type", "right_dataset"],
```

Add `_execute_join` and dispatch in `_execute_step`:

```python
if stype == StepType.JOIN:
    return self._execute_join(df_in, params, backend)

def _execute_join(self, df_in, params, backend):
    from data_prep_sdk.transform.join import run_join
    from data_prep_sdk.config.schemas import JoinConfig

    jcfg = JoinConfig.model_validate({
        "join_id": params.get("join_id", "replay"),
        "left_dataset": "__current__",
        "right_dataset": params["right_dataset"],
        "join_type": params["join_type"],
        "on_keys": params.get("on_keys", []),
        "left_keys": params.get("left_keys", []),
        "right_keys": params.get("right_keys", []),
        "referential_check": False,   # skip threshold check during replay
    })
    from data_prep_sdk.ingest.readers import read_dataset
    right_df = read_dataset(params["right_dataset"], backend=backend)
    return run_join(df_in, right_df, jcfg, backend)
```

## Config: `JoinConfig` minor addition

Add `@field_validator("join_type")` to validate against `SUPPORTED_JOIN_TYPES` with a clear error.

## YAML usage

```yaml
joins:
  joins:
    - join_id: "enrich_dimensions"
      left_dataset: "__current__"
      right_dataset: "data/dim_product.parquet"
      join_type: "left"
      on_keys: ["product_id"]
      referential_check: true
      coverage_threshold: 0.95

    - join_id: "append_new_month"
      left_dataset: "__current__"
      right_dataset: "data/extra_records.parquet"
      join_type: "append"
```

## Tests: `tests/unit/transform/test_join.py`

- All 7 join types × pandas backend with small fixtures
- Coverage check raises `ValueError` when below threshold
- `apply_joins` with catalog mock for catalog-ID right-side resolution
- `LineageSession` capture test — verify `StepType.JOIN` captured after `apply_joins`
- Reproducer replay test for `StepType.JOIN`

## Sphinx docs

- New `docs/user_guide/joins.rst` — YAML reference, join types table, lineage/reproducibility note, end-to-end example
- Update `docs/index.rst` toctree
- `docs/changelog.rst` — v0.4.0 entry
- Rebuild Sphinx

