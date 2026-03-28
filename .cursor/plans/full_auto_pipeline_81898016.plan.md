---
name: Full Auto Pipeline
overview: Wire all dataset-type builders (panel, survival, timeseries, cross-sectional) into the LineageSession auto-capture and LineageReproducer replay chain, extend the RunOrchestrator to drive the full pipeline config-first end-to-end, and add lineage-driven incremental extension so users can append new time periods to an existing prepared dataset.
todos:
  - id: fp-enums
    content: Add missing StepType values to contracts/enums.py (TIMESERIES_FEATURES, BALANCED_PANEL_BUILD, TRANSITION_MATRIX, CENSORING_FLAG, EMPIRICAL_HAZARD, TEMPORAL_TRANSFORM, ANOMALY_DETECT, FOURIER_FEATURES, CROSS_SECTION_BUILD, INCREMENTAL_EXTEND)
    status: completed
  - id: fp-config
    content: Add entity_key + feature_cols to TimeSeriesConfig, build_balanced flag to PanelConfig, and IncrementalExtendConfig section to config/schemas.py and SDKConfig
    status: completed
  - id: fp-hooks-panel
    content: Add LineageSession capture hooks to build_panel, build_balanced_panel, compute_transition_matrix, build_cohort, build_snapshot
    status: completed
  - id: fp-hooks-survival
    content: Add LineageSession capture hooks to build_spell_dataset, add_censoring_flag, compute_empirical_hazard
    status: completed
  - id: fp-hooks-ts
    content: Add LineageSession capture hooks to build_timeseries_features, add_fourier_features, add_expanding_features, detect_anomalies
    status: completed
  - id: fp-hooks-transform
    content: Add LineageSession capture hooks to add_lag, add_rolling, add_ewm, add_date_features, fill_missing, clip_outliers, add_cumulative, add_expanding_stats
    status: completed
  - id: fp-reproducer
    content: Extend LineageReproducer _REQUIRED_PARAMS and _execute_step to replay PANEL_BUILD, BALANCED_PANEL_BUILD, TRANSITION_MATRIX, COHORT_BUILD, SNAPSHOT_BUILD, SURVIVAL_SPELL, CENSORING_FLAG, TIMESERIES_FEATURES, FOURIER_FEATURES, ANOMALY_DETECT, TEMPORAL_TRANSFORM
    status: completed
  - id: fp-incremental
    content: Implement LineageIncrementalExtender in lineage/incremental.py — loads prior catalog entry, replays pipeline on new data, merges via ExtensionEngine, writes new version, links both manifests
    status: completed
  - id: fp-runner
    content: Add RunOrchestrator.run(df) and RunOrchestrator.extend(new_data_uri) config-driven pipeline methods, auto-wrapped in LineageSession
    status: completed
  - id: fp-tests
    content: Write test_session_extended.py, test_reproducer_extended.py, test_incremental_extend.py, and test_full_pipeline.py integration test
    status: completed
  - id: fp-docs
    content: Update lineage_audit.rst, reproduction.rst, transform.rst, add incremental.rst, changelog.rst (v0.3.0); rebuild Sphinx
    status: completed
isProject: false
---

# Full Automatic Config-Driven + Reproducible Pipeline

## What the gap is

```mermaid
flowchart LR
    subgraph already_auto [Already auto-logged]
        A[read_dataset]
        B[standardize_column_names]
        C[run_aggregation]
        D[compress]
        E[validate_with_pandera]
        F[write_dataset]
    end
    subgraph gap [NOT auto-logged / NOT reproducible]
        G[build_panel]
        H[build_balanced_panel]
        I[compute_transition_matrix]
        J[build_spell_dataset]
        K[add_censoring_flag]
        L[compute_empirical_hazard]
        M[build_timeseries_features]
        N[add_fourier_features]
        O[add_expanding_features]
        P[detect_anomalies]
        Q[add_lag / add_rolling / add_ewm / etc]
    end
    subgraph no_config_driver [No config-driven runner]
        R[RunOrchestrator does NOT call panel/survival/ts builders]
    end
```



## Plan

### 1 — Add missing `StepType` values

**File:** `[src/data_prep_sdk/contracts/enums.py](src/data_prep_sdk/contracts/enums.py)`

Add to `StepType`:

```python
TIMESERIES_FEATURES = "timeseries_features"
BALANCED_PANEL_BUILD = "balanced_panel_build"
TRANSITION_MATRIX = "transition_matrix"
CENSORING_FLAG = "censoring_flag"
EMPIRICAL_HAZARD = "empirical_hazard"
TEMPORAL_TRANSFORM = "temporal_transform"   # covers add_lag, add_rolling, add_ewm, etc.
ANOMALY_DETECT = "anomaly_detect"
FOURIER_FEATURES = "fourier_features"
CROSS_SECTION_BUILD = "cross_section_build"
```

### 2 — Add session auto-capture hooks to builder functions

Each function gets the same 4-line tail pattern already used in `groupby_engine.py`:

```python
session = LineageSession.get()
if session is not None:
    session.capture_step("build_panel", StepType.PANEL_BUILD, df, result, config.model_dump())
```

Files and functions to patch:


| File                        | Function                                                                                  | StepType               |
| --------------------------- | ----------------------------------------------------------------------------------------- | ---------------------- |
| `panel/panel_builder.py`    | `build_panel`                                                                             | `PANEL_BUILD`          |
| `panel/panel_builder.py`    | `build_balanced_panel`                                                                    | `BALANCED_PANEL_BUILD` |
| `panel/panel_builder.py`    | `compute_transition_matrix`                                                               | `TRANSITION_MATRIX`    |
| `panel/cohort_builder.py`   | `build_cohort`                                                                            | `COHORT_BUILD`         |
| `panel/snapshot_builder.py` | `build_snapshot`                                                                          | `SNAPSHOT_BUILD`       |
| `survival/spell_builder.py` | `build_spell_dataset`                                                                     | `SURVIVAL_SPELL`       |
| `survival/spell_builder.py` | `add_censoring_flag`                                                                      | `CENSORING_FLAG`       |
| `survival/spell_builder.py` | `compute_empirical_hazard`                                                                | `EMPIRICAL_HAZARD`     |
| `timeseries/ts_features.py` | `build_timeseries_features`                                                               | `TIMESERIES_FEATURES`  |
| `timeseries/ts_features.py` | `add_fourier_features`                                                                    | `FOURIER_FEATURES`     |
| `timeseries/ts_features.py` | `add_expanding_features`                                                                  | `TIMESERIES_FEATURES`  |
| `timeseries/ts_features.py` | `detect_anomalies`                                                                        | `ANOMALY_DETECT`       |
| `transform/temporal.py`     | `add_lag`, `add_rolling`, `add_ewm`, `add_date_features`, `fill_missing`, `clip_outliers` | `TEMPORAL_TRANSFORM`   |
| `transform/cumulative.py`   | `add_cumulative`, `add_expanding_stats`                                                   | `TEMPORAL_TRANSFORM`   |


**Cross-sectional data** is ingest → validate → aggregate → compress, which is already fully covered. No new builder needed.

### 3 — Extend reproducer to replay new step types

**File:** `[src/data_prep_sdk/lineage/reproducer.py](src/data_prep_sdk/lineage/reproducer.py)`

Add entries to `_REQUIRED_PARAMS` and handlers in `_execute_step`:


| StepType               | Required params                             | Handler                                                                  |
| ---------------------- | ------------------------------------------- | ------------------------------------------------------------------------ |
| `PANEL_BUILD`          | `entity_keys`, `period_column`              | `build_panel(df, PanelConfig.model_validate(params))`                    |
| `BALANCED_PANEL_BUILD` | `entity_key`, `period_col`                  | `build_balanced_panel(df, ...)`                                          |
| `TRANSITION_MATRIX`    | `entity_key`, `period_col`, `state_col`     | `compute_transition_matrix(df, ...)`                                     |
| `COHORT_BUILD`         | `origination_date_col`                      | `build_cohort(df, CohortConfig.model_validate(params))`                  |
| `SNAPSHOT_BUILD`       | (none required)                             | `build_snapshot(df, SnapshotConfig.model_validate(params))`              |
| `SURVIVAL_SPELL`       | `entity_key`, `event_col`                   | `build_spell_dataset(df, SurvivalConfig.model_validate(params))`         |
| `CENSORING_FLAG`       | `duration_col`, `event_col`, `max_duration` | `add_censoring_flag(df, ...)`                                            |
| `TIMESERIES_FEATURES`  | `index_col`                                 | `build_timeseries_features(df, TimeSeriesConfig.model_validate(params))` |
| `FOURIER_FEATURES`     | `date_col`                                  | `add_fourier_features(df, ...)`                                          |
| `ANOMALY_DETECT`       | `value_cols`, `method`                      | `detect_anomalies(df, ...)`                                              |
| `TEMPORAL_TRANSFORM`   | `transform_name` + transform-specific keys  | dispatch by `params["transform_name"]`                                   |


`compute_empirical_hazard` returns a summary frame (different schema) — mark as `skipped` since it's a side-output, not part of the main dataflow.

### 4 — Config-driven `RunOrchestrator.run()` method

**File:** `[src/data_prep_sdk/execution/runner.py](src/data_prep_sdk/execution/runner.py)`

Add a `run(df)` method that drives the full pipeline from `SDKConfig` sections in order, auto-wrapped in a `LineageSession`:

```
ingest (from config.input.sources)
  → standardize
  → validate (pre)
  → panel / cohort / snapshot / survival / timeseries  (whichever enabled)
  → aggregate (if config.aggregations.rules non-empty)
  → compress (if config.compression.enabled)
  → validate (post)
  → write_dataset (config.output)
  → complete()
```

Config enables/disables each stage:

- Panel stage enabled if `config.panel.entity_keys` is non-empty
- Survival stage enabled if `config.survival.entity_key` is not None
- Timeseries stage enabled if `config.timeseries.index_col` is not None

`TimeSeriesConfig` needs two new optional fields (not breaking):

```python
entity_key: str | None = None         # needed for group-aware ts features
feature_cols: list[str] = []          # columns to apply features to (empty = all numeric)
```

`PanelConfig` gets one new field:

```python
build_balanced: bool = False           # if True, runs build_balanced_panel after build_panel
```

### 5 — Lineage-driven incremental extension

The user scenario: dataset prepared for Jun-21 → Jun-26. One year later, user wants to append Jun-26 → Jun-27 without rebuilding from scratch, and have a unified lineage of both runs.

**New file:** `src/data_prep_sdk/lineage/incremental.py` — `LineageIncrementalExtender`

```mermaid
flowchart TD
    A["Prior run manifest\nlineage_run-001.json"] --> B["LineageIncrementalExtender\n.from_prior_run(manifest_path, catalog)"]
    B --> C["Load prior final dataset\nfrom DatasetCatalog (latest version)"]
    C --> D["Replay pipeline on new_data\nusing LineageReproducer logic\n(same config, new date range)"]
    D --> E["ExtensionEngine.extend\n(prior_df + new_df)"]
    E --> F["Write merged dataset\nto DatasetCatalog (new version)"]
    F --> G["New LineageManifest\nwith prior_run_id reference"]
    G --> H["_catalog.json updated\nwith extension_batch_id"]
```



Key public API:

```python
class LineageIncrementalExtender:
    @classmethod
    def from_prior_run(
        cls,
        manifest_path: str | Path,
        catalog: DatasetCatalog,
        extension_config: ExtensionConfig,
    ) -> "LineageIncrementalExtender": ...

    def extend(
        self,
        new_data: AnyDataFrame,
        dataset_id: str,           # logical name of the target dataset
        run_id: str | None = None,
        backend: BackendType = BackendType.PANDAS,
    ) -> "IncrementalExtendResult": ...
```

`IncrementalExtendResult` (new Pydantic model in `contracts/lineage_models.py`):

```python
class IncrementalExtendResult(ImmutableModel):
    prior_run_id: str
    extension_run_id: str
    dataset_id: str
    prior_version_id: str
    new_version_id: str
    prior_row_count: int
    new_data_row_count: int
    merged_row_count: int
    extension_mode: str
    new_manifest_path: str
    catalog_uri: str
```

**What the extender does step by step:**

1. Load prior manifest → identify the final output dataset ID (last `WRITE` step's `output_dataset_id`).
2. Load that dataset from `DatasetCatalog.load(dataset_id)` → `prior_df`.
3. Run the prior pipeline's non-ingest, non-write steps on `new_data` (re-using `LineageReproducer` logic but treating `new_data` as a fresh INGEST). This applies the same transformations (panel build, aggregation, compression, etc.) to the new period's raw data.
4. Merge: `ExtensionEngine.extend(prior_df, new_period_df, batch_id=extension_run_id)` using `mode` from `ExtensionConfig`.
5. Write merged output back to `DatasetCatalog` under a new version.
6. Persist a new `LineageManifest` with a `prior_run_id` field linking back to the original.

**Config addition** — new `IncrementalExtendConfig` section in `config/schemas.py`:

```python
class IncrementalExtendConfig(ImmutableModel):
    enabled: bool = False
    target_dataset_id: str = ""          # which catalog dataset to extend
    date_filter_col: str | None = None   # column to filter new_data date range
    date_from: str | None = None         # inclusive lower bound (ISO date)
    date_to: str | None = None           # inclusive upper bound (ISO date)
    extension_mode: ExtensionMode = ExtensionMode.APPEND_ONLY
```

Added to `SDKConfig` as `incremental_extend: IncrementalExtendConfig`.

**YAML usage:**

```yaml
incremental_extend:
  enabled: true
  target_dataset_id: panel_final
  date_filter_col: reporting_date
  date_from: "2026-07-01"
  date_to: "2027-06-30"
  extension_mode: append_only
```

`**RunOrchestrator.extend(new_data_uri)` method:** reads `config.incremental_extend`, delegates to `LineageIncrementalExtender`, auto-wraps in a new `LineageSession` that links to the prior manifest.

### 6 — Tests

- `tests/unit/lineage/test_session_extended.py` — session captures panel/survival/ts steps
- `tests/unit/lineage/test_reproducer_extended.py` — reproducer replays panel/survival/ts steps
- `tests/unit/lineage/test_incremental_extend.py` — extend Jun→Jun+1y; verify merged row count, version chain, manifest link
- `tests/integration/test_full_pipeline.py` — end-to-end `RunOrchestrator.run()` + `RunOrchestrator.extend()` from config

### 7 — Sphinx docs

- Update `docs/user_guide/lineage_audit.rst` — new auto-captured step types table
- Update `docs/user_guide/reproduction.rst` — new reproducible step types + config-driven example
- Update `docs/user_guide/transform.rst` — note that all transforms are now session-aware
- **New** `docs/user_guide/incremental.rst` — dedicated chapter for lineage-driven incremental extension with the full date-range extension scenario
- `docs/changelog.rst` — v0.3.0 entry
- Rebuild Sphinx

