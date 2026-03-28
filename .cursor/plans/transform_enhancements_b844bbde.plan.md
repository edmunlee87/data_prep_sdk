---
name: Transform Enhancements
overview: Add 13 new transformation functions across 4 modules to make them production-grade and future-proof, implement a transform registry for capability discovery, and update Sphinx changelog.
todos:
  - id: tf-temporal
    content: Add add_date_features, fill_missing, clip_outliers, add_ewm to transform/temporal.py
    status: completed
  - id: tf-cumulative
    content: Create transform/cumulative.py with add_cumulative and add_expanding_stats
    status: completed
  - id: tf-panel
    content: Add build_balanced_panel and compute_transition_matrix to panel/panel_builder.py
    status: completed
  - id: tf-survival
    content: Add add_censoring_flag and compute_empirical_hazard to survival/spell_builder.py
    status: completed
  - id: tf-timeseries
    content: Add add_fourier_features, add_expanding_features, detect_anomalies to timeseries/ts_features.py
    status: completed
  - id: tf-registry
    content: Create transform/registry.py with list_transforms() and describe_transform() covering all 30+ functions
    status: completed
  - id: tf-exports
    content: Update transform/__init__.py to export all new functions, list_transforms, describe_transform
    status: completed
  - id: tf-tests
    content: Write unit tests for all 13 new functions + registry (5 new test files)
    status: completed
  - id: tf-docs
    content: Update transform.rst, panel_snapshot_cohort.rst, survival_timeseries.rst, changelog.rst; rebuild Sphinx
    status: completed
isProject: false
---

# Transform Enhancements + Registry

## New functions by module

### `transform/temporal.py` — 4 new functions

- `add_date_features(df, date_col, features=["year","month","quarter","day_of_week","is_weekend"], backend)` → extracts date parts as new integer columns
- `fill_missing(df, columns, strategy="forward_fill", group_keys=None, fill_value=None, backend)` → structured imputation: `"forward_fill"`, `"backward_fill"`, `"mean"`, `"median"`, `"constant"` — group-aware when `group_keys` provided
- `clip_outliers(df, columns, lower_pct=0.01, upper_pct=0.99, backend)` → percentile cap/floor; both pandas and Spark (approxQuantile for Spark)
- `add_ewm(df, entity_key, time_col, value_cols, halflife=3, backend)` → exponentially weighted mean within entity window, adds `{col}_ewm_{halflife}` columns

### `transform/cumulative.py` — new file with 2 functions

- `add_cumulative(df, entity_key, time_col, value_cols, agg="sum", backend)` → cumulative sum/count/max/min within entity ordered by `time_col`; adds `{col}_cumulative_{agg}`
- `add_expanding_stats(df, entity_key, time_col, value_cols, agg=["mean","std"], backend)` → expanding (inception-to-date) stats per entity; adds `{col}_expanding_{agg}`

### `panel/panel_builder.py` — 2 new functions added to module

- `build_balanced_panel(df, entity_key, period_col, period_values=None, fill_value=None, backend)` → cross-join every entity × every observed period (or supplied `period_values`), left-joins existing data; null-fills gaps
- `compute_transition_matrix(df, entity_key, period_col, state_col, backend)` → self-join on consecutive periods by entity; returns count matrix of `state_t` → `state_t+1` transitions; equivalent to roll-rate / migration matrix

### `survival/spell_builder.py` — 2 new functions added to module

- `add_censoring_flag(df, duration_col, event_col, max_duration, backend)` → adds `is_censored` bool: rows where `event == 0` and `duration >= max_duration` are right-censored
- `compute_empirical_hazard(df, duration_col, event_col, backend)` → empirical discrete hazard rates `h(t) = events_at_t / at_risk_at_t` grouped by duration; returns a summary DataFrame

### `timeseries/ts_features.py` — 3 new functions

- `add_fourier_features(df, date_col, periods={"month": 12, "quarter_of_year": 4}, backend)` → sin/cos cyclical encoding; adds `{name}_sin`, `{name}_cos` columns
- `add_expanding_features(df, entity_key, time_col, value_cols, agg=["mean","std","min","max"], backend)` → expanding window features (inception-to-date per entity)
- `detect_anomalies(df, value_cols, method="zscore", threshold=3.0, backend)` → adds `{col}_is_anomaly` bool flag using z-score or IQR method

### `transform/registry.py` — new file

```python
def list_transforms() -> dict[str, list[dict]]:
    """Return all available transforms grouped by module.

    Returns a dict keyed by module name, each value a list of dicts:
        {"name": str, "module": str, "signature": str, "description": str}

    Example:
        >>> transforms = list_transforms()
        >>> for module, fns in transforms.items():
        ...     print(module, [f["name"] for f in fns])
    """

def describe_transform(name: str) -> dict:
    """Return detailed metadata for one transform by function name.

    Args:
        name: Function name (e.g. "add_lag", "build_balanced_panel").

    Returns:
        Dict with keys: name, module, signature, description, parameters, returns, example.

    Raises:
        KeyError: If name is not a registered transform.
    """
```

The registry is built from a static `_REGISTRY` list at module load — no runtime imports from all modules needed. Each entry is a `TypedDict` / plain dict.

## Modified files

- `[src/data_prep_sdk/transform/temporal.py](src/data_prep_sdk/transform/temporal.py)` — add `add_date_features`, `fill_missing`, `clip_outliers`, `add_ewm`
- `[src/data_prep_sdk/transform/__init__.py](src/data_prep_sdk/transform/__init__.py)` — re-export all new functions + `list_transforms`, `describe_transform`
- `[src/data_prep_sdk/panel/panel_builder.py](src/data_prep_sdk/panel/panel_builder.py)` — add `build_balanced_panel`, `compute_transition_matrix`
- `[src/data_prep_sdk/survival/spell_builder.py](src/data_prep_sdk/survival/spell_builder.py)` — add `add_censoring_flag`, `compute_empirical_hazard`
- `[src/data_prep_sdk/timeseries/ts_features.py](src/data_prep_sdk/timeseries/ts_features.py)` — add `add_fourier_features`, `add_expanding_features`, `detect_anomalies`
- `[docs/user_guide/transform.rst](docs/user_guide/transform.rst)` — add new function docs
- `[docs/user_guide/panel_snapshot_cohort.rst](docs/user_guide/panel_snapshot_cohort.rst)` — add balanced panel + transition matrix
- `[docs/user_guide/survival_timeseries.rst](docs/user_guide/survival_timeseries.rst)` — add new functions
- `[docs/changelog.rst](docs/changelog.rst)` — add 0.2.0 entry
- Rebuild Sphinx

## New files

- `[src/data_prep_sdk/transform/cumulative.py](src/data_prep_sdk/transform/cumulative.py)` — `add_cumulative`, `add_expanding_stats`
- `[src/data_prep_sdk/transform/registry.py](src/data_prep_sdk/transform/registry.py)` — `list_transforms`, `describe_transform`

## Tests

- `tests/unit/transform/test_temporal_new.py` — 4 new functions × pandas + basic assertions
- `tests/unit/transform/test_cumulative.py` — `add_cumulative`, `add_expanding_stats`
- `tests/unit/panel/test_panel_new.py` — `build_balanced_panel`, `compute_transition_matrix`
- `tests/unit/survival/test_survival_new.py` — `add_censoring_flag`, `compute_empirical_hazard`
- `tests/unit/timeseries/test_ts_new.py` — 3 new ts functions
- `tests/unit/transform/test_registry.py` — `list_transforms` returns non-empty, `describe_transform` hits and miss

