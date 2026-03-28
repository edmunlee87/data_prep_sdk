"""Transform registry — discover all available SDK transformation functions.

Usage::

    from data_prep_sdk.transform import list_transforms, describe_transform

    # Print all transforms grouped by module
    for module, fns in list_transforms().items():
        print(module, [f["name"] for f in fns])

    # Get full metadata for one transform
    meta = describe_transform("add_lag")
"""

from __future__ import annotations

from typing import TypedDict


class TransformMeta(TypedDict):
    """Metadata record for a single transform function."""

    name: str
    module: str
    signature: str
    description: str
    parameters: str
    returns: str
    example: str


# ---------------------------------------------------------------------------
# Static registry — one entry per public transform function.
# Avoids importing every module at registry-load time.
# ---------------------------------------------------------------------------
_REGISTRY: list[TransformMeta] = [
    # ── reshape ──────────────────────────────────────────────────────────────
    {
        "name": "reshape",
        "module": "transform.reshape",
        "signature": "reshape(df, mode, backend) -> AnyDataFrame",
        "description": "Dispatch to a reshape operation by mode string.",
        "parameters": "df, mode: str, backend: BackendType",
        "returns": "Reshaped DataFrame.",
        "example": "reshape(df, mode='wide_to_long')",
    },
    {
        "name": "wide_to_long",
        "module": "transform.reshape",
        "signature": "wide_to_long(df, id_vars, value_vars, var_name, value_name, backend) -> AnyDataFrame",
        "description": "Melt a wide DataFrame to long format.",
        "parameters": "df, id_vars, value_vars, var_name='variable', value_name='value', backend",
        "returns": "Long-format DataFrame.",
        "example": "wide_to_long(df, id_vars=['id'], value_vars=['m1','m2'])",
    },
    {
        "name": "long_to_wide",
        "module": "transform.reshape",
        "signature": "long_to_wide(df, index, columns, values, backend) -> AnyDataFrame",
        "description": "Pivot a long DataFrame to wide format.",
        "parameters": "df, index, columns, values, backend",
        "returns": "Wide-format DataFrame.",
        "example": "long_to_wide(df, index='id', columns='period', values='balance')",
    },
    {
        "name": "event_to_panel",
        "module": "transform.reshape",
        "signature": "event_to_panel(df, entity_key, start_col, end_col, period_col, freq, backend) -> AnyDataFrame",
        "description": "Expand event rows into entity-period panel rows.",
        "parameters": "df, entity_key, start_col, end_col, period_col, freq='MS', backend",
        "returns": "Entity-period panel DataFrame.",
        "example": "event_to_panel(df, 'account_id', 'start_date', 'end_date', 'period')",
    },
    {
        "name": "event_to_snapshot",
        "module": "transform.reshape",
        "signature": "event_to_snapshot(df, entity_key, event_date_col, snapshot_dates, date_col, backend) -> AnyDataFrame",
        "description": "Snapshot event-level data at specified dates.",
        "parameters": "df, entity_key, event_date_col, snapshot_dates, date_col, backend",
        "returns": "Snapshot DataFrame.",
        "example": "event_to_snapshot(df, 'id', 'event_date', snapshot_dates)",
    },
    {
        "name": "snapshot_to_panel",
        "module": "transform.reshape",
        "signature": "snapshot_to_panel(df, entity_key, date_col, backend) -> AnyDataFrame",
        "description": "Convert snapshot data to panel format.",
        "parameters": "df, entity_key, date_col, backend",
        "returns": "Panel DataFrame.",
        "example": "snapshot_to_panel(df, 'account_id', 'snapshot_date')",
    },
    {
        "name": "panel_to_survival",
        "module": "transform.reshape",
        "signature": "panel_to_survival(df, entity_key, period_col, event_col, backend) -> AnyDataFrame",
        "description": "Collapse a panel to one spell-per-entity survival format.",
        "parameters": "df, entity_key, period_col, event_col, backend",
        "returns": "Survival spell DataFrame.",
        "example": "panel_to_survival(df, 'account_id', 'period', 'default_flag')",
    },
    {
        "name": "array_explode",
        "module": "transform.reshape",
        "signature": "array_explode(df, array_col, output_col, backend) -> AnyDataFrame",
        "description": "Explode an array/list column into multiple rows.",
        "parameters": "df, array_col, output_col, backend",
        "returns": "Exploded DataFrame.",
        "example": "array_explode(df, 'tags', 'tag')",
    },
    {
        "name": "array_collapse",
        "module": "transform.reshape",
        "signature": "array_collapse(df, group_keys, value_col, output_col, backend) -> AnyDataFrame",
        "description": "Collapse rows into an array/list column.",
        "parameters": "df, group_keys, value_col, output_col, backend",
        "returns": "Collapsed DataFrame.",
        "example": "array_collapse(df, ['id'], 'tag', 'tags')",
    },
    # ── grain_manager ─────────────────────────────────────────────────────────
    {
        "name": "check_grain",
        "module": "transform.grain_manager",
        "signature": "check_grain(df, keys, backend) -> GrainCheckResult",
        "description": "Verify DataFrame grain uniqueness and report duplicates.",
        "parameters": "df, keys: list[str], backend",
        "returns": "GrainCheckResult with is_unique flag and duplicate count.",
        "example": "check_grain(df, ['account_id', 'period'])",
    },
    {
        "name": "enforce_grain",
        "module": "transform.grain_manager",
        "signature": "enforce_grain(df, keys, dedup_strategy, backend) -> AnyDataFrame",
        "description": "Deduplicate DataFrame to enforced grain.",
        "parameters": "df, keys: list[str], dedup_strategy: str='keep_last', backend",
        "returns": "Deduplicated DataFrame.",
        "example": "enforce_grain(df, ['account_id', 'period'])",
    },
    # ── temporal ─────────────────────────────────────────────────────────────
    {
        "name": "add_lag",
        "module": "transform.temporal",
        "signature": "add_lag(df, entity_key, time_col, value_cols, lag_periods, backend) -> AnyDataFrame",
        "description": "Add lag columns for specified periods within each entity.",
        "parameters": "df, entity_key, time_col, value_cols: list[str], lag_periods: list[int], backend",
        "returns": "DataFrame with {col}_lag_{n} columns added.",
        "example": "add_lag(df, 'account_id', 'period', ['balance'], [1, 3, 6])",
    },
    {
        "name": "add_rolling",
        "module": "transform.temporal",
        "signature": "add_rolling(df, entity_key, time_col, value_cols, windows, agg, backend) -> AnyDataFrame",
        "description": "Add rolling window aggregation columns within each entity.",
        "parameters": "df, entity_key, time_col, value_cols, windows: list[int], agg='mean', backend",
        "returns": "DataFrame with {col}_rolling_{w}_{agg} columns added.",
        "example": "add_rolling(df, 'account_id', 'period', ['balance'], [3, 6, 12], 'mean')",
    },
    {
        "name": "add_months_on_book",
        "module": "transform.temporal",
        "signature": "add_months_on_book(df, origination_date_col, reporting_date_col, output_col, backend) -> AnyDataFrame",
        "description": "Calculate months-on-book (MOB) from origination to reporting date.",
        "parameters": "df, origination_date_col, reporting_date_col, output_col='months_on_book', backend",
        "returns": "DataFrame with months_on_book column added.",
        "example": "add_months_on_book(df, 'origination_date', 'report_date')",
    },
    {
        "name": "add_period_over_period",
        "module": "transform.temporal",
        "signature": "add_period_over_period(df, entity_key, time_col, value_cols, periods_back, method, backend) -> AnyDataFrame",
        "description": "Add period-over-period change columns (pct_change or diff).",
        "parameters": "df, entity_key, time_col, value_cols, periods_back=1, method='pct_change', backend",
        "returns": "DataFrame with {col}_pop_{n}_{method} columns added.",
        "example": "add_period_over_period(df, 'id', 'period', ['balance'], periods_back=3)",
    },
    {
        "name": "add_date_features",
        "module": "transform.temporal",
        "signature": "add_date_features(df, date_col, features, backend) -> AnyDataFrame",
        "description": "Extract calendar features (year, month, quarter, day_of_week, is_weekend, etc.) from a date column.",
        "parameters": (
            "df, date_col: str, "
            "features: list[str] = ['year','month','quarter','day_of_week','is_weekend'], "
            "backend"
        ),
        "returns": "DataFrame with one integer column per requested feature.",
        "example": "add_date_features(df, 'origination_date', ['year', 'month', 'quarter'])",
    },
    {
        "name": "fill_missing",
        "module": "transform.temporal",
        "signature": "fill_missing(df, columns, strategy, group_keys, fill_value, backend) -> AnyDataFrame",
        "description": "Fill missing values with a structured imputation strategy (ffill, bfill, mean, median, constant), optionally group-aware.",
        "parameters": (
            "df, columns: list[str], strategy='forward_fill', "
            "group_keys: list[str] | None = None, fill_value=None, backend"
        ),
        "returns": "DataFrame with missing values filled.",
        "example": "fill_missing(df, ['balance'], strategy='forward_fill', group_keys=['account_id'])",
    },
    {
        "name": "clip_outliers",
        "module": "transform.temporal",
        "signature": "clip_outliers(df, columns, lower_pct, upper_pct, backend) -> AnyDataFrame",
        "description": "Cap and floor numeric outliers at percentile boundaries.",
        "parameters": "df, columns: list[str], lower_pct=0.01, upper_pct=0.99, backend",
        "returns": "DataFrame with clipped columns.",
        "example": "clip_outliers(df, ['income', 'balance'], lower_pct=0.01, upper_pct=0.99)",
    },
    {
        "name": "add_ewm",
        "module": "transform.temporal",
        "signature": "add_ewm(df, entity_key, time_col, value_cols, halflife, backend) -> AnyDataFrame",
        "description": "Add exponentially weighted moving average within each entity.",
        "parameters": "df, entity_key, time_col, value_cols: list[str], halflife=3, backend",
        "returns": "DataFrame with {col}_ewm_{halflife} columns added.",
        "example": "add_ewm(df, 'account_id', 'period', ['balance'], halflife=6)",
    },
    # ── cumulative ────────────────────────────────────────────────────────────
    {
        "name": "add_cumulative",
        "module": "transform.cumulative",
        "signature": "add_cumulative(df, entity_key, time_col, value_cols, agg, backend) -> AnyDataFrame",
        "description": "Add cumulative aggregation columns (sum, count, max, min, mean) within each entity ordered by time.",
        "parameters": "df, entity_key, time_col, value_cols: list[str], agg='sum', backend",
        "returns": "DataFrame with {col}_cumulative_{agg} columns added.",
        "example": "add_cumulative(df, 'account_id', 'period', ['payment'], agg='sum')",
    },
    {
        "name": "add_expanding_stats",
        "module": "transform.cumulative",
        "signature": "add_expanding_stats(df, entity_key, time_col, value_cols, agg, backend) -> AnyDataFrame",
        "description": "Add expanding (inception-to-date) statistics per entity.",
        "parameters": "df, entity_key, time_col, value_cols: list[str], agg=['mean','std'], backend",
        "returns": "DataFrame with {col}_expanding_{agg} columns added.",
        "example": "add_expanding_stats(df, 'account_id', 'period', ['balance'], agg=['mean','std','min','max'])",
    },
    # ── subsegment ────────────────────────────────────────────────────────────
    {
        "name": "assign_subsegment",
        "module": "transform.subsegment",
        "signature": "assign_subsegment(df, rules, output_col, backend) -> AnyDataFrame",
        "description": "Assign a subsegment label to each row based on configurable rules.",
        "parameters": "df, rules: list[SubsegmentRule], output_col: str, backend",
        "returns": "DataFrame with subsegment column added.",
        "example": "assign_subsegment(df, rules, output_col='segment')",
    },
    {
        "name": "assign_static_columns",
        "module": "transform.subsegment",
        "signature": "assign_static_columns(df, columns, backend) -> AnyDataFrame",
        "description": "Assign static constant columns from a dict.",
        "parameters": "df, columns: dict[str, Any], backend",
        "returns": "DataFrame with static columns added.",
        "example": "assign_static_columns(df, {'model_version': 'v2', 'cohort': 'Q1-2024'})",
    },
    # ── panel ─────────────────────────────────────────────────────────────────
    {
        "name": "build_panel",
        "module": "panel.panel_builder",
        "signature": "build_panel(df, config, backend) -> AnyDataFrame",
        "description": "Build an entity-period panel dataset from config, with lag, rolling, and MOB features.",
        "parameters": "df, config: PanelConfig, backend",
        "returns": "Balanced and enriched panel DataFrame.",
        "example": "build_panel(df, panel_config)",
    },
    {
        "name": "build_balanced_panel",
        "module": "panel.panel_builder",
        "signature": "build_balanced_panel(df, entity_key, period_col, period_values, fill_value, backend) -> AnyDataFrame",
        "description": "Create a balanced panel by cross-joining all entities × all periods, null-filling gaps.",
        "parameters": "df, entity_key, period_col, period_values=None, fill_value=None, backend",
        "returns": "Balanced panel DataFrame.",
        "example": "build_balanced_panel(df, 'account_id', 'period')",
    },
    {
        "name": "compute_transition_matrix",
        "module": "panel.panel_builder",
        "signature": "compute_transition_matrix(df, entity_key, period_col, state_col, backend) -> AnyDataFrame",
        "description": "Compute a period-over-period state transition (roll-rate / migration) matrix.",
        "parameters": "df, entity_key, period_col, state_col, backend",
        "returns": "Tidy DataFrame with columns [state_from, state_to, count].",
        "example": "compute_transition_matrix(df, 'account_id', 'period', 'dq_bucket')",
    },
    {
        "name": "build_cohort",
        "module": "panel.cohort_builder",
        "signature": "build_cohort(df, config, backend) -> AnyDataFrame",
        "description": "Build cohort-indexed panel data.",
        "parameters": "df, config: CohortConfig, backend",
        "returns": "Cohort panel DataFrame.",
        "example": "build_cohort(df, cohort_config)",
    },
    {
        "name": "build_snapshot",
        "module": "panel.snapshot_builder",
        "signature": "build_snapshot(df, config, backend) -> AnyDataFrame",
        "description": "Build a point-in-time snapshot dataset.",
        "parameters": "df, config: SnapshotConfig, backend",
        "returns": "Snapshot DataFrame.",
        "example": "build_snapshot(df, snapshot_config)",
    },
    # ── survival ──────────────────────────────────────────────────────────────
    {
        "name": "build_spell_dataset",
        "module": "survival.spell_builder",
        "signature": "build_spell_dataset(df, config, backend) -> AnyDataFrame",
        "description": "Build a survival/spell dataset from entity records.",
        "parameters": "df, config: SurvivalConfig, backend",
        "returns": "Survival dataset DataFrame.",
        "example": "build_spell_dataset(df, survival_config)",
    },
    {
        "name": "add_censoring_flag",
        "module": "survival.spell_builder",
        "signature": "add_censoring_flag(df, duration_col, event_col, max_duration, backend) -> AnyDataFrame",
        "description": "Add a right-censoring indicator (is_censored) to a survival DataFrame.",
        "parameters": "df, duration_col, event_col, max_duration: float, backend",
        "returns": "DataFrame with is_censored boolean column added.",
        "example": "add_censoring_flag(df, 'duration', 'default_flag', max_duration=60)",
    },
    {
        "name": "compute_empirical_hazard",
        "module": "survival.spell_builder",
        "signature": "compute_empirical_hazard(df, duration_col, event_col, backend) -> AnyDataFrame",
        "description": "Compute empirical discrete-time hazard rates h(t) = events_at_t / at_risk_at_t.",
        "parameters": "df, duration_col, event_col, backend",
        "returns": "Summary DataFrame with [duration, at_risk, events, hazard_rate, survival].",
        "example": "compute_empirical_hazard(df, 'duration', 'default_flag')",
    },
    {
        "name": "fit_kaplan_meier",
        "module": "survival.spell_builder",
        "signature": "fit_kaplan_meier(df, duration_col, event_col) -> KaplanMeierFitter",
        "description": "Fit a Kaplan-Meier survival curve using lifelines.",
        "parameters": "df, duration_col='duration', event_col='event_indicator'",
        "returns": "lifelines.KaplanMeierFitter (fitted).",
        "example": "kmf = fit_kaplan_meier(df); kmf.plot_survival_function()",
    },
    # ── timeseries ────────────────────────────────────────────────────────────
    {
        "name": "build_timeseries_features",
        "module": "timeseries.ts_features",
        "signature": "build_timeseries_features(df, config, entity_key, backend) -> AnyDataFrame",
        "description": "Build lag, rolling, and differencing time-series features from config.",
        "parameters": "df, config: TimeSeriesConfig, entity_key, backend",
        "returns": "DataFrame with generated time-series features.",
        "example": "build_timeseries_features(df, ts_config, 'series_id')",
    },
    {
        "name": "add_fourier_features",
        "module": "timeseries.ts_features",
        "signature": "add_fourier_features(df, date_col, periods, backend) -> AnyDataFrame",
        "description": "Add sin/cos cyclical encoding for calendar periods (month, quarter, day_of_week, etc.).",
        "parameters": "df, date_col: str, periods: dict[str, int] = {'month': 12, 'quarter_of_year': 4}, backend",
        "returns": "DataFrame with {date_col}_{name}_sin and {date_col}_{name}_cos columns.",
        "example": "add_fourier_features(df, 'report_date', {'month': 12, 'day_of_week': 7})",
    },
    {
        "name": "add_expanding_features",
        "module": "timeseries.ts_features",
        "signature": "add_expanding_features(df, entity_key, time_col, value_cols, agg, backend) -> AnyDataFrame",
        "description": "Add expanding (inception-to-date) features per entity within a time-series.",
        "parameters": "df, entity_key, time_col, value_cols, agg=['mean','std','min','max'], backend",
        "returns": "DataFrame with {col}_expanding_{agg} columns.",
        "example": "add_expanding_features(df, 'series_id', 'date', ['value'])",
    },
    {
        "name": "detect_anomalies",
        "module": "timeseries.ts_features",
        "signature": "detect_anomalies(df, value_cols, method, threshold, backend) -> AnyDataFrame",
        "description": "Flag anomalous values using z-score or IQR method.",
        "parameters": "df, value_cols: list[str], method='zscore', threshold=3.0, backend",
        "returns": "DataFrame with {col}_is_anomaly boolean columns.",
        "example": "detect_anomalies(df, ['daily_spend'], method='zscore', threshold=3.0)",
    },
    {
        "name": "extract_tsfresh_features",
        "module": "timeseries.ts_features",
        "signature": "extract_tsfresh_features(df, column_id, column_sort, default_fc_parameters) -> DataFrame",
        "description": "Extract features using tsfresh (optional dependency).",
        "parameters": "df, column_id: str, column_sort: str, default_fc_parameters=None",
        "returns": "pandas DataFrame with tsfresh-extracted features.",
        "example": "extract_tsfresh_features(df, column_id='id', column_sort='date')",
    },
]

# Build lookup index
_REGISTRY_BY_NAME: dict[str, TransformMeta] = {r["name"]: r for r in _REGISTRY}


def list_transforms() -> dict[str, list[TransformMeta]]:
    """Return all available transforms grouped by module.

    Returns:
        Dict keyed by module path (e.g. ``"transform.temporal"``), each
        value a list of :class:`TransformMeta` dicts with keys
        ``name``, ``module``, ``signature``, ``description``.

    Example:
        >>> from data_prep_sdk.transform import list_transforms
        >>> for module, fns in list_transforms().items():
        ...     print(module, [f["name"] for f in fns])
    """
    result: dict[str, list[TransformMeta]] = {}
    for entry in _REGISTRY:
        result.setdefault(entry["module"], []).append(entry)
    return result


def describe_transform(name: str) -> TransformMeta:
    """Return detailed metadata for one transform by function name.

    Args:
        name: Exact function name (e.g. ``"add_lag"``, ``"build_balanced_panel"``).

    Returns:
        :class:`TransformMeta` dict with keys: ``name``, ``module``,
        ``signature``, ``description``, ``parameters``, ``returns``,
        ``example``.

    Raises:
        KeyError: If ``name`` is not a registered transform.

    Example:
        >>> from data_prep_sdk.transform import describe_transform
        >>> meta = describe_transform("add_lag")
        >>> print(meta["signature"])
        add_lag(df, entity_key, time_col, value_cols, lag_periods, backend) -> AnyDataFrame
    """
    if name not in _REGISTRY_BY_NAME:
        available = sorted(_REGISTRY_BY_NAME)
        raise KeyError(
            f"Transform '{name}' not found in registry. "
            f"Available transforms ({len(available)}): {available}"
        )
    return _REGISTRY_BY_NAME[name]
