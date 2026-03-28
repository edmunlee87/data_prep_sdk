"""Time-series feature generation (URD 16)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType
from data_prep_sdk.config.schemas import TimeSeriesConfig

logger = structlog.get_logger(__name__)


def build_timeseries_features(
    df: AnyDataFrame,
    config: TimeSeriesConfig,
    entity_key: str | list[str] | None = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Build time-series features according to TimeSeriesConfig.

    Generates:
    - Lag features
    - Rolling window aggregations
    - Period-over-period changes
    - Differencing

    Args:
        df: Input time-series or panel DataFrame.
        config: Time-series feature configuration.
        entity_key: Entity grouping key(s) for panel data.
        backend: Execution backend.

    Returns:
        DataFrame with generated time-series features.
    """
    if config.index_col is None:
        logger.warning("build_timeseries_features: index_col not set, skipping.")
        return df

    result = df

    # Lags
    if config.lag_periods and entity_key:
        from data_prep_sdk.transform.temporal import add_lag
        numeric_cols = _get_numeric_cols(result, backend)
        if numeric_cols:
            result = add_lag(
                result, entity_key, config.index_col,
                numeric_cols, config.lag_periods, backend
            )

    # Rolling windows
    if config.rolling_windows and entity_key:
        from data_prep_sdk.transform.temporal import add_rolling
        numeric_cols = _get_numeric_cols(result, backend)
        if numeric_cols:
            result = add_rolling(
                result, entity_key, config.index_col,
                numeric_cols, config.rolling_windows, "mean", backend
            )

    # Differencing
    if config.differencing_orders and entity_key:
        if backend == BackendType.PANDAS:
            keys = [entity_key] if isinstance(entity_key, str) else entity_key
            numeric_cols = _get_numeric_cols(result, backend)
            for col in numeric_cols:
                for order in config.differencing_orders:
                    result[f"{col}_diff_{order}"] = result.groupby(keys)[col].diff(order)

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "build_timeseries_features",
            StepType.TIMESERIES_FEATURES,
            df,
            result,
            {**config.model_dump(), "entity_key": entity_key},
        )

    return result


def _get_numeric_cols(df: AnyDataFrame, backend: BackendType) -> list[str]:
    if backend == BackendType.PANDAS:
        return df.select_dtypes(include=["number"]).columns.tolist()
    elif backend == BackendType.SPARK:
        numeric_types = {"IntegerType", "LongType", "DoubleType", "FloatType", "DecimalType"}
        return [f.name for f in df.schema.fields if type(f.dataType).__name__ in numeric_types]
    return []


def add_fourier_features(
    df: AnyDataFrame,
    date_col: str,
    periods: dict[str, int] | None = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add sin/cos cyclical encoding for calendar periods.

    Cyclical encoding preserves the circular nature of periodic features
    (e.g., December and January are close in month space).

    For each key in ``periods``, adds two columns:
    ``{date_col}_{name}_sin`` and ``{date_col}_{name}_cos``.

    Built-in period extractors (keyed by name):

    - ``"month"`` → 1-12 cycle (period=12)
    - ``"quarter_of_year"`` → 1-4 cycle (period=4)
    - ``"day_of_week"`` → 0-6 cycle (period=7)
    - ``"day_of_month"`` → 1-31 cycle (period=31)

    For custom periods, pass any name → cycle-length mapping.

    Args:
        df: Input DataFrame with a date/datetime column.
        date_col: Date or datetime column.
        periods: Mapping of ``{feature_name: cycle_length}``.
            The feature name must be one of the built-in extractors above
            or a numeric column already in ``df``.
            Defaults to ``{"month": 12, "quarter_of_year": 4}``.
        backend: Execution backend.

    Returns:
        DataFrame with sin/cos columns added.

    Example:
        >>> df = add_fourier_features(df, "report_date",
        ...     periods={"month": 12, "day_of_week": 7})
    """
    import math

    _BUILTIN_EXTRACTORS = frozenset(
        {"month", "quarter_of_year", "day_of_week", "day_of_month"}
    )
    period_map = periods or {"month": 12, "quarter_of_year": 4}
    logger.debug("add_fourier_features", date_col=date_col, periods=list(period_map))

    if backend == BackendType.PANDAS:
        import pandas as pd
        import numpy as np

        result = df.copy()
        dt = pd.to_datetime(result[date_col])
        for name, cycle in period_map.items():
            if name in _BUILTIN_EXTRACTORS:
                if name == "month":
                    raw = dt.dt.month
                elif name == "quarter_of_year":
                    raw = dt.dt.quarter
                elif name == "day_of_week":
                    raw = dt.dt.dayofweek
                elif name == "day_of_month":
                    raw = dt.dt.day
            else:
                raw = result[name]
            result[f"{date_col}_{name}_sin"] = np.sin(2 * math.pi * raw / cycle)
            result[f"{date_col}_{name}_cos"] = np.cos(2 * math.pi * raw / cycle)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import (
            sin, cos, col as sc, lit,
            month as spark_month, quarter, dayofweek, dayofmonth,
        )

        result = df
        for name, cycle in period_map.items():
            if name == "month":
                raw = spark_month(sc(date_col))
            elif name == "quarter_of_year":
                raw = quarter(sc(date_col))
            elif name == "day_of_week":
                raw = (dayofweek(sc(date_col)) + 5) % 7
            elif name == "day_of_month":
                raw = dayofmonth(sc(date_col))
            else:
                raw = sc(name)
            angle = raw.cast("double") * (2 * math.pi / cycle)
            result = result.withColumn(f"{date_col}_{name}_sin", sin(angle))
            result = result.withColumn(f"{date_col}_{name}_cos", cos(angle))
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "add_fourier_features",
            StepType.FOURIER_FEATURES,
            df,
            result,
            {"date_col": date_col, "periods": list((periods or {}).keys())},
        )

    return result


def add_expanding_features(
    df: AnyDataFrame,
    entity_key: str | list[str],
    time_col: str,
    value_cols: list[str],
    agg: list[str] | None = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add expanding (inception-to-date) features per entity within a time-series.

    Delegates to :func:`data_prep_sdk.transform.cumulative.add_expanding_stats`
    and re-exports here for convenience from the timeseries module.

    Adds ``{col}_expanding_{agg}`` for each (col, agg) combination.

    Args:
        df: Input panel / time-series DataFrame.
        entity_key: Entity grouping key(s).
        time_col: Time/period column for ordering.
        value_cols: Numeric columns to compute expanding stats on.
        agg: List of aggregations: ``"mean"``, ``"std"``, ``"min"``,
            ``"max"``, ``"sum"``, ``"count"``.  Defaults to
            ``["mean", "std", "min", "max"]``.
        backend: Execution backend.

    Returns:
        DataFrame with expanding feature columns added.

    Example:
        >>> df = add_expanding_features(df, "series_id", "date",
        ...     ["value"], agg=["mean", "std"])
    """
    from data_prep_sdk.transform.cumulative import add_expanding_stats

    result = add_expanding_stats(
        df,
        entity_key=entity_key,
        time_col=time_col,
        value_cols=value_cols,
        agg=agg or ["mean", "std", "min", "max"],
        backend=backend,
    )

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "add_expanding_features",
            StepType.TIMESERIES_FEATURES,
            df,
            result,
            {
                "entity_key": entity_key if isinstance(entity_key, list) else [entity_key],
                "time_col": time_col,
                "value_cols": value_cols,
                "agg": agg or ["mean", "std", "min", "max"],
            },
        )

    return result


def detect_anomalies(
    df: AnyDataFrame,
    value_cols: list[str],
    method: str = "zscore",
    threshold: float = 3.0,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Flag anomalous values using a statistical detection method.

    Adds a boolean column ``{col}_is_anomaly`` for each column in
    ``value_cols``.

    Supported methods:

    - ``"zscore"``: Flags rows where ``|z| > threshold``
      (z = (x - mean) / std).
    - ``"iqr"``: Flags rows outside ``[Q1 - threshold*IQR,
      Q3 + threshold*IQR]``.

    Args:
        df: Input DataFrame.
        value_cols: Numeric columns to check for anomalies.
        method: Detection method — ``"zscore"`` or ``"iqr"``.
        threshold: Sensitivity threshold (default 3.0 for z-score,
            commonly 1.5 for IQR).
        backend: Execution backend.

    Returns:
        DataFrame with boolean anomaly flag columns added.

    Raises:
        ValueError: If ``method`` is not recognised.

    Example:
        >>> df = detect_anomalies(df, ["daily_spend"], method="zscore", threshold=3.0)
    """
    _valid_methods = frozenset({"zscore", "iqr"})
    if method not in _valid_methods:
        raise ValueError(
            f"Unknown anomaly method '{method}'. Choose from: {sorted(_valid_methods)}"
        )
    logger.debug("detect_anomalies", value_cols=value_cols, method=method, threshold=threshold)

    if backend == BackendType.PANDAS:
        import numpy as np

        result = df.copy()
        for col in value_cols:
            s = result[col].astype(float)
            if method == "zscore":
                mean = s.mean()
                std = s.std()
                z = (s - mean) / std if std > 0 else s * 0
                result[f"{col}_is_anomaly"] = z.abs() > threshold
            elif method == "iqr":
                q1, q3 = s.quantile(0.25), s.quantile(0.75)
                iqr = q3 - q1
                lo = q1 - threshold * iqr
                hi = q3 + threshold * iqr
                result[f"{col}_is_anomaly"] = (s < lo) | (s > hi)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, avg, stddev, when, abs as spark_abs

        result = df
        for col in value_cols:
            out = f"{col}_is_anomaly"
            if method == "zscore":
                stats = result.select(
                    avg(sc(col)).alias("mean"),
                    stddev(sc(col)).alias("std"),
                ).first()
                mean_val = stats["mean"] or 0.0
                std_val = stats["std"] or 1.0
                z = spark_abs((sc(col).cast("double") - mean_val) / std_val)
                result = result.withColumn(out, z > threshold)
            elif method == "iqr":
                bounds = result.approxQuantile(col, [0.25, 0.75], 0.01)
                q1, q3 = bounds[0], bounds[1]
                iqr = q3 - q1
                lo = q1 - threshold * iqr
                hi = q3 + threshold * iqr
                result = result.withColumn(
                    out,
                    (sc(col).cast("double") < lo) | (sc(col).cast("double") > hi),
                )
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "detect_anomalies",
            StepType.ANOMALY_DETECT,
            df,
            result,
            {"value_cols": value_cols, "method": method, "threshold": threshold},
        )

    return result


def extract_tsfresh_features(
    df: Any,
    column_id: str,
    column_sort: str,
    default_fc_parameters: Any | None = None,
) -> Any:
    """Extract features using tsfresh (optional dependency).

    Args:
        df: pandas DataFrame with time-series data.
        column_id: Entity identifier column.
        column_sort: Time ordering column.
        default_fc_parameters: tsfresh feature calculator parameters.

    Returns:
        pandas DataFrame with tsfresh-extracted features.

    Raises:
        ImportError: If tsfresh is not installed.
    """
    try:
        from tsfresh import extract_features
        from tsfresh.feature_extraction import MinimalFCParameters
    except ImportError as exc:
        raise ImportError(
            "tsfresh is required. Install with: pip install 'data-prep-sdk[timeseries]'"
        ) from exc

    params = default_fc_parameters or MinimalFCParameters()
    return extract_features(
        df,
        column_id=column_id,
        column_sort=column_sort,
        default_fc_parameters=params,
    )
