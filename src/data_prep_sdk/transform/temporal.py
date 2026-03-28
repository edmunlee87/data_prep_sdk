"""Temporal feature generation (URD 11.5, 16)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType

logger = structlog.get_logger(__name__)


def _capture(
    fn_name: str,
    step_type: StepType,
    input_df: AnyDataFrame,
    result: AnyDataFrame,
    params: dict,
) -> None:
    """Emit a lineage step to the active ``LineageSession`` (no-op if none)."""
    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(fn_name, step_type, input_df, result, params)


_FILL_STRATEGIES = frozenset(
    {"forward_fill", "backward_fill", "mean", "median", "constant"}
)


def add_lag(
    df: AnyDataFrame,
    entity_key: str | list[str],
    time_col: str,
    value_cols: list[str],
    lag_periods: list[int],
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add lag columns for specified periods.

    Args:
        df: Input panel DataFrame sorted by (entity, time).
        entity_key: Entity grouping key(s).
        time_col: Time/period column for ordering.
        value_cols: Columns to lag.
        lag_periods: List of lag periods to generate.
        backend: Execution backend.

    Returns:
        DataFrame with added lag columns named {col}_lag_{n}.
    """
    keys = [entity_key] if isinstance(entity_key, str) else entity_key
    logger.debug("add_lag", lags=lag_periods, value_cols=value_cols)

    params = {
        "transform_name": "add_lag",
        "entity_key": keys,
        "time_col": time_col,
        "value_cols": value_cols,
        "lag_periods": lag_periods,
    }
    if backend == BackendType.PANDAS:
        result = df.sort_values(keys + [time_col]).copy()
        for col in value_cols:
            for n in lag_periods:
                result[f"{col}_lag_{n}"] = result.groupby(keys)[col].shift(n)
    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import lag as spark_lag
        from pyspark.sql.window import Window
        w = Window.partitionBy(*keys).orderBy(time_col)
        result = df
        for col in value_cols:
            for n in lag_periods:
                result = result.withColumn(
                    f"{col}_lag_{n}", spark_lag(col, n).over(w)
                )
    else:
        raise ValueError(f"Unsupported backend: {backend}")
    _capture("add_lag", StepType.TEMPORAL_TRANSFORM, df, result, params)
    return result


def add_rolling(
    df: AnyDataFrame,
    entity_key: str | list[str],
    time_col: str,
    value_cols: list[str],
    windows: list[int],
    agg: str = "mean",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add rolling window aggregation columns.

    Args:
        df: Input panel DataFrame.
        entity_key: Entity grouping key(s).
        time_col: Time column for ordering.
        value_cols: Columns to apply rolling aggregation.
        windows: List of window sizes.
        agg: Aggregation function ('mean', 'sum', 'std', 'min', 'max').
        backend: Execution backend.

    Returns:
        DataFrame with rolling columns named {col}_rolling_{w}_{agg}.
    """
    keys = [entity_key] if isinstance(entity_key, str) else entity_key
    params = {
        "transform_name": "add_rolling",
        "entity_key": keys,
        "time_col": time_col,
        "value_cols": value_cols,
        "windows": windows,
        "agg": agg,
    }

    if backend == BackendType.PANDAS:
        result = df.sort_values(keys + [time_col]).copy()
        for col in value_cols:
            for w in windows:
                out_col = f"{col}_rolling_{w}_{agg}"
                grp = result.groupby(keys)[col].transform(
                    lambda x, w=w, agg=agg: getattr(x.rolling(w, min_periods=1), agg)()
                )
                result[out_col] = grp

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import avg, sum as spark_sum, min as spark_min, max as spark_max, stddev
        from pyspark.sql.window import Window

        agg_fns = {"mean": avg, "sum": spark_sum, "min": spark_min, "max": spark_max, "std": stddev}
        agg_fn = agg_fns.get(agg, avg)

        result = df
        for col in value_cols:
            for w in windows:
                out_col = f"{col}_rolling_{w}_{agg}"
                window = Window.partitionBy(*keys).orderBy(time_col).rowsBetween(-(w - 1), 0)
                result = result.withColumn(out_col, agg_fn(col).over(window))
    else:
        raise ValueError(f"Unsupported backend: {backend}")
    _capture("add_rolling", StepType.TEMPORAL_TRANSFORM, df, result, params)
    return result


def add_months_on_book(
    df: AnyDataFrame,
    origination_date_col: str,
    reporting_date_col: str,
    output_col: str = "months_on_book",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Calculate months-on-book (MOB) from origination to reporting date.

    Args:
        df: Input DataFrame.
        origination_date_col: Origination/booking date column.
        reporting_date_col: Current reporting date column.
        output_col: Output column name.
        backend: Execution backend.

    Returns:
        DataFrame with months_on_book column added.
    """
    if backend == BackendType.PANDAS:
        import pandas as pd
        result = df.copy()
        orig = pd.to_datetime(result[origination_date_col])
        rep = pd.to_datetime(result[reporting_date_col])
        result[output_col] = ((rep.dt.year - orig.dt.year) * 12 + (rep.dt.month - orig.dt.month))
    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, months_between, round as spark_round
        result = df.withColumn(
            output_col,
            spark_round(months_between(sc(reporting_date_col), sc(origination_date_col))).cast("int"),
        )
    else:
        raise ValueError(f"Unsupported backend: {backend}")
    return result


def add_period_over_period(
    df: AnyDataFrame,
    entity_key: str | list[str],
    time_col: str,
    value_cols: list[str],
    periods_back: int = 1,
    method: str = "pct_change",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add period-over-period change columns.

    Args:
        df: Input panel DataFrame.
        entity_key: Entity grouping key(s).
        time_col: Time column.
        value_cols: Columns to compute PoP on.
        periods_back: Number of periods back to compare.
        method: 'pct_change' or 'diff'.
        backend: Execution backend.

    Returns:
        DataFrame with PoP change columns named {col}_pop_{n}_{method}.
    """
    keys = [entity_key] if isinstance(entity_key, str) else entity_key

    if backend == BackendType.PANDAS:
        result = df.sort_values(keys + [time_col]).copy()
        for col in value_cols:
            out_col = f"{col}_pop_{periods_back}_{method}"
            if method == "pct_change":
                result[out_col] = result.groupby(keys)[col].pct_change(periods_back)
            else:
                result[out_col] = result.groupby(keys)[col].diff(periods_back)
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import lag as spark_lag, col as sc
        from pyspark.sql.window import Window
        w = Window.partitionBy(*keys).orderBy(time_col)
        result = df
        for col in value_cols:
            out_col = f"{col}_pop_{periods_back}_{method}"
            prev = spark_lag(col, periods_back).over(w)
            if method == "pct_change":
                result = result.withColumn(
                    out_col, (sc(col) - prev) / prev
                )
            else:
                result = result.withColumn(out_col, sc(col) - prev)
        return result
    raise ValueError(f"Unsupported backend: {backend}")


def add_date_features(
    df: AnyDataFrame,
    date_col: str,
    features: list[str] | None = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Extract calendar features from a date/datetime column.

    Adds one integer column per requested feature, named
    ``{date_col}_{feature}`` (e.g. ``orig_date_year``).

    Args:
        df: Input DataFrame.
        date_col: Date or datetime column to decompose.
        features: Subset of features to extract.  Supported values:
            ``"year"``, ``"month"``, ``"quarter"``, ``"day"``,
            ``"day_of_week"`` (0=Monday), ``"day_of_year"``,
            ``"week_of_year"``, ``"is_weekend"`` (0/1).
            Defaults to ``["year", "month", "quarter", "day_of_week", "is_weekend"]``.
        backend: Execution backend.

    Returns:
        DataFrame with one new integer column per requested feature.

    Raises:
        ValueError: If an unknown feature name is requested.

    Example:
        >>> df = add_date_features(df, "origination_date", ["year", "month", "quarter"])
    """
    _valid = frozenset(
        {"year", "month", "quarter", "day", "day_of_week",
         "day_of_year", "week_of_year", "is_weekend"}
    )
    feats = features or ["year", "month", "quarter", "day_of_week", "is_weekend"]
    unknown = set(feats) - _valid
    if unknown:
        raise ValueError(
            f"Unknown date features: {sorted(unknown)}. "
            f"Supported: {sorted(_valid)}"
        )

    logger.debug("add_date_features", date_col=date_col, features=feats)

    if backend == BackendType.PANDAS:
        import pandas as pd
        result = df.copy()
        dt = pd.to_datetime(result[date_col])
        for feat in feats:
            out = f"{date_col}_{feat}"
            if feat == "year":
                result[out] = dt.dt.year
            elif feat == "month":
                result[out] = dt.dt.month
            elif feat == "quarter":
                result[out] = dt.dt.quarter
            elif feat == "day":
                result[out] = dt.dt.day
            elif feat == "day_of_week":
                result[out] = dt.dt.dayofweek
            elif feat == "day_of_year":
                result[out] = dt.dt.dayofyear
            elif feat == "week_of_year":
                result[out] = dt.dt.isocalendar().week.astype(int)
            elif feat == "is_weekend":
                result[out] = (dt.dt.dayofweek >= 5).astype(int)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import (
            year, month, quarter, dayofmonth, dayofweek,
            dayofyear, weekofyear, col as sc, when,
        )
        result = df
        for feat in feats:
            out = f"{date_col}_{feat}"
            c = sc(date_col)
            if feat == "year":
                result = result.withColumn(out, year(c))
            elif feat == "month":
                result = result.withColumn(out, month(c))
            elif feat == "quarter":
                result = result.withColumn(out, quarter(c))
            elif feat == "day":
                result = result.withColumn(out, dayofmonth(c))
            elif feat == "day_of_week":
                # Spark dayofweek: 1=Sunday … 7=Saturday → convert to 0=Monday
                result = result.withColumn(out, (dayofweek(c) + 5) % 7)
            elif feat == "day_of_year":
                result = result.withColumn(out, dayofyear(c))
            elif feat == "week_of_year":
                result = result.withColumn(out, weekofyear(c))
            elif feat == "is_weekend":
                dow = (dayofweek(c) + 5) % 7
                result = result.withColumn(out, when(dow >= 5, 1).otherwise(0))
    else:
        raise ValueError(f"Unsupported backend: {backend}")
    _capture(
        "add_date_features",
        StepType.TEMPORAL_TRANSFORM,
        df,
        result,
        {"transform_name": "add_date_features", "date_col": date_col, "features": feats},
    )
    return result


def fill_missing(
    df: AnyDataFrame,
    columns: list[str],
    strategy: str = "forward_fill",
    group_keys: list[str] | None = None,
    fill_value: Any = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Fill missing values using a structured imputation strategy.

    Args:
        df: Input DataFrame.
        columns: Columns to impute.
        strategy: One of ``"forward_fill"``, ``"backward_fill"``,
            ``"mean"``, ``"median"``, ``"constant"``.
        group_keys: When provided, imputation is performed within each group
            (e.g. within entity for a panel dataset).
        fill_value: Value to use when ``strategy="constant"``.
        backend: Execution backend.

    Returns:
        DataFrame with missing values filled in the specified columns.

    Raises:
        ValueError: If ``strategy`` is not recognised.

    Example:
        >>> df = fill_missing(df, ["balance", "income"], strategy="forward_fill",
        ...                   group_keys=["account_id"])
    """
    if strategy not in _FILL_STRATEGIES:
        raise ValueError(
            f"Unknown fill strategy '{strategy}'. "
            f"Choose from: {sorted(_FILL_STRATEGIES)}"
        )
    logger.debug("fill_missing", columns=columns, strategy=strategy, group_keys=group_keys)

    if backend == BackendType.PANDAS:
        result = df.copy()
        for col in columns:
            if group_keys:
                grp = result.groupby(group_keys)[col]
                if strategy == "forward_fill":
                    result[col] = grp.ffill()
                elif strategy == "backward_fill":
                    result[col] = grp.bfill()
                elif strategy == "mean":
                    result[col] = grp.transform(lambda x: x.fillna(x.mean()))
                elif strategy == "median":
                    result[col] = grp.transform(lambda x: x.fillna(x.median()))
                elif strategy == "constant":
                    result[col] = result[col].fillna(fill_value)
            else:
                if strategy == "forward_fill":
                    result[col] = result[col].ffill()
                elif strategy == "backward_fill":
                    result[col] = result[col].bfill()
                elif strategy == "mean":
                    result[col] = result[col].fillna(result[col].mean())
                elif strategy == "median":
                    result[col] = result[col].fillna(result[col].median())
                elif strategy == "constant":
                    result[col] = result[col].fillna(fill_value)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import (
            col as sc, mean as spark_mean, when,
            last, first,
        )
        from pyspark.sql.window import Window

        result = df
        for col in columns:
            if strategy == "constant":
                result = result.fillna({col: fill_value})
            elif strategy in ("forward_fill", "backward_fill"):
                if group_keys:
                    order_col = group_keys[-1]  # best-effort ordering
                    if strategy == "forward_fill":
                        w = Window.partitionBy(*group_keys).orderBy(order_col).rowsBetween(
                            Window.unboundedPreceding, 0
                        )
                        result = result.withColumn(col, last(sc(col), ignorenulls=True).over(w))
                    else:
                        w = Window.partitionBy(*group_keys).orderBy(order_col).rowsBetween(
                            0, Window.unboundedFollowing
                        )
                        result = result.withColumn(col, first(sc(col), ignorenulls=True).over(w))
                else:
                    # Global ffill/bfill is expensive on Spark; use a no-partition window
                    from pyspark.sql.functions import monotonically_increasing_id
                    result = result.withColumn("_row_id", monotonically_increasing_id())
                    if strategy == "forward_fill":
                        w = Window.orderBy("_row_id").rowsBetween(Window.unboundedPreceding, 0)
                        result = result.withColumn(col, last(sc(col), ignorenulls=True).over(w))
                    else:
                        w = Window.orderBy("_row_id").rowsBetween(0, Window.unboundedFollowing)
                        result = result.withColumn(col, first(sc(col), ignorenulls=True).over(w))
                    result = result.drop("_row_id")
            elif strategy in ("mean", "median"):
                if group_keys:
                    w = Window.partitionBy(*group_keys)
                    fill_expr = spark_mean(sc(col)).over(w)
                    result = result.withColumn(
                        col, when(sc(col).isNull(), fill_expr).otherwise(sc(col))
                    )
                else:
                    fill_val = result.select(spark_mean(sc(col))).first()[0]
                    result = result.fillna({col: fill_val})
    else:
        raise ValueError(f"Unsupported backend: {backend}")
    _capture(
        "fill_missing",
        StepType.TEMPORAL_TRANSFORM,
        df,
        result,
        {
            "transform_name": "fill_missing",
            "columns": columns,
            "strategy": strategy,
            "group_keys": group_keys,
        },
    )
    return result


def clip_outliers(
    df: AnyDataFrame,
    columns: list[str],
    lower_pct: float = 0.01,
    upper_pct: float = 0.99,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Cap and floor outliers at percentile boundaries.

    Replaces values below the ``lower_pct`` percentile with that percentile's
    value, and values above ``upper_pct`` with that percentile's value.

    Args:
        df: Input DataFrame.
        columns: Numeric columns to clip.
        lower_pct: Lower percentile boundary (0–1).
        upper_pct: Upper percentile boundary (0–1).
        backend: Execution backend.

    Returns:
        DataFrame with clipped columns.

    Raises:
        ValueError: If percentile bounds are not in [0, 1] or lower >= upper.

    Example:
        >>> df = clip_outliers(df, ["income", "balance"], lower_pct=0.01, upper_pct=0.99)
    """
    if not (0 <= lower_pct < upper_pct <= 1):
        raise ValueError(
            f"Percentile bounds must satisfy 0 <= lower_pct < upper_pct <= 1, "
            f"got lower_pct={lower_pct}, upper_pct={upper_pct}."
        )
    logger.debug("clip_outliers", columns=columns, lower_pct=lower_pct, upper_pct=upper_pct)

    if backend == BackendType.PANDAS:
        result = df.copy()
        for col in columns:
            lo = result[col].quantile(lower_pct)
            hi = result[col].quantile(upper_pct)
            result[col] = result[col].clip(lower=lo, upper=hi)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, when

        result = df
        for col in columns:
            bounds = result.approxQuantile(col, [lower_pct, upper_pct], 0.01)
            lo, hi = bounds[0], bounds[1]
            result = result.withColumn(
                col,
                when(sc(col) < lo, lo)
                .when(sc(col) > hi, hi)
                .otherwise(sc(col))
            )
    else:
        raise ValueError(f"Unsupported backend: {backend}")
    _capture(
        "clip_outliers",
        StepType.TEMPORAL_TRANSFORM,
        df,
        result,
        {
            "transform_name": "clip_outliers",
            "columns": columns,
            "lower_pct": lower_pct,
            "upper_pct": upper_pct,
        },
    )
    return result


def add_ewm(
    df: AnyDataFrame,
    entity_key: str | list[str],
    time_col: str,
    value_cols: list[str],
    halflife: float = 3,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add exponentially weighted moving average columns within each entity.

    Adds ``{col}_ewm_{halflife}`` for each column in ``value_cols``.

    Args:
        df: Input panel DataFrame sorted by (entity, time).
        entity_key: Entity grouping key(s).
        time_col: Time/period column for ordering.
        value_cols: Columns to compute EWM on.
        halflife: Half-life of the exponential decay (number of periods).
        backend: Execution backend.  Spark backend uses an approximation via
            a large rolling window with exponentially decaying weights.

    Returns:
        DataFrame with EWM columns added.

    Note:
        Spark does not have a native EWM function.  The Spark path uses an
        ordered window with a weighted sum approximation (30-period lookback).
        For exact EWM on Spark, use Pandas-on-Spark or collect to the driver.

    Example:
        >>> df = add_ewm(df, "account_id", "period", ["balance"], halflife=6)
    """
    keys = [entity_key] if isinstance(entity_key, str) else list(entity_key)
    logger.debug("add_ewm", keys=keys, time_col=time_col, halflife=halflife)

    if backend == BackendType.PANDAS:
        result = df.sort_values(keys + [time_col]).copy()
        for col in value_cols:
            out = f"{col}_ewm_{halflife}"
            result[out] = result.groupby(keys)[col].transform(
                lambda x, hl=halflife: x.ewm(halflife=hl, adjust=False).mean()
            )

    elif backend == BackendType.SPARK:
        import math
        from pyspark.sql.functions import col as sc, lag as spark_lag
        from pyspark.sql.window import Window

        # Approximate EWM via weighted rolling sum over last N periods
        alpha = 1 - math.exp(-math.log(2) / halflife)
        lookback = min(int(halflife * 10), 30)

        result = df
        for col in value_cols:
            out = f"{col}_ewm_{halflife}"
            w = Window.partitionBy(*keys).orderBy(time_col)

            # Accumulate weighted lags
            from pyspark.sql import functions as F
            num = sc(col).cast("double") * float((1 - alpha) ** 0)
            den = F.lit(float((1 - alpha) ** 0))
            for i in range(1, lookback + 1):
                w_i = float((1 - alpha) ** i)
                lagged = spark_lag(col, i).over(w)
                num = num + F.when(lagged.isNotNull(), lagged.cast("double") * w_i).otherwise(0)
                den = den + F.when(lagged.isNotNull(), F.lit(w_i)).otherwise(0)
            result = result.withColumn(out, num / den)
    else:
        raise ValueError(f"Unsupported backend: {backend}")
    _capture(
        "add_ewm",
        StepType.TEMPORAL_TRANSFORM,
        df,
        result,
        {
            "transform_name": "add_ewm",
            "entity_key": keys,
            "time_col": time_col,
            "value_cols": value_cols,
            "halflife": halflife,
        },
    )
    return result
