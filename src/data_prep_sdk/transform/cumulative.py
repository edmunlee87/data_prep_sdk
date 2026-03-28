"""Cumulative and expanding window features for panel/time-series data."""

from __future__ import annotations

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType

logger = structlog.get_logger(__name__)


def _capture_lineage(fn_name: str, input_df: AnyDataFrame, result: AnyDataFrame, params: dict) -> None:
    """Emit a lineage step to the active ``LineageSession`` (no-op if none)."""
    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(fn_name, StepType.TEMPORAL_TRANSFORM, input_df, result, params)


_CUMULATIVE_AGGS = frozenset({"sum", "count", "max", "min", "mean"})
_EXPANDING_AGGS = frozenset({"mean", "std", "min", "max", "sum", "count"})


def add_cumulative(
    df: AnyDataFrame,
    entity_key: str | list[str],
    time_col: str,
    value_cols: list[str],
    agg: str = "sum",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add cumulative aggregation columns within each entity ordered by time.

    Adds ``{col}_cumulative_{agg}`` for each column in ``value_cols``.
    Useful for computing inception-to-date totals, maximum-ever balances,
    cumulative event counts, etc.

    Args:
        df: Input panel DataFrame.
        entity_key: Entity grouping key(s).
        time_col: Time/period column used for ordering.
        value_cols: Numeric columns to accumulate.
        agg: Aggregation to apply — one of ``"sum"``, ``"count"``,
            ``"max"``, ``"min"``, ``"mean"``.
        backend: Execution backend.

    Returns:
        DataFrame with cumulative columns added.

    Raises:
        ValueError: If ``agg`` is not a supported aggregation.

    Example:
        >>> df = add_cumulative(df, "account_id", "period", ["payment"], agg="sum")
        # Adds "payment_cumulative_sum"
    """
    if agg not in _CUMULATIVE_AGGS:
        raise ValueError(
            f"Unsupported agg '{agg}'. Choose from: {sorted(_CUMULATIVE_AGGS)}"
        )
    keys = [entity_key] if isinstance(entity_key, str) else list(entity_key)
    logger.debug("add_cumulative", keys=keys, time_col=time_col, agg=agg)

    if backend == BackendType.PANDAS:
        result = df.sort_values(keys + [time_col]).copy()
        for col in value_cols:
            out = f"{col}_cumulative_{agg}"
            grp = result.groupby(keys)[col]
            if agg == "sum":
                result[out] = grp.cumsum()
            elif agg == "count":
                result[out] = grp.cumcount() + 1
            elif agg == "max":
                result[out] = grp.cummax()
            elif agg == "min":
                result[out] = grp.cummin()
            elif agg == "mean":
                result[out] = grp.transform(lambda x: x.expanding().mean())

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import (
            col as sc, sum as spark_sum, count as spark_count,
            max as spark_max, min as spark_min, avg,
        )
        from pyspark.sql.window import Window

        w = Window.partitionBy(*keys).orderBy(time_col).rowsBetween(
            Window.unboundedPreceding, 0
        )
        agg_fn_map = {
            "sum": spark_sum,
            "count": spark_count,
            "max": spark_max,
            "min": spark_min,
            "mean": avg,
        }
        agg_fn = agg_fn_map[agg]
        result = df
        for col in value_cols:
            out = f"{col}_cumulative_{agg}"
            result = result.withColumn(out, agg_fn(sc(col)).over(w))
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    _capture_lineage(
        "add_cumulative",
        df,
        result,
        {
            "transform_name": "add_cumulative",
            "entity_key": keys,
            "time_col": time_col,
            "value_cols": value_cols,
            "agg": agg,
        },
    )
    return result


def add_expanding_stats(
    df: AnyDataFrame,
    entity_key: str | list[str],
    time_col: str,
    value_cols: list[str],
    agg: list[str] | None = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add expanding (inception-to-date) statistics within each entity.

    For each column in ``value_cols`` and each aggregation in ``agg``, adds
    a column named ``{col}_expanding_{agg}``.  Expanding stats give the
    running statistic from the entity's first observed period up to and
    including the current period.

    Args:
        df: Input panel DataFrame.
        entity_key: Entity grouping key(s).
        time_col: Time/period column used for ordering.
        value_cols: Numeric columns to compute expanding stats on.
        agg: List of aggregations.  Supported: ``"mean"``, ``"std"``,
            ``"min"``, ``"max"``, ``"sum"``, ``"count"``.
            Defaults to ``["mean", "std"]``.
        backend: Execution backend.

    Returns:
        DataFrame with expanding statistic columns added.

    Raises:
        ValueError: If any aggregation is unsupported.

    Example:
        >>> df = add_expanding_stats(
        ...     df, "account_id", "period", ["balance"],
        ...     agg=["mean", "std", "min", "max"]
        ... )
        # Adds balance_expanding_mean, balance_expanding_std, etc.
    """
    agg_list = agg or ["mean", "std"]
    bad = set(agg_list) - _EXPANDING_AGGS
    if bad:
        raise ValueError(
            f"Unsupported agg(s): {sorted(bad)}. "
            f"Choose from: {sorted(_EXPANDING_AGGS)}"
        )
    keys = [entity_key] if isinstance(entity_key, str) else list(entity_key)
    logger.debug("add_expanding_stats", keys=keys, time_col=time_col, agg=agg_list)

    if backend == BackendType.PANDAS:
        result = df.sort_values(keys + [time_col]).copy()
        for col in value_cols:
            grp = result.groupby(keys)[col]
            for a in agg_list:
                out = f"{col}_expanding_{a}"
                if a == "mean":
                    result[out] = grp.transform(lambda x: x.expanding().mean())
                elif a == "std":
                    result[out] = grp.transform(lambda x: x.expanding().std())
                elif a == "min":
                    result[out] = grp.transform(lambda x: x.expanding().min())
                elif a == "max":
                    result[out] = grp.transform(lambda x: x.expanding().max())
                elif a == "sum":
                    result[out] = grp.transform(lambda x: x.expanding().sum())
                elif a == "count":
                    result[out] = grp.transform(lambda x: x.expanding().count())

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import (
            col as sc, sum as spark_sum, count as spark_count,
            max as spark_max, min as spark_min, avg, stddev,
        )
        from pyspark.sql.window import Window

        w = Window.partitionBy(*keys).orderBy(time_col).rowsBetween(
            Window.unboundedPreceding, 0
        )
        agg_fn_map = {
            "sum": spark_sum,
            "count": spark_count,
            "max": spark_max,
            "min": spark_min,
            "mean": avg,
            "std": stddev,
        }
        result = df
        for col in value_cols:
            for a in agg_list:
                out = f"{col}_expanding_{a}"
                result = result.withColumn(out, agg_fn_map[a](sc(col)).over(w))
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    _capture_lineage(
        "add_expanding_stats",
        df,
        result,
        {
            "transform_name": "add_expanding_stats",
            "entity_key": keys,
            "time_col": time_col,
            "value_cols": value_cols,
            "agg": agg_list,
        },
    )
    return result
