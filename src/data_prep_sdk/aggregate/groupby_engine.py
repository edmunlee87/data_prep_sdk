"""Config-driven aggregation engine with pre-image capture (URD 11.4, 13.2)."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.aggregation_models import AggregationRule, PreImageRecord, RollupSpec
from data_prep_sdk.contracts.enums import AggregationType, BackendType

logger = structlog.get_logger(__name__)


def run_aggregation(
    df: AnyDataFrame,
    spec: RollupSpec,
    backend: BackendType = BackendType.PANDAS,
    step_id: str | None = None,
) -> tuple[AnyDataFrame, PreImageRecord]:
    """Execute a rollup/aggregation specification and capture pre-image.

    Args:
        df: Input DataFrame.
        spec: Rollup specification with groupby keys and aggregation rules.
        backend: Execution backend.
        step_id: Step identifier for lineage.

    Returns:
        Tuple of (aggregated DataFrame, PreImageRecord for lineage).

    Example:
        >>> result, preimage = run_aggregation(df, spec, BackendType.PANDAS)
    """
    sid = step_id or str(uuid4())
    row_count = _row_count(df, backend)
    logger.info(
        "run_aggregation",
        spec_id=spec.spec_id,
        groupby_keys=spec.groupby_keys,
        rule_count=len(spec.rules),
        row_count_in=row_count,
    )

    preimage = PreImageRecord(
        step_id=sid,
        rule_id=spec.spec_id,
        grouping_keys=spec.groupby_keys,
        source_row_count=row_count,
        applied_filter=spec.pre_filter,
    )

    if spec.pre_filter:
        df = _apply_filter(df, spec.pre_filter, backend)

    if spec.sort_before_groupby:
        df = _sort(df, spec.groupby_keys, backend)

    result = _execute_agg(df, spec, backend)

    logger.info(
        "run_aggregation_complete",
        spec_id=spec.spec_id,
        row_count_out=_row_count(result, backend),
    )

    # Auto-capture into active LineageSession if present
    from data_prep_sdk.lineage.session import LineageSession
    from data_prep_sdk.contracts.enums import StepType
    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            step_name="run_aggregation",
            step_type=StepType.AGGREGATE,
            df_in=df,
            df_out=result,
            params=spec.model_dump(mode="json"),
        )

    return result, preimage


def _row_count(df: AnyDataFrame, backend: BackendType) -> int:
    if backend == BackendType.PANDAS:
        return len(df)
    return df.count()


def _apply_filter(df: AnyDataFrame, expr: str, backend: BackendType) -> AnyDataFrame:
    if backend == BackendType.PANDAS:
        return df.query(expr).copy()
    return df.filter(expr)


def _sort(df: AnyDataFrame, keys: list[str], backend: BackendType) -> AnyDataFrame:
    if backend == BackendType.PANDAS:
        return df.sort_values(keys).reset_index(drop=True)
    from pyspark.sql.functions import col as sc
    return df.orderBy(*keys)


def _execute_agg(
    df: AnyDataFrame, spec: RollupSpec, backend: BackendType
) -> AnyDataFrame:
    if backend == BackendType.PANDAS:
        return _pandas_agg(df, spec)
    return _spark_agg(df, spec)


def _pandas_agg(df: AnyDataFrame, spec: RollupSpec) -> AnyDataFrame:
    import pandas as pd

    # Use NamedAgg so multiple rules on the same source column work
    named_aggs: dict[str, Any] = {}
    for rule in spec.rules:
        fn = _pandas_agg_fn(rule, df)
        named_aggs[rule.output_column] = pd.NamedAgg(column=rule.source_column, aggfunc=fn)

    grouped = df.groupby(spec.groupby_keys, as_index=False)
    result: pd.DataFrame = grouped.agg(**named_aggs)

    # Add passthrough columns (first value)
    for col in spec.passthrough_columns:
        if col in df.columns and col not in result.columns:
            pass_vals = df.groupby(spec.groupby_keys)[col].first().reset_index()
            result = result.merge(pass_vals, on=spec.groupby_keys, how="left")

    return result


def _pandas_agg_fn(rule: AggregationRule, df: AnyDataFrame) -> Any:
    """Map an AggregationRule to a pandas aggregation function/callable."""
    import numpy as np

    agg_map: dict[AggregationType, Any] = {
        AggregationType.SUM: "sum",
        AggregationType.MEAN: "mean",
        AggregationType.MIN: "min",
        AggregationType.MAX: "max",
        AggregationType.COUNT: "count",
        AggregationType.DISTINCT_COUNT: "nunique",
        AggregationType.FIRST: "first",
        AggregationType.LAST: "last",
        AggregationType.EARLIEST_DATE: "min",
        AggregationType.LATEST_DATE: "max",
    }
    if rule.agg_type == AggregationType.WEIGHTED_MEAN:
        weight_col = rule.weight_column
        if weight_col is None:
            raise ValueError(
                f"AggregationType.WEIGHTED_MEAN requires weight_column to be set "
                f"on rule '{rule.rule_id}'."
            )
        return lambda x, w=df[weight_col]: np.average(x, weights=w.loc[x.index])

    if rule.agg_type == AggregationType.LATEST_NON_NULL:
        return lambda x: x.dropna().iloc[-1] if not x.dropna().empty else None

    if rule.agg_type == AggregationType.PERCENTILE:
        pct = (rule.percentile or 50.0) / 100.0
        return lambda x, p=pct: x.quantile(p)

    if rule.agg_type == AggregationType.ARRAY_COLLECT:
        return list

    return agg_map.get(rule.agg_type, "sum")


def _spark_agg(df: AnyDataFrame, spec: RollupSpec) -> AnyDataFrame:
    from pyspark.sql import functions as F

    agg_exprs = []
    for rule in spec.rules:
        expr = _spark_agg_expr(rule)
        agg_exprs.append(expr.alias(rule.output_column))

    result = df.groupBy(*spec.groupby_keys).agg(*agg_exprs)

    for col in spec.passthrough_columns:
        if col in df.columns and col not in result.columns:
            pass_df = df.groupBy(*spec.groupby_keys).agg(F.first(col).alias(col))
            result = result.join(pass_df, on=spec.groupby_keys, how="left")

    return result


def _spark_agg_expr(rule: AggregationRule) -> Any:
    from pyspark.sql import functions as F

    agg_map = {
        AggregationType.SUM: lambda c: F.sum(c),
        AggregationType.MEAN: lambda c: F.avg(c),
        AggregationType.MIN: lambda c: F.min(c),
        AggregationType.MAX: lambda c: F.max(c),
        AggregationType.COUNT: lambda c: F.count(c),
        AggregationType.DISTINCT_COUNT: lambda c: F.countDistinct(c),
        AggregationType.FIRST: lambda c: F.first(c, ignorenulls=True),
        AggregationType.LAST: lambda c: F.last(c, ignorenulls=True),
        AggregationType.LATEST_NON_NULL: lambda c: F.last(c, ignorenulls=True),
        AggregationType.EARLIEST_DATE: lambda c: F.min(c),
        AggregationType.LATEST_DATE: lambda c: F.max(c),
        AggregationType.ARRAY_COLLECT: lambda c: F.collect_list(c),
    }

    if rule.agg_type == AggregationType.WEIGHTED_MEAN:
        if rule.weight_column is None:
            raise ValueError(f"WEIGHTED_MEAN requires weight_column on rule '{rule.rule_id}'.")
        return (
            F.sum(F.col(rule.source_column) * F.col(rule.weight_column)) /
            F.sum(F.col(rule.weight_column))
        )

    if rule.agg_type == AggregationType.PERCENTILE:
        pct = (rule.percentile or 50.0) / 100.0
        return F.percentile_approx(rule.source_column, pct)

    if rule.agg_type == AggregationType.CUSTOM_EXPRESSION and rule.expression:
        return F.expr(rule.expression)

    fn = agg_map.get(rule.agg_type)
    if fn is None:
        raise ValueError(
            f"Unsupported AggregationType '{rule.agg_type.value}' in Spark backend. "
            "Use CUSTOM_EXPRESSION for non-standard aggregations."
        )
    return fn(rule.source_column)
