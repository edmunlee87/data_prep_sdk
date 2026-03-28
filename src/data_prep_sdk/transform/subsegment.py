"""Subsegment and temporal regime assignment (URD 11.7)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType

logger = structlog.get_logger(__name__)


def assign_subsegment(
    df: AnyDataFrame,
    rules: list[dict[str, Any]],
    output_col: str = "subsegment",
    default_value: str = "unknown",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Assign subsegment labels based on ordered rule conditions.

    Rules are evaluated in order; first matching rule wins.
    Each rule is a dict with keys: 'condition' (expression string),
    'value' (label to assign).

    Args:
        df: Input DataFrame.
        rules: Ordered list of {'condition': str, 'value': str} dicts.
        output_col: Output column name.
        default_value: Value when no rule matches.
        backend: Execution backend.

    Returns:
        DataFrame with output_col added.

    Example:
        >>> rules = [
        ...     {"condition": "balance < 0", "value": "delinquent"},
        ...     {"condition": "balance >= 0", "value": "current"},
        ... ]
        >>> df = assign_subsegment(df, rules, output_col="status")
    """
    logger.info("assign_subsegment", rule_count=len(rules), output_col=output_col)

    if backend == BackendType.PANDAS:
        import numpy as np
        result = df.copy()
        result[output_col] = default_value
        for rule in reversed(rules):
            condition = rule["condition"]
            value = rule["value"]
            mask = result.eval(condition)
            result.loc[mask, output_col] = value
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import when, lit, col as sc

        expr = lit(default_value)
        for rule in reversed(rules):
            expr = when(df._jdf.schema(), rule["condition"]).otherwise(expr)

        # Use simpler approach via case expressions built with native Spark
        from pyspark.sql import functions as F

        case_expr = F.lit(default_value)
        for rule in reversed(rules):
            case_expr = F.when(F.expr(rule["condition"]), F.lit(rule["value"])).otherwise(case_expr)
        return df.withColumn(output_col, case_expr)

    raise ValueError(f"Unsupported backend: {backend}")


def assign_static_columns(
    df: AnyDataFrame,
    assignments: dict[str, Any],
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Assign static (constant) values to new or existing columns.

    Useful for attaching segment, booking_center, product_line, etc.

    Args:
        df: Input DataFrame.
        assignments: Column name -> literal value mapping.
        backend: Execution backend.

    Returns:
        DataFrame with assigned columns.
    """
    if backend == BackendType.PANDAS:
        result = df.copy()
        for col, value in assignments.items():
            result[col] = value
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import lit
        result = df
        for col, value in assignments.items():
            result = result.withColumn(col, lit(value))
        return result
    raise ValueError(f"Unsupported backend: {backend}")
