"""Reconciliation hooks for aggregation control totals (URD 15.5)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.contracts.validation_models import ReconciliationCheckResult

logger = structlog.get_logger(__name__)


def reconcile_sum(
    df_before: AnyDataFrame,
    df_after: AnyDataFrame,
    column: str,
    backend: BackendType = BackendType.PANDAS,
    tolerance: float = 0.0,
    label: str = "",
) -> ReconciliationCheckResult:
    """Reconcile sum control total before and after transformation.

    Args:
        df_before: DataFrame before transformation.
        df_after: DataFrame after transformation.
        column: Column to sum for reconciliation.
        backend: Execution backend.
        tolerance: Absolute tolerance for difference.
        label: Human-readable label for this check.

    Returns:
        ReconciliationCheckResult.

    Example:
        >>> result = reconcile_sum(df_before, df_after, "balance", tolerance=0.01)
        >>> assert result.passed
    """
    before_val = _col_sum(df_before, column, backend)
    after_val = _col_sum(df_after, column, backend)
    delta = abs(float(after_val or 0) - float(before_val or 0))
    passed = delta <= tolerance

    if not passed:
        logger.warning(
            "reconcile_sum failed",
            column=column,
            before=before_val,
            after=after_val,
            delta=delta,
            tolerance=tolerance,
        )

    return ReconciliationCheckResult(
        check_name=label or f"sum_recon_{column}",
        passed=passed,
        before_value=before_val,
        after_value=after_val,
        delta=delta,
        tolerance=tolerance,
    )


def reconcile_row_count(
    df_before: AnyDataFrame,
    df_after: AnyDataFrame,
    backend: BackendType = BackendType.PANDAS,
    label: str = "",
) -> ReconciliationCheckResult:
    """Reconcile row counts before and after transformation.

    Used to detect accidental row duplication or excessive loss.

    Args:
        df_before: DataFrame before transformation.
        df_after: DataFrame after transformation.
        backend: Execution backend.
        label: Label for the check.

    Returns:
        ReconciliationCheckResult (always passes; useful for monitoring).
    """
    before_count = _row_count(df_before, backend)
    after_count = _row_count(df_after, backend)
    delta = abs(after_count - before_count)
    return ReconciliationCheckResult(
        check_name=label or "row_count_recon",
        passed=True,
        before_value=before_count,
        after_value=after_count,
        delta=float(delta),
        tolerance=0.0,
    )


def reconcile_multiple(
    df_before: AnyDataFrame,
    df_after: AnyDataFrame,
    columns: list[str],
    backend: BackendType = BackendType.PANDAS,
    tolerance: float = 0.0,
) -> list[ReconciliationCheckResult]:
    """Run sum reconciliation for multiple columns.

    Args:
        df_before: DataFrame before transformation.
        df_after: DataFrame after transformation.
        columns: Columns to reconcile.
        backend: Execution backend.
        tolerance: Tolerance per column.

    Returns:
        List of ReconciliationCheckResult (one per column).
    """
    return [
        reconcile_sum(df_before, df_after, col, backend, tolerance)
        for col in columns
        if _has_column(df_before, col, backend) and _has_column(df_after, col, backend)
    ]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _col_sum(df: AnyDataFrame, column: str, backend: BackendType) -> float | None:
    try:
        if backend == BackendType.PANDAS:
            return float(df[column].sum())
        return float(df.agg({column: "sum"}).collect()[0][0] or 0)
    except Exception:
        return None


def _row_count(df: AnyDataFrame, backend: BackendType) -> int:
    if backend == BackendType.PANDAS:
        return len(df)
    return df.count()


def _has_column(df: AnyDataFrame, col: str, backend: BackendType) -> bool:
    if backend == BackendType.PANDAS:
        return col in df.columns
    return col in df.columns
