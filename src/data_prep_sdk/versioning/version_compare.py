"""Version compare engine (URD 48)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.contracts.version_models import VersionCompareResult
from data_prep_sdk.config.schemas import ComparePolicyConfig

logger = structlog.get_logger(__name__)


def compare_versions(
    df_base: AnyDataFrame,
    df_compare: AnyDataFrame,
    base_version_id: str,
    compare_version_id: str,
    policy: ComparePolicyConfig,
    backend: BackendType = BackendType.PANDAS,
    schema_base: list[dict[str, Any]] | None = None,
    schema_compare: list[dict[str, Any]] | None = None,
) -> VersionCompareResult:
    """Compare two dataset versions for schema, row count, and metric deltas (URD 48).

    Args:
        df_base: Base version DataFrame.
        df_compare: Compare version DataFrame.
        base_version_id: Base version identifier.
        compare_version_id: Compare version identifier.
        policy: Comparison policy configuration.
        backend: Execution backend.
        schema_base: Pre-computed base schema field list.
        schema_compare: Pre-computed compare schema field list.

    Returns:
        VersionCompareResult with deltas and materiality flags.

    Example:
        >>> result = compare_versions(df_v1, df_v2, "v1", "v2", policy)
        >>> print(result.row_count_delta, result.materiality_flags)
    """
    logger.info(
        "version_compare_start",
        base=base_version_id,
        compare=compare_version_id,
    )

    schema_delta = {}
    row_count_base = row_count_compare = row_count_delta = None
    metric_deltas: dict[str, float] = {}
    materiality_flags: list[str] = []

    # Schema diff
    if policy.compare_schema:
        schema_delta = _compare_schemas(schema_base or [], schema_compare or [])

    # Row count delta
    if policy.compare_row_count:
        row_count_base = _row_count(df_base, backend)
        row_count_compare = _row_count(df_compare, backend)
        row_count_delta = row_count_compare - row_count_base
        pct = abs(row_count_delta) / max(1, row_count_base)
        if pct > policy.materiality_threshold_pct:
            materiality_flags.append(
                f"row_count_delta={row_count_delta} ({pct:.2%}) exceeds materiality threshold"
            )

    # Metric deltas
    if policy.compare_control_totals and policy.control_total_columns:
        for col in policy.control_total_columns:
            try:
                base_sum = _col_sum(df_base, col, backend)
                cmp_sum = _col_sum(df_compare, col, backend)
                if base_sum is not None and cmp_sum is not None:
                    delta = float(cmp_sum) - float(base_sum)
                    metric_deltas[col] = delta
                    if base_sum != 0:
                        pct = abs(delta) / abs(float(base_sum))
                        if pct > policy.materiality_threshold_pct:
                            materiality_flags.append(
                                f"{col} sum delta={delta:.4f} ({pct:.2%}) is material"
                            )
            except Exception:
                pass

    result = VersionCompareResult(
        base_version_id=base_version_id,
        compare_version_id=compare_version_id,
        schema_delta=schema_delta,
        row_count_base=row_count_base,
        row_count_compare=row_count_compare,
        row_count_delta=row_count_delta,
        metric_deltas=metric_deltas,
        materiality_flags=materiality_flags,
    )
    logger.info(
        "version_compare_complete",
        materiality_flags=len(materiality_flags),
    )
    return result


def _compare_schemas(
    base: list[dict[str, Any]], compare: list[dict[str, Any]]
) -> dict[str, Any]:
    base_map = {f["name"]: f["dtype"] for f in base}
    cmp_map = {f["name"]: f["dtype"] for f in compare}
    added = {k: cmp_map[k] for k in cmp_map if k not in base_map}
    removed = {k: base_map[k] for k in base_map if k not in cmp_map}
    changed = {
        k: {"before": base_map[k], "after": cmp_map[k]}
        for k in base_map
        if k in cmp_map and base_map[k] != cmp_map[k]
    }
    return {"added": added, "removed": removed, "changed": changed}


def _row_count(df: AnyDataFrame, backend: BackendType) -> int:
    if backend == BackendType.PANDAS:
        return len(df)
    return df.count()


def _col_sum(df: AnyDataFrame, col: str, backend: BackendType) -> float | None:
    try:
        if backend == BackendType.PANDAS:
            return float(df[col].sum())
        return float(df.agg({col: "sum"}).collect()[0][0] or 0)
    except Exception:
        return None
