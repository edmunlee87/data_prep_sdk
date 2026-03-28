"""Grain management and validation (URD 11.2, 15.2)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.contracts.key_models import GrainContract
from data_prep_sdk.contracts.validation_models import ValidationCheckResult, ValidationResult
from data_prep_sdk.contracts.enums import ValidationEngine

logger = structlog.get_logger(__name__)


def check_grain(
    df: AnyDataFrame,
    grain: GrainContract,
    backend: BackendType = BackendType.PANDAS,
) -> ValidationResult:
    """Validate that the DataFrame conforms to the declared grain.

    Checks:
    - No duplicate rows at grain keys.
    - All grain key columns present.
    - No all-null grain key values.

    Args:
        df: Input DataFrame.
        grain: Declared grain contract.
        backend: Execution backend.

    Returns:
        ValidationResult with grain_checks populated.

    Example:
        >>> result = check_grain(df, grain, BackendType.PANDAS)
        >>> if not result.passed:
        ...     print(result.grain_checks)
    """
    checks: list[ValidationCheckResult] = []
    all_keys = grain.all_grain_keys

    # --- column presence check ---
    cols = list(df.columns) if backend == BackendType.PANDAS else df.columns
    missing_cols = [k for k in all_keys if k not in cols]
    checks.append(
        ValidationCheckResult(
            check_name="grain_keys_present",
            passed=len(missing_cols) == 0,
            engine=ValidationEngine.PANDERA,
            failures=[f"Missing grain key columns: {missing_cols}"] if missing_cols else [],
        )
    )
    if missing_cols:
        return ValidationResult(
            passed=False,
            engine=ValidationEngine.PANDERA,
            grain_checks=checks,
            total_failures=len(checks),
        )

    # --- duplicate check ---
    dup_count = _count_duplicates(df, all_keys, backend)
    checks.append(
        ValidationCheckResult(
            check_name="grain_uniqueness",
            passed=dup_count == 0,
            engine=ValidationEngine.PANDERA,
            failures=[f"{dup_count} duplicate rows at grain {all_keys}"] if dup_count else [],
            failure_count=dup_count,
        )
    )

    # --- null grain key check ---
    null_key_failures = _check_null_keys(df, all_keys, backend)
    checks.append(
        ValidationCheckResult(
            check_name="grain_keys_not_null",
            passed=len(null_key_failures) == 0,
            engine=ValidationEngine.PANDERA,
            failures=null_key_failures,
            failure_count=len(null_key_failures),
        )
    )

    total_failures = sum(1 for c in checks if not c.passed)
    return ValidationResult(
        passed=total_failures == 0,
        engine=ValidationEngine.PANDERA,
        grain_checks=checks,
        total_failures=total_failures,
    )


def _count_duplicates(
    df: AnyDataFrame, keys: list[str], backend: BackendType
) -> int:
    if not keys:
        return 0
    if backend == BackendType.PANDAS:
        return int(df.duplicated(subset=keys).sum())
    elif backend == BackendType.SPARK:
        total = df.count()
        distinct = df.select(keys).distinct().count()
        return max(0, total - distinct)
    return 0


def _check_null_keys(
    df: AnyDataFrame, keys: list[str], backend: BackendType
) -> list[str]:
    failures: list[str] = []
    if backend == BackendType.PANDAS:
        for k in keys:
            if k in df.columns:
                null_count = int(df[k].isna().sum())
                if null_count > 0:
                    failures.append(f"Column '{k}' has {null_count} null values in grain key.")
    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, count, when
        for k in keys:
            if k in df.columns:
                null_count = df.filter(sc(k).isNull()).count()
                if null_count > 0:
                    failures.append(f"Column '{k}' has {null_count} null values in grain key.")
    return failures


def enforce_grain(
    df: AnyDataFrame,
    grain: GrainContract,
    deduplicate: bool = True,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Enforce grain by deduplicating if requested.

    Args:
        df: Input DataFrame.
        grain: Declared grain contract.
        deduplicate: If True, drop duplicates at grain; else raise on duplicate.
        backend: Execution backend.

    Returns:
        DataFrame with grain enforced.

    Raises:
        ValueError: If deduplicate=False and duplicates are found.
    """
    all_keys = grain.all_grain_keys
    dup_count = _count_duplicates(df, all_keys, backend)

    if dup_count > 0:
        if deduplicate:
            logger.warning(
                "enforce_grain: deduplicating",
                duplicate_count=dup_count,
                grain_keys=all_keys,
            )
            if backend == BackendType.PANDAS:
                return df.drop_duplicates(subset=all_keys).reset_index(drop=True)
            elif backend == BackendType.SPARK:
                return df.dropDuplicates(all_keys)
        else:
            raise ValueError(
                f"enforce_grain(): {dup_count} duplicate rows at grain keys {all_keys}. "
                "Set deduplicate=True or resolve upstream."
            )
    return df
