"""SDK-native grain and time continuity checks (URD 15.2, 15.4)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, ValidationEngine
from data_prep_sdk.contracts.validation_models import ValidationCheckResult

logger = structlog.get_logger(__name__)


def check_time_continuity(
    df: AnyDataFrame,
    entity_key: str | list[str],
    period_col: str,
    frequency: str = "M",
    backend: BackendType = BackendType.PANDAS,
) -> list[ValidationCheckResult]:
    """Check for missing periods in a panel DataFrame.

    Args:
        df: Entity-period panel DataFrame.
        entity_key: Entity identifier column(s).
        period_col: Period column.
        frequency: Expected period frequency ('M', 'Q', 'Y', 'D', 'W').
        backend: Execution backend.

    Returns:
        List of ValidationCheckResults for time continuity checks.
    """
    checks: list[ValidationCheckResult] = []
    keys = [entity_key] if isinstance(entity_key, str) else entity_key

    if backend == BackendType.PANDAS:
        import pandas as pd
        entities_with_gaps: list[str] = []
        try:
            for grp_key, grp in df.groupby(keys):
                periods = pd.to_datetime(grp[period_col].unique())
                if len(periods) < 2:
                    continue
                periods_sorted = sorted(periods)
                expected = pd.date_range(periods_sorted[0], periods_sorted[-1], freq=frequency)
                actual_set = set(periods_sorted)
                missing = [str(p) for p in expected if p not in actual_set]
                if missing:
                    key_str = str(grp_key)
                    entities_with_gaps.append(f"{key_str}: missing {missing[:3]}...")
        except Exception as exc:
            checks.append(
                ValidationCheckResult(
                    check_name="time_continuity",
                    passed=False,
                    engine=ValidationEngine.PANDERA,
                    failures=[f"Time continuity check error: {exc}"],
                    failure_count=1,
                )
            )
            return checks

        checks.append(
            ValidationCheckResult(
                check_name="time_continuity",
                passed=len(entities_with_gaps) == 0,
                engine=ValidationEngine.PANDERA,
                failures=entities_with_gaps[:10],
                failure_count=len(entities_with_gaps),
            )
        )

    elif backend == BackendType.SPARK:
        # Real Spark implementation using window lag to detect period gaps.
        # Computes the expected next period using a configurable offset and flags
        # entities where the actual next period does not equal the expected next period.
        try:
            from pyspark.sql import functions as F
            from pyspark.sql.window import Window

            freq_map = {"D": 1, "W": 7, "M": 1, "MS": 1, "Q": 3, "Y": 12, "A": 12}
            freq_months = freq_map.get(frequency.upper().rstrip("S"), 1)
            is_daily = frequency.upper() in ("D", "W")

            w = Window.partitionBy(*keys).orderBy(period_col)
            df_w = df.withColumn(
                "_prev_period",
                F.lag(F.to_date(F.col(period_col).cast("string"))).over(w),
            ).withColumn(
                "_expected_period",
                F.when(
                    F.col("_prev_period").isNotNull(),
                    F.date_add("_prev_period", freq_months) if is_daily
                    else F.add_months("_prev_period", freq_months),
                ),
            ).withColumn(
                "_has_gap",
                F.when(
                    F.col("_expected_period").isNotNull(),
                    F.to_date(F.col(period_col).cast("string")) != F.col("_expected_period"),
                ).otherwise(F.lit(False)),
            )

            gap_rows = df_w.filter("_has_gap = true")
            failure_count = gap_rows.count()
            if failure_count > 0:
                sample = gap_rows.select(*keys, period_col, "_expected_period").limit(10).collect()
                failures = [
                    f"entity={tuple(r[k] for k in keys)}: "
                    f"period={r[period_col]} expected={r['_expected_period']}"
                    for r in sample
                ]
            else:
                failures = []

            checks.append(
                ValidationCheckResult(
                    check_name="time_continuity",
                    passed=failure_count == 0,
                    engine=ValidationEngine.PANDERA,
                    failures=failures,
                    failure_count=failure_count,
                )
            )
        except Exception as exc:
            checks.append(
                ValidationCheckResult(
                    check_name="time_continuity",
                    passed=False,
                    engine=ValidationEngine.PANDERA,
                    failures=[f"Spark time continuity check error: {exc}"],
                    failure_count=1,
                )
            )

    return checks


def check_no_future_dates(
    df: AnyDataFrame,
    date_cols: list[str],
    reference_date: str | None = None,
    backend: BackendType = BackendType.PANDAS,
) -> list[ValidationCheckResult]:
    """Check that date columns contain no future dates.

    Args:
        df: Input DataFrame.
        date_cols: Columns to check.
        reference_date: Reference date string (defaults to today).
        backend: Execution backend.

    Returns:
        List of ValidationCheckResults.
    """
    checks: list[ValidationCheckResult] = []

    if backend == BackendType.PANDAS:
        import pandas as pd
        ref = pd.Timestamp(reference_date) if reference_date else pd.Timestamp.now()
        for col in date_cols:
            if col not in df.columns:
                continue
            future_count = int((pd.to_datetime(df[col]) > ref).sum())
            checks.append(
                ValidationCheckResult(
                    check_name=f"no_future_dates_{col}",
                    passed=future_count == 0,
                    engine=ValidationEngine.PANDERA,
                    failures=[f"{future_count} future dates in '{col}'"] if future_count else [],
                    failure_count=future_count,
                )
            )

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, current_date, count, when
        ref_expr = f"'{reference_date}'" if reference_date else "current_date()"
        for col in date_cols:
            if col not in df.columns:
                continue
            future_count = df.filter(f"{col} > {ref_expr}").count()
            checks.append(
                ValidationCheckResult(
                    check_name=f"no_future_dates_{col}",
                    passed=future_count == 0,
                    engine=ValidationEngine.PANDERA,
                    failures=[f"{future_count} future dates in '{col}'"] if future_count else [],
                    failure_count=future_count,
                )
            )

    return checks
