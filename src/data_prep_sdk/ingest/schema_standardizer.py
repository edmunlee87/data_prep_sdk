"""Column name and dtype standardization (URD 11.1)."""

from __future__ import annotations

import re
from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType

logger = structlog.get_logger(__name__)

_CLEAN_PATTERN = re.compile(r"[^\w]")


def standardize_column_names(
    df: AnyDataFrame,
    backend: BackendType = BackendType.PANDAS,
    lower: bool = True,
    replace_spaces: bool = True,
    strip_special: bool = True,
) -> AnyDataFrame:
    """Standardize column names.

    Args:
        df: Input DataFrame.
        backend: Execution backend.
        lower: Convert to lowercase.
        replace_spaces: Replace spaces with underscores.
        strip_special: Remove non-alphanumeric/underscore chars.

    Returns:
        DataFrame with standardized column names.

    Example:
        >>> df = standardize_column_names(df, backend=BackendType.PANDAS)
    """
    if backend == BackendType.PANDAS:
        cols = list(df.columns)
        mapping = {}
        for c in cols:
            new = str(c)
            if lower:
                new = new.lower()
            if replace_spaces:
                new = new.replace(" ", "_")
            if strip_special:
                new = _CLEAN_PATTERN.sub("", new)
            mapping[c] = new
        logger.debug("standardize_column_names", renames=mapping)
        result = df.rename(columns=mapping)

    elif backend == BackendType.SPARK:
        result = df
        for old in df.columns:
            new = str(old)
            if lower:
                new = new.lower()
            if replace_spaces:
                new = new.replace(" ", "_")
            if strip_special:
                new = _CLEAN_PATTERN.sub("", new)
            if new != old:
                result = result.withColumnRenamed(old, new)
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    # Auto-capture into active LineageSession if present
    from data_prep_sdk.lineage.session import LineageSession
    from data_prep_sdk.contracts.enums import StepType
    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            step_name="standardize_column_names",
            step_type=StepType.STANDARDIZE,
            df_in=df,
            df_out=result,
            params={"lower": lower, "replace_spaces": replace_spaces, "strip_special": strip_special},
        )

    return result


def standardize_dtypes(
    df: AnyDataFrame,
    dtype_map: dict[str, str],
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Cast columns to specified dtypes.

    Args:
        df: Input DataFrame.
        dtype_map: Column -> dtype string mapping.
        backend: Execution backend.

    Returns:
        DataFrame with cast columns.
    """
    if backend == BackendType.PANDAS:
        import pandas as pd
        result = df.copy()
        for col, dtype in dtype_map.items():
            if col in result.columns:
                try:
                    result[col] = result[col].astype(dtype)
                except Exception as exc:
                    logger.warning("dtype cast failed", column=col, dtype=dtype, error=str(exc))
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as spark_col
        result = df
        for col_name, dtype in dtype_map.items():
            if col_name in df.columns:
                result = result.withColumn(col_name, spark_col(col_name).cast(dtype))
        return result
    else:
        raise ValueError(f"Unsupported backend: {backend}")


def normalize_timestamps(
    df: AnyDataFrame,
    timestamp_columns: list[str],
    timezone: str = "UTC",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Normalize timestamp columns to UTC or the specified timezone.

    Args:
        df: Input DataFrame.
        timestamp_columns: Columns containing timestamps or dates.
        timezone: Target timezone string.
        backend: Execution backend.

    Returns:
        DataFrame with normalized timestamp columns.
    """
    if backend == BackendType.PANDAS:
        import pandas as pd
        result = df.copy()
        for col in timestamp_columns:
            if col in result.columns:
                result[col] = pd.to_datetime(result[col], utc=True)
                if timezone != "UTC":
                    result[col] = result[col].dt.tz_convert(timezone)
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as spark_col, to_timestamp, to_utc_timestamp
        result = df
        for col_name in timestamp_columns:
            if col_name in df.columns:
                result = result.withColumn(
                    col_name,
                    to_utc_timestamp(spark_col(col_name).cast("timestamp"), timezone),
                )
        return result
    else:
        raise ValueError(f"Unsupported backend: {backend}")
