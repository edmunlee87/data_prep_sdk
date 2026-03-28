"""Dataset readers supporting pandas, Spark, parquet, CSV, Arrow (URD 11.1)."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.backends.arrow_utils import read_partitioned_dataset
from data_prep_sdk.contracts.enums import BackendType, StorageFormat

logger = structlog.get_logger(__name__)


def read_dataset(
    uri: str | Path,
    backend: BackendType = BackendType.PANDAS,
    format: StorageFormat = StorageFormat.PARQUET,
    columns: list[str] | None = None,
    filters: list[Any] | None = None,
    options: dict[str, Any] | None = None,
    spark_session: Any | None = None,
) -> Any:
    """Read a dataset from a local or remote URI.

    Args:
        uri: File path, directory path, or S3/GCS/ABFS URI.
        backend: Target execution backend.
        format: Storage format.
        columns: Column projection (None = all columns).
        filters: Predicate filters for partition pushdown.
        options: Backend-specific read options.
        spark_session: Optional SparkSession (required for Spark backend).

    Returns:
        pandas.DataFrame or pyspark.sql.DataFrame depending on backend.

    Raises:
        ValueError: If backend/format combination is unsupported.
        FileNotFoundError: If local path does not exist.

    Example:
        >>> df = read_dataset("data/accounts.parquet", backend=BackendType.PANDAS)
    """
    opts = options or {}
    uri_str = str(uri)
    logger.info("read_dataset", uri=uri_str, backend=backend.value, format=format.value)

    if backend == BackendType.PANDAS:
        result = _read_pandas(uri_str, format, columns, filters, opts)
    elif backend == BackendType.SPARK:
        result = _read_spark(uri_str, format, columns, filters, opts, spark_session)
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    # Auto-capture into active LineageSession if present
    from data_prep_sdk.lineage.session import LineageSession
    from data_prep_sdk.contracts.enums import StepType
    session = LineageSession.get()
    if session is not None:
        dataset_id = Path(uri_str).stem
        session.capture_step(
            step_name="read_dataset",
            step_type=StepType.INGEST,
            df_in=None,
            df_out=result,
            params={"uri": uri_str, "format": format.value},
            output_dataset_id=dataset_id,
        )
        # Also register the source as an entity so the reproducer can resolve it
        session.tracker.register_dataset_write(
            dataset_id=dataset_id,
            dataset_version_id=str(uuid4())[:8],
            uri=uri_str,
            parameters={"format": format.value},
        )

    return result


def _read_pandas(
    uri: str,
    format: StorageFormat,
    columns: list[str] | None,
    filters: list[Any] | None,
    options: dict[str, Any],
) -> Any:
    try:
        import pandas as pd
    except ImportError as exc:
        raise ImportError(
            "pandas required. Install with: pip install 'data-prep-sdk[pandas]'"
        ) from exc

    path = Path(uri)

    if format == StorageFormat.PARQUET:
        if path.is_dir():
            tbl = read_partitioned_dataset(uri, filters=filters, columns=columns)
            return tbl.to_pandas()
        kw: dict[str, Any] = {}
        if columns:
            kw["columns"] = columns
        if filters:
            kw["filters"] = filters
        kw.update(options)
        return pd.read_parquet(uri, **kw)

    elif format == StorageFormat.CSV:
        kw = {}
        if columns:
            kw["usecols"] = columns
        kw.update(options)
        return pd.read_csv(uri, **kw)

    elif format == StorageFormat.JSON:
        kw = {}
        kw.update(options)
        return pd.read_json(uri, **kw)

    else:
        raise ValueError(
            f"Pandas reader does not support format '{format.value}'. "
            "Use parquet, csv, or json."
        )


def _read_spark(
    uri: str,
    format: StorageFormat,
    columns: list[str] | None,
    filters: list[Any] | None,
    options: dict[str, Any],
    spark_session: Any | None,
) -> Any:
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise ImportError(
            "pyspark required. Install with: pip install 'data-prep-sdk[spark]'"
        ) from exc

    spark = spark_session or SparkSession.getActiveSession()
    if spark is None:
        raise RuntimeError(
            "No active SparkSession found. Create or pass a SparkSession explicitly."
        )

    fmt_map = {
        StorageFormat.PARQUET: "parquet",
        StorageFormat.CSV: "csv",
        StorageFormat.JSON: "json",
        StorageFormat.DELTA: "delta",
        StorageFormat.ICEBERG: "iceberg",
    }
    spark_format = fmt_map.get(format, "parquet")

    reader = spark.read.format(spark_format)
    for k, v in options.items():
        reader = reader.option(k, v)

    df = reader.load(uri)

    if filters:
        for filt in filters:
            if isinstance(filt, str):
                df = df.filter(filt)

    if columns:
        df = df.select(columns)

    return df
