"""Dataset writers (URD 11.1, 14.4)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StorageFormat

logger = structlog.get_logger(__name__)


def write_dataset(
    df: AnyDataFrame,
    uri: str | Path,
    backend: BackendType = BackendType.PANDAS,
    format: StorageFormat = StorageFormat.PARQUET,
    partition_cols: list[str] | None = None,
    mode: str = "overwrite",
    options: dict[str, Any] | None = None,
) -> None:
    """Write a DataFrame to storage.

    Args:
        df: DataFrame to write.
        uri: Output path or URI.
        backend: Execution backend.
        format: Output storage format.
        partition_cols: Columns to partition by (Hive-style).
        mode: Write mode ('overwrite', 'append', 'error').
        options: Backend-specific write options.

    Raises:
        ValueError: If backend/format combination is unsupported.

    Example:
        >>> write_dataset(df, "output/accounts.parquet")
    """
    opts = options or {}
    uri_str = str(uri)
    logger.info(
        "write_dataset",
        uri=uri_str,
        backend=backend.value,
        format=format.value,
        partition_cols=partition_cols,
    )

    if backend == BackendType.PANDAS:
        _write_pandas(df, uri_str, format, partition_cols, mode, opts)
    elif backend == BackendType.SPARK:
        _write_spark(df, uri_str, format, partition_cols, mode, opts)
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    # Auto-capture into active LineageSession if present
    from data_prep_sdk.lineage.session import LineageSession
    session = LineageSession.get()
    if session is not None:
        dataset_id = Path(uri_str).stem
        session.register_write(dataset_id, df, uri_str)


def _write_pandas(
    df: AnyDataFrame,
    uri: str,
    format: StorageFormat,
    partition_cols: list[str] | None,
    mode: str,
    options: dict[str, Any],
) -> None:
    from pathlib import Path as _Path
    p = _Path(uri)

    if format == StorageFormat.PARQUET:
        if partition_cols:
            from data_prep_sdk.backends.arrow_utils import write_partitioned_dataset
            import pyarrow as pa
            tbl = pa.Table.from_pandas(df)
            existing = "overwrite_or_ignore" if mode == "overwrite" else "error"
            write_partitioned_dataset(tbl, uri, partition_cols, existing_data_behavior=existing)
        else:
            kw = dict(options)
            df.to_parquet(uri, index=False, **kw)

    elif format == StorageFormat.CSV:
        kw = dict(options)
        df.to_csv(uri, index=False, **kw)

    elif format == StorageFormat.JSON:
        kw = dict(options)
        df.to_json(uri, orient="records", lines=True, **kw)

    else:
        raise ValueError(f"Pandas writer does not support format '{format.value}'.")


def _write_spark(
    df: AnyDataFrame,
    uri: str,
    format: StorageFormat,
    partition_cols: list[str] | None,
    mode: str,
    options: dict[str, Any],
) -> None:
    fmt_map = {
        StorageFormat.PARQUET: "parquet",
        StorageFormat.CSV: "csv",
        StorageFormat.JSON: "json",
        StorageFormat.DELTA: "delta",
        StorageFormat.ICEBERG: "iceberg",
    }
    spark_format = fmt_map.get(format, "parquet")

    writer = df.write.format(spark_format).mode(mode)
    for k, v in options.items():
        writer = writer.option(k, v)

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    writer.save(uri)
