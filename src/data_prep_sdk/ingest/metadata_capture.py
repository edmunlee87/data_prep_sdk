"""Dataset metadata capture at ingest time (URD 11.1, 33.3)."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.dataset_models import (
    DatasetManifest,
    PartitionSummary,
    SchemaField,
    SchemaSnapshot,
)
from data_prep_sdk.contracts.enums import BackendType, StorageFormat


def capture_dataset_metadata(
    df: AnyDataFrame,
    *,
    dataset_logical_name: str,
    backend: BackendType = BackendType.PANDAS,
    source_system: str | None = None,
    storage_uri: str | None = None,
    storage_format: StorageFormat = StorageFormat.PARQUET,
    reporting_date: str | None = None,
    run_id: str | None = None,
    step_id: str | None = None,
    partition_keys: list[str] | None = None,
) -> DatasetManifest:
    """Capture metadata for a loaded dataset.

    Args:
        df: The loaded DataFrame.
        dataset_logical_name: Human-readable dataset name.
        backend: Execution backend.
        source_system: Originating system name.
        storage_uri: Physical URI where data was loaded from.
        storage_format: File format.
        reporting_date: Reporting/snapshot date if applicable.
        run_id: Current run identifier.
        step_id: Step identifier within the run.
        partition_keys: Partition key columns if applicable.

    Returns:
        DatasetManifest populated with schema and row count.

    Example:
        >>> manifest = capture_dataset_metadata(df, dataset_logical_name="accounts")
    """
    schema = _extract_schema(df, backend)
    snapshot = SchemaSnapshot(
        dataset_id=str(uuid4()),
        fields=schema,
    )
    row_count = _get_row_count(df, backend)

    partition_summary = None
    if partition_keys:
        partition_summary = PartitionSummary(partition_keys=partition_keys)

    extra: dict[str, Any] = {}
    if reporting_date:
        extra["reporting_date"] = reporting_date

    return DatasetManifest(
        dataset_logical_name=dataset_logical_name,
        source_system=source_system,
        backend=backend,
        storage_uri=storage_uri,
        storage_format=storage_format,
        schema_snapshot=snapshot,
        partition_summary=partition_summary,
        row_count=row_count,
        run_id=run_id,
        step_id=step_id,
        extra=extra,
    )


def _extract_schema(df: AnyDataFrame, backend: BackendType) -> list[SchemaField]:
    if backend == BackendType.PANDAS:
        fields = []
        for col in df.columns:
            fields.append(
                SchemaField(
                    name=str(col),
                    dtype=str(df[col].dtype),
                    nullable=bool(df[col].isna().any()),
                )
            )
        return fields
    elif backend == BackendType.SPARK:
        return [
            SchemaField(
                name=f.name,
                dtype=str(f.dataType),
                nullable=f.nullable,
            )
            for f in df.schema.fields
        ]
    else:
        raise ValueError(f"Unsupported backend: {backend}")


def _get_row_count(df: AnyDataFrame, backend: BackendType) -> int:
    if backend == BackendType.PANDAS:
        return len(df)
    elif backend == BackendType.SPARK:
        return df.count()
    return 0
