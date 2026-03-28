"""Execution context and policy contracts (URD 14.2-14.3, 22)."""

from __future__ import annotations

from typing import Any

from pydantic import Field

from data_prep_sdk.contracts.common_models import ImmutableModel
from data_prep_sdk.contracts.enums import BackendType, TraceLevel


class SparkExecutionContext(ImmutableModel):
    """Spark-specific execution controls (URD 14.2).

    Attributes:
        partition_keys: Columns used to partition output.
        repartition_count: Number of Spark partitions for repartition().
        coalesce_count: Number of Spark partitions for coalesce().
        sort_within_partition: Column(s) to sort within each partition.
        cache_hint: Whether to cache the DataFrame after this step.
        persist_storage_level: Spark StorageLevel name if persisting.
        broadcast_threshold_mb: Threshold for automatic broadcast join.
        memory_sensitive_mode: Reduce memory usage at cost of performance.
        skew_awareness: Enable skew mitigation hints.
        openlineage_enabled: Attach OpenLineageSparkListener.
    """

    partition_keys: list[str] = Field(default_factory=list)
    repartition_count: int | None = None
    coalesce_count: int | None = None
    sort_within_partition: list[str] = Field(default_factory=list)
    cache_hint: bool = False
    persist_storage_level: str | None = None
    broadcast_threshold_mb: int = 10
    memory_sensitive_mode: bool = False
    skew_awareness: bool = False
    openlineage_enabled: bool = False


class PandasExecutionContext(ImmutableModel):
    """pandas-specific execution controls (URD 14.3).

    Attributes:
        chunked_loading: Use chunked reading for large CSV/parquet files.
        chunk_size: Row chunk size for chunked reading.
        categorical_columns: Columns to cast to categorical dtype.
        arrow_backed_handoff: Use Arrow for interchange with Spark.
        memory_limit_mb: Soft memory limit; warn if exceeded.
        dtype_optimization: Apply memory-efficient dtype downcasting.
    """

    chunked_loading: bool = False
    chunk_size: int = 100_000
    categorical_columns: list[str] = Field(default_factory=list)
    arrow_backed_handoff: bool = False
    memory_limit_mb: int | None = None
    dtype_optimization: bool = True


class ExecutionContext(ImmutableModel):
    """Backend-agnostic execution context for a run step.

    Attributes:
        backend: Target execution backend.
        trace_level: Audit trace verbosity.
        deterministic_sort: Sort before groupby/window for determinism.
        timezone: Canonical timezone for timestamp operations.
        random_seed: Random seed for reproducibility.
        spark: Spark-specific controls (only used when backend=SPARK).
        pandas: pandas-specific controls (only used when backend=PANDAS).
    """

    backend: BackendType = BackendType.PANDAS
    trace_level: TraceLevel = TraceLevel.STANDARD
    deterministic_sort: bool = True
    timezone: str = "UTC"
    random_seed: int = 42
    spark: SparkExecutionContext = Field(default_factory=SparkExecutionContext)
    pandas: PandasExecutionContext = Field(default_factory=PandasExecutionContext)
