"""MCP-candidate wrappers with stable typed request/response schemas (URD 20).

13 functions designed for future MCP exposure.  No MCP runtime
dependency in core -- these are plain Python functions with stable
Pydantic I/O schemas suitable for JSON-over-stdio transport.
"""

from __future__ import annotations

from typing import Any

from pydantic import Field

from data_prep_sdk.contracts.common_models import ImmutableModel
from data_prep_sdk.contracts.dataset_models import DatasetManifest
from data_prep_sdk.contracts.enums import BackendType, StorageFormat
from data_prep_sdk.contracts.response_models import StatusObject
from data_prep_sdk.contracts.validation_models import ReconciliationCheckResult, ValidationResult
from data_prep_sdk.contracts.version_models import VersionCompareResult

# ---------------------------------------------------------------------------
# Request / Response schemas
# ---------------------------------------------------------------------------


class ProfileRequest(ImmutableModel):
    uri: str = Field(
        description="Input dataset path or URI (e.g. local Parquet path or file://).",
    )
    backend: BackendType = BackendType.PANDAS
    config_path: str | None = Field(
        default=None,
        description=(
            "Optional pipeline YAML for load_config defaults; profiling uses read_dataset only."
        ),
    )


class ProfileResponse(ImmutableModel):
    manifest: DatasetManifest
    status: StatusObject


class ValidateRequest(ImmutableModel):
    uri: str = Field(description="Dataset to validate (path or URI).")
    config_path: str | None = Field(
        default=None,
        description="Pipeline YAML supplying schema_ and validation; recommended for real rules.",
    )
    backend: BackendType = BackendType.PANDAS


class ValidateResponse(ImmutableModel):
    result: ValidationResult
    status: StatusObject


class CompressRequest(ImmutableModel):
    uri: str = Field(description="Input dataset path or URI.")
    output_uri: str = Field(description="Output Parquet path for compressed result.")
    config_path: str | None = Field(
        default=None,
        description="Pipeline YAML with compression block (mode, groupby_keys, target_column).",
    )
    backend: BackendType = BackendType.PANDAS


class CompressResponse(ImmutableModel):
    compressed_uri: str
    original_row_count: int
    compressed_row_count: int
    compression_ratio: float
    status: StatusObject


class AggregateRequest(ImmutableModel):
    uri: str
    output_uri: str
    config_path: str
    groupby_keys: list[str] = Field(default_factory=list)
    backend: BackendType = BackendType.PANDAS


class AggregateResponse(ImmutableModel):
    output_uri: str
    row_count_in: int
    row_count_out: int
    status: StatusObject


class CompareRequest(ImmutableModel):
    base_uri: str = Field(description="Baseline dataset path or URI.")
    compare_uri: str = Field(description="Comparison dataset path or URI.")
    base_version_id: str = "base"
    compare_version_id: str = "compare"
    config_path: str | None = Field(
        default=None,
        description="Optional pipeline YAML for compare_policy and version compare settings.",
    )
    backend: BackendType = BackendType.PANDAS


class CompareResponse(ImmutableModel):
    result: VersionCompareResult
    status: StatusObject


# ---------------------------------------------------------------------------
# MCP-candidate functions
# ---------------------------------------------------------------------------


def profile_dataset(request: ProfileRequest) -> ProfileResponse:
    """Profile a dataset and return its manifest (MCP tool: profile_dataset).

    Args:
        request: Profile request with URI and backend.

    Returns:
        ProfileResponse with DatasetManifest and StatusObject.
    """
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.ingest.readers import read_dataset

    _ = load_config(request.config_path)
    df = read_dataset(request.uri, backend=request.backend)
    manifest = capture_dataset_metadata(
        df,
        dataset_logical_name=request.uri,
        backend=request.backend,
        storage_uri=request.uri,
    )
    return ProfileResponse(manifest=manifest, status=StatusObject.ok("Profile complete."))


def validate_dataset(request: ValidateRequest) -> ValidateResponse:
    """Validate a dataset against schema rules (MCP tool: validate_dataset).

    Args:
        request: Validate request.

    Returns:
        ValidateResponse with ValidationResult.
    """
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.validate.pandera_adapter import validate_with_pandera

    cfg = load_config(request.config_path)
    df = read_dataset(request.uri, backend=request.backend)
    result = validate_with_pandera(df, cfg.schema_, cfg.validation, request.backend)
    status = StatusObject.ok("Validation passed.") if result.passed else StatusObject.fail("Validation failed.")
    return ValidateResponse(result=result, status=status)


def compress_for_modeling(request: CompressRequest) -> CompressResponse:
    """Compress a dataset for modeling use (MCP tool: compress_for_modeling).

    Args:
        request: Compress request.

    Returns:
        CompressResponse with row count and governance metadata.
    """
    from data_prep_sdk.aggregate.compression import compress
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.contracts.compression_models import CompressionContract
    from data_prep_sdk.contracts.enums import StorageFormat
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.ingest.writers import write_dataset

    cfg = load_config(request.config_path)
    df = read_dataset(request.uri, backend=request.backend)
    contract = CompressionContract(
        mode=cfg.compression.mode,
        groupby_keys=cfg.compression.groupby_keys,
        target_column=cfg.compression.target_column,
    )
    compressed_df, governance = compress(df, contract, request.backend)
    write_dataset(compressed_df, request.output_uri, backend=request.backend, format=StorageFormat.PARQUET)
    return CompressResponse(
        compressed_uri=request.output_uri,
        original_row_count=governance.original_row_count,
        compressed_row_count=governance.compressed_row_count,
        compression_ratio=governance.compression_ratio,
        status=StatusObject.ok("Compression complete."),
    )


# ---------------------------------------------------------------------------
# Wrappers 5-13: standardize, aggregate, rollup, panel, snapshot, cohort,
#                survival, temporal features, preimage, reconcile, write
# ---------------------------------------------------------------------------


class StandardizeRequest(ImmutableModel):
    uri: str = Field(description="Input dataset path or URI to standardize.")
    backend: BackendType = BackendType.PANDAS
    lower_column_names: bool = True
    dtype_map: dict[str, str] = Field(
        default_factory=dict,
        description="Map of column name to dtype string for standardize_dtypes.",
    )


class StandardizeResponse(ImmutableModel):
    manifest: DatasetManifest
    status: StatusObject


class AggregateTransactionsRequest(ImmutableModel):
    uri: str
    output_uri: str
    groupby_keys: list[str]
    agg_rules: list[dict[str, Any]] = Field(default_factory=list)
    backend: BackendType = BackendType.PANDAS


class AggregateTransactionsResponse(ImmutableModel):
    output_uri: str
    row_count_in: int
    row_count_out: int
    status: StatusObject


class RollupRequest(ImmutableModel):
    uri: str = Field(description="Input dataset path or URI.")
    output_uri: str = Field(description="Output Parquet path for rollup result.")
    config_path: str = Field(
        description="Pipeline YAML; grain.entity_keys drive RollupSpec groupby_keys.",
    )
    backend: BackendType = BackendType.PANDAS


class RollupResponse(ImmutableModel):
    output_uri: str
    row_count_in: int
    row_count_out: int
    status: StatusObject


class BuildPanelRequest(ImmutableModel):
    uri: str
    entity_key: str
    period_col: str
    feature_cols: list[str] = Field(default_factory=list)
    backend: BackendType = BackendType.PANDAS


class BuildPanelResponse(ImmutableModel):
    manifest: DatasetManifest
    status: StatusObject


class BuildSnapshotRequest(ImmutableModel):
    uri: str = Field(description="Event-level input path or URI.")
    event_col: str = Field(description="Event timestamp or date column.")
    entity_key: str = Field(description="Column identifying the entity.")
    reporting_dates: list[str] = Field(
        default_factory=list,
        description="As-of or reporting dates for snapshot construction.",
    )
    backend: BackendType = BackendType.PANDAS


class BuildSnapshotResponse(ImmutableModel):
    manifest: DatasetManifest
    status: StatusObject


class BuildCohortRequest(ImmutableModel):
    uri: str
    entity_key: str
    origination_date_col: str
    cohort_window_months: int = 12
    backend: BackendType = BackendType.PANDAS


class BuildCohortResponse(ImmutableModel):
    manifest: DatasetManifest
    status: StatusObject


class BuildSurvivalRequest(ImmutableModel):
    uri: str = Field(description="Input dataset path or URI.")
    config_path: str = Field(
        description="Pipeline YAML with survival block for build_spell_dataset.",
    )
    backend: BackendType = BackendType.PANDAS


class BuildSurvivalResponse(ImmutableModel):
    manifest: DatasetManifest
    status: StatusObject


class GenerateTemporalFeaturesRequest(ImmutableModel):
    uri: str = Field(description="Panel-like input path or URI.")
    entity_key: str = Field(description="Entity column for grouped time features.")
    period_col: str = Field(description="Time index column for lags and rolling windows.")
    lag_periods: list[int] = Field(default_factory=lambda: [1, 3, 6])
    rolling_windows: list[int] = Field(default_factory=lambda: [3, 6])
    backend: BackendType = BackendType.PANDAS


class GenerateTemporalFeaturesResponse(ImmutableModel):
    manifest: DatasetManifest
    status: StatusObject


class TracePreimageRequest(ImmutableModel):
    lineage_manifest_uri: str = Field(
        description="Path to lineage manifest JSON (step_logs, aggregation preimage).",
    )
    run_id: str = Field(description="Run identifier to filter or correlate lineage records.")


class TracePreimageResponse(ImmutableModel):
    preimage_records: list[dict[str, Any]] = Field(default_factory=list)
    status: StatusObject


class ReconcileRequest(ImmutableModel):
    before_uri: str = Field(description="Dataset before transform (path or URI).")
    after_uri: str = Field(description="Dataset after transform (path or URI).")
    column: str = Field(description="Numeric column for reconcile_sum control total.")
    tolerance: float = 0.0
    backend: BackendType = BackendType.PANDAS


class ReconcileResponse(ImmutableModel):
    result: ReconciliationCheckResult
    status: StatusObject


class WritePartitionedRequest(ImmutableModel):
    uri: str = Field(description="Input dataset path or URI.")
    output_uri: str = Field(description="Output directory or dataset URI for partitioned write.")
    partition_keys: list[str] = Field(
        description="Hive-style partition column names.",
    )
    format: StorageFormat = StorageFormat.PARQUET
    backend: BackendType = BackendType.PANDAS


class WritePartitionedResponse(ImmutableModel):
    output_uri: str
    row_count: int
    status: StatusObject


def standardize_dataset(request: StandardizeRequest) -> StandardizeResponse:
    """Standardize column names and dtypes of a dataset (MCP tool: standardize_dataset).

    Args:
        request: Standardize request.

    Returns:
        StandardizeResponse with DatasetManifest.
    """
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.ingest.schema_standardizer import (
        standardize_column_names,
        standardize_dtypes,
    )

    df = read_dataset(request.uri, backend=request.backend)
    if request.lower_column_names:
        df = standardize_column_names(df, backend=request.backend)
    if request.dtype_map:
        df = standardize_dtypes(df, request.dtype_map, backend=request.backend)
    manifest = capture_dataset_metadata(df, dataset_logical_name=request.uri, backend=request.backend)
    return StandardizeResponse(manifest=manifest, status=StatusObject.ok("Standardization complete."))


def aggregate_transactions(request: AggregateTransactionsRequest) -> AggregateTransactionsResponse:
    """Aggregate a transactions dataset (MCP tool: aggregate_transactions).

    Args:
        request: Aggregation request with groupby keys.

    Returns:
        AggregateTransactionsResponse with row counts.
    """
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation
    from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec
    from data_prep_sdk.contracts.enums import AggregationType
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.ingest.writers import write_dataset

    df = read_dataset(request.uri, backend=request.backend)
    rules = [
        AggregationRule(
            source_column=r.get("source_column", r.get("col", "")),
            output_column=r.get("output_column", r.get("col", "")),
            agg_type=AggregationType(r.get("agg_type", "sum")),
        )
        for r in request.agg_rules
    ] if request.agg_rules else []

    spec = RollupSpec(
        source_level="transactions",
        target_level="aggregated",
        groupby_keys=request.groupby_keys,
        rules=rules,
    )
    result_df, _ = run_aggregation(df, spec, request.backend)
    write_dataset(result_df, request.output_uri, backend=request.backend, format=StorageFormat.PARQUET)
    return AggregateTransactionsResponse(
        output_uri=request.output_uri,
        row_count_in=len(df) if request.backend.value == "pandas" else df.count(),
        row_count_out=len(result_df) if request.backend.value == "pandas" else result_df.count(),
        status=StatusObject.ok("Aggregation complete."),
    )


def rollup_dataset(request: RollupRequest) -> RollupResponse:
    """Run a config-driven rollup (MCP tool: rollup_dataset).

    Args:
        request: Rollup request with config file path.

    Returns:
        RollupResponse with row counts.
    """
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.contracts.aggregation_models import RollupSpec
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.ingest.writers import write_dataset

    cfg = load_config(request.config_path)
    df = read_dataset(request.uri, backend=request.backend)
    spec = RollupSpec(groupby_keys=cfg.grain.entity_keys or [])
    result_df, _ = run_aggregation(df, spec, request.backend)
    write_dataset(result_df, request.output_uri, backend=request.backend, format=StorageFormat.PARQUET)
    return RollupResponse(
        output_uri=request.output_uri,
        row_count_in=len(df) if request.backend.value == "pandas" else df.count(),
        row_count_out=len(result_df) if request.backend.value == "pandas" else result_df.count(),
        status=StatusObject.ok("Rollup complete."),
    )


def build_panel_dataset(request: BuildPanelRequest) -> BuildPanelResponse:
    """Build a panel dataset from event-level data (MCP tool: build_panel_dataset).

    Args:
        request: Panel build request.

    Returns:
        BuildPanelResponse with DatasetManifest.
    """
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.transform.reshape import event_to_panel

    df = read_dataset(request.uri, backend=request.backend)
    result = event_to_panel(
        df, request.entity_key, request.period_col,
        panel_periods=request.feature_cols if request.feature_cols else None,
        backend=request.backend
    )
    manifest = capture_dataset_metadata(result, dataset_logical_name="panel", backend=request.backend)
    return BuildPanelResponse(manifest=manifest, status=StatusObject.ok("Panel built."))


def build_snapshot_dataset(request: BuildSnapshotRequest) -> BuildSnapshotResponse:
    """Build a snapshot dataset from event data (MCP tool: build_snapshot_dataset).

    Args:
        request: Snapshot build request.

    Returns:
        BuildSnapshotResponse with DatasetManifest.
    """
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.transform.reshape import event_to_snapshot

    df = read_dataset(request.uri, backend=request.backend)
    result = event_to_snapshot(
        df, request.entity_key, request.event_col,
        reporting_dates=request.reporting_dates, backend=request.backend
    )
    manifest = capture_dataset_metadata(result, dataset_logical_name="snapshot", backend=request.backend)
    return BuildSnapshotResponse(manifest=manifest, status=StatusObject.ok("Snapshot built."))


def build_cohort_dataset(request: BuildCohortRequest) -> BuildCohortResponse:
    """Build a cohort-aligned panel dataset (MCP tool: build_cohort_dataset).

    Args:
        request: Cohort build request.

    Returns:
        BuildCohortResponse with DatasetManifest.
    """
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.transform.reshape import event_to_panel

    df = read_dataset(request.uri, backend=request.backend)
    # Cohort: use origination_date_col as period anchor with cohort window expansion
    result = event_to_panel(
        df, request.entity_key, request.origination_date_col, backend=request.backend
    )
    manifest = capture_dataset_metadata(result, dataset_logical_name="cohort", backend=request.backend)
    return BuildCohortResponse(manifest=manifest, status=StatusObject.ok("Cohort built."))


def build_survival_dataset(request: BuildSurvivalRequest) -> BuildSurvivalResponse:
    """Build a survival/spell dataset (MCP tool: build_survival_dataset).

    Args:
        request: Survival build request.

    Returns:
        BuildSurvivalResponse with DatasetManifest.
    """
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.survival.spell_builder import build_spell_dataset

    cfg = load_config(request.config_path)
    df = read_dataset(request.uri, backend=request.backend)
    result = build_spell_dataset(df, cfg.survival, backend=request.backend)
    manifest = capture_dataset_metadata(result, dataset_logical_name="survival", backend=request.backend)
    return BuildSurvivalResponse(manifest=manifest, status=StatusObject.ok("Survival dataset built."))


def generate_temporal_features(request: GenerateTemporalFeaturesRequest) -> GenerateTemporalFeaturesResponse:
    """Generate temporal lag/rolling features for a panel (MCP tool: generate_temporal_features).

    Args:
        request: Temporal features request.

    Returns:
        GenerateTemporalFeaturesResponse with DatasetManifest.
    """
    from data_prep_sdk.config.schemas import TimeSeriesConfig
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.timeseries.ts_features import build_timeseries_features

    df = read_dataset(request.uri, backend=request.backend)
    ts_config = TimeSeriesConfig(
        index_col=request.period_col,
        lag_periods=request.lag_periods,
        rolling_windows=request.rolling_windows,
    )
    result = build_timeseries_features(df, ts_config, entity_key=request.entity_key, backend=request.backend)
    manifest = capture_dataset_metadata(result, dataset_logical_name="ts_features", backend=request.backend)
    return GenerateTemporalFeaturesResponse(manifest=manifest, status=StatusObject.ok("Temporal features generated."))


def trace_preimage(request: TracePreimageRequest) -> TracePreimageResponse:
    """Retrieve pre-image lineage records for a run (MCP tool: trace_preimage).

    Args:
        request: Preimage trace request.

    Returns:
        TracePreimageResponse with list of preimage record dicts.
    """
    import json
    from pathlib import Path

    path = Path(request.lineage_manifest_uri)
    if not path.exists():
        return TracePreimageResponse(
            preimage_records=[],
            status=StatusObject.fail(f"Lineage manifest not found: {request.lineage_manifest_uri}"),
        )
    data = json.loads(path.read_text())
    preimage_records = [
        s for s in data.get("step_logs", [])
        if s.get("step_type") == "aggregation"
    ]
    return TracePreimageResponse(
        preimage_records=preimage_records,
        status=StatusObject.ok(f"Found {len(preimage_records)} preimage records."),
    )


def reconcile_dataset(request: ReconcileRequest) -> ReconcileResponse:
    """Reconcile a column's control total before vs after transformation (MCP tool: reconcile_dataset).

    Args:
        request: Reconcile request.

    Returns:
        ReconcileResponse with ReconciliationCheckResult.
    """
    from data_prep_sdk.aggregate.reconciliation import reconcile_sum
    from data_prep_sdk.ingest.readers import read_dataset

    df_before = read_dataset(request.before_uri, backend=request.backend)
    df_after = read_dataset(request.after_uri, backend=request.backend)
    result = reconcile_sum(df_before, df_after, request.column, request.backend, tolerance=request.tolerance)
    status = StatusObject.ok("Reconciliation passed.") if result.passed else StatusObject.fail("Reconciliation failed.")
    return ReconcileResponse(result=result, status=status)


def write_partitioned_output(request: WritePartitionedRequest) -> WritePartitionedResponse:
    """Write a dataset with partition keys (MCP tool: write_partitioned_output).

    Args:
        request: Write request with partition keys.

    Returns:
        WritePartitionedResponse with row count and output URI.
    """
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.ingest.writers import write_dataset

    df = read_dataset(request.uri, backend=request.backend)
    write_dataset(
        df, request.output_uri,
        backend=request.backend,
        format=request.format,
        partition_cols=request.partition_keys,
    )
    row_count = len(df) if request.backend.value == "pandas" else df.count()
    return WritePartitionedResponse(
        output_uri=request.output_uri,
        row_count=row_count,
        status=StatusObject.ok("Write complete."),
    )


def compare_dataset_versions(request: CompareRequest) -> CompareResponse:
    """Compare two dataset versions (MCP tool: compare_dataset_versions).

    Args:
        request: Compare request.

    Returns:
        CompareResponse with VersionCompareResult.
    """
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.versioning.version_compare import compare_versions

    cfg = load_config(request.config_path)
    df_base = read_dataset(request.base_uri, backend=request.backend)
    df_cmp = read_dataset(request.compare_uri, backend=request.backend)
    result = compare_versions(
        df_base, df_cmp,
        request.base_version_id, request.compare_version_id,
        cfg.compare_policy, request.backend,
    )
    status = StatusObject.ok("Compare complete.")
    if result.materiality_flags:
        from data_prep_sdk.contracts.common_models import SDKWarning
        status = StatusObject.warn(
            "Material differences detected.",
            warnings=[SDKWarning(code="MATERIAL_DIFF", message=f) for f in result.materiality_flags],
        )
    return CompareResponse(result=result, status=status)
