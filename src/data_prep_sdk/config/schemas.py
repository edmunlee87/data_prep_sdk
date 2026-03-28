"""Pydantic config section models (URD 26-27, 38, 53).

Covers all 32+ config sections defined across the URD and its addenda.
Every section has typed fields with sensible defaults so a minimal
config file runs a valid pipeline without error.
"""

from __future__ import annotations

from typing import Any

from pydantic import Field, SecretStr, field_validator

from data_prep_sdk.contracts.common_models import ImmutableModel
from data_prep_sdk.contracts.enums import (
    BackendType,
    CompressionMode,
    CompressionRerunMode,
    ExtensionMode,
    ExtensionPolicy,
    LateArrivalPolicy,
    RerunMode,
    StorageFormat,
    TraceLevel,
    ValidationDepth,
    ValidationEngine,
    VersionEngineType,
    WeightType,
)


# ---------------------------------------------------------------------------
# Section 1: project
# ---------------------------------------------------------------------------


class ProjectConfig(ImmutableModel):
    """Project-level metadata.

    Attributes:
        name: Project name.
        version: Project version string.
        description: Short description.
        owner: Project owner or team.
        environment: Runtime environment (dev/uat/production).
    """

    name: str = "unnamed_project"
    version: str = "0.1.0"
    description: str = ""
    owner: str | None = None
    environment: str = "dev"


# ---------------------------------------------------------------------------
# Section 2: run
# ---------------------------------------------------------------------------


class RunConfig(ImmutableModel):
    """Per-run settings.

    Attributes:
        run_id: Stable run identifier (auto-generated if blank).
        run_name: Optional human-readable run name.
        code_version: Git commit or version string.
        random_seed: Seed for reproducibility (default 42).
        timezone: Canonical timezone for timestamp operations.
    """

    run_id: str = ""
    run_name: str = ""
    code_version: str | None = None
    random_seed: int = 42
    timezone: str = "UTC"


# ---------------------------------------------------------------------------
# Section 3: input
# ---------------------------------------------------------------------------


class InputSourceConfig(ImmutableModel):
    """Single input source descriptor.

    Attributes:
        name: Logical dataset name.
        uri: Storage URI (file path, S3 path, table name).
        format: Storage format.
        backend: Which backend to load with.
        options: Format-specific read options.
    """

    name: str
    uri: str
    format: StorageFormat = StorageFormat.PARQUET
    backend: BackendType = BackendType.PANDAS
    options: dict[str, Any] = Field(default_factory=dict)


class InputConfig(ImmutableModel):
    """Input layer configuration."""

    sources: list[InputSourceConfig] = Field(default_factory=list)
    default_backend: BackendType = BackendType.PANDAS


# ---------------------------------------------------------------------------
# Section 4: schema
# ---------------------------------------------------------------------------


class ColumnSchemaConfig(ImmutableModel):
    """Schema rule for a single column."""

    name: str
    dtype: str
    nullable: bool = True
    allowed_values: list[Any] = Field(default_factory=list)
    min_value: float | None = None
    max_value: float | None = None


class SchemaConfig(ImmutableModel):
    """Dataset schema rules."""

    columns: list[ColumnSchemaConfig] = Field(default_factory=list)
    strict: bool = False
    coerce_types: bool = True


# ---------------------------------------------------------------------------
# Section 5: grain
# ---------------------------------------------------------------------------


class GrainConfig(ImmutableModel):
    """Grain declaration (maps to GrainContract)."""

    entity_keys: list[str] = Field(default_factory=list)
    time_keys: list[str] = Field(default_factory=list)
    event_keys: list[str] = Field(default_factory=list)
    effective_date_col: str | None = None
    reporting_date_col: str | None = None
    spell_id_col: str | None = None
    partition_keys: list[str] = Field(default_factory=list)
    allow_duplicates: bool = False


# ---------------------------------------------------------------------------
# Section 6: time
# ---------------------------------------------------------------------------


class TimeConfig(ImmutableModel):
    """Time field configuration."""

    date_columns: list[str] = Field(default_factory=list)
    timestamp_columns: list[str] = Field(default_factory=list)
    reporting_date_col: str | None = None
    period_column: str | None = None
    frequency: str = "M"
    require_continuity: bool = False
    allow_future_dates: bool = False


# ---------------------------------------------------------------------------
# Section 7: joins
# ---------------------------------------------------------------------------


class JoinConfig(ImmutableModel):
    """Single join specification.

    Attributes:
        join_id: Unique identifier for this join (used in lineage step names).
        left_dataset: Logical name of the left-side dataset.  Use
            ``"__current__"`` to refer to the pipeline's working DataFrame.
        right_dataset: File URI / path **or** catalog dataset_id for the
            right-side dataset.
        join_type: One of ``left``, ``right``, ``inner``, ``outer``, ``anti``,
            ``semi``, ``cross``, ``append``.  Defaults to ``left``.
        on_keys: Shared join key columns (used when ``left_keys`` and
            ``right_keys`` are both empty).
        left_keys: Left-side join key columns (for asymmetric key names).
        right_keys: Right-side join key columns (for asymmetric key names).
        referential_check: If ``True``, validates that coverage (rows in
            result / rows in left) meets ``coverage_threshold``.
            Not applicable for ``append`` or ``cross`` joins.
        coverage_threshold: Minimum acceptable coverage ratio (0–1).
    """

    join_id: str
    left_dataset: str
    right_dataset: str
    join_type: str = "left"
    on_keys: list[str] = Field(default_factory=list)
    left_keys: list[str] = Field(default_factory=list)
    right_keys: list[str] = Field(default_factory=list)
    referential_check: bool = True
    coverage_threshold: float = 1.0

    @field_validator("join_type")
    @classmethod
    def _validate_join_type(cls, v: str) -> str:
        allowed = {"left", "right", "inner", "outer", "anti", "semi", "cross", "append"}
        normalised = v.lower().strip()
        if normalised not in allowed:
            raise ValueError(
                f"Invalid join_type '{v}'. Allowed values: {sorted(allowed)}"
            )
        return normalised

    @field_validator("coverage_threshold")
    @classmethod
    def _validate_coverage_threshold(cls, v: float) -> float:
        if not (0.0 <= v <= 1.0):
            raise ValueError(
                f"coverage_threshold must be between 0.0 and 1.0, got {v}."
            )
        return v


class JoinsConfig(ImmutableModel):
    """All join specifications."""

    joins: list[JoinConfig] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Section 8: filters
# ---------------------------------------------------------------------------


class FilterConfig(ImmutableModel):
    """Dataset filter specification."""

    expression: str
    description: str = ""


class FiltersConfig(ImmutableModel):
    """All filter specifications."""

    pre_transform_filters: list[FilterConfig] = Field(default_factory=list)
    post_transform_filters: list[FilterConfig] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Section 9: aggregations
# ---------------------------------------------------------------------------


class AggColumnConfig(ImmutableModel):
    """Single column aggregation rule (config representation)."""

    source_column: str
    output_column: str
    agg_type: str = "sum"
    weight_column: str | None = None
    null_handling: str = "ignore"


class AggregationsConfig(ImmutableModel):
    """Aggregation layer configuration."""

    groupby_keys: list[str] = Field(default_factory=list)
    rules: list[AggColumnConfig] = Field(default_factory=list)
    passthrough_columns: list[str] = Field(default_factory=list)
    sort_before_groupby: bool = True
    hierarchy_rollup: bool = False


# ---------------------------------------------------------------------------
# Section 10: panel
# ---------------------------------------------------------------------------


class PanelConfig(ImmutableModel):
    """Panel dataset construction configuration."""

    entity_keys: list[str] = Field(default_factory=list)
    period_column: str | None = None
    frequency: str = "M"
    allow_unbalanced: bool = True
    lag_columns: list[str] = Field(default_factory=list)
    max_lag: int = 12
    rolling_window: int | None = None
    generate_age_on_book: bool = False
    age_on_book_col: str = "age_on_book"
    generate_months_on_book: bool = False
    months_on_book_col: str = "months_on_book"
    origination_date_col: str | None = None
    # If True, run build_balanced_panel after build_panel to fill missing periods
    build_balanced: bool = False


# ---------------------------------------------------------------------------
# Section 11: snapshot
# ---------------------------------------------------------------------------


class SnapshotConfig(ImmutableModel):
    """Snapshot/point-in-time dataset configuration."""

    reporting_date_col: str | None = None
    reporting_dates: list[str] = Field(default_factory=list)
    lookback_periods: int | None = None
    freeze_history: bool = True


# ---------------------------------------------------------------------------
# Section 12: cohort
# ---------------------------------------------------------------------------


class CohortConfig(ImmutableModel):
    """Cohort dataset construction configuration."""

    origination_date_col: str | None = None
    cohort_window_months: int = 12
    anchor_type: str = "origination"


# ---------------------------------------------------------------------------
# Section 13: survival
# ---------------------------------------------------------------------------


class SurvivalConfig(ImmutableModel):
    """Survival/spell dataset construction configuration."""

    entity_key: str | None = None
    spell_start_col: str | None = None
    spell_end_col: str | None = None
    event_col: str | None = None
    event_value: Any = 1
    censoring_value: Any = 0
    duration_unit: str = "months"
    allow_recurrent_spells: bool = False
    competing_risk_cols: list[str] = Field(default_factory=list)
    output_mode: str = "discrete_time_hazard_panel"


# ---------------------------------------------------------------------------
# Section 14: timeseries
# ---------------------------------------------------------------------------


class TimeSeriesConfig(ImmutableModel):
    """Time-series feature configuration."""

    index_col: str | None = None
    frequency: str = "M"
    lag_periods: list[int] = Field(default_factory=lambda: [1, 2, 3])
    rolling_windows: list[int] = Field(default_factory=lambda: [3, 6, 12])
    differencing_orders: list[int] = Field(default_factory=list)
    growth_rate: bool = False
    use_tsfresh: bool = False
    use_sktime: bool = False
    # Entity key for group-aware ts features (e.g. lags within each series)
    entity_key: str | None = None
    # Specific columns to generate features for; empty = all numeric columns
    feature_cols: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Section 15: compression
# ---------------------------------------------------------------------------


class CompressionConfig(ImmutableModel):
    """Compression layer configuration (URD 12)."""

    enabled: bool = True
    mode: CompressionMode = CompressionMode.EXACT_DUPLICATE
    groupby_keys: list[str] = Field(default_factory=list)
    target_column: str | None = None
    weight_type: WeightType = WeightType.FREQ_WEIGHT
    weight_column_name: str = "weight"
    allow_approximate: bool = False
    reconcile_after_compression: bool = True


# ---------------------------------------------------------------------------
# Section 16: validation
# ---------------------------------------------------------------------------


class ValidationConfig(ImmutableModel):
    """Validation layer configuration (URD 15)."""

    enabled: bool = True
    engine: ValidationEngine = ValidationEngine.PANDERA
    depth: ValidationDepth = ValidationDepth.SCHEMA_AND_DATA
    fail_on_error: bool = True
    fail_on_grain_duplicate: bool = True
    fail_on_time_gaps: bool = False
    reconciliation_tolerance: float = 0.0
    ge_expectations_suite: str | None = None
    ge_data_docs_enabled: bool = False
    cache_spark_df: bool = False


# ---------------------------------------------------------------------------
# Section 17: lineage
# ---------------------------------------------------------------------------


class LineageConfig(ImmutableModel):
    """Lineage and traceability configuration (URD 13.4, 33)."""

    trace_level: TraceLevel = TraceLevel.STANDARD
    persist_step_logs: bool = True
    persist_preimage: bool = True
    persist_column_lineage: bool = False
    openlineage_enabled: bool = False
    openlineage_transport_url: str | None = None
    openlineage_namespace: str | None = None


# ---------------------------------------------------------------------------
# Section 18: partitioning
# ---------------------------------------------------------------------------


class PartitioningConfig(ImmutableModel):
    """Partition-aware read/write configuration (URD 14.1, 14.4)."""

    partition_keys: list[str] = Field(default_factory=list)
    hive_style: bool = True
    repartition_on_write: int | None = None
    coalesce_on_write: int | None = None
    sort_within_partition: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Section 19: output
# ---------------------------------------------------------------------------


class IncrementalExtendConfig(ImmutableModel):
    """Lineage-driven incremental extension configuration.

    When ``enabled`` is ``True`` and ``RunOrchestrator.extend()`` is called,
    the SDK loads the prior prepared dataset from the catalog, processes
    the new raw data through the same pipeline steps, merges the two datasets
    using the configured extension mode, and writes a new versioned output.

    Attributes:
        enabled: Activate incremental extension mode.
        target_dataset_id: Logical name of the catalog dataset to extend.
            Must match the ``dataset_id`` used when the original run wrote
            its final output.
        prior_manifest_path: Path to the lineage manifest from the prior run.
            If omitted, the orchestrator looks for the latest manifest in
            ``{output.dataset_store_path}/lineage/``.
        date_filter_col: Column used to restrict new raw data to a date
            window before processing.
        date_from: Inclusive lower bound (ISO-8601 date string).
        date_to: Inclusive upper bound (ISO-8601 date string).
        extension_mode: How to merge prior data with new data.
            ``append_only`` — concatenate rows.
            ``upsert`` — overwrite matching keys.
            ``partition_replacement`` — replace date partitions.
    """

    enabled: bool = False
    target_dataset_id: str = ""
    prior_manifest_path: str | None = None
    date_filter_col: str | None = None
    date_from: str | None = None
    date_to: str | None = None
    extension_mode: ExtensionMode = ExtensionMode.APPEND_ONLY


class OutputConfig(ImmutableModel):
    """Output layer configuration."""

    base_uri: str = "./output"
    format: StorageFormat = StorageFormat.PARQUET
    write_audit_bundle: bool = True
    write_lineage_manifest: bool = True
    write_compression_summary: bool = True
    write_validation_summary: bool = True
    write_version_manifest: bool = False
    # Centralized dataset catalog store — used by LineageSession for auto-capture
    dataset_store_path: str = "./output/datasets"


# ---------------------------------------------------------------------------
# Section 20-26: extension, incremental, watermarks, rerun, lineage_policy,
#                checkpointing, affected_scope_rules, restatement_policy
# ---------------------------------------------------------------------------


class ExtensionConfig(ImmutableModel):
    """Data extension configuration (URD 34, 38)."""

    mode: ExtensionMode = ExtensionMode.APPEND_ONLY
    key_columns: list[str] = Field(default_factory=list)
    partition_columns: list[str] = Field(default_factory=list)
    watermark_column: str | None = None
    commit_id_column: str | None = None
    batch_id_column: str | None = None
    allow_late_arrivals: bool = True
    late_arrival_policy: LateArrivalPolicy = LateArrivalPolicy.APPEND_AND_FLAG
    restatement_policy: str = "create_new_version"
    policy: ExtensionPolicy = ExtensionPolicy.APPEND_IF_NEW
    journal_output_path: str | None = None


class IncrementalConfig(ImmutableModel):
    """Incremental processing configuration."""

    enabled: bool = False
    idempotent: bool = True
    deduplicate_on_batch_id: bool = True


class WatermarksConfig(ImmutableModel):
    """Watermark column configuration."""

    business_date_col: str | None = None
    reporting_date_col: str | None = None
    event_timestamp_col: str | None = None
    snapshot_id_col: str | None = None
    commit_id_col: str | None = None
    batch_id_col: str | None = None


class RerunPolicyConfig(ImmutableModel):
    """Rerun policy configuration (URD 35.7, 36.5)."""

    default_mode: RerunMode = RerunMode.FULL
    force_full_on_rule_change: bool = True
    force_full_on_join_change: bool = True
    force_full_on_schema_break: bool = True
    enable_affected_group_rerun: bool = False
    enable_partition_rerun: bool = False
    compression_default_mode: CompressionRerunMode = CompressionRerunMode.FULL


class LineagePolicyConfig(ImmutableModel):
    """Lineage persistence policy."""

    trace_level: TraceLevel = TraceLevel.STANDARD
    persist_extension_journal: bool = True
    persist_rerun_journal: bool = True


class CheckpointingConfig(ImmutableModel):
    """Checkpoint store configuration (URD 37.1)."""

    enabled: bool = False
    store_path: str = "./checkpoints"
    store_backend: str = "local"


class AffectedScopeConfig(ImmutableModel):
    """Affected-scope detection rules (URD 35.3)."""

    detect_partition_changes: bool = True
    detect_key_changes: bool = True
    detect_date_changes: bool = True
    detect_hierarchy_changes: bool = True
    detect_subsegment_changes: bool = True


class RestatementPolicyConfig(ImmutableModel):
    """Historical restatement policy."""

    create_new_version: bool = True
    preserve_superseded_lineage: bool = True
    flag_column: str = "_is_restated"


# ---------------------------------------------------------------------------
# Section 27-30: version_control, release_management, time_travel, compare_policy
# ---------------------------------------------------------------------------


class VersionControlConfig(ImmutableModel):
    """Data version control configuration (URD 53)."""

    enabled: bool = False
    engine_type: VersionEngineType = VersionEngineType.NONE
    mode: str = "read_write"
    repo_or_table_name: str | None = None
    branch: str = "main"
    tag_on_release: bool = False
    capture_commit_reference: bool = False
    capture_snapshot_reference: bool = True
    require_immutable_release_reference: bool = False
    compare_on_extension: bool = False
    compare_on_rerun: bool = False
    persist_version_manifest: bool = True
    persist_compare_report: bool = False
    release_tag_pattern: str = "release-{run_id}"
    as_of_reference: str | None = None
    fail_if_version_missing: bool = False
    supersede_policy: str = "mark_superseded"


class ReleaseMgmtConfig(ImmutableModel):
    """Release management configuration."""

    auto_tag: bool = False
    approval_required: bool = False
    release_tag_template: str = "v{version}-{env}"


class TimeTravelConfig(ImmutableModel):
    """Time-travel and as-of reproduction configuration (URD 49)."""

    enabled: bool = False
    as_of_reference: str | None = None
    as_of_timestamp: str | None = None
    as_of_tag: str | None = None


class ComparePolicyConfig(ImmutableModel):
    """Version compare policy configuration."""

    materiality_threshold_pct: float = 0.01
    compare_schema: bool = True
    compare_row_count: bool = True
    compare_control_totals: bool = True
    control_total_columns: list[str] = Field(default_factory=list)
