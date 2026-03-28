"""Default configuration registry.

Returns a fully-populated SDKConfig with sensible defaults so that
a user can call the SDK with no configuration file and still get
a valid (though minimal) pipeline run.
"""

from __future__ import annotations

from data_prep_sdk.config.schemas import (
    AffectedScopeConfig,
    AggregationsConfig,
    CheckpointingConfig,
    CohortConfig,
    ComparePolicyConfig,
    CompressionConfig,
    ExtensionConfig,
    FiltersConfig,
    GrainConfig,
    IncrementalConfig,
    InputConfig,
    JoinsConfig,
    LineageConfig,
    LineagePolicyConfig,
    OutputConfig,
    PanelConfig,
    PartitioningConfig,
    ProjectConfig,
    ReleaseMgmtConfig,
    RerunPolicyConfig,
    RestatementPolicyConfig,
    RunConfig,
    SchemaConfig,
    SnapshotConfig,
    SurvivalConfig,
    TimeConfig,
    TimeSeriesConfig,
    TimeTravelConfig,
    ValidationConfig,
    VersionControlConfig,
    WatermarksConfig,
)


def default_project() -> ProjectConfig:
    """Return default ProjectConfig."""
    return ProjectConfig()


def default_run() -> RunConfig:
    """Return default RunConfig."""
    return RunConfig()


def default_input() -> InputConfig:
    """Return default InputConfig."""
    return InputConfig()


def default_schema() -> SchemaConfig:
    """Return default SchemaConfig."""
    return SchemaConfig()


def default_grain() -> GrainConfig:
    """Return default GrainConfig."""
    return GrainConfig()


def default_time() -> TimeConfig:
    """Return default TimeConfig."""
    return TimeConfig()


def default_joins() -> JoinsConfig:
    """Return default JoinsConfig."""
    return JoinsConfig()


def default_filters() -> FiltersConfig:
    """Return default FiltersConfig."""
    return FiltersConfig()


def default_aggregations() -> AggregationsConfig:
    """Return default AggregationsConfig."""
    return AggregationsConfig()


def default_panel() -> PanelConfig:
    """Return default PanelConfig."""
    return PanelConfig()


def default_snapshot() -> SnapshotConfig:
    """Return default SnapshotConfig."""
    return SnapshotConfig()


def default_cohort() -> CohortConfig:
    """Return default CohortConfig."""
    return CohortConfig()


def default_survival() -> SurvivalConfig:
    """Return default SurvivalConfig."""
    return SurvivalConfig()


def default_timeseries() -> TimeSeriesConfig:
    """Return default TimeSeriesConfig."""
    return TimeSeriesConfig()


def default_compression() -> CompressionConfig:
    """Return default CompressionConfig."""
    return CompressionConfig()


def default_validation() -> ValidationConfig:
    """Return default ValidationConfig."""
    return ValidationConfig()


def default_lineage() -> LineageConfig:
    """Return default LineageConfig."""
    return LineageConfig()


def default_partitioning() -> PartitioningConfig:
    """Return default PartitioningConfig."""
    return PartitioningConfig()


def default_output() -> OutputConfig:
    """Return default OutputConfig."""
    return OutputConfig()


def default_extension() -> ExtensionConfig:
    """Return default ExtensionConfig."""
    return ExtensionConfig()


def default_incremental() -> IncrementalConfig:
    """Return default IncrementalConfig."""
    return IncrementalConfig()


def default_watermarks() -> WatermarksConfig:
    """Return default WatermarksConfig."""
    return WatermarksConfig()


def default_rerun_policy() -> RerunPolicyConfig:
    """Return default RerunPolicyConfig."""
    return RerunPolicyConfig()


def default_lineage_policy() -> LineagePolicyConfig:
    """Return default LineagePolicyConfig."""
    return LineagePolicyConfig()


def default_checkpointing() -> CheckpointingConfig:
    """Return default CheckpointingConfig."""
    return CheckpointingConfig()


def default_affected_scope_rules() -> AffectedScopeConfig:
    """Return default AffectedScopeConfig."""
    return AffectedScopeConfig()


def default_restatement_policy() -> RestatementPolicyConfig:
    """Return default RestatementPolicyConfig."""
    return RestatementPolicyConfig()


def default_version_control() -> VersionControlConfig:
    """Return default VersionControlConfig."""
    return VersionControlConfig()


def default_release_management() -> ReleaseMgmtConfig:
    """Return default ReleaseMgmtConfig."""
    return ReleaseMgmtConfig()


def default_time_travel() -> TimeTravelConfig:
    """Return default TimeTravelConfig."""
    return TimeTravelConfig()


def default_compare_policy() -> ComparePolicyConfig:
    """Return default ComparePolicyConfig."""
    return ComparePolicyConfig()
