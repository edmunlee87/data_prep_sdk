"""Canonical enumerations used across all SDK contracts."""

from __future__ import annotations

from enum import Enum


class BackendType(str, Enum):
    """Supported dataframe execution backends."""

    PANDAS = "pandas"
    SPARK = "spark"


class TraceLevel(str, Enum):
    """Audit trace verbosity levels (URD 13.4)."""

    MINIMAL = "minimal"
    STANDARD = "standard"
    FULL = "full"
    REGULATORY_CRITICAL = "regulatory_critical"


class CompressionMode(str, Enum):
    """Mandatory compression modes (URD 12.2)."""

    EXACT_DUPLICATE = "exact_duplicate"
    FEATURE_STATE = "feature_state"
    PANEL_STATE = "panel_state"
    SPELL_STATE = "spell_state"
    CUSTOM_GROUPING = "custom_grouping"


class WeightType(str, Enum):
    """Weight column semantic types for downstream model compatibility."""

    SAMPLE_WEIGHT = "sample_weight"
    FREQ_WEIGHT = "freq_weight"


class ValidationEngine(str, Enum):
    """Validation engine selections."""

    PANDERA = "pandera"
    GREAT_EXPECTATIONS = "great_expectations"


class ValidationDepth(str, Enum):
    """Pandera validation depth (mirrors PANDERA_VALIDATION_DEPTH env var)."""

    SCHEMA_ONLY = "schema_only"
    DATA_ONLY = "data_only"
    SCHEMA_AND_DATA = "schema_and_data"


class ReshapeMode(str, Enum):
    """Dataset reshape transformation types (URD 11.3)."""

    WIDE_TO_LONG = "wide_to_long"
    LONG_TO_WIDE = "long_to_wide"
    EVENT_TO_PANEL = "event_to_panel"
    EVENT_TO_SNAPSHOT = "event_to_snapshot"
    SNAPSHOT_TO_PANEL = "snapshot_to_panel"
    TRANSACTION_TO_HIERARCHY = "transaction_to_hierarchy"
    PANEL_TO_SURVIVAL = "panel_to_survival"
    SURVIVAL_TO_SUMMARY = "survival_to_summary"
    ARRAY_EXPLODE = "array_explode"
    ARRAY_COLLAPSE = "array_collapse"


class AggregationType(str, Enum):
    """Supported aggregation function types (URD 11.4)."""

    SUM = "sum"
    MEAN = "mean"
    WEIGHTED_MEAN = "weighted_mean"
    MIN = "min"
    MAX = "max"
    COUNT = "count"
    DISTINCT_COUNT = "distinct_count"
    FIRST = "first"
    LAST = "last"
    LATEST_NON_NULL = "latest_non_null"
    EARLIEST_DATE = "earliest_date"
    LATEST_DATE = "latest_date"
    PERCENTILE = "percentile"
    CUSTOM_EXPRESSION = "custom_expression"
    CONDITIONAL = "conditional"
    ARRAY_COLLECT = "array_collect"


class SurvivalOutputMode(str, Enum):
    """Survival analysis output format modes (URD 17.2)."""

    ENTITY_SPELL_SUMMARY = "entity_spell_summary"
    DISCRETE_TIME_HAZARD_PANEL = "discrete_time_hazard_panel"
    EVENT_HISTORY = "event_history"
    CENSORING_SUMMARY = "censoring_summary"


class DurationUnit(str, Enum):
    """Duration unit for spell/survival calculations (URD 17.1)."""

    DAYS = "days"
    WEEKS = "weeks"
    MONTHS = "months"
    QUARTERS = "quarters"


class ExtensionMode(str, Enum):
    """Data extension modes (URD 34.3)."""

    APPEND_ONLY = "append_only"
    UPSERT = "upsert"
    LATE_ARRIVING = "late_arriving"
    BACKFILL = "backfill"
    RESTATE_AND_RECOMPUTE = "restate_and_recompute"
    PARTITION_REPLACEMENT = "partition_replacement"
    COHORT_EXTENSION = "cohort_extension"
    SCENARIO_EXTENSION = "scenario_extension"
    SURVIVAL_SPELL_CONTINUATION = "survival_spell_continuation"
    PANEL_PERIOD_EXTENSION = "panel_period_extension"


class ExtensionPolicy(str, Enum):
    """Extension policy modes (URD 34.5)."""

    APPEND_IF_NEW = "append_if_new"
    UPSERT_ON_KEY = "upsert_on_key"
    REPLACE_PARTITION = "replace_partition"
    REBUILD_AFFECTED_PARTITIONS_ONLY = "rebuild_affected_partitions_only"
    RECOMPUTE_IMPACTED_GROUPS_ONLY = "recompute_impacted_groups_only"
    FULL_REBUILD_IF_REQUIRED = "full_rebuild_if_required"
    STRICT_FAIL_ON_CONFLICT = "strict_fail_on_conflict"


class LateArrivalPolicy(str, Enum):
    """Late-arriving data handling policies (URD 37.4)."""

    IGNORE_IF_OUT_OF_SCOPE = "ignore_if_out_of_scope"
    APPEND_AND_FLAG = "append_and_flag"
    REBUILD_AFFECTED_PERIODS = "rebuild_affected_periods"
    REBUILD_AFFECTED_GROUPS = "rebuild_affected_groups"
    FULL_REBUILD = "full_rebuild"


class RerunMode(str, Enum):
    """Aggregation rerun modes (URD 35.2)."""

    FULL = "full"
    PARTITION = "partition"
    AFFECTED_GROUP = "affected_group"
    AFFECTED_WINDOW = "affected_window"
    AFFECTED_COHORT = "affected_cohort"
    AFFECTED_SPELL = "affected_spell"
    DRY_RUN_PLANNING = "dry_run_planning"


class CompressionRerunMode(str, Enum):
    """Compression rerun modes (URD 36.2)."""

    FULL = "full"
    PARTITION = "partition"
    AFFECTED_GROUP = "affected_group"
    INCREMENTAL_APPEND = "incremental_append"
    INCREMENTAL_UPSERT = "incremental_upsert"
    DRY_RUN_PLANNING = "dry_run_planning"


class VersionEngineType(str, Enum):
    """Data version control engine types (URD 45.2)."""

    NONE = "none"
    MANUAL_SNAPSHOT = "manual_snapshot"
    GIT_DVC = "git_dvc"
    LAKEFS = "lakefs"
    DELTA = "delta"
    HUDI = "hudi"
    ICEBERG = "iceberg"
    DOLT = "dolt"
    CUSTOM = "custom"


class StorageFormat(str, Enum):
    """Output storage format types."""

    PARQUET = "parquet"
    CSV = "csv"
    DELTA = "delta"
    ICEBERG = "iceberg"
    HUDI = "hudi"
    JSON = "json"


class StatusCode(str, Enum):
    """Standard SDK operation status codes."""

    SUCCESS = "success"
    WARNING = "warning"
    FAILED = "failed"
    SKIPPED = "skipped"
    PARTIAL = "partial"


class StepType(str, Enum):
    """Transformation step types for lineage logging."""

    INGEST = "ingest"
    STANDARDIZE = "standardize"
    GRAIN_CHECK = "grain_check"
    RESHAPE = "reshape"
    AGGREGATE = "aggregate"
    ROLLUP = "rollup"
    COMPRESS = "compress"
    TEMPORAL_FEATURES = "temporal_features"
    TEMPORAL_TRANSFORM = "temporal_transform"
    SURVIVAL_SPELL = "survival_spell"
    PANEL_BUILD = "panel_build"
    BALANCED_PANEL_BUILD = "balanced_panel_build"
    TRANSITION_MATRIX = "transition_matrix"
    SNAPSHOT_BUILD = "snapshot_build"
    COHORT_BUILD = "cohort_build"
    VALIDATE = "validate"
    RECONCILE = "reconcile"
    WRITE = "write"
    EXTEND = "extend"
    INCREMENTAL_EXTEND = "incremental_extend"
    RERUN = "rerun"
    SUBSEGMENT_ASSIGN = "subsegment_assign"
    JOIN = "join"
    FILTER = "filter"
    TIMESERIES_FEATURES = "timeseries_features"
    FOURIER_FEATURES = "fourier_features"
    ANOMALY_DETECT = "anomaly_detect"
    CENSORING_FLAG = "censoring_flag"
    EMPIRICAL_HAZARD = "empirical_hazard"
    CROSS_SECTION_BUILD = "cross_section_build"
