"""Data Prep SDK contracts package -- all typed models and enums."""

from data_prep_sdk.contracts.enums import (
    AggregationType,
    BackendType,
    CompressionMode,
    CompressionRerunMode,
    DurationUnit,
    ExtensionMode,
    ExtensionPolicy,
    LateArrivalPolicy,
    ReshapeMode,
    RerunMode,
    StatusCode,
    StepType,
    StorageFormat,
    SurvivalOutputMode,
    TraceLevel,
    ValidationDepth,
    ValidationEngine,
    VersionEngineType,
    WeightType,
)
from data_prep_sdk.contracts.common_models import (
    ExecutionMetrics,
    ImmutableModel,
    MutableModel,
    SDKError,
    SDKWarning,
)
from data_prep_sdk.contracts.key_models import GrainContract, HierarchyContract, HierarchyLevel
from data_prep_sdk.contracts.dataset_models import (
    DatasetManifest,
    PartitionSummary,
    RunManifest,
    SchemaField,
    SchemaSnapshot,
)
from data_prep_sdk.contracts.response_models import ArtifactRef, StatusObject
from data_prep_sdk.contracts.aggregation_models import (
    AggregationRule,
    PreImageRecord,
    RollupSpec,
)
from data_prep_sdk.contracts.compression_models import (
    CompressionContract,
    CompressionGovernanceOutput,
)
from data_prep_sdk.contracts.lineage_models import (
    ColumnDerivation,
    LineageEntity,
    LineageManifest,
    TransformationStepLog,
)
from data_prep_sdk.contracts.validation_models import (
    ReconciliationCheckResult,
    ValidationCheckResult,
    ValidationResult,
)
from data_prep_sdk.contracts.execution_models import (
    ExecutionContext,
    PandasExecutionContext,
    SparkExecutionContext,
)
from data_prep_sdk.contracts.version_models import (
    ReleaseBundleManifest,
    VersionCompareResult,
    VersionMetadata,
    VersionReference,
)
from data_prep_sdk.contracts.extension_models import (
    CheckpointState,
    CompressionRerunGovernance,
    ExtensionAwareMetadata,
    ExtensionJournalEntry,
    RerunPlanEntry,
)

__all__ = [
    # enums
    "AggregationType",
    "BackendType",
    "CompressionMode",
    "CompressionRerunMode",
    "DurationUnit",
    "ExtensionMode",
    "ExtensionPolicy",
    "LateArrivalPolicy",
    "ReshapeMode",
    "RerunMode",
    "StatusCode",
    "StepType",
    "StorageFormat",
    "SurvivalOutputMode",
    "TraceLevel",
    "ValidationDepth",
    "ValidationEngine",
    "VersionEngineType",
    "WeightType",
    # common
    "ExecutionMetrics",
    "ImmutableModel",
    "MutableModel",
    "SDKError",
    "SDKWarning",
    # key
    "GrainContract",
    "HierarchyContract",
    "HierarchyLevel",
    # dataset
    "DatasetManifest",
    "PartitionSummary",
    "RunManifest",
    "SchemaField",
    "SchemaSnapshot",
    # response
    "ArtifactRef",
    "StatusObject",
    # aggregation
    "AggregationRule",
    "PreImageRecord",
    "RollupSpec",
    # compression
    "CompressionContract",
    "CompressionGovernanceOutput",
    # lineage
    "ColumnDerivation",
    "LineageEntity",
    "LineageManifest",
    "TransformationStepLog",
    # validation
    "ReconciliationCheckResult",
    "ValidationCheckResult",
    "ValidationResult",
    # execution
    "ExecutionContext",
    "PandasExecutionContext",
    "SparkExecutionContext",
    # version
    "ReleaseBundleManifest",
    "VersionCompareResult",
    "VersionMetadata",
    "VersionReference",
    # extension
    "CheckpointState",
    "CompressionRerunGovernance",
    "ExtensionAwareMetadata",
    "ExtensionJournalEntry",
    "RerunPlanEntry",
]
