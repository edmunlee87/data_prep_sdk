"""Lineage and pre-image contracts (URD 33, 13.1-13.2, 46)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from pydantic import Field

from data_prep_sdk.contracts.common_models import ImmutableModel, _new_id, _utcnow
from data_prep_sdk.contracts.enums import StepType


class ColumnDerivation(ImmutableModel):
    """Column-level derivation metadata (URD 33.4).

    Attributes:
        output_column: Derived output column name.
        source_columns: Input columns used in the derivation.
        derivation_rule_ref: Rule or expression reference.
        window_rule_ref: Window rule reference if applicable.
        aggregation_rule_ref: Aggregation rule reference if applicable.
        join_source_ref: Dataset ID of join source if applicable.
        null_handling_rule: Null handling strategy used.
        filter_ref: Filter reference if applicable.
    """

    output_column: str
    source_columns: list[str] = Field(default_factory=list)
    derivation_rule_ref: str | None = None
    window_rule_ref: str | None = None
    aggregation_rule_ref: str | None = None
    join_source_ref: str | None = None
    null_handling_rule: str | None = None
    filter_ref: str | None = None


class TransformationStepLog(ImmutableModel):
    """Material transformation step record (URD 13.1).

    Attributes:
        step_id: Unique step identifier.
        step_name: Human-readable step name.
        step_type: Step type classification.
        timestamp: When this step executed.
        backend: Backend used.
        input_dataset_id: Source dataset identifier.
        output_dataset_id: Output dataset identifier.
        input_dataset_version_id: Source dataset version.
        output_dataset_version_id: Output dataset version.
        parameters: Step parameters dict.
        config_ref: Config section reference.
        package_version: SDK package version.
        function_version: Function or module version string.
        row_count_before: Row count before transformation.
        row_count_after: Row count after transformation.
        column_derivations: Column-level lineage.
        warnings: List of warning codes.
        errors: List of error codes (non-empty means step failed).
    """

    step_id: str = Field(default_factory=_new_id)
    step_name: str
    step_type: StepType
    timestamp: datetime = Field(default_factory=_utcnow)
    backend: str | None = None
    input_dataset_id: str | None = None
    output_dataset_id: str | None = None
    input_dataset_version_id: str | None = None
    output_dataset_version_id: str | None = None
    parameters: dict[str, Any] = Field(default_factory=dict)
    config_ref: str | None = None
    package_version: str = ""
    function_version: str | None = None
    row_count_before: int | None = None
    row_count_after: int | None = None
    column_derivations: list[ColumnDerivation] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)


class LineageEntity(ImmutableModel):
    """Full lineage record for one dataset version (URD 33.3).

    Attributes:
        lineage_id: Unique lineage record identifier.
        dataset_id: Dataset this record tracks.
        dataset_version_id: Dataset version.
        dataset_logical_name: Human-readable name.
        dataset_physical_location: Storage URI.
        schema_signature: Schema hash.
        partition_spec: Partition specification dict.
        run_id: Run that produced this dataset.
        step_id: Step within the run.
        step_type: Type of transformation step.
        parent_dataset_ids: Upstream dataset IDs.
        child_dataset_ids: Downstream dataset IDs.
        input_snapshot_ref: URI of input snapshot used.
        output_snapshot_ref: URI of this output snapshot.
        transformation_parameters: Parameters used in derivation.
        aggregation_rule_id: Aggregation rule if applicable.
        compression_rule_id: Compression contract if applicable.
        extension_batch_id: Extension batch that produced this version.
        rerun_reason_code: Reason for rerun if applicable.
        created_timestamp: When this lineage entity was created.
        created_by_context: Actor/service that created this.
    """

    lineage_id: str = Field(default_factory=_new_id)
    dataset_id: str
    dataset_version_id: str
    dataset_logical_name: str = ""
    dataset_physical_location: str | None = None
    schema_signature: str | None = None
    partition_spec: dict[str, Any] = Field(default_factory=dict)
    run_id: str | None = None
    step_id: str | None = None
    step_type: StepType | None = None
    parent_dataset_ids: list[str] = Field(default_factory=list)
    child_dataset_ids: list[str] = Field(default_factory=list)
    input_snapshot_ref: str | None = None
    output_snapshot_ref: str | None = None
    transformation_parameters: dict[str, Any] = Field(default_factory=dict)
    aggregation_rule_id: str | None = None
    compression_rule_id: str | None = None
    extension_batch_id: str | None = None
    rerun_reason_code: str | None = None
    created_timestamp: datetime = Field(default_factory=_utcnow)
    created_by_context: str | None = None


class LineageManifest(ImmutableModel):
    """Collection of all lineage entities for a run (URD 33.7).

    Attributes:
        run_id: Run this manifest belongs to.
        entities: All lineage entities.
        step_logs: Transformation step logs.
        created_at: When this manifest was assembled.
    """

    run_id: str
    entities: list[LineageEntity] = Field(default_factory=list)
    step_logs: list[TransformationStepLog] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=_utcnow)


class ReproductionStepResult(ImmutableModel):
    """Per-step result of a lineage reproduction attempt.

    Attributes:
        step_id: Step identifier from the original manifest.
        step_name: Human-readable step name.
        step_type: Step type classification.
        status: Outcome — ``ok``, ``row_count_mismatch``, ``schema_mismatch``,
            ``skipped``, or ``error``.
        expected_row_count: Row count recorded in the original manifest.
        actual_row_count: Row count observed in the reproduced output.
        expected_schema_signature: Schema hash recorded in the original entity.
        actual_schema_signature: Schema hash computed from the reproduced output.
        error_message: Error message if status is ``error``.
    """

    step_id: str
    step_name: str
    step_type: StepType
    status: str  # "ok" | "row_count_mismatch" | "schema_mismatch" | "skipped" | "error"
    expected_row_count: int | None = None
    actual_row_count: int | None = None
    expected_schema_signature: str | None = None
    actual_schema_signature: str | None = None
    error_message: str | None = None


class ReproductionResult(ImmutableModel):
    """Aggregate result of replaying a full lineage manifest.

    Attributes:
        source_run_id: Run ID from the original manifest that was reproduced.
        reproduction_run_id: New run ID assigned to the reproduction attempt.
        backend: Backend used for reproduction (``pandas`` or ``spark``).
        total_steps: Total number of steps in the manifest.
        reproduced_steps: Steps executed and verified successfully.
        skipped_steps: Steps skipped because the step type has no handler.
        failed_steps: Steps that produced a mismatch or raised an error.
        step_results: Per-step breakdown.
        overall_status: ``ok`` if all reproducible steps passed,
            ``partial`` if some were skipped, ``failed`` if any mismatched.
        reproduced_at: Timestamp of the reproduction run.
    """

    source_run_id: str
    reproduction_run_id: str
    backend: str
    total_steps: int
    reproduced_steps: int
    skipped_steps: int
    failed_steps: int
    step_results: list[ReproductionStepResult] = Field(default_factory=list)
    overall_status: str  # "ok" | "partial" | "failed"
    reproduced_at: datetime = Field(default_factory=_utcnow)


class IncrementalExtendResult(ImmutableModel):
    """Result of a lineage-driven incremental dataset extension.

    Attributes:
        prior_run_id: Run ID from the prior pipeline run whose lineage was
            replayed on the new data.
        extension_run_id: New run ID assigned to the extension run.
        dataset_id: Logical catalog dataset that was extended.
        prior_version_id: Catalog version ID of the dataset before extension.
        new_version_id: Catalog version ID written after extension.
        prior_row_count: Row count of the prior dataset before merging.
        new_data_row_count: Row count of the newly processed increment.
        merged_row_count: Row count of the combined output.
        extension_mode: The merge strategy used (e.g. ``append_only``).
        new_manifest_path: Path to the new LineageManifest JSON written for this
            extension run.
        catalog_uri: URI of the merged dataset in the DatasetCatalog.
    """

    prior_run_id: str
    extension_run_id: str
    dataset_id: str
    prior_version_id: str
    new_version_id: str
    prior_row_count: int
    new_data_row_count: int
    merged_row_count: int
    extension_mode: str
    new_manifest_path: str
    catalog_uri: str
    extended_at: datetime = Field(default_factory=_utcnow)
