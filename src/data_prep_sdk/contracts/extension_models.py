"""Extension, rerun, and incremental processing contracts (URD 34-37)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import Field

from data_prep_sdk.contracts.common_models import ImmutableModel, _new_id, _utcnow
from data_prep_sdk.contracts.enums import (
    ExtensionMode,
    ExtensionPolicy,
    LateArrivalPolicy,
    RerunMode,
    CompressionRerunMode,
)


class ExtensionAwareMetadata(ImmutableModel):
    """Dataset-level metadata to support future extension (URD 34.4).

    Attributes:
        current_watermark: Current processing watermark value.
        max_business_date: Maximum business date processed.
        max_reporting_date: Maximum reporting date processed.
        max_event_timestamp: Maximum event timestamp processed.
        loaded_partitions: List of loaded partition values.
        processed_batch_ids: Batch IDs that have been applied.
        processed_commit_ids: Commit IDs that have been applied.
        schema_version: Schema version identifier.
        extension_policy: Configured extension policy.
        rerun_policy: Configured rerun policy.
    """

    current_watermark: str | None = None
    max_business_date: str | None = None
    max_reporting_date: str | None = None
    max_event_timestamp: str | None = None
    loaded_partitions: list[dict[str, Any]] = Field(default_factory=list)
    processed_batch_ids: list[str] = Field(default_factory=list)
    processed_commit_ids: list[str] = Field(default_factory=list)
    schema_version: str | None = None
    extension_policy: ExtensionPolicy = ExtensionPolicy.APPEND_IF_NEW
    rerun_policy: RerunMode = RerunMode.FULL


class ExtensionJournalEntry(ImmutableModel):
    """Single entry in the extension journal (URD 37.2).

    Attributes:
        entry_id: Unique journal entry identifier.
        extension_batch_id: The batch being processed.
        arrival_timestamp: When this batch arrived.
        source_dataset_refs: Source dataset IDs in this batch.
        extension_type: Type of extension operation.
        extension_mode: Specific extension mode applied.
        affected_partitions: Partition values affected.
        affected_keys: Sample of affected primary key values.
        affected_reporting_periods: Reporting periods affected.
        rerun_actions_triggered: Downstream rerun actions triggered.
        reconciliation_outcome: 'passed', 'failed', or 'skipped'.
        operator_context: Actor or calling service identity.
    """

    entry_id: str = Field(default_factory=_new_id)
    extension_batch_id: str
    arrival_timestamp: datetime = Field(default_factory=_utcnow)
    source_dataset_refs: list[str] = Field(default_factory=list)
    extension_type: str | None = None
    extension_mode: ExtensionMode = ExtensionMode.APPEND_ONLY
    affected_partitions: list[dict[str, Any]] = Field(default_factory=list)
    affected_keys: list[Any] = Field(default_factory=list)
    affected_reporting_periods: list[str] = Field(default_factory=list)
    rerun_actions_triggered: list[str] = Field(default_factory=list)
    reconciliation_outcome: str = "skipped"
    operator_context: str | None = None


class CheckpointState(ImmutableModel):
    """Watermark and checkpoint state for incremental processing (URD 37.1).

    Attributes:
        dataset_id: Dataset this checkpoint belongs to.
        last_processed_business_date: Last successfully processed business date.
        last_processed_reporting_date: Last successfully processed reporting date.
        last_processed_event_timestamp: Last successfully processed event timestamp.
        last_processed_snapshot_id: Last snapshot ID processed.
        last_processed_commit_id: Last commit/batch ID processed.
        last_processed_batch_id: Last batch identifier processed.
        updated_at: When this checkpoint was last updated.
    """

    dataset_id: str
    last_processed_business_date: str | None = None
    last_processed_reporting_date: str | None = None
    last_processed_event_timestamp: str | None = None
    last_processed_snapshot_id: str | None = None
    last_processed_commit_id: str | None = None
    last_processed_batch_id: str | None = None
    updated_at: datetime = Field(default_factory=_utcnow)


class RerunPlanEntry(ImmutableModel):
    """A single planned rerun action (URD 35.2-35.4).

    Attributes:
        plan_id: Unique plan identifier.
        target_dataset_id: Dataset to be recomputed.
        rerun_mode: Rerun mode to apply.
        affected_scope: Description of affected scope.
        reason: Reason for this rerun.
        dependencies: Other plan entries this depends on.
        is_safe_partial: Whether partial rerun is safe.
        force_full_reason: Reason full recompute is required if any.
    """

    plan_id: str = Field(default_factory=_new_id)
    target_dataset_id: str
    rerun_mode: RerunMode = RerunMode.FULL
    affected_scope: dict[str, Any] = Field(default_factory=dict)
    reason: str = ""
    dependencies: list[str] = Field(default_factory=list)
    is_safe_partial: bool = False
    force_full_reason: str | None = None


class CompressionRerunGovernance(ImmutableModel):
    """Audit outputs for a compression rerun (URD 36.6).

    Attributes:
        contract_id: Compression contract applied.
        rerun_mode: Compression rerun mode used.
        old_compressed_row_count: Row count before rerun.
        new_compressed_row_count: Row count after rerun.
        old_total_weight: Total weight before rerun.
        new_total_weight: Total weight after rerun.
        delta_summary: Summary of changes.
        affected_groups: List of affected compression groups.
        reconciliation_result: 'passed', 'failed', or 'warning'.
        lineage_references: Lineage refs for old and new versions.
    """

    contract_id: str
    rerun_mode: CompressionRerunMode
    old_compressed_row_count: int | None = None
    new_compressed_row_count: int | None = None
    old_total_weight: float | None = None
    new_total_weight: float | None = None
    delta_summary: dict[str, Any] = Field(default_factory=dict)
    affected_groups: list[dict[str, Any]] = Field(default_factory=list)
    reconciliation_result: str = "skipped"
    lineage_references: list[str] = Field(default_factory=list)
