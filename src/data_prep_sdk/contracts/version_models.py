"""Data version control contracts (URD 42-56)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import Field

from data_prep_sdk.contracts.common_models import ImmutableModel, _new_id, _utcnow
from data_prep_sdk.contracts.enums import VersionEngineType


class VersionReference(ImmutableModel):
    """Normalised version reference (URD 45.3).

    One canonical struct that works regardless of which versioning
    engine (DVC, lakeFS, Delta, Hudi, Iceberg, Dolt, manual) backs
    the data.

    Attributes:
        engine_type: Which versioning engine manages this reference.
        object_name: Table, file, or dataset name.
        branch: Branch name if the engine supports branching.
        commit_or_snapshot_id: Commit hash, snapshot ID, or DVC cache hash.
        tag: Human-readable tag if applicable.
        logical_path: Logical dataset path (relative to repo/lake root).
        physical_path: Full physical storage URI.
        time_travel_reference: AS-OF timestamp or version number for time-travel.
        is_immutable: True if this reference is pinned and cannot change.
        extra: Engine-specific extra metadata.
    """

    engine_type: VersionEngineType = VersionEngineType.NONE
    object_name: str | None = None
    branch: str | None = None
    commit_or_snapshot_id: str | None = None
    tag: str | None = None
    logical_path: str | None = None
    physical_path: str | None = None
    time_travel_reference: str | None = None
    is_immutable: bool = False
    extra: dict[str, Any] = Field(default_factory=dict)


class VersionMetadata(ImmutableModel):
    """Full version metadata for one material dataset (URD 45.1).

    Attached to every DatasetManifest when version control is enabled.

    Attributes:
        dataset_version_id: Unique version identifier.
        dataset_logical_name: Dataset name.
        version_engine_type: Which engine manages this version.
        version_reference: Normalised reference to this version.
        parent_dataset_version_ids: IDs of parent versions.
        schema_signature: Schema hash for this version.
        partition_spec: Partition spec dict for this version.
        created_timestamp: When this version was created.
        created_by_run_id: Run that created this version.
        created_by_step_id: Step that created this version.
        is_immutable_release: True if tagged as a production/regulatory release.
        release_tag: Release tag name if applicable.
    """

    dataset_version_id: str = Field(default_factory=_new_id)
    dataset_logical_name: str = ""
    version_engine_type: VersionEngineType = VersionEngineType.NONE
    version_reference: VersionReference = Field(default_factory=VersionReference)
    parent_dataset_version_ids: list[str] = Field(default_factory=list)
    schema_signature: str | None = None
    partition_spec: dict[str, Any] = Field(default_factory=dict)
    created_timestamp: datetime = Field(default_factory=_utcnow)
    created_by_run_id: str | None = None
    created_by_step_id: str | None = None
    is_immutable_release: bool = False
    release_tag: str | None = None


class VersionCompareResult(ImmutableModel):
    """Result of comparing two dataset versions (URD 48).

    Attributes:
        base_version_id: Reference version (older / baseline).
        compare_version_id: Comparison version (newer / proposed).
        schema_delta: Dict describing schema differences.
        row_count_base: Row count in base version.
        row_count_compare: Row count in compare version.
        row_count_delta: Absolute row count change.
        partition_delta: Dict of partition-level changes.
        metric_deltas: Dict of numeric control-total deltas.
        changed_keys_summary: Summary of changed primary keys.
        affected_downstream_scope: Estimated downstream impact.
        reconciliation_note: Free-text reconciliation note.
        materiality_flags: List of flags where delta exceeds threshold.
    """

    base_version_id: str
    compare_version_id: str
    schema_delta: dict[str, Any] = Field(default_factory=dict)
    row_count_base: int | None = None
    row_count_compare: int | None = None
    row_count_delta: int | None = None
    partition_delta: dict[str, Any] = Field(default_factory=dict)
    metric_deltas: dict[str, float] = Field(default_factory=dict)
    changed_keys_summary: dict[str, Any] = Field(default_factory=dict)
    affected_downstream_scope: list[str] = Field(default_factory=list)
    reconciliation_note: str | None = None
    materiality_flags: list[str] = Field(default_factory=list)


class ReleaseBundleManifest(ImmutableModel):
    """Release bundle binding code+config+data versions (URD 47.3).

    Attributes:
        bundle_id: Unique bundle identifier.
        code_version: Git commit or package version.
        config_version: Config file hash or version string.
        run_id: Run that produced this release.
        input_dataset_versions: Version IDs of all input datasets.
        output_dataset_versions: Version IDs of all output datasets.
        validation_dataset_versions: Version IDs of validation extracts.
        approval_tag: Release approval tag.
        fingerprints: Dataset fingerprints keyed by dataset_version_id.
        reconciliation_summaries: Key control totals.
        created_at: Bundle creation timestamp.
    """

    bundle_id: str = Field(default_factory=_new_id)
    code_version: str | None = None
    config_version: str | None = None
    run_id: str | None = None
    input_dataset_versions: list[str] = Field(default_factory=list)
    output_dataset_versions: list[str] = Field(default_factory=list)
    validation_dataset_versions: list[str] = Field(default_factory=list)
    approval_tag: str | None = None
    fingerprints: dict[str, str] = Field(default_factory=dict)
    reconciliation_summaries: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=_utcnow)
