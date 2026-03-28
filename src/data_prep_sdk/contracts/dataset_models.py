"""Dataset and run manifest contracts (URD 13.3, 21)."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pydantic import Field, field_validator, model_validator

from data_prep_sdk.contracts.common_models import ImmutableModel, _utcnow, _new_id
from data_prep_sdk.contracts.enums import BackendType, StorageFormat


class SchemaField(ImmutableModel):
    """A single column descriptor in a schema snapshot.

    Attributes:
        name: Column name.
        dtype: String representation of the datatype.
        nullable: Whether null values are permitted.
        semantic_tag: Optional Woodwork/domain semantic tag.
        logical_type: Optional logical type annotation.
    """

    name: str
    dtype: str
    nullable: bool = True
    semantic_tag: str | None = None
    logical_type: str | None = None


class SchemaSnapshot(ImmutableModel):
    """Point-in-time capture of a dataset's schema (URD 13.3).

    Attributes:
        dataset_id: Dataset this snapshot belongs to.
        captured_at: When this snapshot was taken.
        fields: List of schema fields.
        signature: SHA-256 hash of the serialised field list.
    """

    dataset_id: str
    captured_at: datetime = Field(default_factory=_utcnow)
    fields: list[SchemaField]
    signature: str = ""

    @model_validator(mode="after")
    def _compute_signature(self) -> "SchemaSnapshot":
        if not self.signature:
            payload = json.dumps(
                [f.model_dump() for f in self.fields], sort_keys=True
            ).encode()
            object.__setattr__(
                self, "signature", hashlib.sha256(payload).hexdigest()
            )
        return self


class PartitionSummary(ImmutableModel):
    """Metadata about dataset partitioning (URD 13.3).

    Attributes:
        partition_keys: Column names used for partitioning.
        partition_values: Distinct partition key values observed.
        file_count: Number of physical files.
        total_bytes: Approximate total size in bytes.
    """

    partition_keys: list[str] = Field(default_factory=list)
    partition_values: list[dict[str, Any]] = Field(default_factory=list)
    file_count: int | None = None
    total_bytes: int | None = None


class DatasetManifest(ImmutableModel):
    """Full metadata record for one dataset version (URD 13.3, 33.3).

    Attributes:
        dataset_id: Stable unique identifier for this dataset.
        dataset_logical_name: Human-readable name.
        dataset_version_id: Version identifier for this specific instance.
        source_system: Originating system name.
        backend: Backend that produced/holds this dataset.
        storage_uri: Physical storage URI.
        storage_format: Physical file format.
        schema_snapshot: Schema at the time of creation.
        partition_summary: Partitioning metadata.
        row_count: Number of rows.
        created_at: Creation timestamp.
        run_id: Run that created this dataset.
        step_id: Step within the run that created this dataset.
        fingerprint: SHA-256 of (schema_signature + row_count + run_id).
        extra: Additional metadata.
    """

    dataset_id: str = Field(default_factory=_new_id)
    dataset_logical_name: str = ""
    dataset_version_id: str = Field(default_factory=_new_id)
    source_system: str | None = None
    backend: BackendType = BackendType.PANDAS
    storage_uri: str | None = None
    storage_format: StorageFormat = StorageFormat.PARQUET
    schema_snapshot: SchemaSnapshot | None = None
    partition_summary: PartitionSummary | None = None
    row_count: int | None = None
    created_at: datetime = Field(default_factory=_utcnow)
    run_id: str | None = None
    step_id: str | None = None
    fingerprint: str = ""
    extra: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _compute_fingerprint(self) -> "DatasetManifest":
        if not self.fingerprint:
            sig = self.schema_snapshot.signature if self.schema_snapshot else ""
            payload = f"{sig}:{self.row_count}:{self.run_id}".encode()
            object.__setattr__(
                self, "fingerprint", hashlib.sha256(payload).hexdigest()
            )
        return self


class RunManifest(ImmutableModel):
    """Top-level record for a complete SDK run (URD 13.3).

    Attributes:
        run_id: Unique run identifier.
        run_name: Optional human-readable name.
        started_at: Run start timestamp.
        finished_at: Run finish timestamp.
        package_version: SDK package version.
        code_version: Git commit or code version string.
        config_version: Config file hash or version string.
        backend: Primary backend used.
        input_manifests: DatasetManifest for each input dataset.
        output_manifests: DatasetManifest for each output dataset.
        trace_level: Audit trace verbosity used.
        status: Final run status.
        extra: Additional run metadata.
    """

    run_id: str = Field(default_factory=_new_id)
    run_name: str | None = None
    started_at: datetime = Field(default_factory=_utcnow)
    finished_at: datetime | None = None
    package_version: str = ""
    code_version: str | None = None
    config_version: str | None = None
    backend: BackendType = BackendType.PANDAS
    input_manifests: list[DatasetManifest] = Field(default_factory=list)
    output_manifests: list[DatasetManifest] = Field(default_factory=list)
    trace_level: str = "standard"
    status: str = "pending"
    extra: dict[str, Any] = Field(default_factory=dict)
