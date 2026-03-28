"""Version engine protocol and null/manual implementations (URD 44, 45)."""

from __future__ import annotations

import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4

import structlog

from data_prep_sdk.contracts.enums import VersionEngineType
from data_prep_sdk.contracts.version_models import ReleaseBundleManifest, VersionMetadata, VersionReference

logger = structlog.get_logger(__name__)


@runtime_checkable
class VersionEngine(Protocol):
    """Protocol for data version control engine adapters (URD 44)."""

    @property
    def engine_type(self) -> VersionEngineType:
        """Return the engine type identifier."""
        ...

    def create_version(
        self,
        dataset_id: str,
        dataset_logical_name: str,
        schema_signature: str | None = None,
        run_id: str | None = None,
        step_id: str | None = None,
        parent_version_ids: list[str] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> VersionMetadata:
        """Create a new dataset version record.

        Args:
            dataset_id: Dataset identifier.
            dataset_logical_name: Human-readable name.
            schema_signature: Schema hash.
            run_id: Creating run ID.
            step_id: Creating step ID.
            parent_version_ids: Parent version IDs.
            extra: Engine-specific extras.

        Returns:
            VersionMetadata for the new version.
        """
        ...

    def tag_version(
        self, version_id: str, tag: str, immutable: bool = False
    ) -> VersionMetadata:
        """Tag a version and optionally mark it immutable.

        Args:
            version_id: Version to tag.
            tag: Tag name.
            immutable: Lock this version against future changes.

        Returns:
            Updated VersionMetadata.
        """
        ...

    def resolve_as_of(
        self, dataset_id: str, as_of_reference: str
    ) -> VersionMetadata | None:
        """Resolve the dataset version as of a time or tag reference.

        Args:
            dataset_id: Dataset identifier.
            as_of_reference: Version tag, timestamp, or commit reference.

        Returns:
            Matching VersionMetadata or None.
        """
        ...


class NullVersionEngine:
    """No-op version engine for when version control is disabled (URD 44)."""

    @property
    def engine_type(self) -> VersionEngineType:
        """Return NONE."""
        return VersionEngineType.NONE

    def create_version(
        self,
        dataset_id: str,
        dataset_logical_name: str,
        schema_signature: str | None = None,
        run_id: str | None = None,
        step_id: str | None = None,
        parent_version_ids: list[str] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> VersionMetadata:
        """Create a minimal version record (no persistence)."""
        return VersionMetadata(
            dataset_logical_name=dataset_logical_name,
            version_engine_type=VersionEngineType.NONE,
            schema_signature=schema_signature,
            created_by_run_id=run_id,
            created_by_step_id=step_id,
            parent_dataset_version_ids=parent_version_ids or [],
        )

    def tag_version(
        self, version_id: str, tag: str, immutable: bool = False
    ) -> VersionMetadata:
        """Return stub VersionMetadata (no persistence)."""
        return VersionMetadata(
            dataset_version_id=version_id,
            release_tag=tag,
            is_immutable_release=immutable,
        )

    def resolve_as_of(
        self, dataset_id: str, as_of_reference: str
    ) -> VersionMetadata | None:
        """Return None (null engine has no history)."""
        return None


class ManualSnapshotEngine:
    """File-based manual snapshot version engine (URD 44).

    Writes version manifests as JSON files to a local directory.
    Suitable for teams without a dedicated versioning system.

    Attributes:
        store_path: Directory for version manifest files.
    """

    def __init__(self, store_path: str | Path = "./version_store") -> None:
        """Initialise manual snapshot engine.

        Args:
            store_path: Directory for version manifest files.
        """
        self.store_path = Path(store_path)
        self.store_path.mkdir(parents=True, exist_ok=True)

    @property
    def engine_type(self) -> VersionEngineType:
        """Return MANUAL_SNAPSHOT."""
        return VersionEngineType.MANUAL_SNAPSHOT

    def create_version(
        self,
        dataset_id: str,
        dataset_logical_name: str,
        schema_signature: str | None = None,
        run_id: str | None = None,
        step_id: str | None = None,
        parent_version_ids: list[str] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> VersionMetadata:
        """Create and persist a new version manifest.

        Args:
            dataset_id: Dataset identifier.
            dataset_logical_name: Human-readable name.
            schema_signature: Schema hash.
            run_id: Creating run ID.
            step_id: Creating step ID.
            parent_version_ids: Parent version IDs.
            extra: Additional metadata.

        Returns:
            Persisted VersionMetadata.
        """
        version_id = str(uuid4())
        ref = VersionReference(
            engine_type=VersionEngineType.MANUAL_SNAPSHOT,
            object_name=dataset_id,
            commit_or_snapshot_id=version_id,
            logical_path=str(self.store_path / f"{dataset_id}_{version_id}.json"),
        )
        meta = VersionMetadata(
            dataset_version_id=version_id,
            dataset_logical_name=dataset_logical_name,
            version_engine_type=VersionEngineType.MANUAL_SNAPSHOT,
            version_reference=ref,
            schema_signature=schema_signature,
            created_by_run_id=run_id,
            created_by_step_id=step_id,
            parent_dataset_version_ids=parent_version_ids or [],
        )
        self._save(meta)
        logger.info("version_created", version_id=version_id, dataset_id=dataset_id)
        return meta

    def tag_version(
        self, version_id: str, tag: str, immutable: bool = False
    ) -> VersionMetadata:
        """Tag an existing version.

        Args:
            version_id: Version to tag.
            tag: Tag name.
            immutable: Lock against changes.

        Returns:
            Updated VersionMetadata.
        """
        meta = self._load_by_version_id(version_id)
        if meta is None:
            raise KeyError(f"Version '{version_id}' not found in manual snapshot store.")
        # Rebuild with tag
        updated = VersionMetadata(
            **{
                **meta.model_dump(),
                "release_tag": tag,
                "is_immutable_release": immutable,
            }
        )
        self._save(updated)
        logger.info("version_tagged", version_id=version_id, tag=tag, immutable=immutable)
        return updated

    def resolve_as_of(
        self, dataset_id: str, as_of_reference: str
    ) -> VersionMetadata | None:
        """Resolve version by tag or version_id.

        Args:
            dataset_id: Dataset identifier.
            as_of_reference: Tag name or version_id.

        Returns:
            Matching VersionMetadata or None.
        """
        for f in sorted(self.store_path.glob(f"{dataset_id}_*.json")):
            with f.open() as fh:
                data = json.load(fh)
            meta = VersionMetadata.model_validate(data)
            if meta.release_tag == as_of_reference or meta.dataset_version_id == as_of_reference:
                return meta
        return None

    def build_release_bundle(
        self,
        run_id: str,
        tag: str,
        input_versions: list[str] | None = None,
        output_versions: list[str] | None = None,
        validation_versions: list[str] | None = None,
        config_hash: str | None = None,
        code_version: str | None = None,
        fingerprints: dict[str, str] | None = None,
        reconciliation_summaries: dict[str, Any] | None = None,
    ) -> ReleaseBundleManifest:
        """Build and persist a release bundle manifest (URD 47.3 / §55.6).

        Writes the bundle to ``{store_path}/releases/{tag}.json``.

        Args:
            run_id: Run that produced this release.
            tag: Release tag (e.g. ``"v1.0-production"``).
            input_versions: Version IDs of input datasets.
            output_versions: Version IDs of output datasets.
            validation_versions: Version IDs of validation extract datasets.
            config_hash: Hash of the config file used.
            code_version: Git commit or package version string.
            fingerprints: Dataset fingerprints keyed by version_id.
            reconciliation_summaries: Key control totals.

        Returns:
            Persisted ReleaseBundleManifest.

        Example:
            >>> bundle = engine.build_release_bundle(
            ...     run_id="run-001",
            ...     tag="v1.0-prod",
            ...     output_versions=["v-abc"],
            ... )
        """
        bundle = ReleaseBundleManifest(
            run_id=run_id,
            approval_tag=tag,
            code_version=code_version,
            config_version=config_hash,
            input_dataset_versions=input_versions or [],
            output_dataset_versions=output_versions or [],
            validation_dataset_versions=validation_versions or [],
            fingerprints=fingerprints or {},
            reconciliation_summaries=reconciliation_summaries or {},
        )
        releases_dir = self.store_path / "releases"
        releases_dir.mkdir(parents=True, exist_ok=True)
        dest = releases_dir / f"{tag}.json"
        with dest.open("w", encoding="utf-8") as fh:
            json.dump(bundle.model_dump(mode="json"), fh, indent=2, default=str)
        logger.info(
            "release_bundle_written",
            tag=tag,
            run_id=run_id,
            path=str(dest),
        )
        return bundle

    def _save(self, meta: VersionMetadata) -> None:
        file_path = self.store_path / f"{meta.version_reference.object_name}_{meta.dataset_version_id}.json"
        with file_path.open("w", encoding="utf-8") as fh:
            json.dump(meta.model_dump(mode="json"), fh, indent=2, default=str)

    def _load_by_version_id(self, version_id: str) -> VersionMetadata | None:
        for f in self.store_path.glob(f"*_{version_id}.json"):
            with f.open() as fh:
                return VersionMetadata.model_validate(json.load(fh))
        return None
