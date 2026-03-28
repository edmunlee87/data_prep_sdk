"""Deep lineage tracking -- SDK-native regulatory lineage layer (URD 33)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.contracts.enums import StepType, TraceLevel
from data_prep_sdk.contracts.lineage_models import (
    ColumnDerivation,
    LineageEntity,
    LineageManifest,
    TransformationStepLog,
)

logger = structlog.get_logger(__name__)


class LineageTracker:
    """Accumulates lineage entities and step logs for a run.

    Usage::

        tracker = LineageTracker(run_id="abc123", trace_level=TraceLevel.FULL)
        tracker.log_step(step)
        tracker.register_entity(entity)
        manifest = tracker.build_manifest()
        tracker.persist_manifest("./lineage/")

    Attributes:
        run_id: Run identifier this tracker belongs to.
        trace_level: Verbosity level controlling what gets recorded.
    """

    def __init__(
        self,
        run_id: str | None = None,
        trace_level: TraceLevel = TraceLevel.STANDARD,
    ) -> None:
        """Initialise tracker.

        Args:
            run_id: Run identifier. Auto-generated if None.
            trace_level: Audit trace verbosity.
        """
        self.run_id = run_id or str(uuid4())
        self.trace_level = trace_level
        self._entities: list[LineageEntity] = []
        self._step_logs: list[TransformationStepLog] = []

    def log_step(self, step: TransformationStepLog) -> None:
        """Record a transformation step.

        Only stored if trace_level >= STANDARD.

        Args:
            step: Populated TransformationStepLog.
        """
        if self.trace_level == TraceLevel.MINIMAL:
            return
        self._step_logs.append(step)
        logger.debug(
            "lineage_step_logged",
            step_id=step.step_id,
            step_type=step.step_type.value,
            run_id=self.run_id,
        )

    def register_entity(self, entity: LineageEntity) -> None:
        """Register a lineage entity.

        Args:
            entity: Populated LineageEntity.
        """
        self._entities.append(entity)
        logger.debug(
            "lineage_entity_registered",
            lineage_id=entity.lineage_id,
            dataset_id=entity.dataset_id,
            run_id=self.run_id,
        )

    def build_manifest(self) -> LineageManifest:
        """Assemble all recorded lineage into a LineageManifest.

        Returns:
            Populated LineageManifest for this run.
        """
        return LineageManifest(
            run_id=self.run_id,
            entities=list(self._entities),
            step_logs=list(self._step_logs),
        )

    def persist_manifest(
        self, output_dir: str | Path, indent: int = 2
    ) -> Path:
        """Persist the lineage manifest as a JSON file.

        Args:
            output_dir: Directory to write the file to.
            indent: JSON indentation level.

        Returns:
            Path of the written file.
        """
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        manifest = self.build_manifest()
        file_path = out / f"lineage_{self.run_id}.json"
        with file_path.open("w", encoding="utf-8") as fh:
            json.dump(manifest.model_dump(mode="json"), fh, indent=indent, default=str)
        logger.info("lineage_manifest_persisted", path=str(file_path))
        return file_path

    def register_dataset_write(
        self,
        dataset_id: str,
        dataset_version_id: str,
        uri: str,
        *,
        step_id: str | None = None,
        parent_dataset_ids: list[str] | None = None,
        schema_signature: str | None = None,
        row_count: int | None = None,
        parameters: dict[str, Any] | None = None,
    ) -> "LineageEntity":
        """Register a written dataset as a LineageEntity with its physical URI.

        This is the primary way to make lineage sufficient for reproduction.
        Call it immediately after writing any intermediate or final dataset so
        the :class:`~data_prep_sdk.lineage.reproducer.LineageReproducer` can
        resolve input URIs when replaying steps.

        Args:
            dataset_id: Stable logical identifier for the dataset.
            dataset_version_id: Version identifier for this specific write.
            uri: Physical storage URI (local path or ``s3://...``).
            step_id: Step that produced this dataset (links to a step log).
            parent_dataset_ids: Upstream dataset IDs this was derived from.
            schema_signature: SHA-256 schema hash (column names + dtypes).
            row_count: Number of rows in this dataset.
            parameters: Transformation parameters used to produce this dataset.
                Must contain the keys required by the reproducer for the relevant
                step type (e.g. ``source_level``, ``target_level``,
                ``groupby_keys``, ``rules`` for aggregation).

        Returns:
            The registered LineageEntity.

        Example:
            >>> entity = tracker.register_dataset_write(
            ...     dataset_id="transactions_aggregated",
            ...     dataset_version_id="v-001",
            ...     uri="output/transactions_aggregated.parquet",
            ...     parent_dataset_ids=["transactions_raw"],
            ...     parameters={
            ...         "source_level": "transaction",
            ...         "target_level": "account_period",
            ...         "groupby_keys": ["account_id", "reporting_date"],
            ...         "rules": [...],
            ...     },
            ... )
        """
        entity = LineageEntity(
            dataset_id=dataset_id,
            dataset_version_id=dataset_version_id,
            dataset_physical_location=uri,
            run_id=self.run_id,
            step_id=step_id,
            parent_dataset_ids=parent_dataset_ids or [],
            schema_signature=schema_signature,
            transformation_parameters=parameters or {},
        )
        self.register_entity(entity)
        logger.info(
            "dataset_write_registered",
            dataset_id=dataset_id,
            dataset_version_id=dataset_version_id,
            uri=uri,
            run_id=self.run_id,
        )
        return entity

    def make_step_log(
        self,
        step_name: str,
        step_type: StepType,
        *,
        backend: str | None = None,
        input_dataset_id: str | None = None,
        output_dataset_id: str | None = None,
        input_version_id: str | None = None,
        output_version_id: str | None = None,
        parameters: dict[str, Any] | None = None,
        row_count_before: int | None = None,
        row_count_after: int | None = None,
        column_derivations: list[ColumnDerivation] | None = None,
    ) -> TransformationStepLog:
        """Convenience factory for creating a TransformationStepLog.

        Args:
            step_name: Human-readable step name.
            step_type: Type classification.
            backend: Backend name.
            input_dataset_id: Input dataset ID.
            output_dataset_id: Output dataset ID.
            input_version_id: Input version ID.
            output_version_id: Output version ID.
            parameters: Step parameters dict.
            row_count_before: Row count before.
            row_count_after: Row count after.
            column_derivations: Column-level lineage.

        Returns:
            Populated TransformationStepLog.
        """
        from data_prep_sdk.version import __version__

        return TransformationStepLog(
            step_name=step_name,
            step_type=step_type,
            backend=backend,
            input_dataset_id=input_dataset_id,
            output_dataset_id=output_dataset_id,
            input_dataset_version_id=input_version_id,
            output_dataset_version_id=output_version_id,
            parameters=parameters or {},
            package_version=__version__,
            row_count_before=row_count_before,
            row_count_after=row_count_after,
            column_derivations=column_derivations or [],
        )
