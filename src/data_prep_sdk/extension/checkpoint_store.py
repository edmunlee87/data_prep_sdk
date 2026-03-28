"""Watermark and checkpoint persistence (URD 37.1)."""

from __future__ import annotations

import json
from pathlib import Path
from datetime import datetime, timezone
from typing import Any

import structlog

from data_prep_sdk.contracts.extension_models import CheckpointState

logger = structlog.get_logger(__name__)


class CheckpointStore:
    """Persist and load checkpoint states for incremental datasets.

    Attributes:
        store_path: Directory where checkpoint files are written.
    """

    def __init__(self, store_path: str | Path = "./checkpoints") -> None:
        """Initialise the store.

        Args:
            store_path: Directory for checkpoint JSON files.
        """
        self.store_path = Path(store_path)
        self.store_path.mkdir(parents=True, exist_ok=True)

    def _checkpoint_file(self, dataset_id: str) -> Path:
        safe = dataset_id.replace("/", "_").replace("\\", "_")
        return self.store_path / f"checkpoint_{safe}.json"

    def save(self, state: CheckpointState) -> None:
        """Persist a checkpoint state to disk.

        Args:
            state: CheckpointState to persist.
        """
        file_path = self._checkpoint_file(state.dataset_id)
        with file_path.open("w", encoding="utf-8") as fh:
            json.dump(state.model_dump(mode="json"), fh, indent=2, default=str)
        logger.info("checkpoint_saved", dataset_id=state.dataset_id, path=str(file_path))

    def load(self, dataset_id: str) -> CheckpointState | None:
        """Load checkpoint state for a dataset.

        Args:
            dataset_id: Dataset identifier.

        Returns:
            CheckpointState if found, else None.
        """
        file_path = self._checkpoint_file(dataset_id)
        if not file_path.exists():
            logger.debug("checkpoint_not_found", dataset_id=dataset_id)
            return None
        with file_path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        state = CheckpointState.model_validate(data)
        logger.info("checkpoint_loaded", dataset_id=dataset_id)
        return state

    def update_watermarks(
        self,
        dataset_id: str,
        business_date: str | None = None,
        reporting_date: str | None = None,
        batch_id: str | None = None,
        commit_id: str | None = None,
    ) -> CheckpointState:
        """Update watermarks for a dataset.

        Loads existing checkpoint, merges updates, and saves.

        Args:
            dataset_id: Dataset identifier.
            business_date: New max business date.
            reporting_date: New max reporting date.
            batch_id: Processed batch ID.
            commit_id: Processed commit ID.

        Returns:
            Updated CheckpointState.
        """
        existing = self.load(dataset_id)
        if existing is None:
            existing = CheckpointState(dataset_id=dataset_id)

        state = CheckpointState(
            dataset_id=dataset_id,
            last_processed_business_date=business_date or existing.last_processed_business_date,
            last_processed_reporting_date=reporting_date or existing.last_processed_reporting_date,
            last_processed_batch_id=batch_id or existing.last_processed_batch_id,
            last_processed_commit_id=commit_id or existing.last_processed_commit_id,
        )
        self.save(state)
        return state
