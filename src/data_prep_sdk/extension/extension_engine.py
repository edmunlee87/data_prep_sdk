"""Data extension engine (URD 34, 37)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, ExtensionMode, ExtensionPolicy
from data_prep_sdk.contracts.extension_models import (
    CheckpointState,
    ExtensionAwareMetadata,
    ExtensionJournalEntry,
)
from data_prep_sdk.config.schemas import ExtensionConfig

logger = structlog.get_logger(__name__)


class ExtensionEngine:
    """Manages incremental data extension with idempotency and lineage (URD 34).

    Attributes:
        config: Extension configuration.
        backend: Execution backend.
        journal_entries: Accumulated journal entries for this session.
    """

    def __init__(
        self,
        config: ExtensionConfig,
        backend: BackendType = BackendType.PANDAS,
    ) -> None:
        """Initialise extension engine.

        Args:
            config: Extension configuration.
            backend: Execution backend.
        """
        self.config = config
        self.backend = backend
        self.journal_entries: list[ExtensionJournalEntry] = []

    def extend(
        self,
        existing_df: AnyDataFrame,
        new_df: AnyDataFrame,
        batch_id: str | None = None,
        metadata: ExtensionAwareMetadata | None = None,
    ) -> tuple[AnyDataFrame, ExtensionJournalEntry]:
        """Extend existing dataset with new data.

        Applies idempotency check: if batch_id already processed, returns
        existing data unchanged.

        Args:
            existing_df: Current dataset.
            new_df: Incoming data batch.
            batch_id: Batch identifier (auto-generated if None).
            metadata: Current extension-aware metadata.

        Returns:
            Tuple of (extended DataFrame, ExtensionJournalEntry).

        Example:
            >>> extended, entry = engine.extend(base_df, new_batch_df, batch_id="batch_001")
        """
        bid = batch_id or str(uuid4())

        # Idempotency: skip if batch already processed
        if metadata and bid in metadata.processed_batch_ids:
            logger.warning(
                "extension_batch_already_processed",
                batch_id=bid,
                message="Skipping duplicate batch.",
            )
            entry = ExtensionJournalEntry(
                extension_batch_id=bid,
                extension_mode=self.config.mode,
                reconciliation_outcome="skipped_duplicate",
            )
            return existing_df, entry

        logger.info("extension_start", mode=self.config.mode.value, batch_id=bid)

        if self.config.mode == ExtensionMode.APPEND_ONLY:
            result = self._append(existing_df, new_df)
        elif self.config.mode == ExtensionMode.UPSERT:
            result = self._upsert(existing_df, new_df)
        elif self.config.mode == ExtensionMode.PARTITION_REPLACEMENT:
            result = self._replace_partitions(existing_df, new_df)
        elif self.config.mode == ExtensionMode.LATE_ARRIVING:
            result = self._handle_late_arriving(existing_df, new_df)
        else:
            # Default: append
            result = self._append(existing_df, new_df)

        entry = ExtensionJournalEntry(
            extension_batch_id=bid,
            extension_mode=self.config.mode,
            reconciliation_outcome="passed",
        )
        self.journal_entries.append(entry)

        if self.config.journal_output_path:
            self.persist_journal(self.config.journal_output_path)

        return result, entry

    def _append(
        self, existing: AnyDataFrame, new: AnyDataFrame
    ) -> AnyDataFrame:
        if self.backend == BackendType.PANDAS:
            import pandas as pd
            return pd.concat([existing, new], ignore_index=True)
        return existing.union(new)

    def _upsert(
        self, existing: AnyDataFrame, new: AnyDataFrame
    ) -> AnyDataFrame:
        if not self.config.key_columns:
            raise ValueError(
                "ExtensionMode.UPSERT requires key_columns to be set in ExtensionConfig."
            )
        if self.backend == BackendType.PANDAS:
            import pandas as pd
            combined = pd.concat([existing, new], ignore_index=True)
            return combined.drop_duplicates(
                subset=self.config.key_columns, keep="last"
            ).reset_index(drop=True)
        elif self.backend == BackendType.SPARK:
            # Spark: union + deduplicate keeping latest
            from pyspark.sql.functions import row_number
            from pyspark.sql.window import Window
            combined = existing.union(new)
            w = Window.partitionBy(*self.config.key_columns).orderBy(
                *[c + " desc" for c in self.config.key_columns]
            )
            from pyspark.sql.functions import col as sc
            return (
                combined
                .withColumn("_rn", row_number().over(w))
                .filter("_rn = 1")
                .drop("_rn")
            )
        raise ValueError(f"Unsupported backend: {self.backend}")

    def _replace_partitions(
        self, existing: AnyDataFrame, new: AnyDataFrame
    ) -> AnyDataFrame:
        if not self.config.partition_columns:
            raise ValueError(
                "ExtensionMode.PARTITION_REPLACEMENT requires partition_columns to be set."
            )
        if self.backend == BackendType.PANDAS:
            import pandas as pd
            # Remove existing rows that match any partition value in new
            new_partitions = new[self.config.partition_columns].drop_duplicates()
            merged = new_partitions.merge(existing, on=self.config.partition_columns, how="left", indicator=True)
            keep_mask = ~existing[self.config.partition_columns].apply(
                tuple, axis=1
            ).isin(new_partitions.apply(tuple, axis=1))
            return pd.concat([existing[keep_mask], new], ignore_index=True)
        elif self.backend == BackendType.SPARK:
            from pyspark.sql.functions import col as sc
            part_vals = new.select(*self.config.partition_columns).distinct()
            cleaned = existing.join(part_vals, on=self.config.partition_columns, how="left_anti")
            return cleaned.union(new)
        raise ValueError(f"Unsupported backend: {self.backend}")

    def _handle_late_arriving(
        self, existing: AnyDataFrame, new: AnyDataFrame
    ) -> AnyDataFrame:
        late_policy = self.config.late_arrival_policy
        from data_prep_sdk.contracts.enums import LateArrivalPolicy
        if late_policy == LateArrivalPolicy.IGNORE_IF_OUT_OF_SCOPE:
            return existing
        elif late_policy == LateArrivalPolicy.APPEND_AND_FLAG:
            if self.backend == BackendType.PANDAS:
                import pandas as pd
                flagged = new.copy()
                flagged["_late_arrival"] = True
                return pd.concat([existing, flagged], ignore_index=True)
            elif self.backend == BackendType.SPARK:
                from pyspark.sql.functions import lit
                flagged = new.withColumn("_late_arrival", lit(True))
                return existing.union(flagged)
        return self._append(existing, new)

    def persist_journal(self, output_path: str | Path) -> Path:
        """Write accumulated journal entries to a newline-delimited JSON file.

        Args:
            output_path: Directory in which to write
                ``extension_journal.jsonl``.

        Returns:
            Path of the written file.

        Example:
            >>> engine.persist_journal("./output/extension")
        """
        out_dir = Path(output_path)
        out_dir.mkdir(parents=True, exist_ok=True)
        dest = out_dir / "extension_journal.jsonl"
        with dest.open("w", encoding="utf-8") as fh:
            for entry in self.journal_entries:
                fh.write(entry.model_dump_json() + "\n")
        logger.info(
            "extension_journal_written",
            path=str(dest),
            entry_count=len(self.journal_entries),
        )
        return dest
