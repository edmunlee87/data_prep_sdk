"""Lineage-driven incremental dataset extension.

Allows users to extend an existing prepared dataset by processing a new
date-range of raw data through the **same pipeline steps** recorded in a
prior run's lineage manifest, then merging the result with the prior
output using the :class:`~data_prep_sdk.extension.extension_engine.ExtensionEngine`.

Typical scenario
----------------
A panel dataset was prepared for 2021-06 → 2026-06.  One year later the
user wants to append 2026-06 → 2027-06 without rebuilding from scratch::

    from data_prep_sdk.lineage.incremental import LineageIncrementalExtender
    from data_prep_sdk.lineage.catalog import DatasetCatalog
    from data_prep_sdk.config.schemas import IncrementalExtendConfig, ExtensionConfig
    from data_prep_sdk.contracts.enums import ExtensionMode, BackendType

    catalog = DatasetCatalog("./output/datasets")

    result = LineageIncrementalExtender.from_prior_run(
        manifest_path="./output/lineage/lineage_run-001.json",
        catalog=catalog,
        extension_config=ExtensionConfig(mode=ExtensionMode.APPEND_ONLY),
    ).extend(
        new_data=new_raw_df,
        dataset_id="panel_final",
    )
    print(result.merged_row_count)
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, ExtensionMode, StepType
from data_prep_sdk.contracts.lineage_models import (
    IncrementalExtendResult,
    LineageManifest,
    TransformationStepLog,
)

logger = structlog.get_logger(__name__)


class LineageIncrementalExtender:
    """Replay a prior pipeline on new data and merge with the existing dataset.

    Use :meth:`from_prior_run` to construct from a manifest file path, then
    call :meth:`extend` to perform the extension.

    Attributes:
        manifest: The prior-run LineageManifest.
        catalog: The DatasetCatalog storing all versioned outputs.
        extension_config: ExtensionConfig controlling the merge mode.

    Example::

        extender = LineageIncrementalExtender.from_prior_run(
            manifest_path="lineage/lineage_run-001.json",
            catalog=catalog,
            extension_config=ExtensionConfig(mode=ExtensionMode.APPEND_ONLY),
        )
        result = extender.extend(new_raw_df, dataset_id="panel_final")
    """

    def __init__(
        self,
        manifest: LineageManifest,
        catalog: Any,
        extension_config: Any,
    ) -> None:
        """Initialise with resolved objects.

        Args:
            manifest: Prior-run LineageManifest.
            catalog: :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog` instance.
            extension_config: :class:`~data_prep_sdk.config.schemas.ExtensionConfig`
                controlling the merge strategy.
        """
        self.manifest = manifest
        self.catalog = catalog
        self.extension_config = extension_config

    # ------------------------------------------------------------------
    # Factory
    # ------------------------------------------------------------------

    @classmethod
    def from_prior_run(
        cls,
        manifest_path: str | Path,
        catalog: Any,
        extension_config: Any,
    ) -> "LineageIncrementalExtender":
        """Construct from a persisted lineage manifest file.

        Args:
            manifest_path: Path to the JSON lineage manifest from the prior run.
            catalog: :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog` instance.
            extension_config: :class:`~data_prep_sdk.config.schemas.ExtensionConfig`.

        Returns:
            A ready-to-use :class:`LineageIncrementalExtender`.

        Raises:
            FileNotFoundError: If the manifest file does not exist.
            ValueError: If the file cannot be parsed as a LineageManifest.

        Example:
            >>> extender = LineageIncrementalExtender.from_prior_run(
            ...     "lineage/lineage_run-001.json", catalog, ext_cfg
            ... )
        """
        p = Path(manifest_path)
        if not p.exists():
            raise FileNotFoundError(f"Lineage manifest not found: {p}")
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            manifest = LineageManifest.model_validate(raw)
        except Exception as exc:
            raise ValueError(f"Cannot parse {p} as LineageManifest: {exc}") from exc
        return cls(manifest, catalog, extension_config)

    # ------------------------------------------------------------------
    # Main API
    # ------------------------------------------------------------------

    def extend(
        self,
        new_data: AnyDataFrame,
        dataset_id: str,
        run_id: str | None = None,
        backend: BackendType = BackendType.PANDAS,
        date_filter_col: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
    ) -> IncrementalExtendResult:
        """Process ``new_data`` through the prior pipeline and merge with the catalog.

        Steps performed:

        1. Load the prior output from ``catalog.load(dataset_id)``.
        2. Optionally filter ``new_data`` to ``[date_from, date_to]``.
        3. Replay all non-INGEST, non-WRITE, non-VALIDATE steps on ``new_data``
           in the same order they appear in the prior manifest.
        4. Merge via :class:`~data_prep_sdk.extension.extension_engine.ExtensionEngine`.
        5. Save the merged DataFrame back to the catalog as a new version.
        6. Persist a new :class:`~data_prep_sdk.contracts.lineage_models.LineageManifest`
           that links back to the prior run.

        Args:
            new_data: Raw (unprocessed) DataFrame for the new time period.
            dataset_id: Logical catalog dataset to extend.
            run_id: Override run ID for the extension run.  Auto-generated if
                ``None``.
            backend: Execution backend.
            date_filter_col: Column to filter ``new_data`` by date window.
            date_from: Inclusive lower bound (ISO-8601 string, e.g. ``"2026-07-01"``).
            date_to: Inclusive upper bound (ISO-8601 string, e.g. ``"2027-06-30"``).

        Returns:
            :class:`~data_prep_sdk.contracts.lineage_models.IncrementalExtendResult`
            with row counts, version IDs, and paths.

        Raises:
            ValueError: If the prior dataset cannot be found in the catalog.
            RuntimeError: If any pipeline step fails during the replay.

        Example:
            >>> result = extender.extend(new_raw_df, "panel_final")
            >>> print(result.merged_row_count)
        """
        extension_run_id = run_id or str(uuid4())
        prior_run_id = self.manifest.run_id

        logger.info(
            "incremental_extend_start",
            dataset_id=dataset_id,
            prior_run_id=prior_run_id,
            extension_run_id=extension_run_id,
        )

        # --- Step 1: load prior output ---
        prior_df, prior_version_id = self._load_prior(dataset_id, backend)
        prior_row_count = self._row_count(prior_df, backend)

        # --- Step 2: date-range filter on new_data ---
        filtered_new = self._filter_date_range(
            new_data, date_filter_col, date_from, date_to, backend
        )

        # --- Step 3: replay pipeline on new data ---
        new_processed = self._replay_pipeline(filtered_new, backend)
        new_data_row_count = self._row_count(new_processed, backend)

        # --- Step 4: merge ---
        from data_prep_sdk.extension.extension_engine import ExtensionEngine

        engine = ExtensionEngine(self.extension_config, backend=backend)
        merged_df, _ = engine.extend(prior_df, new_processed, batch_id=extension_run_id)
        merged_row_count = self._row_count(merged_df, backend)

        # --- Step 5: save to catalog ---
        new_version_id, catalog_uri = self._save_to_catalog(
            merged_df, dataset_id, extension_run_id, backend
        )

        # --- Step 6: persist new manifest ---
        new_manifest_path = self._persist_new_manifest(
            extension_run_id, prior_run_id, dataset_id, new_version_id
        )

        result = IncrementalExtendResult(
            prior_run_id=prior_run_id,
            extension_run_id=extension_run_id,
            dataset_id=dataset_id,
            prior_version_id=prior_version_id,
            new_version_id=new_version_id,
            prior_row_count=prior_row_count,
            new_data_row_count=new_data_row_count,
            merged_row_count=merged_row_count,
            extension_mode=self.extension_config.mode.value,
            new_manifest_path=new_manifest_path,
            catalog_uri=catalog_uri,
        )

        logger.info(
            "incremental_extend_complete",
            dataset_id=dataset_id,
            prior_run_id=prior_run_id,
            extension_run_id=extension_run_id,
            prior_row_count=prior_row_count,
            new_data_row_count=new_data_row_count,
            merged_row_count=merged_row_count,
        )
        return result

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _load_prior(
        self, dataset_id: str, backend: BackendType
    ) -> tuple[AnyDataFrame, str]:
        """Load the latest version of ``dataset_id`` from the catalog.

        Returns:
            Tuple of (DataFrame, version_id).

        Raises:
            ValueError: If the dataset is not found in the catalog.
        """
        entry = self.catalog.latest_entry(dataset_id)
        if entry is None:
            raise ValueError(
                f"Dataset '{dataset_id}' not found in catalog. "
                "Run the original pipeline first to register an initial version."
            )
        version_id = entry.version_id
        uri = entry.uri
        from data_prep_sdk.ingest.readers import read_dataset

        df = read_dataset(uri, backend=backend)
        logger.debug("incremental_extend_loaded_prior", dataset_id=dataset_id, uri=uri)
        return df, version_id

    def _filter_date_range(
        self,
        df: AnyDataFrame,
        date_col: str | None,
        date_from: str | None,
        date_to: str | None,
        backend: BackendType,
    ) -> AnyDataFrame:
        """Apply an optional date-range filter to the new data."""
        if not date_col or (not date_from and not date_to):
            return df
        if backend == BackendType.PANDAS:
            import pandas as pd

            result = df.copy()
            dt = pd.to_datetime(result[date_col])
            if date_from:
                result = result[dt >= pd.Timestamp(date_from)]
            if date_to:
                dt = pd.to_datetime(result[date_col])
                result = result[dt <= pd.Timestamp(date_to)]
            return result.reset_index(drop=True)
        else:
            if date_from:
                df = df.filter(f"{date_col} >= '{date_from}'")
            if date_to:
                df = df.filter(f"{date_col} <= '{date_to}'")
            return df

    def _replay_pipeline(
        self, new_data: AnyDataFrame, backend: BackendType
    ) -> AnyDataFrame:
        """Replay all non-INGEST/WRITE steps on ``new_data`` in manifest order.

        INGEST is skipped because ``new_data`` is the replacement input.
        WRITE is skipped because the incremental extender handles persistence.
        VALIDATE and EMPIRICAL_HAZARD are skipped (side-outputs).
        """
        _SKIP_TYPES = frozenset({
            StepType.INGEST,
            StepType.WRITE,
            StepType.EMPIRICAL_HAZARD,
        })

        df = new_data
        for step in self.manifest.step_logs:
            if step.step_type in _SKIP_TYPES:
                continue
            df = self._replay_step(step, df, backend)
        return df

    def _replay_step(
        self,
        step: TransformationStepLog,
        df: AnyDataFrame,
        backend: BackendType,
    ) -> AnyDataFrame:
        """Delegate a single step replay to the LineageReproducer's handlers."""
        from data_prep_sdk.lineage.reproducer import LineageReproducer

        # Build a minimal reproducer to reuse its handler methods
        reproducer = LineageReproducer(self.manifest)
        stype = step.step_type
        params = dict(step.parameters)

        try:
            if stype in (StepType.AGGREGATE, StepType.ROLLUP):
                return reproducer._execute_aggregate(df, params, backend)
            if stype == StepType.COMPRESS:
                return reproducer._execute_compress(df, params, backend)
            if stype == StepType.VALIDATE:
                return reproducer._execute_validate(df, params, backend, step)
            if stype == StepType.STANDARDIZE:
                return reproducer._execute_standardize(df, backend)
            if stype == StepType.PANEL_BUILD:
                return reproducer._execute_panel_build(df, params, backend)
            if stype == StepType.BALANCED_PANEL_BUILD:
                return reproducer._execute_balanced_panel(df, params, backend)
            if stype == StepType.TRANSITION_MATRIX:
                return reproducer._execute_transition_matrix(df, params, backend)
            if stype == StepType.COHORT_BUILD:
                return reproducer._execute_cohort_build(df, params, backend)
            if stype == StepType.SNAPSHOT_BUILD:
                return reproducer._execute_snapshot_build(df, params, backend)
            if stype == StepType.SURVIVAL_SPELL:
                return reproducer._execute_survival_spell(df, params, backend)
            if stype == StepType.CENSORING_FLAG:
                return reproducer._execute_censoring_flag(df, params, backend)
            if stype == StepType.TIMESERIES_FEATURES:
                return reproducer._execute_timeseries_features(df, dict(params), backend)
            if stype == StepType.FOURIER_FEATURES:
                return reproducer._execute_fourier_features(df, params, backend)
            if stype == StepType.ANOMALY_DETECT:
                return reproducer._execute_anomaly_detect(df, params, backend)
            if stype == StepType.TEMPORAL_TRANSFORM:
                return reproducer._execute_temporal_transform(df, params, backend)
            # Unknown / no handler — pass through
            logger.debug(
                "incremental_extend_step_skipped",
                step_name=step.step_name,
                step_type=stype.value,
            )
            return df
        except Exception as exc:
            logger.warning(
                "incremental_extend_step_error",
                step_name=step.step_name,
                step_type=stype.value,
                error=str(exc),
            )
            raise RuntimeError(
                f"Incremental extension failed at step '{step.step_name}' "
                f"({stype.value}): {exc}"
            ) from exc

    def _save_to_catalog(
        self,
        df: AnyDataFrame,
        dataset_id: str,
        extension_run_id: str,
        backend: BackendType,
    ) -> tuple[str, str]:
        """Write merged DataFrame to the catalog and return (version_id, uri)."""
        version_id = f"ext-{extension_run_id[:8]}"
        returned_version_id = self.catalog.register(
            dataset_id,
            df,
            version_id=version_id,
            run_id=extension_run_id,
            backend=backend,
        )
        uri = self.catalog.latest_uri(dataset_id) or ""
        return returned_version_id, uri

    def _persist_new_manifest(
        self,
        extension_run_id: str,
        prior_run_id: str,
        dataset_id: str,
        new_version_id: str,
    ) -> str:
        """Persist a new LineageManifest JSON for the extension run.

        The manifest includes a ``prior_run_id`` field in its ``metadata``
        linking back to the original run.
        """
        from data_prep_sdk.contracts.lineage_models import LineageManifest

        manifest = LineageManifest(
            run_id=extension_run_id,
            step_logs=[],
            entities=[],
            metadata={
                "prior_run_id": prior_run_id,
                "dataset_id": dataset_id,
                "new_version_id": new_version_id,
                "extension_type": "incremental_extend",
            },
        )
        # Write next to the prior manifest
        prior_path = Path(
            next(
                (
                    str(e.dataset_physical_location)
                    for e in self.manifest.entities
                    if e.dataset_id and "lineage" in (e.dataset_id or "")
                ),
                "",
            )
            or "."
        )
        store_dir = prior_path.parent if prior_path.name else Path("./output/lineage")
        store_dir.mkdir(parents=True, exist_ok=True)
        out_path = store_dir / f"lineage_{extension_run_id}.json"
        out_path.write_text(manifest.model_dump_json(indent=2), encoding="utf-8")
        logger.info(
            "incremental_extend_manifest_written",
            path=str(out_path),
            extension_run_id=extension_run_id,
            prior_run_id=prior_run_id,
        )
        return str(out_path)

    @staticmethod
    def _row_count(df: AnyDataFrame, backend: BackendType) -> int:
        if backend == BackendType.PANDAS:
            return len(df)
        return int(df.count())
