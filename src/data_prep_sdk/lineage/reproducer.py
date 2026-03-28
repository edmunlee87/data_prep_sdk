"""Lineage-driven data reproduction engine.

Loads a persisted :class:`~data_prep_sdk.contracts.lineage_models.LineageManifest`,
validates that it contains sufficient metadata to replay every step, executes
the steps in recorded order, and verifies each output against the stored row
counts and schema fingerprints.

Supported step types
--------------------
The reproducer can replay the following :class:`~data_prep_sdk.contracts.enums.StepType`
values.  All other types are recorded as ``skipped`` (not an error):

.. list-table::
   :header-rows: 1

   * - StepType
     - Required ``parameters`` keys
   * - ``INGEST``
     - ``format`` (optional; defaults to ``parquet``)
   * - ``AGGREGATE``, ``ROLLUP``
     - ``source_level``, ``target_level``, ``groupby_keys``, ``rules``
   * - ``COMPRESS``
     - ``mode``, ``groupby_keys``
   * - ``VALIDATE``
     - ``columns`` (list of column schema dicts)
   * - ``STANDARDIZE``
     - (none required)

Usage::

    from data_prep_sdk.lineage.reproducer import LineageReproducer
    from data_prep_sdk.contracts.enums import BackendType

    reproducer = LineageReproducer.from_manifest_path("output/lineage/lineage_<run_id>.json")
    plan = reproducer.plan()          # raises InsufficientLineageError on gaps
    result = reproducer.reproduce(backend=BackendType.PANDAS, output_dir="output/reproduced/")
    print(result.overall_status)      # "ok" | "partial" | "failed"
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType
from data_prep_sdk.contracts.lineage_models import (
    LineageEntity,
    LineageManifest,
    ReproductionResult,
    ReproductionStepResult,
    TransformationStepLog,
)

logger = structlog.get_logger(__name__)


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class InsufficientLineageError(Exception):
    """Raised when a LineageManifest lacks metadata required for reproduction.

    Attributes:
        gaps: Human-readable list of missing or invalid fields, one per item.

    Example:
        >>> try:
        ...     reproducer.plan()
        ... except InsufficientLineageError as e:
        ...     for gap in e.gaps:
        ...         print(gap)
    """

    def __init__(self, gaps: list[str]) -> None:
        self.gaps = gaps
        bullet_list = "\n  - ".join(gaps)
        super().__init__(
            f"Lineage manifest has {len(gaps)} gap(s) that prevent reproduction:\n"
            f"  - {bullet_list}"
        )


# ---------------------------------------------------------------------------
# Required parameters per reproducible step type
# ---------------------------------------------------------------------------

_REQUIRED_PARAMS: dict[StepType, list[str]] = {
    StepType.AGGREGATE: ["source_level", "target_level", "groupby_keys", "rules"],
    StepType.ROLLUP: ["source_level", "target_level", "groupby_keys", "rules"],
    StepType.COMPRESS: ["mode"],
    StepType.VALIDATE: [],
    StepType.STANDARDIZE: [],
    StepType.INGEST: [],
    # --- panel ---
    StepType.PANEL_BUILD: ["entity_keys", "period_column"],
    StepType.BALANCED_PANEL_BUILD: ["entity_key", "period_col"],
    StepType.TRANSITION_MATRIX: ["entity_key", "period_col", "state_col"],
    StepType.COHORT_BUILD: ["origination_date_col"],
    StepType.SNAPSHOT_BUILD: [],
    # --- survival ---
    StepType.SURVIVAL_SPELL: ["entity_key", "spell_start_col"],
    StepType.CENSORING_FLAG: ["duration_col", "event_col", "max_duration"],
    # EMPIRICAL_HAZARD returns a summary side-output — mark reproducible but skipped
    # --- timeseries ---
    StepType.TIMESERIES_FEATURES: ["index_col"],
    StepType.FOURIER_FEATURES: ["date_col"],
    StepType.ANOMALY_DETECT: ["value_cols", "method"],
    # TEMPORAL_TRANSFORM uses dispatch by params["transform_name"]
    StepType.TEMPORAL_TRANSFORM: ["transform_name"],
    # JOIN — right_dataset must be a resolvable URI for deterministic replay
    StepType.JOIN: ["join_type", "right_dataset"],
}

_REPRODUCIBLE_TYPES: frozenset[StepType] = frozenset(_REQUIRED_PARAMS)


# ---------------------------------------------------------------------------
# Schema signature helper
# ---------------------------------------------------------------------------


def _compute_schema_signature(df: AnyDataFrame, backend: BackendType) -> str:
    """Compute a stable SHA-256 over sorted (column_name, dtype_str) pairs."""
    if backend == BackendType.PANDAS:
        pairs = sorted((str(c), str(df[c].dtype)) for c in df.columns)
    else:
        pairs = sorted((f.name, str(f.dataType)) for f in df.schema.fields)
    payload = json.dumps(pairs, sort_keys=True).encode()
    return hashlib.sha256(payload).hexdigest()


def _row_count(df: AnyDataFrame, backend: BackendType) -> int:
    if backend == BackendType.PANDAS:
        return len(df)
    return int(df.count())


# ---------------------------------------------------------------------------
# LineageReproducer
# ---------------------------------------------------------------------------


class LineageReproducer:
    """Replay a pipeline from a persisted LineageManifest.

    Attributes:
        manifest: The LineageManifest to reproduce.

    Example::

        reproducer = LineageReproducer.from_manifest_path(
            "output/lineage/lineage_abc123.json"
        )
        plan = reproducer.plan()
        result = reproducer.reproduce(backend=BackendType.PANDAS)
        print(result.overall_status)
    """

    def __init__(self, manifest: LineageManifest) -> None:
        """Initialise with a loaded LineageManifest.

        Args:
            manifest: The lineage manifest to reproduce.
        """
        self.manifest = manifest
        # Index entities by dataset_id for fast lookup
        self._entity_index: dict[str, LineageEntity] = {
            e.dataset_id: e for e in manifest.entities
        }

    # ------------------------------------------------------------------
    # Factory methods
    # ------------------------------------------------------------------

    @classmethod
    def from_manifest_path(cls, path: str | Path) -> "LineageReproducer":
        """Load a LineageManifest from a JSON file and return a reproducer.

        Args:
            path: Path to the persisted JSON file produced by
                :meth:`~data_prep_sdk.lineage.lineage_tracker.LineageTracker.persist_manifest`.

        Returns:
            A :class:`LineageReproducer` ready for ``plan()`` and ``reproduce()``.

        Raises:
            FileNotFoundError: If the file does not exist.
            ValueError: If the file cannot be parsed as a LineageManifest.

        Example:
            >>> reproducer = LineageReproducer.from_manifest_path(
            ...     "output/lineage/lineage_run-001.json"
            ... )
        """
        p = Path(path)
        if not p.exists():
            raise FileNotFoundError(f"Lineage manifest not found: {p}")
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            manifest = LineageManifest.model_validate(raw)
        except Exception as exc:
            raise ValueError(f"Cannot parse {p} as LineageManifest: {exc}") from exc
        return cls(manifest)

    @classmethod
    def from_manifest(cls, manifest: LineageManifest) -> "LineageReproducer":
        """Create a reproducer from an in-memory LineageManifest.

        Args:
            manifest: Already-loaded LineageManifest object.

        Returns:
            A :class:`LineageReproducer` ready for ``plan()`` and ``reproduce()``.

        Example:
            >>> reproducer = LineageReproducer.from_manifest(tracker.build_manifest())
        """
        return cls(manifest)

    # ------------------------------------------------------------------
    # plan(): validate manifest completeness
    # ------------------------------------------------------------------

    def plan(self) -> dict[str, Any]:
        """Validate the manifest has sufficient metadata to reproduce each step.

        Checks for every reproducible step:

        - The step has an ``input_dataset_id`` that maps to a registered
          :class:`~data_prep_sdk.contracts.lineage_models.LineageEntity`.
        - That entity has a non-None ``dataset_physical_location``.
        - The step's ``parameters`` dict contains the required keys for the
          step type.

        Returns:
            A summary dict with keys ``run_id``, ``total_steps``,
            ``reproducible_steps``, ``skipped_steps``, and
            ``step_summaries`` (list of dicts per step).

        Raises:
            InsufficientLineageError: If any reproducible step has gaps.
                The exception carries a ``gaps`` list describing every
                missing field so callers can fix them all at once.

        Example:
            >>> plan_summary = reproducer.plan()
            >>> print(plan_summary["reproducible_steps"])
        """
        gaps: list[str] = []
        step_summaries: list[dict[str, Any]] = []
        reproducible = 0
        skipped = 0

        # Track output dataset IDs that will be produced by earlier steps —
        # these flow through df_context at runtime and do NOT need a registered
        # entity with a physical URI.
        produced_by_prior_step: set[str] = set()

        for step in self.manifest.step_logs:
            stype = step.step_type

            if stype not in _REPRODUCIBLE_TYPES:
                skipped += 1
                if step.output_dataset_id:
                    produced_by_prior_step.add(step.output_dataset_id)
                step_summaries.append({
                    "step_id": step.step_id,
                    "step_name": step.step_name,
                    "step_type": stype.value,
                    "reproducible": False,
                    "reason": "step type has no registered handler",
                })
                continue

            step_gaps: list[str] = []

            # INGEST steps source from entity URI directly — input_dataset_id
            # may be None (first step). Validate that the output entity has a URI.
            if stype == StepType.INGEST:
                if step.output_dataset_id:
                    out_entity = self._entity_index.get(step.output_dataset_id)
                    if out_entity is None:
                        step_gaps.append(
                            f"step '{step.step_name}' ({stype.value}): "
                            f"output_dataset_id '{step.output_dataset_id}' has no registered entity"
                        )
                    elif not out_entity.dataset_physical_location:
                        step_gaps.append(
                            f"step '{step.step_name}' ({stype.value}): "
                            f"entity '{step.output_dataset_id}' has no dataset_physical_location"
                        )
            else:
                # Non-INGEST steps need a resolvable input — either produced by a
                # prior step in this manifest (df_context at runtime) or a
                # registered entity with a physical URI.
                if not step.input_dataset_id:
                    step_gaps.append(
                        f"step '{step.step_name}' ({stype.value}): input_dataset_id is None"
                    )
                elif step.input_dataset_id not in produced_by_prior_step:
                    # Input must come from a pre-registered entity with a URI
                    in_entity = self._entity_index.get(step.input_dataset_id)
                    if in_entity is None:
                        step_gaps.append(
                            f"step '{step.step_name}' ({stype.value}): "
                            f"input_dataset_id '{step.input_dataset_id}' has no registered entity "
                            "and is not produced by a prior step in this manifest"
                        )
                    elif not in_entity.dataset_physical_location:
                        step_gaps.append(
                            f"step '{step.step_name}' ({stype.value}): "
                            f"entity '{step.input_dataset_id}' has no dataset_physical_location — "
                            "call tracker.register_dataset_write() after writing the dataset"
                        )

            # Validate required parameters
            required_keys = _REQUIRED_PARAMS.get(stype, [])
            for key in required_keys:
                if key not in step.parameters:
                    step_gaps.append(
                        f"step '{step.step_name}' ({stype.value}): "
                        f"missing required parameter key '{key}'"
                    )

            gaps.extend(step_gaps)
            reproducible += 1
            if step.output_dataset_id:
                produced_by_prior_step.add(step.output_dataset_id)
            step_summaries.append({
                "step_id": step.step_id,
                "step_name": step.step_name,
                "step_type": stype.value,
                "reproducible": len(step_gaps) == 0,
                "gaps": step_gaps,
            })

        if gaps:
            raise InsufficientLineageError(gaps)

        logger.info(
            "reproduction_plan_ok",
            run_id=self.manifest.run_id,
            total_steps=len(self.manifest.step_logs),
            reproducible=reproducible,
            skipped=skipped,
        )
        return {
            "run_id": self.manifest.run_id,
            "total_steps": len(self.manifest.step_logs),
            "reproducible_steps": reproducible,
            "skipped_steps": skipped,
            "step_summaries": step_summaries,
        }

    # ------------------------------------------------------------------
    # reproduce(): execute all steps and verify outputs
    # ------------------------------------------------------------------

    def reproduce(
        self,
        backend: BackendType = BackendType.PANDAS,
        output_dir: str | Path | None = None,
        fail_fast: bool = False,
    ) -> ReproductionResult:
        """Execute all reproducible steps and verify outputs.

        Steps are executed in the order they appear in
        :attr:`~data_prep_sdk.contracts.lineage_models.LineageManifest.step_logs`.
        For each step the produced DataFrame is verified against:

        - ``row_count_after`` recorded in the step log.
        - ``schema_signature`` recorded in the output entity (if registered).

        The produced datasets are optionally written to ``output_dir`` as
        ``<output_dataset_id>.parquet`` files, which can then be diffed against
        the originals.

        Args:
            backend: Execution backend to use for all steps.
            output_dir: If set, write each reproduced output to this directory
                as a parquet file.
            fail_fast: If True, raise immediately on the first mismatch or
                error instead of continuing through all steps.

        Returns:
            A :class:`~data_prep_sdk.contracts.lineage_models.ReproductionResult`
            with per-step status and aggregate counts.

        Raises:
            InsufficientLineageError: If the manifest has gaps (same as
                calling :meth:`plan` first — ``reproduce`` calls it internally).
            RuntimeError: If ``fail_fast=True`` and a step fails.

        Example:
            >>> result = reproducer.reproduce(
            ...     backend=BackendType.PANDAS,
            ...     output_dir="output/reproduced/",
            ... )
            >>> print(result.overall_status)   # "ok" | "partial" | "failed"
            >>> for sr in result.step_results:
            ...     print(sr.step_name, sr.status)
        """
        # Validate plan first — raises InsufficientLineageError if gaps exist
        self.plan()

        reproduction_run_id = str(uuid4())
        out_dir = Path(output_dir) if output_dir else None
        if out_dir:
            out_dir.mkdir(parents=True, exist_ok=True)

        # Running DataFrame context: keyed by dataset_id
        df_context: dict[str, AnyDataFrame] = {}
        step_results: list[ReproductionStepResult] = []

        for step in self.manifest.step_logs:
            step_result = self._dispatch_step(
                step, backend, df_context, out_dir, fail_fast
            )
            step_results.append(step_result)

        # Aggregate counts
        reproduced = sum(1 for sr in step_results if sr.status == "ok")
        skipped = sum(1 for sr in step_results if sr.status == "skipped")
        failed = sum(
            1 for sr in step_results
            if sr.status in ("row_count_mismatch", "schema_mismatch", "error")
        )

        if failed > 0:
            overall = "failed"
        elif skipped > 0:
            overall = "partial"
        else:
            overall = "ok"

        result = ReproductionResult(
            source_run_id=self.manifest.run_id,
            reproduction_run_id=reproduction_run_id,
            backend=backend.value,
            total_steps=len(step_results),
            reproduced_steps=reproduced,
            skipped_steps=skipped,
            failed_steps=failed,
            step_results=step_results,
            overall_status=overall,
        )
        logger.info(
            "reproduction_complete",
            source_run_id=self.manifest.run_id,
            reproduction_run_id=reproduction_run_id,
            overall_status=overall,
            reproduced=reproduced,
            skipped=skipped,
            failed=failed,
        )
        return result

    # ------------------------------------------------------------------
    # Internal: step dispatch
    # ------------------------------------------------------------------

    def _dispatch_step(
        self,
        step: TransformationStepLog,
        backend: BackendType,
        df_context: dict[str, AnyDataFrame],
        out_dir: Path | None,
        fail_fast: bool,
    ) -> ReproductionStepResult:
        """Dispatch a single step to the appropriate handler."""
        stype = step.step_type

        if stype not in _REPRODUCIBLE_TYPES:
            return ReproductionStepResult(
                step_id=step.step_id,
                step_name=step.step_name,
                step_type=stype,
                status="skipped",
            )

        try:
            df_out = self._execute_step(step, backend, df_context)
        except Exception as exc:
            msg = str(exc)
            logger.warning(
                "reproduction_step_error",
                step_name=step.step_name,
                step_type=stype.value,
                error=msg,
            )
            result = ReproductionStepResult(
                step_id=step.step_id,
                step_name=step.step_name,
                step_type=stype,
                status="error",
                error_message=msg,
            )
            if fail_fast:
                raise RuntimeError(
                    f"Reproduction failed at step '{step.step_name}': {msg}"
                ) from exc
            return result

        # Register the produced df for downstream steps
        if step.output_dataset_id:
            df_context[step.output_dataset_id] = df_out

        # Optionally persist
        if out_dir and step.output_dataset_id and stype != StepType.VALIDATE:
            self._write_output(df_out, out_dir, step.output_dataset_id, backend)

        # Verify
        return self._verify_step(step, df_out, backend, fail_fast)

    def _execute_step(
        self,
        step: TransformationStepLog,
        backend: BackendType,
        df_context: dict[str, AnyDataFrame],
    ) -> AnyDataFrame:
        """Execute a single step and return the produced DataFrame."""
        stype = step.step_type
        params = step.parameters

        if stype == StepType.INGEST:
            return self._execute_ingest(step, backend)

        # For all other steps, load input from context or entity URI
        df_in = self._resolve_input(step, backend, df_context)

        if stype in (StepType.AGGREGATE, StepType.ROLLUP):
            return self._execute_aggregate(df_in, params, backend)

        if stype == StepType.COMPRESS:
            return self._execute_compress(df_in, params, backend)

        if stype == StepType.VALIDATE:
            return self._execute_validate(df_in, params, backend, step)

        if stype == StepType.STANDARDIZE:
            return self._execute_standardize(df_in, backend)

        if stype == StepType.PANEL_BUILD:
            return self._execute_panel_build(df_in, params, backend)

        if stype == StepType.BALANCED_PANEL_BUILD:
            return self._execute_balanced_panel(df_in, params, backend)

        if stype == StepType.TRANSITION_MATRIX:
            return self._execute_transition_matrix(df_in, params, backend)

        if stype == StepType.COHORT_BUILD:
            return self._execute_cohort_build(df_in, params, backend)

        if stype == StepType.SNAPSHOT_BUILD:
            return self._execute_snapshot_build(df_in, params, backend)

        if stype == StepType.SURVIVAL_SPELL:
            return self._execute_survival_spell(df_in, params, backend)

        if stype == StepType.CENSORING_FLAG:
            return self._execute_censoring_flag(df_in, params, backend)

        if stype == StepType.EMPIRICAL_HAZARD:
            # Side-output; return input unchanged to preserve the main pipeline dataflow
            logger.debug("reproduction_skipping_side_output", step_name=step.step_name)
            return df_in

        if stype == StepType.TIMESERIES_FEATURES:
            return self._execute_timeseries_features(df_in, params, backend)

        if stype == StepType.FOURIER_FEATURES:
            return self._execute_fourier_features(df_in, params, backend)

        if stype == StepType.ANOMALY_DETECT:
            return self._execute_anomaly_detect(df_in, params, backend)

        if stype == StepType.TEMPORAL_TRANSFORM:
            return self._execute_temporal_transform(df_in, params, backend)

        if stype == StepType.JOIN:
            return self._execute_join(df_in, params, backend)

        raise NotImplementedError(f"No handler for step type: {stype.value}")

    def _resolve_input(
        self,
        step: TransformationStepLog,
        backend: BackendType,
        df_context: dict[str, AnyDataFrame],
    ) -> AnyDataFrame:
        """Return the input DataFrame from context or by re-reading from URI."""
        from data_prep_sdk.ingest.readers import read_dataset

        dataset_id = step.input_dataset_id
        if dataset_id and dataset_id in df_context:
            return df_context[dataset_id]

        # Fall back to reading from the registered physical location
        entity = self._entity_index.get(dataset_id or "")
        if entity and entity.dataset_physical_location:
            logger.debug(
                "reproduction_loading_from_uri",
                dataset_id=dataset_id,
                uri=entity.dataset_physical_location,
            )
            return read_dataset(entity.dataset_physical_location, backend=backend)

        raise ValueError(
            f"Cannot resolve input for step '{step.step_name}': "
            f"dataset_id='{dataset_id}' not in context and entity has no URI"
        )

    def _execute_ingest(
        self, step: TransformationStepLog, backend: BackendType
    ) -> AnyDataFrame:
        """Load a dataset from its registered physical location."""
        from data_prep_sdk.ingest.readers import read_dataset
        from data_prep_sdk.contracts.enums import StorageFormat

        entity = self._entity_index.get(step.output_dataset_id or "")
        if entity is None or not entity.dataset_physical_location:
            raise ValueError(
                f"INGEST step '{step.step_name}' has no resolvable URI"
            )
        fmt_str = step.parameters.get("format", "parquet")
        fmt = StorageFormat(fmt_str)
        return read_dataset(entity.dataset_physical_location, backend=backend, format=fmt)

    def _execute_aggregate(
        self,
        df: AnyDataFrame,
        params: dict[str, Any],
        backend: BackendType,
    ) -> AnyDataFrame:
        """Re-run aggregation from stored RollupSpec parameters."""
        from data_prep_sdk.aggregate.groupby_engine import run_aggregation
        from data_prep_sdk.contracts.aggregation_models import RollupSpec

        spec = RollupSpec.model_validate(params)
        result_df, _ = run_aggregation(df, spec, backend)
        return result_df

    def _execute_compress(
        self,
        df: AnyDataFrame,
        params: dict[str, Any],
        backend: BackendType,
    ) -> AnyDataFrame:
        """Re-run compression from stored CompressionContract parameters."""
        from data_prep_sdk.aggregate.compression import compress
        from data_prep_sdk.contracts.compression_models import CompressionContract

        contract = CompressionContract.model_validate(params)
        result_df, _ = compress(df, contract, backend)
        return result_df

    def _execute_validate(
        self,
        df: AnyDataFrame,
        params: dict[str, Any],
        backend: BackendType,
        step: TransformationStepLog,
    ) -> AnyDataFrame:
        """Re-run validation; returns the unchanged DataFrame (validate is non-mutating)."""
        from data_prep_sdk.validate.pandera_adapter import validate_with_pandera
        from data_prep_sdk.config.schemas import SchemaConfig, ColumnSchemaConfig, ValidationConfig

        columns_raw = params.get("columns", [])
        columns = [
            ColumnSchemaConfig.model_validate(c) if isinstance(c, dict) else c
            for c in columns_raw
        ]
        schema_config = SchemaConfig(columns=columns)
        val_config = ValidationConfig(enabled=True, fail_on_error=False)
        val_result = validate_with_pandera(df, schema_config, val_config, backend)
        if not val_result.passed:
            logger.warning(
                "reproduction_validation_failed",
                step_name=step.step_name,
                failures=val_result.total_failures,
            )
        return df  # validation is non-mutating

    def _execute_standardize(
        self, df: AnyDataFrame, backend: BackendType
    ) -> AnyDataFrame:
        """Re-run column name standardisation."""
        from data_prep_sdk.ingest.schema_standardizer import standardize_column_names

        return standardize_column_names(df)

    # ------------------------------------------------------------------
    # New handlers: panel / cohort / snapshot
    # ------------------------------------------------------------------

    def _execute_panel_build(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.panel.panel_builder import build_panel
        from data_prep_sdk.config.schemas import PanelConfig

        cfg = PanelConfig.model_validate(params)
        return build_panel(df, cfg, backend)

    def _execute_balanced_panel(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.panel.panel_builder import build_balanced_panel

        return build_balanced_panel(
            df,
            entity_key=params["entity_key"],
            period_col=params["period_col"],
            period_values=params.get("period_values"),
            fill_value=params.get("fill_value"),
            backend=backend,
        )

    def _execute_transition_matrix(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.panel.panel_builder import compute_transition_matrix

        return compute_transition_matrix(
            df,
            entity_key=params["entity_key"],
            period_col=params["period_col"],
            state_col=params["state_col"],
            backend=backend,
        )

    def _execute_cohort_build(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.panel.cohort_builder import build_cohort
        from data_prep_sdk.config.schemas import CohortConfig

        entity_key = params.get("entity_key", "entity_id")
        cfg = CohortConfig.model_validate(params)
        return build_cohort(df, entity_key, cfg, backend)

    def _execute_snapshot_build(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.panel.snapshot_builder import build_snapshot
        from data_prep_sdk.config.schemas import SnapshotConfig

        entity_key = params.get("entity_key", "entity_id")
        event_date_col = params.get("event_date_col", "event_date")
        cfg = SnapshotConfig.model_validate(params)
        return build_snapshot(df, entity_key, event_date_col, cfg, backend)

    # ------------------------------------------------------------------
    # New handlers: survival
    # ------------------------------------------------------------------

    def _execute_survival_spell(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.survival.spell_builder import build_spell_dataset
        from data_prep_sdk.config.schemas import SurvivalConfig

        cfg = SurvivalConfig.model_validate(params)
        return build_spell_dataset(df, cfg, backend)

    def _execute_censoring_flag(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.survival.spell_builder import add_censoring_flag

        return add_censoring_flag(
            df,
            duration_col=params["duration_col"],
            event_col=params["event_col"],
            max_duration=float(params["max_duration"]),
            backend=backend,
        )

    # ------------------------------------------------------------------
    # New handlers: timeseries
    # ------------------------------------------------------------------

    def _execute_timeseries_features(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.timeseries.ts_features import build_timeseries_features
        from data_prep_sdk.config.schemas import TimeSeriesConfig

        entity_key = params.pop("entity_key", None)
        cfg = TimeSeriesConfig.model_validate(params)
        return build_timeseries_features(df, cfg, entity_key=entity_key, backend=backend)

    def _execute_fourier_features(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.timeseries.ts_features import add_fourier_features

        return add_fourier_features(
            df,
            date_col=params["date_col"],
            periods=params.get("periods"),
            backend=backend,
        )

    def _execute_anomaly_detect(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        from data_prep_sdk.timeseries.ts_features import detect_anomalies

        return detect_anomalies(
            df,
            value_cols=params["value_cols"],
            method=params.get("method", "zscore"),
            threshold=float(params.get("threshold", 3.0)),
            backend=backend,
        )

    # ------------------------------------------------------------------
    # New handler: temporal transforms (dispatched by transform_name)
    # ------------------------------------------------------------------

    def _execute_temporal_transform(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        name = params.get("transform_name", "")

        if name == "add_lag":
            from data_prep_sdk.transform.temporal import add_lag
            return add_lag(
                df,
                entity_key=params["entity_key"],
                time_col=params["time_col"],
                value_cols=params["value_cols"],
                lag_periods=params["lag_periods"],
                backend=backend,
            )
        if name == "add_rolling":
            from data_prep_sdk.transform.temporal import add_rolling
            return add_rolling(
                df,
                entity_key=params["entity_key"],
                time_col=params["time_col"],
                value_cols=params["value_cols"],
                windows=params["windows"],
                agg=params.get("agg", "mean"),
                backend=backend,
            )
        if name == "add_ewm":
            from data_prep_sdk.transform.temporal import add_ewm
            return add_ewm(
                df,
                entity_key=params["entity_key"],
                time_col=params["time_col"],
                value_cols=params["value_cols"],
                halflife=float(params.get("halflife", 3)),
                backend=backend,
            )
        if name == "add_date_features":
            from data_prep_sdk.transform.temporal import add_date_features
            return add_date_features(
                df,
                date_col=params["date_col"],
                features=params.get("features"),
                backend=backend,
            )
        if name == "fill_missing":
            from data_prep_sdk.transform.temporal import fill_missing
            return fill_missing(
                df,
                columns=params["columns"],
                strategy=params.get("strategy", "forward_fill"),
                group_keys=params.get("group_keys"),
                fill_value=params.get("fill_value"),
                backend=backend,
            )
        if name == "clip_outliers":
            from data_prep_sdk.transform.temporal import clip_outliers
            return clip_outliers(
                df,
                columns=params["columns"],
                lower_pct=float(params.get("lower_pct", 0.01)),
                upper_pct=float(params.get("upper_pct", 0.99)),
                backend=backend,
            )
        if name == "add_cumulative":
            from data_prep_sdk.transform.cumulative import add_cumulative
            return add_cumulative(
                df,
                entity_key=params["entity_key"],
                time_col=params["time_col"],
                value_cols=params["value_cols"],
                agg=params.get("agg", "sum"),
                backend=backend,
            )
        if name == "add_expanding_stats":
            from data_prep_sdk.transform.cumulative import add_expanding_stats
            return add_expanding_stats(
                df,
                entity_key=params["entity_key"],
                time_col=params["time_col"],
                value_cols=params["value_cols"],
                agg=params.get("agg"),
                backend=backend,
            )
        raise NotImplementedError(
            f"TEMPORAL_TRANSFORM has no handler for transform_name='{name}'"
        )

    def _verify_step(
        self,
        step: TransformationStepLog,
        df_out: AnyDataFrame,
        backend: BackendType,
        fail_fast: bool,
    ) -> ReproductionStepResult:
        """Compare produced output against recorded counts and schema."""
        actual_rows = _row_count(df_out, backend)
        actual_sig = _compute_schema_signature(df_out, backend)

        expected_rows = step.row_count_after
        out_entity = self._entity_index.get(step.output_dataset_id or "")
        expected_sig = out_entity.schema_signature if out_entity else None

        status = "ok"
        error_message = None

        if expected_rows is not None and actual_rows != expected_rows:
            status = "row_count_mismatch"
            error_message = (
                f"row count: expected {expected_rows}, got {actual_rows}"
            )
            logger.warning(
                "reproduction_row_count_mismatch",
                step_name=step.step_name,
                expected=expected_rows,
                actual=actual_rows,
            )
            if fail_fast:
                raise RuntimeError(
                    f"Reproduction mismatch at step '{step.step_name}': {error_message}"
                )

        if status == "ok" and expected_sig and actual_sig != expected_sig:
            status = "schema_mismatch"
            error_message = (
                f"schema signature: expected {expected_sig[:12]}..., got {actual_sig[:12]}..."
            )
            logger.warning(
                "reproduction_schema_mismatch",
                step_name=step.step_name,
                expected_sig=expected_sig[:16],
                actual_sig=actual_sig[:16],
            )
            if fail_fast:
                raise RuntimeError(
                    f"Reproduction mismatch at step '{step.step_name}': {error_message}"
                )

        return ReproductionStepResult(
            step_id=step.step_id,
            step_name=step.step_name,
            step_type=step.step_type,
            status=status,
            expected_row_count=expected_rows,
            actual_row_count=actual_rows,
            expected_schema_signature=expected_sig,
            actual_schema_signature=actual_sig,
            error_message=error_message,
        )

    # ------------------------------------------------------------------
    # Join handler
    # ------------------------------------------------------------------

    def _execute_join(
        self, df: AnyDataFrame, params: dict[str, Any], backend: BackendType
    ) -> AnyDataFrame:
        """Replay a :data:`~data_prep_sdk.contracts.enums.StepType.JOIN` step.

        Loads the right-side dataset from the URI stored in params and replays
        the join.  ``referential_check`` is disabled during replay so coverage
        differences between the original run and the replay do not cause
        failures.
        """
        from data_prep_sdk.transform.join import run_join, _load_right
        from data_prep_sdk.config.schemas import JoinConfig

        jcfg = JoinConfig.model_validate({
            "join_id": params.get("join_id", "replay"),
            "left_dataset": "__current__",
            "right_dataset": params["right_dataset"],
            "join_type": params["join_type"],
            "on_keys": params.get("on_keys", []),
            "left_keys": params.get("left_keys", []),
            "right_keys": params.get("right_keys", []),
            "referential_check": False,  # skip coverage check during reproduction
            "coverage_threshold": 1.0,
        })
        right_df = _load_right(params["right_dataset"], catalog=None, backend=backend)
        return run_join(df, right_df, jcfg, backend)

    def _write_output(
        self,
        df: AnyDataFrame,
        out_dir: Path,
        dataset_id: str,
        backend: BackendType,
    ) -> None:
        """Write a reproduced DataFrame to out_dir/<dataset_id>.parquet."""
        try:
            from data_prep_sdk.ingest.writers import write_dataset
            from data_prep_sdk.contracts.enums import StorageFormat

            dest = out_dir / dataset_id
            write_dataset(df, str(dest), backend=backend, format=StorageFormat.PARQUET)
            logger.info(
                "reproduction_output_written",
                dataset_id=dataset_id,
                path=str(dest),
            )
        except Exception as exc:
            logger.warning(
                "reproduction_output_write_failed",
                dataset_id=dataset_id,
                error=str(exc),
            )
