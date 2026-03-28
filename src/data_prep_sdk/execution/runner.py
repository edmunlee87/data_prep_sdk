"""Run orchestrator -- coordinates a full data prep pipeline (URD 19)."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.config.loader import SDKConfig
from data_prep_sdk.contracts.common_models import ExecutionMetrics
from data_prep_sdk.contracts.dataset_models import RunManifest
from data_prep_sdk.contracts.enums import BackendType, StatusCode, TraceLevel
from data_prep_sdk.contracts.response_models import ArtifactRef, StatusObject
from data_prep_sdk.lineage.lineage_tracker import LineageTracker
from data_prep_sdk.execution.exceptions import SDKException

logger = structlog.get_logger(__name__)


class RunOrchestrator:
    """Coordinates a complete data prep pipeline run.

    Manages:
    - Run manifest lifecycle
    - Lineage tracker
    - Step execution with timing
    - Error handling and partial failure recovery
    - Audit bundle output

    Attributes:
        config: Resolved SDKConfig.
        run_id: Unique run identifier.
        backend: Execution backend.
        tracker: LineageTracker for this run.
    """

    def __init__(
        self,
        config: SDKConfig,
        backend: BackendType | None = None,
    ) -> None:
        """Initialise orchestrator.

        Args:
            config: Resolved SDKConfig.
            backend: Override backend (defaults to config.input.default_backend).
        """
        self.config = config
        self.run_id = config.run.run_id or str(uuid4())
        self.backend = backend or config.input.default_backend
        self.tracker = LineageTracker(
            run_id=self.run_id,
            trace_level=TraceLevel(config.lineage.trace_level),
        )
        self._run_manifest = RunManifest(
            run_id=self.run_id,
            run_name=config.run.run_name,
            package_version=self._package_version(),
            code_version=config.run.code_version,
            backend=self.backend,
        )
        self._start_time = time.monotonic()
        logger.info("run_started", run_id=self.run_id, backend=self.backend.value)

    def _package_version(self) -> str:
        try:
            from data_prep_sdk.version import __version__
            return __version__
        except Exception:
            return "unknown"

    def complete(
        self,
        status: StatusCode = StatusCode.SUCCESS,
        message: str = "Run completed.",
        validation_results: "list[Any] | None" = None,
        compression_summaries: "list[Any] | None" = None,
    ) -> StatusObject:
        """Finalise the run and produce a StatusObject.

        Writes lineage manifest and audit bundle when configured.

        Args:
            status: Final status code.
            message: Summary message.
            validation_results: Optional list of ValidationResult objects to
                include in the audit bundle.
            compression_summaries: Optional list of CompressionGovernanceOutput
                objects to include in the audit bundle.

        Returns:
            StatusObject with run metrics and artifact references.
        """
        from pathlib import Path

        elapsed = time.monotonic() - self._start_time
        metrics = ExecutionMetrics(
            elapsed_seconds=round(elapsed, 3),
            backend=self.backend.value,
        )

        artifact_refs: list[ArtifactRef] = []
        lineage_manifest = None

        if self.config.lineage.persist_step_logs:
            try:
                out_dir = Path(self.config.output.base_uri) / "lineage"
                path = self.tracker.persist_manifest(out_dir)
                lineage_manifest = self.tracker.build_manifest()
                artifact_refs.append(
                    ArtifactRef(
                        artifact_type="lineage_manifest",
                        uri=str(path),
                    )
                )
            except Exception as exc:
                logger.warning("lineage_persist_failed", error=str(exc))

        trace_level = TraceLevel(self.config.lineage.trace_level)
        if trace_level != TraceLevel.MINIMAL:
            try:
                from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle

                bundle = AuditBundle(
                    run_manifest=self._run_manifest,
                    lineage_manifest=lineage_manifest,
                    validation_results=list(validation_results or []),
                    compression_summaries=list(compression_summaries or []),
                    trace_level=trace_level,
                )
                audit_dir = Path(self.config.output.base_uri) / "audit"
                written = write_audit_bundle(bundle, audit_dir)
                for component, path in written.items():
                    artifact_refs.append(
                        ArtifactRef(
                            artifact_type=f"audit_{component}",
                            uri=str(path),
                        )
                    )
            except Exception as exc:
                logger.warning("audit_bundle_failed", error=str(exc))

        logger.info(
            "run_completed",
            run_id=self.run_id,
            status=status.value,
            elapsed_s=elapsed,
        )

        return StatusObject(
            success=status in (StatusCode.SUCCESS, StatusCode.WARNING),
            status_code=status,
            message=message,
            metrics=metrics,
            artifact_refs=artifact_refs,
        )

    # ------------------------------------------------------------------
    # Config-driven full pipeline
    # ------------------------------------------------------------------

    def run(self, df: AnyDataFrame | None = None) -> StatusObject:
        """Execute the full config-driven pipeline end-to-end.

        Pipeline order (each stage is skipped if its config section is not
        sufficiently populated):

        1. Ingest — reads from ``config.input.sources`` if ``df`` is ``None``.
        2. Standardise column names.
        3. Validate (pre-transform).
        4. Panel / cohort / snapshot / survival / timeseries builders.
        5. Aggregate (if ``config.aggregations.rules`` non-empty).
        6. Compress (if ``config.compression.enabled``).
        7. Validate (post-transform).
        8. Write output (``config.output``).
        9. Complete (persists lineage + audit bundle).

        The entire pipeline is wrapped in a :class:`~data_prep_sdk.lineage.session.LineageSession`
        so every step is auto-captured.

        Args:
            df: Optional pre-loaded DataFrame.  If ``None``, the pipeline
                reads from ``config.input.sources``.

        Returns:
            :class:`~data_prep_sdk.contracts.response_models.StatusObject`
            with run metrics and artifact refs.

        Raises:
            SDKException: If a critical pipeline step fails.

        Example::

            cfg = load_config("pipeline.yaml")
            orchestrator = RunOrchestrator(cfg)
            status = orchestrator.run()
            print(status.success)
        """
        from data_prep_sdk.lineage.session import LineageSession
        from pathlib import Path

        store_path = getattr(self.config.output, "dataset_store_path", None) or str(
            Path(self.config.output.base_uri) / "datasets"
        )

        with LineageSession(
            run_id=self.run_id,
            store_path=store_path,
            backend=self.backend,
            tracker=self.tracker,
        ):
            try:
                df = self._stage_ingest(df)
                df = self._stage_standardize(df)
                df = self._stage_joins(df)
                df = self._stage_validate(df, stage="pre")
                df = self._stage_builders(df)
                df = self._stage_aggregate(df)
                df = self._stage_compress(df)
                df = self._stage_validate(df, stage="post")
                self._stage_write(df)
            except Exception as exc:
                logger.error("run_pipeline_failed", run_id=self.run_id, error=str(exc))
                return self.complete(
                    status=StatusCode.FAILED,
                    message=f"Pipeline failed: {exc}",
                )

        return self.complete(status=StatusCode.SUCCESS, message="Pipeline completed.")

    def extend(
        self,
        new_data_uri: str | None = None,
        new_data: AnyDataFrame | None = None,
    ) -> StatusObject:
        """Extend an existing dataset with new data using lineage-driven processing.

        Reads ``config.incremental_extend`` to determine the prior manifest path
        and target dataset.  Processes ``new_data`` (or reads from
        ``new_data_uri``) through the same pipeline steps as the original run,
        then merges and writes a new version to the catalog.

        Args:
            new_data_uri: URI to read new raw data from.  Mutually exclusive
                with ``new_data``.
            new_data: Pre-loaded DataFrame for the new period.  Mutually
                exclusive with ``new_data_uri``.

        Returns:
            :class:`~data_prep_sdk.contracts.response_models.StatusObject`
            with artifact refs pointing to the merged output and new manifest.

        Raises:
            ValueError: If ``config.incremental_extend.enabled`` is ``False``
                or the prior manifest cannot be resolved.

        Example::

            cfg = load_config("pipeline.yaml")  # has incremental_extend section
            orchestrator = RunOrchestrator(cfg)
            status = orchestrator.extend(new_data_uri="s3://bucket/raw/2027/")
        """
        from pathlib import Path
        from data_prep_sdk.contracts.response_models import ArtifactRef

        ext_cfg = self.config.incremental_extend
        if not ext_cfg.enabled:
            raise ValueError(
                "RunOrchestrator.extend() requires config.incremental_extend.enabled = true."
            )

        # Resolve new data
        if new_data is None and new_data_uri:
            from data_prep_sdk.ingest.readers import read_dataset

            new_data = read_dataset(new_data_uri, backend=self.backend)
        if new_data is None:
            raise ValueError("Either new_data or new_data_uri must be provided.")

        # Resolve prior manifest
        manifest_path = ext_cfg.prior_manifest_path
        if not manifest_path:
            # Auto-discover: look for the latest manifest in the lineage dir
            lineage_dir = Path(self.config.output.base_uri) / "lineage"
            manifests = sorted(lineage_dir.glob("lineage_*.json"))
            if not manifests:
                raise ValueError(
                    f"No lineage manifest found in {lineage_dir}. "
                    "Run the original pipeline first."
                )
            manifest_path = str(manifests[-1])

        # Resolve dataset store catalog
        from data_prep_sdk.lineage.catalog import DatasetCatalog
        from data_prep_sdk.config.schemas import ExtensionConfig

        catalog = DatasetCatalog(
            store_path=self.config.output.dataset_store_path or str(
                Path(self.config.output.base_uri) / "datasets"
            )
        )
        extension_config = self.config.extension

        from data_prep_sdk.lineage.incremental import LineageIncrementalExtender

        try:
            extender = LineageIncrementalExtender.from_prior_run(
                manifest_path=manifest_path,
                catalog=catalog,
                extension_config=extension_config,
            )
            result = extender.extend(
                new_data=new_data,
                dataset_id=ext_cfg.target_dataset_id,
                run_id=self.run_id,
                backend=self.backend,
                date_filter_col=ext_cfg.date_filter_col,
                date_from=ext_cfg.date_from,
                date_to=ext_cfg.date_to,
            )
        except Exception as exc:
            logger.error(
                "extend_pipeline_failed", run_id=self.run_id, error=str(exc)
            )
            return self.complete(
                status=StatusCode.FAILED,
                message=f"Incremental extend failed: {exc}",
            )

        artifact_refs = [
            ArtifactRef(artifact_type="incremental_extend_manifest", uri=result.new_manifest_path),
            ArtifactRef(artifact_type="merged_dataset", uri=result.catalog_uri),
        ]
        logger.info(
            "extend_completed",
            run_id=self.run_id,
            merged_row_count=result.merged_row_count,
        )
        status_obj = self.complete(
            status=StatusCode.SUCCESS,
            message=(
                f"Incremental extension complete: {result.merged_row_count} merged rows "
                f"(prior={result.prior_row_count}, new={result.new_data_row_count})."
            ),
        )
        # Attach extra artifact refs from the extension result
        return StatusObject(
            success=status_obj.success,
            status_code=status_obj.status_code,
            message=status_obj.message,
            metrics=status_obj.metrics,
            artifact_refs=list(status_obj.artifact_refs) + artifact_refs,
        )

    # ------------------------------------------------------------------
    # Pipeline stage helpers
    # ------------------------------------------------------------------

    def _stage_ingest(self, df: AnyDataFrame | None) -> AnyDataFrame:
        """Ingest from config sources if no DataFrame provided."""
        if df is not None:
            return df
        sources = self.config.input.sources
        if not sources:
            raise SDKException("No input DataFrame and no config.input.sources defined.")
        from data_prep_sdk.ingest.readers import read_dataset

        frames = [read_dataset(src.uri, backend=self.backend) for src in sources]
        if len(frames) == 1:
            return frames[0]
        # Union multiple sources (pandas)
        if self.backend == BackendType.PANDAS:
            import pandas as pd

            return pd.concat(frames, ignore_index=True)
        result = frames[0]
        for f in frames[1:]:
            result = result.union(f)
        return result

    def _stage_standardize(self, df: AnyDataFrame) -> AnyDataFrame:
        from data_prep_sdk.ingest.schema_standardizer import standardize_column_names

        return standardize_column_names(df, backend=self.backend)

    def _stage_validate(self, df: AnyDataFrame, stage: str = "pre") -> AnyDataFrame:
        if not self.config.validation.enabled:
            return df
        # Only run post-transform validation for the post stage by default
        # (pre is skipped unless there are explicit schema columns configured)
        if stage == "post" and not self.config.schema_.columns:
            return df
        if stage == "pre" and not self.config.schema_.columns:
            return df
        try:
            from data_prep_sdk.validate.pandera_adapter import validate_with_pandera

            validate_with_pandera(
                df,
                self.config.schema_,
                self.config.validation,
                backend=self.backend,
            )
        except Exception as exc:
            logger.warning(f"validation_{stage}_failed", error=str(exc))
            if self.config.validation.fail_on_error:
                raise
        return df

    def _stage_joins(self, df: AnyDataFrame) -> AnyDataFrame:
        """Apply config-driven joins/appends (config.joins.joins).

        Skipped if no joins are configured.  Each join's right-side dataset is
        loaded from a file URI or the :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog`.
        """
        if not self.config.joins.joins:
            return df
        from data_prep_sdk.transform.join import apply_joins
        from data_prep_sdk.lineage.catalog import DatasetCatalog
        from pathlib import Path

        store_path = getattr(self.config.output, "dataset_store_path", None) or str(
            Path(self.config.output.base_uri) / "datasets"
        )
        catalog = DatasetCatalog(store_path=store_path)
        try:
            return apply_joins(df, self.config.joins, catalog=catalog, backend=self.backend)
        except Exception as exc:
            logger.warning("join_stage_failed", error=str(exc))
            if self.config.validation.fail_on_error:
                raise
            return df

    def _stage_builders(self, df: AnyDataFrame) -> AnyDataFrame:
        """Run all data-type-specific builders based on config."""
        df = self._run_panel_stage(df)
        df = self._run_survival_stage(df)
        df = self._run_timeseries_stage(df)
        return df

    def _run_panel_stage(self, df: AnyDataFrame) -> AnyDataFrame:
        panel_cfg = self.config.panel
        if not panel_cfg.entity_keys:
            return df
        from data_prep_sdk.panel.panel_builder import build_panel, build_balanced_panel

        df = build_panel(df, panel_cfg, backend=self.backend)
        if panel_cfg.build_balanced:
            entity_key = panel_cfg.entity_keys[0]
            period_col = panel_cfg.period_column or ""
            if period_col:
                df = build_balanced_panel(
                    df, entity_key=entity_key, period_col=period_col, backend=self.backend
                )
        return df

    def _run_survival_stage(self, df: AnyDataFrame) -> AnyDataFrame:
        survival_cfg = self.config.survival
        if not survival_cfg.entity_key:
            return df
        from data_prep_sdk.survival.spell_builder import build_spell_dataset

        return build_spell_dataset(df, survival_cfg, backend=self.backend)

    def _run_timeseries_stage(self, df: AnyDataFrame) -> AnyDataFrame:
        ts_cfg = self.config.timeseries
        if not ts_cfg.index_col:
            return df
        from data_prep_sdk.timeseries.ts_features import build_timeseries_features

        entity_key = ts_cfg.entity_key
        return build_timeseries_features(df, ts_cfg, entity_key=entity_key, backend=self.backend)

    def _stage_aggregate(self, df: AnyDataFrame) -> AnyDataFrame:
        if not self.config.aggregations.rules:
            return df
        try:
            from data_prep_sdk.aggregate.groupby_engine import run_aggregation
            from data_prep_sdk.contracts.aggregation_models import RollupSpec

            spec = RollupSpec.model_validate(self.config.aggregations.model_dump())
            result_df, _ = run_aggregation(df, spec, backend=self.backend)
            return result_df
        except Exception as exc:
            logger.warning("aggregation_skipped", error=str(exc))
            return df

    def _stage_compress(self, df: AnyDataFrame) -> AnyDataFrame:
        if not self.config.compression.enabled:
            return df
        try:
            from data_prep_sdk.aggregate.compression import compress
            from data_prep_sdk.contracts.compression_models import CompressionContract

            contract = CompressionContract.model_validate(
                self.config.compression.model_dump()
            )
            result_df, _ = compress(df, contract, backend=self.backend)
            return result_df
        except Exception as exc:
            logger.warning("compression_skipped", error=str(exc))
            return df

    def _stage_write(self, df: AnyDataFrame) -> None:
        output_cfg = self.config.output
        if not output_cfg.base_uri:
            return
        try:
            from data_prep_sdk.ingest.writers import write_dataset
            from data_prep_sdk.contracts.enums import StorageFormat
            from pathlib import Path

            fmt = StorageFormat(output_cfg.format) if hasattr(output_cfg, "format") and output_cfg.format else StorageFormat.PARQUET
            dest = str(Path(output_cfg.base_uri) / f"output_{self.run_id}")
            write_dataset(df, dest, backend=self.backend, format=fmt)

            # If dataset_store_path is configured, also save to catalog
            store_path = getattr(output_cfg, "dataset_store_path", None)
            if store_path:
                from data_prep_sdk.lineage.catalog import DatasetCatalog

                catalog = DatasetCatalog(store_path=store_path)
                dataset_id = self.config.project.project_name or "default_dataset"
                catalog.save(
                    df,
                    dataset_id=dataset_id,
                    version_id=self.run_id,
                    run_id=self.run_id,
                    backend=self.backend,
                )
        except Exception as exc:
            logger.warning("write_skipped", error=str(exc))
