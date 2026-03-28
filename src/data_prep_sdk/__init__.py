"""Data Prep SDK -- regulatory-grade, reuse-first data preparation.

Quick start::

    from data_prep_sdk import prepare, load_config

    cfg = load_config("pipeline.yaml")
    result = prepare(df, cfg)

Or fluent-style::

    from data_prep_sdk import DataPrepBuilder

    result = (
        DataPrepBuilder(config="pipeline.yaml")
        .with_backend("pandas")
        .with_dataframe(df)
        .validate()
        .compress()
        .run()
    )
"""

from data_prep_sdk.version import __version__
from data_prep_sdk.config.loader import load_config, SDKConfig
from data_prep_sdk.config.validator import validate_config
from data_prep_sdk.contracts import (
    BackendType,
    CompressionMode,
    GrainContract,
    HierarchyContract,
    StatusObject,
    TraceLevel,
    ValidationEngine,
    VersionEngineType,
)
from data_prep_sdk.execution.runner import RunOrchestrator
from data_prep_sdk.execution.exceptions import SDKException, ConfigError, GrainError
from data_prep_sdk.ingest import read_dataset, write_dataset, capture_dataset_metadata
from data_prep_sdk.transform import (
    check_grain,
    enforce_grain,
    reshape,
    wide_to_long,
    long_to_wide,
    event_to_panel,
    add_lag,
    add_rolling,
    add_months_on_book,
    assign_subsegment,
)
from data_prep_sdk.aggregate import run_aggregation, reconcile_sum
from data_prep_sdk.aggregate.compression import compress
from data_prep_sdk.validate import validate_with_pandera
from data_prep_sdk.survival import build_spell_dataset
from data_prep_sdk.lineage import LineageTracker, write_audit_bundle
from data_prep_sdk.extension import ExtensionEngine, CheckpointStore
from data_prep_sdk.rerun import RerunPlanner
from data_prep_sdk.versioning import ManualSnapshotEngine, NullVersionEngine, compare_versions


def prepare(
    df: "Any",
    config: "SDKConfig | str",
    backend: "BackendType" = BackendType.PANDAS,
) -> "StatusObject":
    """Convenience entry point for a simple data preparation run.

    Runs validation (if enabled) on the input DataFrame and returns a
    StatusObject.  For complex pipelines use RunOrchestrator directly.

    Args:
        df: Input pandas or Spark DataFrame.
        config: Resolved SDKConfig or path to YAML config file.
        backend: Execution backend.

    Returns:
        StatusObject with success/failure and metrics.

    Example:
        >>> from data_prep_sdk import prepare, load_config
        >>> cfg = load_config("pipeline.yaml")
        >>> result = prepare(my_dataframe, cfg)
        >>> assert result.success
    """
    from typing import Any as _Any
    import time

    if isinstance(config, str):
        config = load_config(config)

    orchestrator = RunOrchestrator(config, backend=backend)

    if config.validation.enabled:
        val_result = validate_with_pandera(df, config.schema_, config.validation, backend)
        if not val_result.passed and config.validation.fail_on_error:
            return orchestrator.complete(
                status=StatusObject(
                    success=False,
                    status_code=__import__("data_prep_sdk.contracts.enums", fromlist=["StatusCode"]).StatusCode.FAILED,
                    message=f"Validation failed with {val_result.total_failures} failure(s).",
                ).status_code,
                message=f"Validation failed with {val_result.total_failures} failure(s).",
            )

    return orchestrator.complete(message="Preparation complete.")


# Fluent builder for ergonomic pipelines
class DataPrepBuilder:
    """Fluent builder for data preparation pipelines.

    Supports method chaining for validation, compression, and execution.
    All step methods return ``self`` so they can be chained before ``run()``.

    Example::

        result = (
            DataPrepBuilder(config="pipeline.yaml")
            .with_backend("pandas")
            .with_dataframe(df)
            .validate()
            .compress()
            .run()
        )
    """

    def __init__(
        self,
        config: "SDKConfig | str | None" = None,
        backend: "BackendType" = BackendType.PANDAS,
    ) -> None:
        """Initialise builder.

        Args:
            config: SDKConfig or path to YAML config file.
            backend: Default execution backend.
        """
        from typing import Any as _Any
        if isinstance(config, str):
            self._config = load_config(config)
        elif config is None:
            self._config = load_config()
        else:
            self._config = config
        self._backend = backend
        self._df: "_Any | None" = None
        self._run_validate: bool = False
        self._run_compress: bool = False
        self._last_validation_result: "Any | None" = None
        self._last_compression_governance: "Any | None" = None

    def with_backend(self, backend: str) -> "DataPrepBuilder":
        """Set execution backend.

        Args:
            backend: Backend string ('pandas' or 'spark').

        Returns:
            Self for chaining.
        """
        self._backend = BackendType(backend)
        return self

    def with_dataframe(self, df: "Any") -> "DataPrepBuilder":
        """Attach an input DataFrame.

        Args:
            df: Input DataFrame.

        Returns:
            Self for chaining.
        """
        self._df = df
        return self

    def validate(self) -> "DataPrepBuilder":
        """Enable a validation step before execution.

        When ``run()`` is called, the attached DataFrame will first be
        validated with pandera using the schema and validation config
        sections.  If ``validation.fail_on_error`` is True and the
        DataFrame fails, ``run()`` returns a FAILED ``StatusObject``
        immediately.

        Returns:
            Self for chaining.

        Example:
            >>> result = DataPrepBuilder("cfg.yaml").with_dataframe(df).validate().run()
        """
        self._run_validate = True
        return self

    def compress(self) -> "DataPrepBuilder":
        """Enable a compression step before execution.

        When ``run()`` is called, the attached DataFrame will be compressed
        using the compression config section after any validation step.
        The resulting compressed DataFrame replaces the internal DataFrame
        for the remainder of the pipeline.

        Returns:
            Self for chaining.

        Example:
            >>> result = DataPrepBuilder("cfg.yaml").with_dataframe(df).compress().run()
        """
        self._run_compress = True
        return self

    def run(self) -> "StatusObject":
        """Execute the configured pipeline.

        Steps run in order:
        1. Validate (if ``.validate()`` was called and a DataFrame is attached).
        2. Compress (if ``.compress()`` was called and a DataFrame is attached).
        3. Finalise via ``RunOrchestrator.complete()`` with collected results.

        Returns:
            StatusObject with final run result and artifact references.
        """
        from data_prep_sdk.contracts.enums import StatusCode

        orchestrator = RunOrchestrator(self._config, backend=self._backend)

        if self._df is not None:
            # Step 1: validation
            if self._run_validate and self._config.validation.enabled:
                val_result = validate_with_pandera(
                    self._df, self._config.schema_, self._config.validation, self._backend
                )
                self._last_validation_result = val_result
                if not val_result.passed and self._config.validation.fail_on_error:
                    return orchestrator.complete(
                        status=StatusCode.FAILED,
                        message=f"Validation failed with {val_result.total_failures} failure(s).",
                        validation_results=[val_result],
                    )

            # Step 2: compression
            if self._run_compress and self._config.compression.enabled:
                from data_prep_sdk.aggregate.compression import compress
                from data_prep_sdk.contracts.compression_models import CompressionContract
                contract = CompressionContract(
                    mode=self._config.compression.mode,
                    groupby_keys=self._config.compression.groupby_keys,
                    target_column=self._config.compression.target_column,
                    weight_type=self._config.compression.weight_type,
                )
                self._df, governance = compress(self._df, contract, self._backend)
                self._last_compression_governance = governance

        compression_summaries = (
            [self._last_compression_governance]
            if self._last_compression_governance is not None
            else []
        )
        validation_results = (
            [self._last_validation_result]
            if self._last_validation_result is not None
            else []
        )
        return orchestrator.complete(
            message="Pipeline complete.",
            validation_results=validation_results,
            compression_summaries=compression_summaries,
        )


from typing import Any

__all__ = [
    "__version__",
    "load_config",
    "validate_config",
    "SDKConfig",
    "prepare",
    "DataPrepBuilder",
    # contracts
    "BackendType",
    "CompressionMode",
    "GrainContract",
    "HierarchyContract",
    "StatusObject",
    "TraceLevel",
    "ValidationEngine",
    "VersionEngineType",
    # execution
    "RunOrchestrator",
    "SDKException",
    "ConfigError",
    "GrainError",
    # ingest
    "read_dataset",
    "write_dataset",
    "capture_dataset_metadata",
    # transform
    "check_grain",
    "enforce_grain",
    "reshape",
    "wide_to_long",
    "long_to_wide",
    "event_to_panel",
    "add_lag",
    "add_rolling",
    "add_months_on_book",
    "assign_subsegment",
    # aggregate
    "run_aggregation",
    "reconcile_sum",
    "compress",
    # validate
    "validate_with_pandera",
    # survival
    "build_spell_dataset",
    # lineage
    "LineageTracker",
    "write_audit_bundle",
    # extension
    "ExtensionEngine",
    "CheckpointStore",
    # rerun
    "RerunPlanner",
    # versioning
    "ManualSnapshotEngine",
    "NullVersionEngine",
    "compare_versions",
]
