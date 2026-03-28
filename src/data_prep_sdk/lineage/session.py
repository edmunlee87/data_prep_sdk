"""Automatic lineage capture via an active-session context variable.

Placing SDK function calls inside a :class:`LineageSession` context manager
causes lineage to be captured automatically — no manual
``tracker.make_step_log()`` or ``tracker.register_dataset_write()`` calls
required.

The pattern mirrors how MLflow tracks active runs via ``contextvars.ContextVar``:
thread-safe, async-safe, and zero-overhead when no session is active.

Usage::

    from data_prep_sdk.lineage import LineageSession
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation
    from data_prep_sdk.aggregate.compression import compress

    with LineageSession(run_id="run-001", store_path="output/datasets/") as session:
        df_agg, _ = run_aggregation(df, spec)       # AGGREGATE auto-logged
        df_comp, _ = compress(df_agg, contract)     # COMPRESS auto-logged
        write_dataset(df_comp, "output/result.parquet")  # entity auto-registered

    # manifest auto-written to output/datasets/lineage/lineage_run-001.json

Access the active session from inside SDK functions::

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(...)
"""

from __future__ import annotations

from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType, TraceLevel
from data_prep_sdk.lineage.catalog import DatasetCatalog, _compute_schema_signature, _row_count
from data_prep_sdk.lineage.lineage_tracker import LineageTracker

if TYPE_CHECKING:
    pass

logger = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Module-level active-session ContextVar (thread-safe, async-safe)
# ---------------------------------------------------------------------------

_ACTIVE: ContextVar["LineageSession | None"] = ContextVar(
    "_lineage_session", default=None
)


class LineageSession:
    """Context manager that auto-captures lineage for all SDK operations.

    All SDK functions check :meth:`get` on entry.  If a session is active
    they record a step log and register the output entity automatically.
    Outside of a ``with LineageSession(...)`` block the functions behave
    exactly as before (backward-compatible).

    Attributes:
        run_id: Unique run identifier for this session.
        tracker: Underlying :class:`~data_prep_sdk.lineage.lineage_tracker.LineageTracker`.
        catalog: :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog` for
            persisting intermediate and final datasets.
        backend: Default execution backend used for row-count helpers.

    Args:
        run_id: Unique identifier for this run.  Auto-generated if omitted.
        store_path: Root directory for the dataset catalog and lineage manifests.
            Defaults to ``./output/datasets``.  Can also be set via the YAML
            config key ``output.dataset_store_path``.
        backend: Execution backend assumed for auto-captured DataFrames.
        trace_level: Verbosity for the underlying ``LineageTracker``.
        auto_persist: If ``True`` (default), persist the lineage manifest to
            ``{store_path}/lineage/`` on context manager exit.

    Example::

        with LineageSession(run_id="run-abc", store_path="output/datasets/") as session:
            df_agg, _ = run_aggregation(df, spec)
            df_comp, _ = compress(df_agg, contract)
        # lineage_run-abc.json written automatically
    """

    def __init__(
        self,
        run_id: str | None = None,
        store_path: str | Path | None = None,
        backend: BackendType = BackendType.PANDAS,
        trace_level: TraceLevel = TraceLevel.STANDARD,
        auto_persist: bool = True,
        tracker: "LineageTracker | None" = None,
    ) -> None:
        self.run_id = run_id or str(uuid4())
        self.backend = backend
        self.auto_persist = auto_persist

        resolved_store = _resolve_store_path(store_path)
        self.catalog = DatasetCatalog(resolved_store)
        # Accept an externally-managed tracker (e.g. from RunOrchestrator)
        # so that steps captured inside the session flow into the same tracker.
        self.tracker = tracker or LineageTracker(run_id=self.run_id, trace_level=trace_level)
        self._token = None

        # Auto-increment step counter to generate ordered dataset IDs
        self._step_counter: int = 0
        # Map from step output df id() -> dataset_id for chaining
        self._df_id_to_dataset_id: dict[int, str] = {}
        # Last output df id() — used to infer input_dataset_id for next step
        self._last_output_df_id: int | None = None
        self._last_output_dataset_id: str | None = None

    # ------------------------------------------------------------------
    # Context manager
    # ------------------------------------------------------------------

    def __enter__(self) -> "LineageSession":
        """Activate this session as the thread/task-local active session."""
        self._token = _ACTIVE.set(self)
        logger.info(
            "lineage_session_started",
            run_id=self.run_id,
            store_path=str(self.catalog.store_path),
        )
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        """Deactivate the session and optionally persist the manifest."""
        if self._token is not None:
            _ACTIVE.reset(self._token)
            self._token = None

        if self.auto_persist and exc_type is None:
            manifest_dir = self.catalog.store_path / "lineage"
            try:
                self.tracker.persist_manifest(manifest_dir)
            except Exception as exc:
                logger.warning(
                    "lineage_session_persist_failed",
                    run_id=self.run_id,
                    error=str(exc),
                )

        logger.info(
            "lineage_session_ended",
            run_id=self.run_id,
            steps=len(self.tracker._step_logs),
            entities=len(self.tracker._entities),
        )
        return False  # do not suppress exceptions

    # ------------------------------------------------------------------
    # Static accessor
    # ------------------------------------------------------------------

    @staticmethod
    def get() -> "LineageSession | None":
        """Return the active session for the current thread/task, or ``None``.

        This is the zero-cost check performed inside every SDK function.

        Returns:
            Active :class:`LineageSession`, or ``None`` if none is active.

        Example:
            >>> session = LineageSession.get()
            >>> if session is not None:
            ...     session.capture_step(...)
        """
        return _ACTIVE.get()

    # ------------------------------------------------------------------
    # Core capture helpers
    # ------------------------------------------------------------------

    def capture_step(
        self,
        step_name: str,
        step_type: StepType,
        df_in: AnyDataFrame | None,
        df_out: AnyDataFrame,
        params: dict[str, Any],
        *,
        input_dataset_id: str | None = None,
        output_dataset_id: str | None = None,
    ) -> None:
        """Record a transformation step in the active session.

        Called internally by SDK functions when a session is active.
        Resolves dataset IDs by chaining DataFrames through ``id()`` tracking.

        Args:
            step_name: Human-readable step name (e.g. ``"run_aggregation"``).
            step_type: Classification of the step.
            df_in: Input DataFrame (``None`` for INGEST steps).
            df_out: Output DataFrame.
            params: Parameters that fully describe how to re-run this step
                (must satisfy the reproducer's required keys for the step type).
            input_dataset_id: Override for the input dataset ID.
            output_dataset_id: Override for the output dataset ID.

        Example:
            >>> session.capture_step(
            ...     "run_aggregation", StepType.AGGREGATE,
            ...     df, df_agg, spec.model_dump(),
            ... )
        """
        self._step_counter += 1

        # Resolve input dataset ID from df chaining or explicit override
        resolved_input_id = input_dataset_id
        if resolved_input_id is None and df_in is not None:
            resolved_input_id = self._df_id_to_dataset_id.get(id(df_in))
            if resolved_input_id is None:
                resolved_input_id = self._last_output_dataset_id

        # Assign output dataset ID
        resolved_output_id = output_dataset_id
        if resolved_output_id is None:
            resolved_output_id = f"{step_name}_step{self._step_counter:03d}"

        row_count_in = _row_count(df_in, self.backend) if df_in is not None else None
        row_count_out = _row_count(df_out, self.backend)

        step = self.tracker.make_step_log(
            step_name=step_name,
            step_type=step_type,
            backend=self.backend.value,
            input_dataset_id=resolved_input_id,
            output_dataset_id=resolved_output_id,
            parameters=params,
            row_count_before=row_count_in,
            row_count_after=row_count_out,
        )
        self.tracker.log_step(step)

        # Track output df for chaining into next step
        self._df_id_to_dataset_id[id(df_out)] = resolved_output_id
        self._last_output_df_id = id(df_out)
        self._last_output_dataset_id = resolved_output_id

        logger.debug(
            "session_step_captured",
            run_id=self.run_id,
            step_name=step_name,
            step_type=step_type.value,
            input_id=resolved_input_id,
            output_id=resolved_output_id,
            row_count_in=row_count_in,
            row_count_out=row_count_out,
        )

    def register_write(
        self,
        dataset_id: str,
        df: AnyDataFrame,
        uri: str,
        *,
        step_type: StepType = StepType.WRITE,
        schema_signature: str | None = None,
    ) -> None:
        """Register a dataset write in the tracker (entity + step log).

        Called automatically by :func:`~data_prep_sdk.ingest.writers.write_dataset`
        when a session is active.  You can also call it directly to register
        a write that happened outside the SDK (e.g. ``df.to_parquet(...)``).

        Args:
            dataset_id: Logical name for the dataset.
            df: Written DataFrame.
            uri: Physical file URI.
            step_type: Step type to record (default ``WRITE``).
            schema_signature: Pre-computed schema hash; computed if omitted.

        Example:
            >>> session.register_write("txn_result", df, "output/result.parquet")
        """
        sig = schema_signature or _compute_schema_signature(df, self.backend)
        row_count = _row_count(df, self.backend)

        # Determine input dataset ID from chaining
        input_id = self._df_id_to_dataset_id.get(id(df)) or self._last_output_dataset_id

        self.tracker.register_dataset_write(
            dataset_id=dataset_id,
            dataset_version_id=_new_version_id(),
            uri=uri,
            parent_dataset_ids=[input_id] if input_id else [],
            schema_signature=sig,
            row_count=row_count,
        )

        # Also log the write as a step (so it appears in manifest step_logs)
        self._step_counter += 1
        step = self.tracker.make_step_log(
            step_name=f"write_{dataset_id}",
            step_type=step_type,
            backend=self.backend.value,
            input_dataset_id=input_id,
            output_dataset_id=dataset_id,
            parameters={"uri": uri, "format": "parquet"},
            row_count_before=row_count,
            row_count_after=row_count,
        )
        self.tracker.log_step(step)

        # Track this URI as the canonical location for future reproduce calls
        self._df_id_to_dataset_id[id(df)] = dataset_id

    def persist_manifest(self, output_dir: str | Path | None = None) -> Path:
        """Manually persist the lineage manifest.

        Useful when ``auto_persist=False`` or for flushing mid-session.

        Args:
            output_dir: Target directory.  Defaults to
                ``{store_path}/lineage/``.

        Returns:
            Path of the written manifest file.

        Example:
            >>> path = session.persist_manifest("output/lineage/")
        """
        target = Path(output_dir) if output_dir else self.catalog.store_path / "lineage"
        return self.tracker.persist_manifest(target)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _resolve_store_path(store_path: str | Path | None) -> Path:
    """Resolve the catalog store path from argument or config default."""
    if store_path is not None:
        return Path(store_path)
    try:
        from data_prep_sdk.config.loader import load_config
        cfg = load_config()
        return Path(cfg.output.dataset_store_path)
    except Exception:
        return Path("./output/datasets")


def _new_version_id() -> str:
    from datetime import datetime, timezone
    date_str = datetime.now(timezone.utc).strftime("%Y%m%d")
    return f"v-{date_str}-{uuid4().hex[:8]}"
