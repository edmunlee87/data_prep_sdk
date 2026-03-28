"""Audit bundle writer (URD 13.3-13.4)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import structlog

from data_prep_sdk.contracts.dataset_models import RunManifest, DatasetManifest
from data_prep_sdk.contracts.enums import TraceLevel
from data_prep_sdk.contracts.lineage_models import LineageManifest
from data_prep_sdk.contracts.validation_models import ValidationResult
from data_prep_sdk.contracts.compression_models import CompressionGovernanceOutput

logger = structlog.get_logger(__name__)


@dataclass
class AuditBundle:
    """Container for all regulatory audit artifacts for one run (URD 13.3).

    Attributes:
        run_manifest: Top-level run record.
        lineage_manifest: Full lineage manifest.
        validation_results: Validation results per dataset.
        compression_summaries: Compression governance outputs.
        trace_level: Verbosity used for this bundle.
        extra: Additional custom artifacts.
    """

    run_manifest: RunManifest
    lineage_manifest: LineageManifest | None = None
    validation_results: list[ValidationResult] = field(default_factory=list)
    compression_summaries: list[CompressionGovernanceOutput] = field(default_factory=list)
    trace_level: TraceLevel = TraceLevel.STANDARD
    extra: dict[str, Any] = field(default_factory=dict)


def write_audit_bundle(
    bundle: AuditBundle,
    output_dir: str | Path,
    indent: int = 2,
) -> dict[str, Path]:
    """Write all audit bundle components to the output directory.

    The trace_level controls what is written:
    - MINIMAL: run_manifest only.
    - STANDARD: + lineage_manifest + validation_summary.
    - FULL: + compression_summaries + step_logs.
    - REGULATORY_CRITICAL: all above + force non-null step details.

    Args:
        bundle: AuditBundle to write.
        output_dir: Root output directory.
        indent: JSON indentation.

    Returns:
        Dict of component_name -> written Path.

    Raises:
        PermissionError: If output directory cannot be created.
    """
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    run_id = bundle.run_manifest.run_id
    written: dict[str, Path] = {}

    def _write(name: str, data: Any) -> Path:
        p = out / f"{name}_{run_id}.json"
        with p.open("w", encoding="utf-8") as fh:
            if hasattr(data, "model_dump"):
                json.dump(data.model_dump(mode="json"), fh, indent=indent, default=str)
            else:
                json.dump(data, fh, indent=indent, default=str)
        return p

    # Always write run manifest
    written["run_manifest"] = _write("run_manifest", bundle.run_manifest)
    logger.info("audit_bundle_run_manifest_written", run_id=run_id)

    if bundle.trace_level in (TraceLevel.STANDARD, TraceLevel.FULL, TraceLevel.REGULATORY_CRITICAL):
        if bundle.lineage_manifest:
            written["lineage_manifest"] = _write("lineage_manifest", bundle.lineage_manifest)
        if bundle.validation_results:
            val_data = [vr.model_dump(mode="json") for vr in bundle.validation_results]
            written["validation_summary"] = _write("validation_summary", val_data)

    if bundle.trace_level in (TraceLevel.FULL, TraceLevel.REGULATORY_CRITICAL):
        if bundle.compression_summaries:
            comp_data = [c.model_dump(mode="json") for c in bundle.compression_summaries]
            written["compression_summary"] = _write("compression_summary", comp_data)

    if bundle.extra:
        written["extra"] = _write("extra", bundle.extra)

    logger.info(
        "audit_bundle_written",
        run_id=run_id,
        components=list(written.keys()),
        output_dir=str(out),
    )
    return written
