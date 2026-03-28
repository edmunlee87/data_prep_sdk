"""Unit tests for lineage tracker and audit bundle (URD §29.1, §33)."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pytest

from data_prep_sdk.contracts.enums import StepType, TraceLevel
from data_prep_sdk.contracts.lineage_models import LineageEntity, TransformationStepLog
from data_prep_sdk.lineage.lineage_tracker import LineageTracker


# ---------------------------------------------------------------------------
# LineageTracker
# ---------------------------------------------------------------------------


def test_tracker_init():
    tracker = LineageTracker(run_id="run-001", trace_level=TraceLevel.FULL)
    assert tracker.run_id == "run-001"
    assert tracker.trace_level == TraceLevel.FULL


def test_tracker_auto_run_id():
    tracker = LineageTracker()
    assert tracker.run_id  # auto-generated UUID


def test_log_step_stored():
    tracker = LineageTracker(run_id="r1", trace_level=TraceLevel.STANDARD)
    step = tracker.make_step_log(
        "ingest_accounts", StepType.INGEST,
        row_count_before=0, row_count_after=100,
    )
    tracker.log_step(step)
    manifest = tracker.build_manifest()
    assert len(manifest.step_logs) == 1
    assert manifest.step_logs[0].step_name == "ingest_accounts"


def test_log_step_minimal_skips():
    tracker = LineageTracker(run_id="r1", trace_level=TraceLevel.MINIMAL)
    step = tracker.make_step_log("ingest", StepType.INGEST)
    tracker.log_step(step)
    manifest = tracker.build_manifest()
    assert len(manifest.step_logs) == 0


def test_register_entity():
    tracker = LineageTracker(run_id="r1")
    entity = LineageEntity(dataset_id="ds-1", dataset_version_id="v-001", dataset_logical_name="accounts")
    tracker.register_entity(entity)
    manifest = tracker.build_manifest()
    assert len(manifest.entities) == 1
    assert manifest.entities[0].dataset_id == "ds-1"


def test_build_manifest_run_id():
    tracker = LineageTracker(run_id="fixed-run")
    manifest = tracker.build_manifest()
    assert manifest.run_id == "fixed-run"


def test_persist_manifest(tmp_path):
    tracker = LineageTracker(run_id="persist-run")
    step = tracker.make_step_log("s1", StepType.RESHAPE, row_count_after=10)
    tracker.log_step(step)
    path = tracker.persist_manifest(tmp_path)
    assert path.exists()
    data = json.loads(path.read_text())
    assert data["run_id"] == "persist-run"
    assert len(data["step_logs"]) == 1


def test_make_step_log_fields():
    tracker = LineageTracker(run_id="r1")
    step = tracker.make_step_log(
        "reshape_wide_to_long",
        StepType.RESHAPE,
        backend="pandas",
        input_dataset_id="ds-in",
        output_dataset_id="ds-out",
        row_count_before=100,
        row_count_after=300,
    )
    assert step.step_name == "reshape_wide_to_long"
    assert step.step_type == StepType.RESHAPE
    assert step.row_count_before == 100
    assert step.row_count_after == 300


# ---------------------------------------------------------------------------
# AuditBundle
# ---------------------------------------------------------------------------


def test_write_audit_bundle_run_manifest(tmp_path):
    from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
    from data_prep_sdk.contracts.dataset_models import RunManifest
    from data_prep_sdk.contracts.enums import BackendType

    manifest = RunManifest(run_id="run-audit-001", backend=BackendType.PANDAS)
    bundle = AuditBundle(run_manifest=manifest, trace_level=TraceLevel.STANDARD)
    written = write_audit_bundle(bundle, tmp_path)
    assert "run_manifest" in written
    assert written["run_manifest"].exists()


def test_write_audit_bundle_minimal_only_run_manifest(tmp_path):
    from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
    from data_prep_sdk.contracts.dataset_models import RunManifest
    from data_prep_sdk.contracts.enums import BackendType

    manifest = RunManifest(run_id="run-min", backend=BackendType.PANDAS)
    bundle = AuditBundle(run_manifest=manifest, trace_level=TraceLevel.MINIMAL)
    written = write_audit_bundle(bundle, tmp_path)
    assert "run_manifest" in written
    # lineage not written for MINIMAL
    assert "lineage_manifest" not in written


def test_write_audit_bundle_with_validation(tmp_path):
    from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
    from data_prep_sdk.contracts.dataset_models import RunManifest
    from data_prep_sdk.contracts.enums import BackendType
    from data_prep_sdk.contracts.validation_models import ValidationResult

    manifest = RunManifest(run_id="run-val", backend=BackendType.PANDAS)
    val_result = ValidationResult(passed=True, engine="pandera", dataset_id="ds-1")
    bundle = AuditBundle(
        run_manifest=manifest,
        validation_results=[val_result],
        trace_level=TraceLevel.STANDARD,
    )
    written = write_audit_bundle(bundle, tmp_path)
    assert "validation_summary" in written
