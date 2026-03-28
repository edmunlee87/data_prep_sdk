"""Unit tests for LineageReproducer (URD §33 — lineage-driven reproduction)."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import (
    AggregationType,
    BackendType,
    CompressionMode,
    StepType,
    TraceLevel,
)
from data_prep_sdk.contracts.lineage_models import LineageEntity, LineageManifest
from data_prep_sdk.lineage.lineage_tracker import LineageTracker
from data_prep_sdk.lineage.reproducer import InsufficientLineageError, LineageReproducer


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _make_txn_df() -> pd.DataFrame:
    """Small deterministic transactions DataFrame."""
    return pd.DataFrame(
        {
            "account_id": ["A001", "A001", "A002", "A003"],
            "amount": [100.0, 200.0, 150.0, 300.0],
            "product_code": ["L", "L", "L", "L"],
        }
    )


def _agg_params() -> dict:
    """Minimal RollupSpec parameters serialised as a plain dict."""
    return {
        "source_level": "transaction",
        "target_level": "account",
        "groupby_keys": ["account_id"],
        "rules": [
            {
                "source_column": "amount",
                "output_column": "total_amount",
                "agg_type": "sum",
            },
            {
                "source_column": "amount",
                "output_column": "txn_count",
                "agg_type": "count",
            },
        ],
    }


def _compress_params() -> dict:
    return {
        "mode": "feature_state",
        "groupby_keys": ["account_id"],
    }


# ---------------------------------------------------------------------------
# register_dataset_write
# ---------------------------------------------------------------------------


def test_register_dataset_write_creates_entity() -> None:
    """register_dataset_write should create a LineageEntity with the URI."""
    tracker = LineageTracker(run_id="r1")
    entity = tracker.register_dataset_write(
        dataset_id="txn_raw",
        dataset_version_id="v-001",
        uri="output/txn_raw.parquet",
        parent_dataset_ids=[],
        parameters={"format": "parquet"},
    )
    assert entity.dataset_id == "txn_raw"
    assert entity.dataset_physical_location == "output/txn_raw.parquet"
    assert entity.run_id == "r1"

    manifest = tracker.build_manifest()
    assert any(e.dataset_id == "txn_raw" for e in manifest.entities)


# ---------------------------------------------------------------------------
# plan(): gap validation
# ---------------------------------------------------------------------------


def test_plan_raises_on_missing_uri() -> None:
    """plan() should raise InsufficientLineageError when entity has no URI."""
    tracker = LineageTracker(run_id="r1")

    # Register entity WITHOUT a URI
    entity = LineageEntity(
        dataset_id="txn_raw",
        dataset_version_id="v-001",
        dataset_physical_location=None,  # missing
    )
    tracker.register_entity(entity)

    step = tracker.make_step_log(
        "aggregate",
        StepType.AGGREGATE,
        input_dataset_id="txn_raw",
        output_dataset_id="txn_agg",
        parameters=_agg_params(),
        row_count_before=4,
        row_count_after=3,
    )
    tracker.log_step(step)

    reproducer = LineageReproducer.from_manifest(tracker.build_manifest())
    with pytest.raises(InsufficientLineageError) as exc_info:
        reproducer.plan()

    assert any("dataset_physical_location" in gap for gap in exc_info.value.gaps)


def test_plan_raises_on_missing_parameters() -> None:
    """plan() should raise InsufficientLineageError when required params are absent."""
    tracker = LineageTracker(run_id="r2")
    tracker.register_dataset_write("txn_raw", "v-001", "output/txn_raw.parquet")

    # Aggregate step missing 'rules' key
    incomplete_params = {"source_level": "transaction", "target_level": "account",
                         "groupby_keys": ["account_id"]}  # no 'rules'
    step = tracker.make_step_log(
        "aggregate",
        StepType.AGGREGATE,
        input_dataset_id="txn_raw",
        output_dataset_id="txn_agg",
        parameters=incomplete_params,
    )
    tracker.log_step(step)

    reproducer = LineageReproducer.from_manifest(tracker.build_manifest())
    with pytest.raises(InsufficientLineageError) as exc_info:
        reproducer.plan()

    assert any("rules" in gap for gap in exc_info.value.gaps)


def test_plan_ok_skips_unsupported_types() -> None:
    """plan() should succeed and skip steps with unsupported types."""
    tracker = LineageTracker(run_id="r3")
    tracker.register_dataset_write("txn_raw", "v-001", "output/txn_raw.parquet")

    # PANEL_BUILD has no handler — should be skipped, not a gap
    step = tracker.make_step_log(
        "build_panel",
        StepType.PANEL_BUILD,
        input_dataset_id="txn_raw",
        output_dataset_id="panel_out",
    )
    tracker.log_step(step)

    reproducer = LineageReproducer.from_manifest(tracker.build_manifest())
    summary = reproducer.plan()
    assert summary["skipped_steps"] == 1
    assert summary["reproducible_steps"] == 0


# ---------------------------------------------------------------------------
# reproduce(): happy path
# ---------------------------------------------------------------------------


def test_reproduce_aggregate_step_pandas(tmp_path: Path) -> None:
    """reproduce() should re-run an aggregate step and verify row count."""
    df = _make_txn_df()

    # Write the raw input to disk so the reproducer can load it
    input_path = tmp_path / "txn_raw.parquet"
    df.to_parquet(input_path, index=False)

    tracker = LineageTracker(run_id="r4", trace_level=TraceLevel.FULL)
    tracker.register_dataset_write(
        "txn_raw", "v-001", str(input_path),
        parameters={"format": "parquet"},
    )

    step = tracker.make_step_log(
        "aggregate",
        StepType.AGGREGATE,
        input_dataset_id="txn_raw",
        output_dataset_id="txn_agg",
        parameters=_agg_params(),
        row_count_before=4,
        row_count_after=3,   # 3 unique accounts
    )
    tracker.log_step(step)

    reproducer = LineageReproducer.from_manifest(tracker.build_manifest())
    result = reproducer.reproduce(backend=BackendType.PANDAS)

    assert result.overall_status in ("ok", "partial")
    assert result.failed_steps == 0
    agg_sr = next(sr for sr in result.step_results if sr.step_name == "aggregate")
    assert agg_sr.status == "ok"
    assert agg_sr.actual_row_count == 3


def test_reproduce_compress_step_pandas(tmp_path: Path) -> None:
    """reproduce() should re-run a compress step and verify row count."""
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation
    from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec

    df = _make_txn_df()
    spec = RollupSpec(
        source_level="transaction",
        target_level="account",
        groupby_keys=["account_id"],
        rules=[
            AggregationRule(source_column="amount", output_column="total_amount",
                            agg_type=AggregationType.SUM),
        ],
    )
    df_agg, _ = run_aggregation(df, spec, BackendType.PANDAS)
    agg_path = tmp_path / "txn_agg.parquet"
    df_agg.to_parquet(agg_path, index=False)

    tracker = LineageTracker(run_id="r5", trace_level=TraceLevel.FULL)
    tracker.register_dataset_write("txn_agg", "v-002", str(agg_path))

    step = tracker.make_step_log(
        "compress",
        StepType.COMPRESS,
        input_dataset_id="txn_agg",
        output_dataset_id="txn_compressed",
        parameters=_compress_params(),
        row_count_before=len(df_agg),
        row_count_after=len(df_agg),  # all rows unique after aggregation
    )
    tracker.log_step(step)

    reproducer = LineageReproducer.from_manifest(tracker.build_manifest())
    result = reproducer.reproduce(backend=BackendType.PANDAS)

    assert result.failed_steps == 0
    comp_sr = next(sr for sr in result.step_results if sr.step_name == "compress")
    assert comp_sr.status == "ok"


def test_reproduce_full_chain_pandas(tmp_path: Path) -> None:
    """reproduce() should replay validate → aggregate → compress sequentially."""
    df = _make_txn_df()
    input_path = tmp_path / "txn_raw.parquet"
    df.to_parquet(input_path, index=False)

    tracker = LineageTracker(run_id="r6", trace_level=TraceLevel.FULL)
    tracker.register_dataset_write("txn_raw", "v-001", str(input_path))

    # Step 1: validate (non-mutating, no required params)
    s1 = tracker.make_step_log(
        "validate", StepType.VALIDATE,
        input_dataset_id="txn_raw",
        output_dataset_id="txn_validated",
        row_count_before=4,
        row_count_after=4,
    )
    tracker.log_step(s1)

    # Step 2: aggregate
    s2 = tracker.make_step_log(
        "aggregate", StepType.AGGREGATE,
        input_dataset_id="txn_raw",
        output_dataset_id="txn_agg",
        parameters=_agg_params(),
        row_count_before=4,
        row_count_after=3,
    )
    tracker.log_step(s2)

    # Step 3: compress
    s3 = tracker.make_step_log(
        "compress", StepType.COMPRESS,
        input_dataset_id="txn_agg",
        output_dataset_id="txn_compressed",
        parameters=_compress_params(),
        row_count_before=3,
        row_count_after=3,
    )
    tracker.log_step(s3)

    reproducer = LineageReproducer.from_manifest(tracker.build_manifest())
    result = reproducer.reproduce(
        backend=BackendType.PANDAS,
        output_dir=tmp_path / "reproduced",
    )

    assert result.total_steps == 3
    assert result.failed_steps == 0
    assert result.overall_status in ("ok", "partial")


# ---------------------------------------------------------------------------
# reproduce(): mismatch detection
# ---------------------------------------------------------------------------


def test_reproduction_result_row_count_mismatch(tmp_path: Path) -> None:
    """reproduce() should set status=row_count_mismatch when counts differ."""
    df = _make_txn_df()
    input_path = tmp_path / "txn_raw.parquet"
    df.to_parquet(input_path, index=False)

    tracker = LineageTracker(run_id="r7", trace_level=TraceLevel.FULL)
    tracker.register_dataset_write("txn_raw", "v-001", str(input_path))

    # Lie about the expected row count — record 99 but aggregation will yield 3
    step = tracker.make_step_log(
        "aggregate", StepType.AGGREGATE,
        input_dataset_id="txn_raw",
        output_dataset_id="txn_agg",
        parameters=_agg_params(),
        row_count_before=4,
        row_count_after=99,  # wrong — actual will be 3
    )
    tracker.log_step(step)

    reproducer = LineageReproducer.from_manifest(tracker.build_manifest())
    result = reproducer.reproduce(backend=BackendType.PANDAS)

    assert result.failed_steps == 1
    assert result.overall_status == "failed"
    sr = result.step_results[0]
    assert sr.status == "row_count_mismatch"
    assert sr.expected_row_count == 99
    assert sr.actual_row_count == 3


def test_from_manifest_path_roundtrip(tmp_path: Path) -> None:
    """from_manifest_path should deserialise a persisted manifest correctly."""
    df = _make_txn_df()
    input_path = tmp_path / "txn_raw.parquet"
    df.to_parquet(input_path, index=False)

    tracker = LineageTracker(run_id="r8", trace_level=TraceLevel.FULL)
    tracker.register_dataset_write("txn_raw", "v-001", str(input_path))
    step = tracker.make_step_log(
        "aggregate", StepType.AGGREGATE,
        input_dataset_id="txn_raw",
        output_dataset_id="txn_agg",
        parameters=_agg_params(),
        row_count_before=4,
        row_count_after=3,
    )
    tracker.log_step(step)

    manifest_path = tracker.persist_manifest(tmp_path)

    reproducer = LineageReproducer.from_manifest_path(manifest_path)
    assert reproducer.manifest.run_id == "r8"
    result = reproducer.reproduce(backend=BackendType.PANDAS)
    assert result.failed_steps == 0
