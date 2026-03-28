"""Unit tests for LineageSession auto-capture and DatasetCatalog."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import AggregationType, BackendType, StepType, TraceLevel
from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec
from data_prep_sdk.contracts.compression_models import CompressionContract
from data_prep_sdk.contracts.enums import CompressionMode
from data_prep_sdk.lineage.catalog import DatasetCatalog
from data_prep_sdk.lineage.session import LineageSession


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _make_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "account_id": ["A1", "A1", "A2", "A3"],
            "amount": [100.0, 200.0, 150.0, 300.0],
        }
    )


def _agg_spec() -> RollupSpec:
    return RollupSpec(
        source_level="transaction",
        target_level="account",
        groupby_keys=["account_id"],
        rules=[
            AggregationRule(
                source_column="amount",
                output_column="total_amount",
                agg_type=AggregationType.SUM,
            )
        ],
    )


# ---------------------------------------------------------------------------
# Test 1: context manager activates / deactivates
# ---------------------------------------------------------------------------


def test_session_context_manager_activates_and_deactivates(tmp_path: Path) -> None:
    """LineageSession.__enter__ sets the active session; __exit__ clears it."""
    assert LineageSession.get() is None  # no session before

    with LineageSession(run_id="r1", store_path=tmp_path, auto_persist=False) as session:
        assert LineageSession.get() is session
        assert LineageSession.get().run_id == "r1"

    assert LineageSession.get() is None  # session cleared after block


# ---------------------------------------------------------------------------
# Test 2: run_aggregation auto-logs when session active
# ---------------------------------------------------------------------------


def test_run_aggregation_auto_logs_when_session_active(tmp_path: Path) -> None:
    """run_aggregation() should append a step log when a session is active."""
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation

    df = _make_df()
    spec = _agg_spec()

    with LineageSession(run_id="r2", store_path=tmp_path, auto_persist=False) as session:
        result, _ = run_aggregation(df, spec, BackendType.PANDAS)

    manifest = session.tracker.build_manifest()
    assert len(manifest.step_logs) == 1
    step = manifest.step_logs[0]
    assert step.step_type == StepType.AGGREGATE
    assert step.step_name == "run_aggregation"
    assert step.row_count_before == 4
    assert step.row_count_after == 3
    # parameters must carry reproducer-required keys
    assert "source_level" in step.parameters
    assert "groupby_keys" in step.parameters
    assert "rules" in step.parameters


# ---------------------------------------------------------------------------
# Test 3: compress auto-logs when session active
# ---------------------------------------------------------------------------


def test_compress_auto_logs_when_session_active(tmp_path: Path) -> None:
    """compress() should append a step log when a session is active."""
    from data_prep_sdk.aggregate.compression import compress
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation

    df = _make_df()
    spec = _agg_spec()
    contract = CompressionContract(
        mode=CompressionMode.FEATURE_STATE,
        groupby_keys=["account_id"],
    )

    with LineageSession(run_id="r3", store_path=tmp_path, auto_persist=False) as session:
        df_agg, _ = run_aggregation(df, spec, BackendType.PANDAS)
        df_comp, _ = compress(df_agg, contract, BackendType.PANDAS)

    manifest = session.tracker.build_manifest()
    step_types = [s.step_type for s in manifest.step_logs]
    assert StepType.AGGREGATE in step_types
    assert StepType.COMPRESS in step_types

    comp_step = next(s for s in manifest.step_logs if s.step_type == StepType.COMPRESS)
    assert "mode" in comp_step.parameters


# ---------------------------------------------------------------------------
# Test 4: write_dataset registers in catalog
# ---------------------------------------------------------------------------


def test_write_dataset_registers_in_catalog(tmp_path: Path) -> None:
    """write_dataset() should register the output entity when session active."""
    from data_prep_sdk.ingest.writers import write_dataset

    df = _make_df()
    out_file = tmp_path / "txn_result.parquet"

    store = tmp_path / "store"
    with LineageSession(run_id="r4", store_path=store, auto_persist=False) as session:
        write_dataset(df, out_file, backend=BackendType.PANDAS)

    # Should have logged a WRITE step
    manifest = session.tracker.build_manifest()
    write_steps = [s for s in manifest.step_logs if s.step_type == StepType.WRITE]
    assert len(write_steps) == 1

    # Should have a LineageEntity with the physical URI
    entities = manifest.entities
    assert any(e.dataset_physical_location == str(out_file) for e in entities)


# ---------------------------------------------------------------------------
# Test 5: no session → no side effects (backward compatibility)
# ---------------------------------------------------------------------------


def test_no_session_no_side_effects(tmp_path: Path) -> None:
    """SDK functions should behave identically when no session is active."""
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation
    from data_prep_sdk.aggregate.compression import compress

    assert LineageSession.get() is None

    df = _make_df()
    spec = _agg_spec()
    contract = CompressionContract(mode=CompressionMode.EXACT_DUPLICATE)

    # These must not raise and must return normal results
    df_agg, preimage = run_aggregation(df, spec, BackendType.PANDAS)
    assert len(df_agg) == 3

    df_comp, gov = compress(df_agg, contract, BackendType.PANDAS)
    assert gov.original_row_count == 3

    assert LineageSession.get() is None  # still no active session


# ---------------------------------------------------------------------------
# Test 6: DatasetCatalog register + load roundtrip
# ---------------------------------------------------------------------------


def test_catalog_register_and_load_roundtrip(tmp_path: Path) -> None:
    """DatasetCatalog.register() should persist and DatasetCatalog.load() reload."""
    catalog = DatasetCatalog(tmp_path / "store")
    df = _make_df()

    uri = catalog.register("txn_raw", df, run_id="r6", backend=BackendType.PANDAS)
    assert Path(uri).exists()

    df_loaded = catalog.load("txn_raw", backend=BackendType.PANDAS)
    assert list(df_loaded.columns) == list(df.columns)
    assert len(df_loaded) == len(df)


# ---------------------------------------------------------------------------
# Test 7: DatasetCatalog.latest_uri + multi-version
# ---------------------------------------------------------------------------


def test_catalog_latest_uri(tmp_path: Path) -> None:
    """latest_uri() should return the most recently registered version."""
    catalog = DatasetCatalog(tmp_path / "store")
    df = _make_df()

    uri1 = catalog.register("txn_raw", df, backend=BackendType.PANDAS)
    uri2 = catalog.register("txn_raw", df, backend=BackendType.PANDAS)

    assert catalog.latest_uri("txn_raw") == uri2
    assert len(catalog.list_versions("txn_raw")) == 2

    # Unknown dataset returns None
    assert catalog.latest_uri("does_not_exist") is None


# ---------------------------------------------------------------------------
# Test 8: manifest auto-persisted on context manager exit
# ---------------------------------------------------------------------------


def test_manifest_auto_persisted_on_exit(tmp_path: Path) -> None:
    """LineageSession should write lineage_<run_id>.json on successful exit."""
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation

    df = _make_df()
    spec = _agg_spec()
    store = tmp_path / "store"

    with LineageSession(run_id="r8", store_path=store, auto_persist=True):
        run_aggregation(df, spec, BackendType.PANDAS)

    manifest_path = store / "lineage" / "lineage_r8.json"
    assert manifest_path.exists(), f"Manifest not found at {manifest_path}"

    import json
    with manifest_path.open() as f:
        manifest_data = json.load(f)
    assert manifest_data["run_id"] == "r8"
    assert len(manifest_data["step_logs"]) >= 1
