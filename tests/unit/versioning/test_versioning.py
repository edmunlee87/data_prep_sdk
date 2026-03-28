"""Unit tests for versioning module."""

from __future__ import annotations

import pytest
import pandas as pd
from pathlib import Path

from data_prep_sdk.contracts.enums import BackendType, VersionEngineType
from data_prep_sdk.config.schemas import ComparePolicyConfig
from data_prep_sdk.versioning.version_engine_base import ManualSnapshotEngine, NullVersionEngine
from data_prep_sdk.versioning.version_compare import compare_versions


class TestNullVersionEngine:
    def test_create_version_returns_metadata(self) -> None:
        engine = NullVersionEngine()
        meta = engine.create_version("ds1", "My Dataset")
        assert meta.dataset_logical_name == "My Dataset"
        assert meta.version_engine_type == VersionEngineType.NONE

    def test_tag_version_returns_metadata(self) -> None:
        engine = NullVersionEngine()
        meta = engine.tag_version("v1", "release-1.0")
        assert meta.release_tag == "release-1.0"

    def test_resolve_as_of_returns_none(self) -> None:
        engine = NullVersionEngine()
        assert engine.resolve_as_of("ds1", "any") is None


class TestManualSnapshotEngine:
    def test_create_and_load_version(self, tmp_path: Path) -> None:
        engine = ManualSnapshotEngine(store_path=tmp_path)
        meta = engine.create_version("ds1", "Test Dataset", run_id="run_001")
        assert meta.version_engine_type == VersionEngineType.MANUAL_SNAPSHOT
        assert meta.created_by_run_id == "run_001"

    def test_tag_and_resolve(self, tmp_path: Path) -> None:
        engine = ManualSnapshotEngine(store_path=tmp_path)
        meta = engine.create_version("ds1", "Accounts", schema_signature="abc123")
        tagged = engine.tag_version(meta.dataset_version_id, "production-v1", immutable=True)
        assert tagged.is_immutable_release is True
        resolved = engine.resolve_as_of("ds1", "production-v1")
        assert resolved is not None
        assert resolved.release_tag == "production-v1"

    def test_tag_nonexistent_raises(self, tmp_path: Path) -> None:
        engine = ManualSnapshotEngine(store_path=tmp_path)
        with pytest.raises(KeyError, match="not found"):
            engine.tag_version("nonexistent_version_id", "tag")


class TestVersionCompare:
    def test_row_count_delta(self) -> None:
        df_base = pd.DataFrame({"a": [1, 2, 3], "b": [10.0, 20.0, 30.0]})
        df_cmp = pd.DataFrame({"a": [1, 2, 3, 4], "b": [10.0, 20.0, 30.0, 40.0]})
        policy = ComparePolicyConfig(materiality_threshold_pct=0.5)
        result = compare_versions(df_base, df_cmp, "v1", "v2", policy, BackendType.PANDAS)
        assert result.row_count_delta == 1
        assert result.row_count_base == 3
        assert result.row_count_compare == 4

    def test_materiality_flag_on_large_delta(self) -> None:
        df_base = pd.DataFrame({"a": [1], "b": [100.0]})
        df_cmp = pd.DataFrame({"a": [1], "b": [1000.0]})
        policy = ComparePolicyConfig(
            materiality_threshold_pct=0.01,
            compare_control_totals=True,
            control_total_columns=["b"],
        )
        result = compare_versions(df_base, df_cmp, "v1", "v2", policy, BackendType.PANDAS)
        assert len(result.materiality_flags) > 0

    def test_schema_delta(self) -> None:
        policy = ComparePolicyConfig(compare_schema=True, compare_row_count=False)
        result = compare_versions(
            pd.DataFrame({"a": [1]}),
            pd.DataFrame({"a": [1], "b": [2]}),
            "v1", "v2", policy, BackendType.PANDAS,
            schema_base=[{"name": "a", "dtype": "int64"}],
            schema_compare=[{"name": "a", "dtype": "int64"}, {"name": "b", "dtype": "int64"}],
        )
        assert "b" in result.schema_delta.get("added", {})
