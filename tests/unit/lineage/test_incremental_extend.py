"""Unit tests for LineageIncrementalExtender."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType, ExtensionMode
from data_prep_sdk.contracts.lineage_models import IncrementalExtendResult, LineageManifest
from data_prep_sdk.lineage.incremental import LineageIncrementalExtender


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def _make_manifest(run_id: str = "prior-run-001") -> LineageManifest:
    return LineageManifest(run_id=run_id, step_logs=[], entities=[])


def _write_manifest(tmp_path: Path, manifest: LineageManifest) -> Path:
    p = tmp_path / "lineage_prior.json"
    p.write_text(manifest.model_dump_json(), encoding="utf-8")
    return p


def _make_df(n: int = 4) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "entity_id": [f"e{i}" for i in range(n)],
            "period": [f"2024-{i+1:02d}" for i in range(n)],
            "value": [float(i) for i in range(n)],
        }
    )


def _make_catalog_mock(prior_df: pd.DataFrame, tmp_path: Path) -> MagicMock:
    """Mock a DatasetCatalog that returns a pre-loaded prior DataFrame."""
    parquet_path = str(tmp_path / "prior.parquet")
    prior_df.to_parquet(parquet_path, index=False)
    catalog = MagicMock()
    catalog.get_latest.return_value = {"version_id": "v1", "uri": parquet_path}
    catalog.save.return_value = str(tmp_path / "merged.parquet")
    return catalog


def _make_ext_config(mode: ExtensionMode = ExtensionMode.APPEND_ONLY) -> MagicMock:
    cfg = MagicMock()
    cfg.mode = mode
    return cfg


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestLineageIncrementalExtender:
    def test_from_prior_run_loads_manifest(self, tmp_path: Path) -> None:
        manifest = _make_manifest()
        mp = _write_manifest(tmp_path, manifest)

        ext_cfg = _make_ext_config()
        catalog = MagicMock()
        extender = LineageIncrementalExtender.from_prior_run(mp, catalog, ext_cfg)
        assert extender.manifest.run_id == "prior-run-001"

    def test_from_prior_run_missing_file_raises(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError):
            LineageIncrementalExtender.from_prior_run(
                tmp_path / "nonexistent.json", MagicMock(), MagicMock()
            )

    def test_from_prior_run_bad_json_raises(self, tmp_path: Path) -> None:
        bad = tmp_path / "bad.json"
        bad.write_text("not json", encoding="utf-8")
        with pytest.raises(ValueError, match="Cannot parse"):
            LineageIncrementalExtender.from_prior_run(bad, MagicMock(), MagicMock())

    def test_extend_appends_rows(self, tmp_path: Path) -> None:
        prior_df = _make_df(4)
        new_data = _make_df(2)
        # Shift entity IDs to avoid overlap
        new_data["entity_id"] = ["e10", "e11"]

        manifest = _make_manifest()
        mp = _write_manifest(tmp_path, manifest)

        catalog = _make_catalog_mock(prior_df, tmp_path)
        merged_df = pd.concat([prior_df, new_data], ignore_index=True)
        catalog.save.return_value = str(tmp_path / "merged.parquet")

        ext_cfg = _make_ext_config()

        with patch(
            "data_prep_sdk.extension.extension_engine.ExtensionEngine"
        ) as MockEngine:
            instance = MockEngine.return_value
            instance.extend.return_value = (merged_df, MagicMock())

            extender = LineageIncrementalExtender(manifest, catalog, ext_cfg)
            result = extender.extend(new_data, "test_dataset", run_id="ext-001")

        assert isinstance(result, IncrementalExtendResult)
        assert result.prior_run_id == "prior-run-001"
        assert result.extension_run_id == "ext-001"
        assert result.prior_row_count == 4
        assert result.new_data_row_count == 2
        assert result.merged_row_count == 6
        assert result.dataset_id == "test_dataset"

    def test_extend_date_range_filter(self, tmp_path: Path) -> None:
        """Date range filter reduces new_data before pipeline replay."""
        prior_df = _make_df(2)
        new_data = pd.DataFrame(
            {
                "entity_id": ["a", "b", "c"],
                "period": ["2026-01", "2027-01", "2025-06"],
                "event_date": ["2026-01-15", "2027-01-20", "2025-06-10"],
                "value": [1.0, 2.0, 3.0],
            }
        )

        manifest = _make_manifest()
        mp = _write_manifest(tmp_path, manifest)
        catalog = _make_catalog_mock(prior_df, tmp_path)
        merged_df = pd.concat([prior_df, new_data.iloc[:1]], ignore_index=True)
        catalog.save.return_value = str(tmp_path / "merged.parquet")
        ext_cfg = _make_ext_config()

        with patch("data_prep_sdk.extension.extension_engine.ExtensionEngine") as MockEngine:
            instance = MockEngine.return_value
            instance.extend.return_value = (merged_df, MagicMock())

            extender = LineageIncrementalExtender(manifest, catalog, ext_cfg)
            result = extender.extend(
                new_data,
                "test_dataset",
                date_filter_col="event_date",
                date_from="2026-01-01",
                date_to="2026-12-31",
            )

        # Only 1 row passes the filter (2026-01-15)
        assert result.new_data_row_count == 1

    def test_catalog_not_found_raises(self, tmp_path: Path) -> None:
        manifest = _make_manifest()
        catalog = MagicMock()
        catalog.get_latest.return_value = None  # not found
        ext_cfg = _make_ext_config()

        extender = LineageIncrementalExtender(manifest, catalog, ext_cfg)
        with pytest.raises(ValueError, match="not found in catalog"):
            extender.extend(_make_df(2), "missing_dataset")

    def test_extend_result_has_version_chain(self, tmp_path: Path) -> None:
        prior_df = _make_df(3)
        new_data = _make_df(1)
        new_data["entity_id"] = ["e99"]

        manifest = _make_manifest()
        catalog = _make_catalog_mock(prior_df, tmp_path)
        merged_df = pd.concat([prior_df, new_data], ignore_index=True)
        catalog.save.return_value = str(tmp_path / "merged.parquet")
        ext_cfg = _make_ext_config()

        with patch("data_prep_sdk.extension.extension_engine.ExtensionEngine") as MockEngine:
            MockEngine.return_value.extend.return_value = (merged_df, MagicMock())

            extender = LineageIncrementalExtender(manifest, catalog, ext_cfg)
            result = extender.extend(new_data, "ds", run_id="r42")

        assert result.prior_version_id == "v1"
        assert result.new_version_id.startswith("ext-")
        assert result.extension_mode == ExtensionMode.APPEND_ONLY.value
