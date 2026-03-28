"""Integration test: RunOrchestrator.run() + RunOrchestrator.extend() from config.

This test exercises the end-to-end config-driven pipeline with a small
pandas DataFrame, verifying:
- run() completes successfully and emits lineage
- extend() processes new data and produces an IncrementalExtendResult

No external services or Spark required.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from unittest.mock import patch, MagicMock

import pandas as pd
import pytest

from data_prep_sdk.config.loader import load_config, SDKConfig
from data_prep_sdk.contracts.enums import BackendType, ExtensionMode, StatusCode


# ---------------------------------------------------------------------------
# Shared test data
# ---------------------------------------------------------------------------

def _panel_df(start_period: str = "2024-01", n_periods: int = 6) -> pd.DataFrame:
    import pandas as pd

    entities = ["e01", "e02", "e03"]
    periods = pd.period_range(start=start_period, periods=n_periods, freq="M").astype(str).tolist()
    rows = []
    for e in entities:
        for p in periods:
            rows.append({"account_id": e, "period": p, "balance": 100.0, "dq": "0"})
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Minimal YAML config builder
# ---------------------------------------------------------------------------

def _write_config(tmp_path: Path, **overrides) -> Path:
    base = {
        "project": {"project_name": "test_integration"},
        "run": {"run_id": "int-run-001"},
        "output": {"base_uri": str(tmp_path / "output"), "dataset_store_path": str(tmp_path / "datasets")},
        "panel": {"entity_keys": ["account_id"], "period_column": "period"},
        "lineage": {"persist_step_logs": True},
    }
    base.update(overrides)

    import yaml

    cfg_path = tmp_path / "pipeline.yaml"
    cfg_path.write_text(yaml.dump(base), encoding="utf-8")
    return cfg_path


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestRunOrchestratorRun:
    def test_run_succeeds_with_panel_df(self, tmp_path: Path) -> None:
        cfg_path = _write_config(tmp_path)
        cfg = load_config(str(cfg_path))

        from data_prep_sdk.execution.runner import RunOrchestrator

        orchestrator = RunOrchestrator(cfg, backend=BackendType.PANDAS)
        df = _panel_df()

        status = orchestrator.run(df=df)
        assert status.success

    def test_run_writes_lineage_manifest(self, tmp_path: Path) -> None:
        cfg_path = _write_config(tmp_path)
        cfg = load_config(str(cfg_path))

        from data_prep_sdk.execution.runner import RunOrchestrator

        orchestrator = RunOrchestrator(cfg, backend=BackendType.PANDAS)
        df = _panel_df()
        orchestrator.run(df=df)

        lineage_dir = tmp_path / "output" / "lineage"
        manifests = list(lineage_dir.glob("lineage_*.json"))
        assert len(manifests) >= 1, "Expected at least one lineage manifest file"

    def test_run_captures_panel_steps(self, tmp_path: Path) -> None:
        from data_prep_sdk.contracts.enums import StepType

        cfg_path = _write_config(tmp_path)
        cfg = load_config(str(cfg_path))

        from data_prep_sdk.execution.runner import RunOrchestrator

        orchestrator = RunOrchestrator(cfg, backend=BackendType.PANDAS)
        df = _panel_df()
        orchestrator.run(df=df)

        manifest = orchestrator.tracker.build_manifest()
        step_types = {s.step_type for s in manifest.step_logs}
        assert StepType.PANEL_BUILD in step_types


class TestRunOrchestratorExtend:
    def _setup_run(self, tmp_path: Path):
        """Run initial pipeline to produce prior output and lineage."""
        cfg_path = _write_config(tmp_path)
        cfg = load_config(str(cfg_path))

        from data_prep_sdk.execution.runner import RunOrchestrator

        orchestrator = RunOrchestrator(cfg, backend=BackendType.PANDAS)
        df = _panel_df()
        orchestrator.run(df=df)
        return cfg

    def test_extend_config_disabled_raises(self, tmp_path: Path) -> None:
        cfg = self._setup_run(tmp_path)
        from data_prep_sdk.execution.runner import RunOrchestrator

        orchestrator = RunOrchestrator(cfg, backend=BackendType.PANDAS)
        with pytest.raises(ValueError, match="enabled = true"):
            orchestrator.extend(new_data=_panel_df())

    def test_extend_uses_lineage_incremental_extender(self, tmp_path: Path) -> None:
        cfg_path = _write_config(
            tmp_path,
            incremental_extend={
                "enabled": True,
                "target_dataset_id": "test_integration",
                "extension_mode": "append_only",
            },
        )
        cfg = load_config(str(cfg_path))

        from data_prep_sdk.execution.runner import RunOrchestrator
        from data_prep_sdk.contracts.lineage_models import IncrementalExtendResult

        # First, run to produce lineage
        orch1 = RunOrchestrator(cfg, backend=BackendType.PANDAS)
        orch1.run(df=_panel_df())

        # Now extend
        orch2 = RunOrchestrator(cfg, backend=BackendType.PANDAS)
        new_df = _panel_df(start_period="2024-07", n_periods=3)

        mock_result = IncrementalExtendResult(
            prior_run_id="int-run-001",
            extension_run_id="ext-001",
            dataset_id="test_integration",
            prior_version_id="v1",
            new_version_id="ext-xxx",
            prior_row_count=18,
            new_data_row_count=9,
            merged_row_count=27,
            extension_mode="append_only",
            new_manifest_path=str(tmp_path / "output" / "lineage" / "lineage_ext.json"),
            catalog_uri=str(tmp_path / "datasets" / "test_integration"),
        )

        with patch(
            "data_prep_sdk.lineage.incremental.LineageIncrementalExtender.from_prior_run"
        ) as mock_from_prior:
            mock_instance = MagicMock()
            mock_instance.extend.return_value = mock_result
            mock_from_prior.return_value = mock_instance

            status = orch2.extend(new_data=new_df)

        assert status.success
        assert status.status_code == StatusCode.SUCCESS
        uris = {ref.uri for ref in status.artifact_refs}
        assert mock_result.catalog_uri in uris
