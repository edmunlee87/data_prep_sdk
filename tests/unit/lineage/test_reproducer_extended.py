"""Tests that LineageReproducer correctly replays new step types."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType, StepType
from data_prep_sdk.contracts.lineage_models import (
    LineageEntity,
    LineageManifest,
    TransformationStepLog,
)
from data_prep_sdk.lineage.reproducer import LineageReproducer


# ---------------------------------------------------------------------------
# Helpers to build minimal manifests
# ---------------------------------------------------------------------------

def _step(
    step_name: str,
    step_type: StepType,
    params: dict,
    input_id: str | None = None,
    output_id: str | None = None,
) -> TransformationStepLog:
    return TransformationStepLog(
        step_name=step_name,
        step_type=step_type,
        parameters=params,
        input_dataset_id=input_id,
        output_dataset_id=output_id,
    )


def _manifest(steps: list[TransformationStepLog], entities: list[LineageEntity] | None = None) -> LineageManifest:
    return LineageManifest(run_id="test-run", step_logs=steps, entities=entities or [])


def _panel_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "entity_id": ["a", "a", "b", "b"],
            "period": ["2024-01", "2024-02", "2024-01", "2024-02"],
            "balance": [100.0, 110.0, 200.0, 210.0],
            "state": ["active", "late", "active", "active"],
        }
    )


# ---------------------------------------------------------------------------
# Panel step types
# ---------------------------------------------------------------------------

class TestReproducerPanelSteps:
    def test_balanced_panel_build(self) -> None:
        df = _panel_df()
        # Drop one row to make it unbalanced
        df_unbalanced = df.iloc[:3].copy()
        step = _step(
            "balanced_panel",
            StepType.BALANCED_PANEL_BUILD,
            {"entity_key": "entity_id", "period_col": "period"},
        )
        reproducer = LineageReproducer(_manifest([step]))
        result = reproducer._execute_balanced_panel(
            df_unbalanced, step.parameters, BackendType.PANDAS
        )
        # Should now have rows for all entities x all periods
        assert len(result) == len(result["entity_id"].unique()) * len(result["period"].unique())

    def test_transition_matrix(self) -> None:
        df = _panel_df()
        step = _step(
            "transition",
            StepType.TRANSITION_MATRIX,
            {"entity_key": "entity_id", "period_col": "period", "state_col": "state"},
        )
        reproducer = LineageReproducer(_manifest([step]))
        result = reproducer._execute_transition_matrix(
            df, step.parameters, BackendType.PANDAS
        )
        assert "state_from" in result.columns
        assert "state_to" in result.columns
        assert "count" in result.columns


# ---------------------------------------------------------------------------
# Survival step types
# ---------------------------------------------------------------------------

class TestReproducerSurvivalSteps:
    def _survival_df(self) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "entity_id": ["a", "b"],
                "start_date": ["2022-01-01", "2021-06-01"],
                "end_date": ["2024-01-01", "2022-06-01"],
                "event": [1, 1],
                "duration": [24, 12],
            }
        )

    def test_censoring_flag_replay(self) -> None:
        df = self._survival_df()
        step = _step(
            "censoring",
            StepType.CENSORING_FLAG,
            {"duration_col": "duration", "event_col": "event", "max_duration": 24},
        )
        reproducer = LineageReproducer(_manifest([step]))
        result = reproducer._execute_censoring_flag(df, step.parameters, BackendType.PANDAS)
        assert "is_censored" in result.columns

    def test_empirical_hazard_skipped_in_dispatch(self) -> None:
        """EMPIRICAL_HAZARD is a side-output; dispatch returns input unchanged."""
        df = pd.DataFrame({"duration": [1, 2, 3], "event": [1, 0, 1]})
        step = _step(
            "hazard",
            StepType.EMPIRICAL_HAZARD,
            {"duration_col": "duration", "event_col": "event"},
            input_id="source",
        )
        # Provide df in context
        reproducer = LineageReproducer(_manifest([step]))
        result = reproducer._execute_step(step, BackendType.PANDAS, {"source": df})
        # Should pass through the input unchanged
        assert len(result) == len(df)


# ---------------------------------------------------------------------------
# Timeseries step types
# ---------------------------------------------------------------------------

class TestReproducerTimeseriesSteps:
    def _ts_df(self) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "series_id": ["s1"] * 4,
                "date": pd.date_range("2024-01", periods=4, freq="ME"),
                "value": [1.0, 2.0, 3.0, 4.0],
            }
        )

    def test_fourier_features_replay(self) -> None:
        df = self._ts_df()
        # periods param stored as list; _execute_fourier_features passes it as-is
        # (add_fourier_features accepts dict or None; pass None to use default)
        step = _step(
            "fourier",
            StepType.FOURIER_FEATURES,
            {"date_col": "date"},
        )
        reproducer = LineageReproducer(_manifest([step]))
        result = reproducer._execute_fourier_features(df, dict(step.parameters), BackendType.PANDAS)
        # Default periods: month + quarter_of_year
        assert "date_month_sin" in result.columns
        assert "date_month_cos" in result.columns

    def test_anomaly_detect_replay(self) -> None:
        df = pd.DataFrame({"v": [1.0, 2.0, 100.0, 1.5, 2.5]})
        step = _step(
            "anomaly",
            StepType.ANOMALY_DETECT,
            {"value_cols": ["v"], "method": "zscore", "threshold": 2.0},
        )
        reproducer = LineageReproducer(_manifest([step]))
        result = reproducer._execute_anomaly_detect(df, step.parameters, BackendType.PANDAS)
        assert "v_is_anomaly" in result.columns


# ---------------------------------------------------------------------------
# Temporal transform dispatch
# ---------------------------------------------------------------------------

class TestReproducerTemporalTransform:
    def _df(self) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "entity": ["a", "a", "b", "b"],
                "period": ["2024-01", "2024-02", "2024-01", "2024-02"],
                "value": [1.0, 2.0, 10.0, 20.0],
            }
        )

    def test_add_lag_dispatch(self) -> None:
        df = self._df()
        step = _step(
            "lag",
            StepType.TEMPORAL_TRANSFORM,
            {
                "transform_name": "add_lag",
                "entity_key": ["entity"],
                "time_col": "period",
                "value_cols": ["value"],
                "lag_periods": [1],
            },
        )
        reproducer = LineageReproducer(_manifest([step]))
        result = reproducer._execute_temporal_transform(df, dict(step.parameters), BackendType.PANDAS)
        assert "value_lag_1" in result.columns

    def test_clip_outliers_dispatch(self) -> None:
        df = pd.DataFrame({"v": [1.0, 2.0, 3.0, 100.0]})
        step = _step(
            "clip",
            StepType.TEMPORAL_TRANSFORM,
            {"transform_name": "clip_outliers", "columns": ["v"], "lower_pct": 0.01, "upper_pct": 0.99},
        )
        reproducer = LineageReproducer(_manifest([step]))
        result = reproducer._execute_temporal_transform(df, dict(step.parameters), BackendType.PANDAS)
        assert result["v"].max() <= 100.0

    def test_unknown_transform_name_raises(self) -> None:
        df = self._df()
        step = _step(
            "unknown",
            StepType.TEMPORAL_TRANSFORM,
            {"transform_name": "nonexistent_transform"},
        )
        reproducer = LineageReproducer(_manifest([step]))
        with pytest.raises(NotImplementedError, match="nonexistent_transform"):
            reproducer._execute_temporal_transform(df, dict(step.parameters), BackendType.PANDAS)
