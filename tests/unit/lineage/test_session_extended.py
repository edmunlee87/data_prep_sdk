"""Tests that LineageSession captures panel / survival / timeseries steps."""

from __future__ import annotations

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType, StepType
from data_prep_sdk.lineage.session import LineageSession


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_panel_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "account_id": ["a", "a", "b", "b"],
            "period": ["2024-01", "2024-02", "2024-01", "2024-02"],
            "balance": [100.0, 110.0, 200.0, 220.0],
            "dq_bucket": ["0", "30", "0", "30"],
        }
    )


def _make_survival_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "account_id": ["a", "b", "c"],
            "start_date": ["2022-01-01", "2021-06-01", "2023-03-01"],
            "end_date": ["2024-01-01", "2022-06-01", "2024-01-01"],
            "event": [1, 1, 0],
        }
    )


def _make_ts_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "series_id": ["s1", "s1", "s1", "s1"],
            "date": pd.date_range("2024-01", periods=4, freq="ME"),
            "value": [1.0, 2.0, 3.0, 4.0],
        }
    )


# ---------------------------------------------------------------------------
# Panel hooks
# ---------------------------------------------------------------------------

class TestSessionPanelHooks:
    def test_build_panel_captured(self) -> None:
        from data_prep_sdk.config.schemas import PanelConfig
        from data_prep_sdk.panel.panel_builder import build_panel

        cfg = PanelConfig(entity_keys=["account_id"], period_column="period")
        df = _make_panel_df()

        with LineageSession(run_id="test-panel") as session:
            build_panel(df, cfg, backend=BackendType.PANDAS)

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.PANEL_BUILD in step_types

    def test_build_balanced_panel_captured(self) -> None:
        from data_prep_sdk.panel.panel_builder import build_balanced_panel

        df = _make_panel_df()

        with LineageSession(run_id="test-balanced-panel") as session:
            build_balanced_panel(df, entity_key="account_id", period_col="period")

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.BALANCED_PANEL_BUILD in step_types

    def test_compute_transition_matrix_captured(self) -> None:
        from data_prep_sdk.panel.panel_builder import compute_transition_matrix

        df = _make_panel_df()

        with LineageSession(run_id="test-transition") as session:
            compute_transition_matrix(df, "account_id", "period", "dq_bucket")

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.TRANSITION_MATRIX in step_types


# ---------------------------------------------------------------------------
# Survival hooks
# ---------------------------------------------------------------------------

class TestSessionSurvivalHooks:
    def test_build_spell_dataset_captured(self) -> None:
        from data_prep_sdk.config.schemas import SurvivalConfig
        from data_prep_sdk.survival.spell_builder import build_spell_dataset

        cfg = SurvivalConfig(
            entity_key="account_id",
            spell_start_col="start_date",
            spell_end_col="end_date",
            event_col="event",
        )
        df = _make_survival_df()

        with LineageSession(run_id="test-survival") as session:
            build_spell_dataset(df, cfg, backend=BackendType.PANDAS)

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.SURVIVAL_SPELL in step_types

    def test_add_censoring_flag_captured(self) -> None:
        from data_prep_sdk.survival.spell_builder import add_censoring_flag

        df = pd.DataFrame({"duration": [10, 60, 30], "event": [1, 0, 0]})

        with LineageSession(run_id="test-censoring") as session:
            add_censoring_flag(df, "duration", "event", max_duration=60)

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.CENSORING_FLAG in step_types


# ---------------------------------------------------------------------------
# Timeseries hooks
# ---------------------------------------------------------------------------

class TestSessionTimeseriesHooks:
    def test_build_timeseries_features_captured(self) -> None:
        from data_prep_sdk.config.schemas import TimeSeriesConfig
        from data_prep_sdk.timeseries.ts_features import build_timeseries_features

        cfg = TimeSeriesConfig(index_col="date", lag_periods=[1])
        df = _make_ts_df()

        with LineageSession(run_id="test-ts") as session:
            build_timeseries_features(df, cfg, entity_key="series_id")

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.TIMESERIES_FEATURES in step_types

    def test_detect_anomalies_captured(self) -> None:
        from data_prep_sdk.timeseries.ts_features import detect_anomalies

        df = pd.DataFrame({"value": [1.0, 2.0, 100.0, 2.5, 1.5]})

        with LineageSession(run_id="test-anomaly") as session:
            detect_anomalies(df, ["value"], method="zscore")

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.ANOMALY_DETECT in step_types

    def test_add_fourier_features_captured(self) -> None:
        from data_prep_sdk.timeseries.ts_features import add_fourier_features

        df = pd.DataFrame({"date": pd.date_range("2024-01", periods=3, freq="ME"), "v": [1, 2, 3]})

        with LineageSession(run_id="test-fourier") as session:
            add_fourier_features(df, "date", {"month": 12})

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.FOURIER_FEATURES in step_types


# ---------------------------------------------------------------------------
# Temporal transform hooks
# ---------------------------------------------------------------------------

class TestSessionTemporalTransformHooks:
    def test_add_lag_captured(self) -> None:
        from data_prep_sdk.transform.temporal import add_lag

        df = _make_panel_df()

        with LineageSession(run_id="test-lag") as session:
            add_lag(df, "account_id", "period", ["balance"], [1])

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.TEMPORAL_TRANSFORM in step_types

    def test_fill_missing_captured(self) -> None:
        from data_prep_sdk.transform.temporal import fill_missing

        df = pd.DataFrame({"v": [1.0, None, 3.0]})

        with LineageSession(run_id="test-fill") as session:
            fill_missing(df, ["v"], strategy="mean")

        manifest = session.tracker.build_manifest()
        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.TEMPORAL_TRANSFORM in step_types
