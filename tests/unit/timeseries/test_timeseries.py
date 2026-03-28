"""Unit tests for time-series features (URD §29.1, §16)."""

from __future__ import annotations

import pandas as pd
import pytest

from data_prep_sdk.config.schemas import TimeSeriesConfig
from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.timeseries.ts_features import build_timeseries_features
from tests.fixtures.sample_data import make_panel_df


# ---------------------------------------------------------------------------
# Basic build
# ---------------------------------------------------------------------------


def test_no_index_col_returns_unchanged():
    df = make_panel_df()
    config = TimeSeriesConfig()  # index_col=None
    result = build_timeseries_features(df, config, entity_key="entity_id")
    # Should return unchanged frame when index_col is None
    assert list(result.columns) == list(df.columns)


def test_lag_features_generated():
    df = make_panel_df()
    config = TimeSeriesConfig(index_col="period", lag_periods=[1, 2])
    result = build_timeseries_features(df, config, entity_key="entity_id", backend=BackendType.PANDAS)
    lag_cols = [c for c in result.columns if "_lag_" in c]
    assert len(lag_cols) > 0


def test_lag_feature_values_shifted():
    df = make_panel_df()
    config = TimeSeriesConfig(index_col="period", lag_periods=[1], rolling_windows=[])
    result = build_timeseries_features(df, config, entity_key="entity_id", backend=BackendType.PANDAS)
    lag_col = [c for c in result.columns if "_lag_1" in c][0]
    # First period per entity should be NaN
    e1_first = result[result["entity_id"] == "E1"].sort_values("period").iloc[0]
    assert pd.isna(e1_first[lag_col])


def test_rolling_features_generated():
    df = make_panel_df()
    config = TimeSeriesConfig(index_col="period", lag_periods=[], rolling_windows=[2])
    result = build_timeseries_features(df, config, entity_key="entity_id", backend=BackendType.PANDAS)
    roll_cols = [c for c in result.columns if "_rolling_" in c]
    assert len(roll_cols) > 0


def test_differencing_generated():
    df = make_panel_df()
    config = TimeSeriesConfig(index_col="period", lag_periods=[], rolling_windows=[], differencing_orders=[1])
    result = build_timeseries_features(df, config, entity_key="entity_id", backend=BackendType.PANDAS)
    diff_cols = [c for c in result.columns if "_diff_" in c]
    assert len(diff_cols) > 0


def test_no_entity_key_skips_lags():
    """Without entity_key, lags/rolling should be skipped gracefully."""
    df = make_panel_df()
    config = TimeSeriesConfig(index_col="period", lag_periods=[1, 3], rolling_windows=[3])
    # entity_key=None -> no groupby-based features
    result = build_timeseries_features(df, config, entity_key=None, backend=BackendType.PANDAS)
    assert isinstance(result, pd.DataFrame)


def test_tsfresh_import_error_when_not_installed():
    from data_prep_sdk.timeseries.ts_features import extract_tsfresh_features
    with pytest.raises(ImportError, match="tsfresh"):
        # If tsfresh is not in the test env, should raise ImportError
        try:
            import tsfresh  # noqa: F401
            pytest.skip("tsfresh is installed, skipping ImportError test")
        except ImportError:
            extract_tsfresh_features(make_panel_df(), "entity_id", "period")


def test_multiple_entities_independent_lags():
    """Each entity's lag should be computed independently."""
    df = make_panel_df()
    config = TimeSeriesConfig(index_col="period", lag_periods=[1], rolling_windows=[])
    result = build_timeseries_features(df, config, entity_key="entity_id")
    # E1 and E2 lag cols should not bleed into each other
    lag_col = [c for c in result.columns if "_lag_1" in c][0]
    e1 = result[result["entity_id"] == "E1"].sort_values("period")
    e2 = result[result["entity_id"] == "E2"].sort_values("period")
    # Second row lag of E1 should equal first row value of E1
    assert e1.iloc[1][lag_col] == pytest.approx(e1.iloc[0]["value"])
    assert e2.iloc[1][lag_col] == pytest.approx(e2.iloc[0]["value"])
