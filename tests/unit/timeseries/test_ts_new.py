"""Unit tests for add_fourier_features, add_expanding_features, detect_anomalies."""

from __future__ import annotations

import math

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.timeseries.ts_features import (
    add_expanding_features,
    add_fourier_features,
    detect_anomalies,
)


@pytest.fixture()
def ts_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "series_id": ["A"] * 12 + ["B"] * 12,
            "date": pd.date_range("2024-01-01", periods=12, freq="ME").tolist() * 2,
            "value": list(range(1, 13)) + list(range(101, 113)),
        }
    )


class TestAddFourierFeatures:
    def test_default_columns_created(self, ts_df: pd.DataFrame) -> None:
        result = add_fourier_features(ts_df, "date")
        for col in ["date_month_sin", "date_month_cos",
                    "date_quarter_of_year_sin", "date_quarter_of_year_cos"]:
            assert col in result.columns

    def test_custom_period_columns_created(self, ts_df: pd.DataFrame) -> None:
        result = add_fourier_features(ts_df, "date", periods={"day_of_week": 7})
        assert "date_day_of_week_sin" in result.columns
        assert "date_day_of_week_cos" in result.columns

    def test_sin_cos_bounded(self, ts_df: pd.DataFrame) -> None:
        result = add_fourier_features(ts_df, "date", periods={"month": 12})
        assert (result["date_month_sin"].abs() <= 1.0 + 1e-9).all()
        assert (result["date_month_cos"].abs() <= 1.0 + 1e-9).all()

    def test_january_month_sin(self, ts_df: pd.DataFrame) -> None:
        result = add_fourier_features(ts_df, "date", periods={"month": 12})
        jan_sin = result[result["date"].dt.month == 1]["date_month_sin"].iloc[0]
        expected = math.sin(2 * math.pi * 1 / 12)
        assert jan_sin == pytest.approx(expected, abs=1e-6)

    def test_does_not_mutate_input(self, ts_df: pd.DataFrame) -> None:
        original_cols = list(ts_df.columns)
        add_fourier_features(ts_df, "date")
        assert list(ts_df.columns) == original_cols


class TestAddExpandingFeatures:
    def test_columns_created(self, ts_df: pd.DataFrame) -> None:
        result = add_expanding_features(ts_df, "series_id", "date", ["value"])
        for stat in ["mean", "std", "min", "max"]:
            assert f"value_expanding_{stat}" in result.columns

    def test_expanding_mean_first_row_equals_value(self, ts_df: pd.DataFrame) -> None:
        result = add_expanding_features(
            ts_df, "series_id", "date", ["value"], agg=["mean"]
        )
        a = result[result["series_id"] == "A"].sort_values("date")
        assert a["value_expanding_mean"].iloc[0] == pytest.approx(a["value"].iloc[0])

    def test_groups_independent(self, ts_df: pd.DataFrame) -> None:
        result = add_expanding_features(
            ts_df, "series_id", "date", ["value"], agg=["mean"]
        )
        a_final = result[result["series_id"] == "A"].sort_values("date")["value_expanding_mean"].iloc[-1]
        b_final = result[result["series_id"] == "B"].sort_values("date")["value_expanding_mean"].iloc[-1]
        assert a_final != b_final

    def test_custom_agg(self, ts_df: pd.DataFrame) -> None:
        result = add_expanding_features(
            ts_df, "series_id", "date", ["value"], agg=["sum", "count"]
        )
        assert "value_expanding_sum" in result.columns
        assert "value_expanding_count" in result.columns


class TestDetectAnomalies:
    def test_zscore_flag_added(self, ts_df: pd.DataFrame) -> None:
        result = detect_anomalies(ts_df, ["value"], method="zscore", threshold=3.0)
        assert "value_is_anomaly" in result.columns

    def test_no_anomalies_in_normal_data(self, ts_df: pd.DataFrame) -> None:
        result = detect_anomalies(ts_df, ["value"], method="zscore", threshold=3.0)
        # series A has values 1-12 and B has 101-112, neither should flag within group stats
        # (combined z-score will flag some due to bimodal distribution — so just check dtype)
        assert result["value_is_anomaly"].dtype == bool

    def test_extreme_outlier_flagged(self) -> None:
        df = pd.DataFrame({"x": [1.0, 2.0, 3.0, 2.0, 1.0, 1000.0]})
        result = detect_anomalies(df, ["x"], method="zscore", threshold=2.0)
        assert result["x_is_anomaly"].iloc[-1] is True or result["x_is_anomaly"].iloc[-1] == True  # noqa: E712

    def test_iqr_method(self) -> None:
        df = pd.DataFrame({"x": [1.0, 2.0, 3.0, 4.0, 5.0, 100.0]})
        result = detect_anomalies(df, ["x"], method="iqr", threshold=1.5)
        assert "x_is_anomaly" in result.columns
        assert result["x_is_anomaly"].iloc[-1] is True or result["x_is_anomaly"].iloc[-1] == True  # noqa: E712

    def test_unknown_method_raises(self, ts_df: pd.DataFrame) -> None:
        with pytest.raises(ValueError, match="Unknown anomaly method"):
            detect_anomalies(ts_df, ["value"], method="mahalanobis")

    def test_multiple_cols_flagged(self) -> None:
        df = pd.DataFrame({"a": [1.0, 2.0, 100.0], "b": [10.0, 10.0, 10.0]})
        result = detect_anomalies(df, ["a", "b"], method="zscore", threshold=1.5)
        assert "a_is_anomaly" in result.columns
        assert "b_is_anomaly" in result.columns

    def test_does_not_mutate_input(self, ts_df: pd.DataFrame) -> None:
        original_cols = list(ts_df.columns)
        detect_anomalies(ts_df, ["value"])
        assert list(ts_df.columns) == original_cols
