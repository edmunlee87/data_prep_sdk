"""Unit tests for new temporal transform functions."""

from __future__ import annotations

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.transform.temporal import (
    add_date_features,
    add_ewm,
    clip_outliers,
    fill_missing,
)


@pytest.fixture()
def simple_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "account_id": ["A", "A", "A", "B", "B"],
            "period": [1, 2, 3, 1, 2],
            "balance": [100.0, None, 300.0, 200.0, None],
            "income": [50.0, 60.0, 70.0, 80.0, 90.0],
            "date": pd.to_datetime(
                ["2024-01-15", "2024-02-15", "2024-03-15", "2024-01-15", "2024-02-15"]
            ),
        }
    )


class TestAddDateFeatures:
    def test_default_features_added(self, simple_df: pd.DataFrame) -> None:
        result = add_date_features(simple_df, "date")
        for col in ["date_year", "date_month", "date_quarter", "date_day_of_week", "date_is_weekend"]:
            assert col in result.columns, f"Expected column {col} in result"

    def test_specific_features(self, simple_df: pd.DataFrame) -> None:
        result = add_date_features(simple_df, "date", features=["year", "month"])
        assert "date_year" in result.columns
        assert "date_month" in result.columns
        assert "date_quarter" not in result.columns

    def test_year_values_correct(self, simple_df: pd.DataFrame) -> None:
        result = add_date_features(simple_df, "date", features=["year"])
        assert (result["date_year"] == 2024).all()

    def test_month_values_correct(self, simple_df: pd.DataFrame) -> None:
        result = add_date_features(simple_df, "date", features=["month"])
        assert list(result["date_month"].iloc[:3]) == [1, 2, 3]

    def test_is_weekend_flag(self, simple_df: pd.DataFrame) -> None:
        result = add_date_features(simple_df, "date", features=["is_weekend"])
        # 2024-01-15 is a Monday (0 = not weekend)
        assert result["date_is_weekend"].iloc[0] == 0

    def test_unknown_feature_raises(self, simple_df: pd.DataFrame) -> None:
        with pytest.raises(ValueError, match="Unknown date features"):
            add_date_features(simple_df, "date", features=["century"])

    def test_does_not_mutate_input(self, simple_df: pd.DataFrame) -> None:
        original_cols = list(simple_df.columns)
        add_date_features(simple_df, "date")
        assert list(simple_df.columns) == original_cols

    def test_all_features_extractable(self, simple_df: pd.DataFrame) -> None:
        all_feats = ["year", "month", "quarter", "day", "day_of_week",
                     "day_of_year", "week_of_year", "is_weekend"]
        result = add_date_features(simple_df, "date", features=all_feats)
        assert len(result.columns) == len(simple_df.columns) + len(all_feats)


class TestFillMissing:
    def test_forward_fill_no_group(self) -> None:
        df = pd.DataFrame({"x": [1.0, None, 3.0, None]})
        result = fill_missing(df, ["x"], strategy="forward_fill")
        assert result["x"].tolist() == [1.0, 1.0, 3.0, 3.0]

    def test_forward_fill_with_group(self, simple_df: pd.DataFrame) -> None:
        result = fill_missing(simple_df, ["balance"], strategy="forward_fill",
                              group_keys=["account_id"])
        # Account A: [100, NaN, 300] → [100, 100, 300]
        a_rows = result[result["account_id"] == "A"]["balance"].tolist()
        assert a_rows == [100.0, 100.0, 300.0]

    def test_backward_fill(self, simple_df: pd.DataFrame) -> None:
        result = fill_missing(simple_df, ["balance"], strategy="backward_fill",
                              group_keys=["account_id"])
        # Account B: [200, NaN] → [200, NaN] (no value after the NaN → stays NaN)
        b_rows = result[result["account_id"] == "B"]["balance"].tolist()
        assert b_rows[0] == 200.0

    def test_mean_fill(self, simple_df: pd.DataFrame) -> None:
        df = pd.DataFrame({"x": [1.0, None, 3.0]})
        result = fill_missing(df, ["x"], strategy="mean")
        assert result["x"].iloc[1] == pytest.approx(2.0)

    def test_constant_fill(self, simple_df: pd.DataFrame) -> None:
        result = fill_missing(simple_df, ["balance"], strategy="constant", fill_value=0.0)
        assert result["balance"].isna().sum() == 0
        assert result.loc[result["balance"] == 0.0].shape[0] > 0

    def test_unknown_strategy_raises(self, simple_df: pd.DataFrame) -> None:
        with pytest.raises(ValueError, match="Unknown fill strategy"):
            fill_missing(simple_df, ["balance"], strategy="interpolate")


class TestClipOutliers:
    def test_clips_extremes(self) -> None:
        df = pd.DataFrame({"x": list(range(1, 101))})  # 1..100
        result = clip_outliers(df, ["x"], lower_pct=0.05, upper_pct=0.95)
        assert result["x"].min() >= df["x"].quantile(0.05) - 1e-9
        assert result["x"].max() <= df["x"].quantile(0.95) + 1e-9

    def test_no_change_when_no_outliers(self) -> None:
        df = pd.DataFrame({"x": [1.0, 2.0, 3.0, 4.0, 5.0]})
        result = clip_outliers(df, ["x"], lower_pct=0.0, upper_pct=1.0)
        assert result["x"].tolist() == df["x"].tolist()

    def test_invalid_bounds_raises(self) -> None:
        df = pd.DataFrame({"x": [1.0, 2.0, 3.0]})
        with pytest.raises(ValueError, match="Percentile bounds"):
            clip_outliers(df, ["x"], lower_pct=0.9, upper_pct=0.1)

    def test_does_not_mutate_input(self) -> None:
        df = pd.DataFrame({"x": [1.0, 1000.0, 2.0]})
        original = df["x"].tolist()
        clip_outliers(df, ["x"])
        assert df["x"].tolist() == original


class TestAddEwm:
    def test_ewm_columns_created(self, simple_df: pd.DataFrame) -> None:
        result = add_ewm(simple_df, "account_id", "period", ["income"], halflife=2)
        assert "income_ewm_2" in result.columns

    def test_ewm_values_different_from_original(self, simple_df: pd.DataFrame) -> None:
        result = add_ewm(simple_df, "account_id", "period", ["income"], halflife=3)
        # EWM values should differ from raw (unless constant series)
        assert not result["income_ewm_3"].equals(result["income"])

    def test_ewm_no_nan_for_complete_series(self) -> None:
        df = pd.DataFrame({
            "entity": ["A"] * 5,
            "t": list(range(5)),
            "val": [1.0, 2.0, 3.0, 4.0, 5.0],
        })
        result = add_ewm(df, "entity", "t", ["val"], halflife=2)
        assert result["val_ewm_2"].isna().sum() == 0

    def test_multi_key_entity(self) -> None:
        df = pd.DataFrame({
            "eid": ["A", "A", "B", "B"],
            "seg": ["X", "X", "Y", "Y"],
            "t": [1, 2, 1, 2],
            "val": [10.0, 20.0, 30.0, 40.0],
        })
        result = add_ewm(df, ["eid", "seg"], "t", ["val"], halflife=1)
        assert "val_ewm_1" in result.columns
