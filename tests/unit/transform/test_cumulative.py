"""Unit tests for cumulative and expanding transform functions."""

from __future__ import annotations

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.transform.cumulative import add_cumulative, add_expanding_stats


@pytest.fixture()
def panel_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "account_id": ["A", "A", "A", "B", "B", "B"],
            "period": [1, 2, 3, 1, 2, 3],
            "payment": [10.0, 20.0, 30.0, 5.0, 15.0, 25.0],
        }
    )


class TestAddCumulative:
    def test_cumulative_sum(self, panel_df: pd.DataFrame) -> None:
        result = add_cumulative(panel_df, "account_id", "period", ["payment"], agg="sum")
        assert "payment_cumulative_sum" in result.columns
        a = result[result["account_id"] == "A"].sort_values("period")
        assert list(a["payment_cumulative_sum"]) == [10.0, 30.0, 60.0]

    def test_cumulative_max(self, panel_df: pd.DataFrame) -> None:
        result = add_cumulative(panel_df, "account_id", "period", ["payment"], agg="max")
        a = result[result["account_id"] == "A"].sort_values("period")
        assert list(a["payment_cumulative_max"]) == [10.0, 20.0, 30.0]

    def test_cumulative_min(self, panel_df: pd.DataFrame) -> None:
        result = add_cumulative(panel_df, "account_id", "period", ["payment"], agg="min")
        a = result[result["account_id"] == "A"].sort_values("period")
        assert list(a["payment_cumulative_min"]) == [10.0, 10.0, 10.0]

    def test_cumulative_count(self, panel_df: pd.DataFrame) -> None:
        result = add_cumulative(panel_df, "account_id", "period", ["payment"], agg="count")
        a = result[result["account_id"] == "A"].sort_values("period")
        assert list(a["payment_cumulative_count"]) == [1, 2, 3]

    def test_cumulative_mean(self, panel_df: pd.DataFrame) -> None:
        result = add_cumulative(panel_df, "account_id", "period", ["payment"], agg="mean")
        a = result[result["account_id"] == "A"].sort_values("period")
        assert a["payment_cumulative_mean"].iloc[2] == pytest.approx(20.0)

    def test_unsupported_agg_raises(self, panel_df: pd.DataFrame) -> None:
        with pytest.raises(ValueError, match="Unsupported agg"):
            add_cumulative(panel_df, "account_id", "period", ["payment"], agg="variance")

    def test_multikey_entity(self) -> None:
        df = pd.DataFrame(
            {
                "a": ["X", "X", "Y", "Y"],
                "b": [1, 1, 2, 2],
                "t": [1, 2, 1, 2],
                "val": [5.0, 10.0, 3.0, 7.0],
            }
        )
        result = add_cumulative(df, ["a", "b"], "t", ["val"], agg="sum")
        assert "val_cumulative_sum" in result.columns

    def test_does_not_mutate_input(self, panel_df: pd.DataFrame) -> None:
        original = panel_df.copy()
        add_cumulative(panel_df, "account_id", "period", ["payment"], agg="sum")
        pd.testing.assert_frame_equal(panel_df, original)


class TestAddExpandingStats:
    def test_default_agg_columns_created(self, panel_df: pd.DataFrame) -> None:
        result = add_expanding_stats(panel_df, "account_id", "period", ["payment"])
        assert "payment_expanding_mean" in result.columns
        assert "payment_expanding_std" in result.columns

    def test_expanding_mean_value(self, panel_df: pd.DataFrame) -> None:
        result = add_expanding_stats(
            panel_df, "account_id", "period", ["payment"], agg=["mean"]
        )
        a = result[result["account_id"] == "A"].sort_values("period")
        assert a["payment_expanding_mean"].iloc[0] == pytest.approx(10.0)
        assert a["payment_expanding_mean"].iloc[1] == pytest.approx(15.0)
        assert a["payment_expanding_mean"].iloc[2] == pytest.approx(20.0)

    def test_custom_agg_list(self, panel_df: pd.DataFrame) -> None:
        result = add_expanding_stats(
            panel_df, "account_id", "period", ["payment"], agg=["min", "max", "sum"]
        )
        for stat in ["min", "max", "sum"]:
            assert f"payment_expanding_{stat}" in result.columns

    def test_unsupported_agg_raises(self, panel_df: pd.DataFrame) -> None:
        with pytest.raises(ValueError, match="Unsupported agg"):
            add_expanding_stats(panel_df, "account_id", "period", ["payment"], agg=["kurtosis"])

    def test_separate_groups(self, panel_df: pd.DataFrame) -> None:
        result = add_expanding_stats(
            panel_df, "account_id", "period", ["payment"], agg=["sum"]
        )
        b = result[result["account_id"] == "B"].sort_values("period")
        assert b["payment_expanding_sum"].iloc[0] == pytest.approx(5.0)
        assert b["payment_expanding_sum"].iloc[1] == pytest.approx(20.0)
