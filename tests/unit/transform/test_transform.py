"""Unit tests for transform module."""

from __future__ import annotations

import pytest
import pandas as pd

from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.contracts.key_models import GrainContract
from data_prep_sdk.transform.grain_manager import check_grain, enforce_grain
from data_prep_sdk.transform.reshape import wide_to_long, long_to_wide, array_explode
from data_prep_sdk.transform.temporal import add_lag, add_rolling, add_months_on_book


BACKEND = BackendType.PANDAS


class TestGrainManager:
    def test_valid_grain_passes(self) -> None:
        df = pd.DataFrame({"id": [1, 2, 3], "period": ["2024-01", "2024-02", "2024-03"]})
        grain = GrainContract(entity_keys=["id"], time_keys=["period"])
        result = check_grain(df, grain)
        assert result.passed

    def test_duplicate_grain_detected(self) -> None:
        df = pd.DataFrame({"id": [1, 1], "period": ["2024-01", "2024-01"]})
        grain = GrainContract(entity_keys=["id"], time_keys=["period"])
        result = check_grain(df, grain)
        assert not result.passed
        assert result.grain_checks[1].failure_count > 0

    def test_missing_key_column_detected(self) -> None:
        df = pd.DataFrame({"id": [1, 2]})
        grain = GrainContract(entity_keys=["id"], time_keys=["missing_col"])
        result = check_grain(df, grain)
        assert not result.passed

    def test_enforce_deduplicates(self) -> None:
        df = pd.DataFrame({"id": [1, 1], "val": [10, 10]})
        grain = GrainContract(entity_keys=["id"])
        result = enforce_grain(df, grain, deduplicate=True)
        assert len(result) == 1

    def test_enforce_raises_when_deduplicate_false(self) -> None:
        df = pd.DataFrame({"id": [1, 1], "val": [10, 10]})
        grain = GrainContract(entity_keys=["id"])
        with pytest.raises(ValueError, match="duplicate"):
            enforce_grain(df, grain, deduplicate=False)


class TestReshape:
    def test_wide_to_long(self) -> None:
        df = pd.DataFrame({"id": [1], "bal_jan": [100], "bal_feb": [200]})
        result = wide_to_long(df, id_vars=["id"], value_vars=["bal_jan", "bal_feb"])
        assert len(result) == 2
        assert "variable" in result.columns

    def test_long_to_wide(self) -> None:
        df = pd.DataFrame({
            "id": [1, 1, 2, 2],
            "month": ["jan", "feb", "jan", "feb"],
            "value": [10, 20, 30, 40],
        })
        result = long_to_wide(df, index_cols=["id"], columns_col="month", values_col="value")
        assert "jan" in result.columns
        assert "feb" in result.columns

    def test_array_explode(self) -> None:
        df = pd.DataFrame({"id": [1, 2], "items": [[10, 20], [30]]})
        result = array_explode(df, array_col="items", output_col="item")
        assert len(result) == 3
        assert "item" in result.columns


class TestTemporal:
    def test_add_lag(self) -> None:
        df = pd.DataFrame({
            "entity_id": ["A", "A", "A"],
            "period": [1, 2, 3],
            "value": [10.0, 20.0, 30.0],
        })
        result = add_lag(df, "entity_id", "period", ["value"], [1])
        assert "value_lag_1" in result.columns
        assert pd.isna(result["value_lag_1"].iloc[0])
        assert result["value_lag_1"].iloc[1] == 10.0

    def test_add_rolling(self) -> None:
        df = pd.DataFrame({
            "entity_id": ["A"] * 5,
            "period": list(range(5)),
            "value": [1.0, 2.0, 3.0, 4.0, 5.0],
        })
        result = add_rolling(df, "entity_id", "period", ["value"], [3])
        assert "value_rolling_3_mean" in result.columns

    def test_add_months_on_book(self) -> None:
        df = pd.DataFrame({
            "orig": pd.to_datetime(["2020-01-01", "2021-06-01"]),
            "rep": pd.to_datetime(["2022-01-01", "2022-06-01"]),
        })
        result = add_months_on_book(df, "orig", "rep", output_col="mob")
        assert result["mob"].iloc[0] == 24
        assert result["mob"].iloc[1] == 12
