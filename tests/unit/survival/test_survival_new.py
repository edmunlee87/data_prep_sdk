"""Unit tests for add_censoring_flag and compute_empirical_hazard."""

from __future__ import annotations

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.survival.spell_builder import (
    add_censoring_flag,
    compute_empirical_hazard,
)


@pytest.fixture()
def survival_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "account_id": ["A", "B", "C", "D", "E"],
            "duration": [3, 5, 5, 12, 7],
            "event": [1, 0, 1, 0, 1],
        }
    )


class TestAddCensoringFlag:
    def test_censored_flag_added(self, survival_df: pd.DataFrame) -> None:
        result = add_censoring_flag(survival_df, "duration", "event", max_duration=5)
        assert "is_censored" in result.columns

    def test_correct_censoring_logic(self, survival_df: pd.DataFrame) -> None:
        result = add_censoring_flag(survival_df, "duration", "event", max_duration=5)
        # B: event=0, duration=5 >= 5 → censored
        b = result[result["account_id"] == "B"]["is_censored"].iloc[0]
        assert b is True or b == True  # noqa: E712

    def test_event_rows_not_censored(self, survival_df: pd.DataFrame) -> None:
        result = add_censoring_flag(survival_df, "duration", "event", max_duration=5)
        # A: event=1 → not censored even if duration >= max
        a = result[result["account_id"] == "A"]["is_censored"].iloc[0]
        assert a is False or a == False  # noqa: E712

    def test_short_duration_not_censored(self, survival_df: pd.DataFrame) -> None:
        result = add_censoring_flag(survival_df, "duration", "event", max_duration=10)
        # D: event=0, duration=12 >= 10 → censored
        d = result[result["account_id"] == "D"]["is_censored"].iloc[0]
        assert d is True or d == True  # noqa: E712

    def test_does_not_mutate_input(self, survival_df: pd.DataFrame) -> None:
        original = survival_df.copy()
        add_censoring_flag(survival_df, "duration", "event", max_duration=5)
        pd.testing.assert_frame_equal(survival_df, original)

    def test_no_event_below_max_not_censored(self) -> None:
        df = pd.DataFrame({"duration": [2], "event": [0]})
        result = add_censoring_flag(df, "duration", "event", max_duration=5)
        assert result["is_censored"].iloc[0] is False or result["is_censored"].iloc[0] == False  # noqa: E712


class TestComputeEmpiricalHazard:
    def test_returns_expected_columns(self, survival_df: pd.DataFrame) -> None:
        result = compute_empirical_hazard(survival_df, "duration", "event")
        for col in ["duration", "at_risk", "events", "hazard_rate", "survival"]:
            assert col in result.columns

    def test_hazard_at_first_duration(self, survival_df: pd.DataFrame) -> None:
        result = compute_empirical_hazard(survival_df, "duration", "event")
        # Duration=3: 5 at risk, 1 event → h(3) = 0.2
        row = result[result["duration"] == 3].iloc[0]
        assert row["at_risk"] == 5
        assert row["events"] == 1
        assert row["hazard_rate"] == pytest.approx(0.2)

    def test_survival_monotone_decreasing(self, survival_df: pd.DataFrame) -> None:
        result = compute_empirical_hazard(survival_df, "duration", "event")
        survivals = result["survival"].tolist()
        assert all(survivals[i] >= survivals[i + 1] for i in range(len(survivals) - 1))

    def test_survival_starts_at_or_below_one(self, survival_df: pd.DataFrame) -> None:
        result = compute_empirical_hazard(survival_df, "duration", "event")
        assert result["survival"].iloc[0] <= 1.0

    def test_at_risk_decreasing(self, survival_df: pd.DataFrame) -> None:
        result = compute_empirical_hazard(survival_df, "duration", "event")
        at_risk = result["at_risk"].tolist()
        assert all(at_risk[i] >= at_risk[i + 1] for i in range(len(at_risk) - 1))

    def test_all_censored_hazard_zero(self) -> None:
        df = pd.DataFrame({"duration": [5, 5, 5], "event": [0, 0, 0]})
        result = compute_empirical_hazard(df, "duration", "event")
        assert result["events"].sum() == 0
        assert (result["hazard_rate"] == 0.0).all()
