"""Unit tests for build_balanced_panel and compute_transition_matrix."""

from __future__ import annotations

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.panel.panel_builder import build_balanced_panel, compute_transition_matrix


@pytest.fixture()
def unbalanced_df() -> pd.DataFrame:
    """Unbalanced panel: A has 3 periods, B has 2."""
    return pd.DataFrame(
        {
            "account_id": ["A", "A", "A", "B", "B"],
            "period": [1, 2, 3, 1, 3],
            "balance": [100.0, 200.0, 300.0, 50.0, 150.0],
        }
    )


@pytest.fixture()
def state_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "account_id": ["A", "A", "A", "B", "B", "B"],
            "period": [1, 2, 3, 1, 2, 3],
            "bucket": ["Current", "DPD30", "DPD60",
                       "Current", "Current", "DPD30"],
        }
    )


class TestBuildBalancedPanel:
    def test_fills_missing_period(self, unbalanced_df: pd.DataFrame) -> None:
        result = build_balanced_panel(unbalanced_df, "account_id", "period")
        # B should now have period=2 (as a NaN row)
        b = result[result["account_id"] == "B"]
        assert set(b["period"]) == {1, 2, 3}

    def test_explicit_period_values(self, unbalanced_df: pd.DataFrame) -> None:
        result = build_balanced_panel(
            unbalanced_df, "account_id", "period", period_values=[1, 2, 3, 4]
        )
        assert result["period"].nunique() == 4

    def test_fill_value_applied(self, unbalanced_df: pd.DataFrame) -> None:
        result = build_balanced_panel(
            unbalanced_df, "account_id", "period", fill_value=0.0
        )
        assert result["balance"].isna().sum() == 0

    def test_no_fill_leaves_nan(self, unbalanced_df: pd.DataFrame) -> None:
        result = build_balanced_panel(unbalanced_df, "account_id", "period")
        b_missing = result[(result["account_id"] == "B") & (result["period"] == 2)]
        assert b_missing["balance"].isna().all()

    def test_row_count(self, unbalanced_df: pd.DataFrame) -> None:
        result = build_balanced_panel(unbalanced_df, "account_id", "period")
        # 2 entities × 3 periods = 6 rows
        assert len(result) == 6

    def test_sorted_output(self, unbalanced_df: pd.DataFrame) -> None:
        result = build_balanced_panel(unbalanced_df, "account_id", "period")
        expected_accounts = sorted(result["account_id"].tolist())
        actual_accounts = result["account_id"].tolist()
        assert actual_accounts == expected_accounts


class TestComputeTransitionMatrix:
    def test_returns_state_from_to_count(self, state_df: pd.DataFrame) -> None:
        result = compute_transition_matrix(state_df, "account_id", "period", "bucket")
        assert "state_from" in result.columns
        assert "state_to" in result.columns
        assert "count" in result.columns

    def test_known_transitions(self, state_df: pd.DataFrame) -> None:
        result = compute_transition_matrix(state_df, "account_id", "period", "bucket")
        # A: Current→DPD30 (period1→2), DPD30→DPD60 (period2→3)
        # B: Current→Current (period1→2), Current→DPD30 (period2→3)
        total_transitions = result["count"].sum()
        assert total_transitions == 4  # 2 per entity × 2 entities

    def test_no_self_transition_when_state_changes(self, state_df: pd.DataFrame) -> None:
        result = compute_transition_matrix(state_df, "account_id", "period", "bucket")
        current_to_current = result[
            (result["state_from"] == "Current") & (result["state_to"] == "Current")
        ]
        assert len(current_to_current) == 1 and current_to_current["count"].iloc[0] == 1

    def test_all_states_represented(self, state_df: pd.DataFrame) -> None:
        result = compute_transition_matrix(state_df, "account_id", "period", "bucket")
        all_states = {"Current", "DPD30", "DPD60"}
        observed_from = set(result["state_from"])
        assert observed_from.issubset(all_states)

    def test_empty_transitions_for_single_period(self) -> None:
        df = pd.DataFrame(
            {"entity": ["A", "B"], "period": [1, 1], "state": ["Good", "Bad"]}
        )
        result = compute_transition_matrix(df, "entity", "period", "state")
        assert len(result) == 0
