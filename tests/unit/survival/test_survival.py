"""Unit tests for survival/spell builder (URD §29.1, §8.4, §17)."""

from __future__ import annotations

import pandas as pd
import pytest

from data_prep_sdk.config.schemas import SurvivalConfig
from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.survival.spell_builder import build_spell_dataset
from tests.fixtures.sample_data import make_survival_df


# ---------------------------------------------------------------------------
# Config validation
# ---------------------------------------------------------------------------


def test_missing_entity_key_raises():
    df = make_survival_df()
    config = SurvivalConfig(spell_start_col="start_date")
    with pytest.raises(ValueError, match="entity_key"):
        build_spell_dataset(df, config)


def test_missing_spell_start_raises():
    df = make_survival_df()
    config = SurvivalConfig(entity_key="entity_id")
    with pytest.raises(ValueError, match="spell_start_col"):
        build_spell_dataset(df, config)


# ---------------------------------------------------------------------------
# Entity spell summary (default output when not hazard panel)
# ---------------------------------------------------------------------------


def test_entity_spell_summary_output():
    df = make_survival_df()
    config = SurvivalConfig(
        entity_key="entity_id",
        spell_start_col="start_date",
        spell_end_col="end_date",
        event_col="event",
        event_value=1,
        output_mode="entity_spell_summary",
    )
    result = build_spell_dataset(df, config, backend=BackendType.PANDAS)
    assert isinstance(result, pd.DataFrame)
    assert "entity_id" in result.columns
    assert len(result) == len(df)


def test_entity_spell_summary_has_duration():
    df = make_survival_df()
    config = SurvivalConfig(
        entity_key="entity_id",
        spell_start_col="start_date",
        spell_end_col="end_date",
        event_col="event",
        output_mode="entity_spell_summary",
    )
    result = build_spell_dataset(df, config, backend=BackendType.PANDAS)
    assert "duration" in result.columns
    assert (result["duration"] >= 0).all()


def test_entity_spell_summary_event_indicator():
    df = make_survival_df()
    config = SurvivalConfig(
        entity_key="entity_id",
        spell_start_col="start_date",
        spell_end_col="end_date",
        event_col="event",
        event_value=1,
        output_mode="entity_spell_summary",
    )
    result = build_spell_dataset(df, config, backend=BackendType.PANDAS)
    assert "event" in result.columns
    # Two entities have event=1
    assert result["event"].sum() == 2


# ---------------------------------------------------------------------------
# Censoring
# ---------------------------------------------------------------------------


def test_censored_rows_marked():
    df = make_survival_df()
    config = SurvivalConfig(
        entity_key="entity_id",
        spell_start_col="start_date",
        spell_end_col="end_date",
        event_col="event",
        event_value=1,
        censoring_value=0,
        output_mode="entity_spell_summary",
    )
    result = build_spell_dataset(df, config, backend=BackendType.PANDAS)
    # E2 has event=0 -- should be censored
    e2 = result[result["entity_id"] == "E2"]
    assert len(e2) == 1
    assert e2["event"].iloc[0] == 0


# ---------------------------------------------------------------------------
# Discrete-time hazard panel
# ---------------------------------------------------------------------------


def test_discrete_time_hazard_panel_multi_row():
    df = make_survival_df()
    config = SurvivalConfig(
        entity_key="entity_id",
        spell_start_col="start_date",
        spell_end_col="end_date",
        event_col="event",
        event_value=1,
        output_mode="discrete_time_hazard_panel",
        duration_unit="months",
    )
    result = build_spell_dataset(df, config, backend=BackendType.PANDAS)
    assert isinstance(result, pd.DataFrame)
    # Hazard panel must have more rows than input (one per period)
    assert len(result) >= len(df)


def test_hazard_panel_has_period_col():
    df = make_survival_df()
    config = SurvivalConfig(
        entity_key="entity_id",
        spell_start_col="start_date",
        spell_end_col="end_date",
        event_col="event",
        output_mode="discrete_time_hazard_panel",
    )
    result = build_spell_dataset(df, config, backend=BackendType.PANDAS)
    assert "period" in result.columns or "t" in result.columns or "duration" in result.columns
