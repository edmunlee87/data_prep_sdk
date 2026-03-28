"""Transform package — re-exports all public transformation functions."""

from data_prep_sdk.transform.reshape import (
    array_collapse,
    array_explode,
    event_to_panel,
    event_to_snapshot,
    long_to_wide,
    panel_to_survival,
    reshape,
    snapshot_to_panel,
    wide_to_long,
)
from data_prep_sdk.transform.grain_manager import check_grain, enforce_grain
from data_prep_sdk.transform.temporal import (
    add_date_features,
    add_ewm,
    add_lag,
    add_months_on_book,
    add_period_over_period,
    add_rolling,
    clip_outliers,
    fill_missing,
)
from data_prep_sdk.transform.cumulative import add_cumulative, add_expanding_stats
from data_prep_sdk.transform.subsegment import assign_static_columns, assign_subsegment
from data_prep_sdk.transform.registry import describe_transform, list_transforms
from data_prep_sdk.transform.join import apply_joins, run_join

__all__ = [
    # reshape
    "array_collapse",
    "array_explode",
    "event_to_panel",
    "event_to_snapshot",
    "long_to_wide",
    "panel_to_survival",
    "reshape",
    "snapshot_to_panel",
    "wide_to_long",
    # grain
    "check_grain",
    "enforce_grain",
    # temporal
    "add_date_features",
    "add_ewm",
    "add_lag",
    "add_months_on_book",
    "add_period_over_period",
    "add_rolling",
    "clip_outliers",
    "fill_missing",
    # cumulative
    "add_cumulative",
    "add_expanding_stats",
    # subsegment
    "assign_static_columns",
    "assign_subsegment",
    # registry
    "describe_transform",
    "list_transforms",
    # join
    "apply_joins",
    "run_join",
]
