"""Unit tests for RerunPlanner (URD §29.1, §35-36)."""

from __future__ import annotations

import pytest

from data_prep_sdk.config.schemas import RerunPolicyConfig
from data_prep_sdk.contracts.enums import RerunMode
from data_prep_sdk.rerun.rerun_planner import RerunPlanner


@pytest.fixture
def default_policy() -> RerunPolicyConfig:
    return RerunPolicyConfig()


@pytest.fixture
def partial_policy() -> RerunPolicyConfig:
    return RerunPolicyConfig(
        enable_partition_rerun=True,
        enable_affected_group_rerun=True,
        force_full_on_rule_change=True,
        force_full_on_join_change=True,
        force_full_on_schema_break=True,
    )


# ---------------------------------------------------------------------------
# Aggregation rerun
# ---------------------------------------------------------------------------


def test_agg_rerun_default_full(default_policy):
    planner = RerunPlanner(default_policy)
    plan = planner.plan_aggregation_rerun("ds-agg")
    assert plan.rerun_mode == RerunMode.FULL


def test_agg_rerun_rule_change_forces_full(partial_policy):
    planner = RerunPlanner(partial_policy)
    plan = planner.plan_aggregation_rerun(
        "ds-agg",
        changed_partitions=[{"month": "2024-01"}],
        rule_changed=True,
    )
    assert plan.rerun_mode == RerunMode.FULL
    assert plan.force_full_reason == "aggregation_rule_changed"
    assert plan.is_safe_partial is False


def test_agg_rerun_join_change_forces_full(partial_policy):
    planner = RerunPlanner(partial_policy)
    plan = planner.plan_aggregation_rerun("ds", join_changed=True)
    assert plan.rerun_mode == RerunMode.FULL
    assert plan.force_full_reason == "join_definition_changed"


def test_agg_rerun_schema_break_forces_full(partial_policy):
    planner = RerunPlanner(partial_policy)
    plan = planner.plan_aggregation_rerun("ds", schema_break=True)
    assert plan.rerun_mode == RerunMode.FULL
    assert plan.force_full_reason == "schema_break"


def test_agg_rerun_partition_mode(partial_policy):
    planner = RerunPlanner(partial_policy)
    plan = planner.plan_aggregation_rerun(
        "ds",
        changed_partitions=[{"month": "2024-01"}, {"month": "2024-02"}],
    )
    assert plan.rerun_mode == RerunMode.PARTITION
    assert plan.is_safe_partial is True
    assert "partitions" in plan.affected_scope


def test_agg_rerun_affected_group_mode(partial_policy):
    planner = RerunPlanner(partial_policy)
    plan = planner.plan_aggregation_rerun(
        "ds",
        changed_keys=["acct-001", "acct-002"],
    )
    assert plan.rerun_mode == RerunMode.AFFECTED_GROUP
    assert "keys" in plan.affected_scope


def test_agg_rerun_target_dataset_id_preserved(default_policy):
    planner = RerunPlanner(default_policy)
    plan = planner.plan_aggregation_rerun("target-ds-999")
    assert plan.target_dataset_id == "target-ds-999"


def test_agg_rerun_reason_captured(default_policy):
    planner = RerunPlanner(default_policy)
    plan = planner.plan_aggregation_rerun("ds", reason="quarterly_refresh")
    assert plan.reason == "quarterly_refresh"


def test_agg_rerun_keys_capped_at_100(partial_policy):
    planner = RerunPlanner(partial_policy)
    big_keys = [f"key-{i}" for i in range(200)]
    plan = planner.plan_aggregation_rerun("ds", changed_keys=big_keys)
    assert len(plan.affected_scope.get("keys", [])) <= 100


# ---------------------------------------------------------------------------
# Compression rerun
# ---------------------------------------------------------------------------


def test_compression_rerun_default_full(default_policy):
    planner = RerunPlanner(default_policy)
    plan = planner.plan_compression_rerun("ds-compress")
    assert plan.rerun_mode == RerunMode.FULL


def test_compression_rerun_grouping_changed_forces_full(default_policy):
    planner = RerunPlanner(default_policy)
    plan = planner.plan_compression_rerun("ds", grouping_cols_changed=True)
    assert plan.rerun_mode == RerunMode.FULL
    assert plan.force_full_reason == "compression_grouping_changed"
    assert plan.is_safe_partial is False


def test_compression_rerun_target_changed_forces_full(default_policy):
    planner = RerunPlanner(default_policy)
    plan = planner.plan_compression_rerun("ds", target_col_changed=True)
    assert plan.force_full_reason == "compression_target_changed"


def test_compression_rerun_feature_transforms_changed(default_policy):
    planner = RerunPlanner(default_policy)
    plan = planner.plan_compression_rerun("ds", feature_transforms_changed=True)
    assert plan.force_full_reason == "compression_feature_transforms_changed"
