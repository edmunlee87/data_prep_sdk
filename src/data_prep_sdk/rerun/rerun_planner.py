"""Rerunnable aggregation and compression planner (URD 35, 36)."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.contracts.enums import CompressionRerunMode, RerunMode
from data_prep_sdk.contracts.extension_models import RerunPlanEntry
from data_prep_sdk.config.schemas import RerunPolicyConfig

logger = structlog.get_logger(__name__)


class RerunPlanner:
    """Plans and validates rerun scope for aggregations and compressions (URD 35.2-35.4).

    Safety controls:
    - Force full recomputation when rules or joins changed.
    - Partial rerun only when affected-scope detection confirms safety.

    Attributes:
        policy: Rerun policy configuration.
    """

    def __init__(self, policy: RerunPolicyConfig) -> None:
        """Initialise planner.

        Args:
            policy: Configured rerun policy.
        """
        self.policy = policy

    def plan_aggregation_rerun(
        self,
        target_dataset_id: str,
        changed_partitions: list[dict[str, Any]] | None = None,
        changed_keys: list[Any] | None = None,
        rule_changed: bool = False,
        join_changed: bool = False,
        schema_break: bool = False,
        reason: str = "",
    ) -> RerunPlanEntry:
        """Plan an aggregation rerun, selecting the appropriate mode.

        Safety controls: if rule_changed, join_changed, or schema_break,
        force full recomputation regardless of other flags.

        Args:
            target_dataset_id: Dataset to recompute.
            changed_partitions: List of changed partition dicts.
            changed_keys: List of changed key values.
            rule_changed: Whether aggregation rules changed.
            join_changed: Whether join definitions changed.
            schema_break: Whether schema changed incompatibly.
            reason: Human-readable reason.

        Returns:
            RerunPlanEntry with appropriate mode and safety flags.

        Example:
            >>> plan = planner.plan_aggregation_rerun(
            ...     "accounts_agg", rule_changed=True
            ... )
            >>> assert plan.rerun_mode == RerunMode.FULL
        """
        force_full_reason: str | None = None

        if rule_changed and self.policy.force_full_on_rule_change:
            force_full_reason = "aggregation_rule_changed"
        elif join_changed and self.policy.force_full_on_join_change:
            force_full_reason = "join_definition_changed"
        elif schema_break and self.policy.force_full_on_schema_break:
            force_full_reason = "schema_break"

        if force_full_reason:
            mode = RerunMode.FULL
            is_safe_partial = False
            logger.warning(
                "rerun_forced_full",
                target_dataset_id=target_dataset_id,
                reason=force_full_reason,
            )
        elif changed_partitions and self.policy.enable_partition_rerun:
            mode = RerunMode.PARTITION
            is_safe_partial = True
        elif changed_keys and self.policy.enable_affected_group_rerun:
            mode = RerunMode.AFFECTED_GROUP
            is_safe_partial = True
        else:
            mode = self.policy.default_mode
            is_safe_partial = mode != RerunMode.FULL

        affected_scope: dict[str, Any] = {}
        if changed_partitions:
            affected_scope["partitions"] = changed_partitions
        if changed_keys:
            affected_scope["keys"] = changed_keys[:100]  # cap for manifest

        return RerunPlanEntry(
            target_dataset_id=target_dataset_id,
            rerun_mode=mode,
            affected_scope=affected_scope,
            reason=reason or force_full_reason or "scheduled_rerun",
            is_safe_partial=is_safe_partial,
            force_full_reason=force_full_reason,
        )

    def plan_compression_rerun(
        self,
        target_dataset_id: str,
        grouping_cols_changed: bool = False,
        target_col_changed: bool = False,
        feature_transforms_changed: bool = False,
        reason: str = "",
    ) -> RerunPlanEntry:
        """Plan a compression rerun.

        Args:
            target_dataset_id: Dataset to recompress.
            grouping_cols_changed: Whether compression grouping changed.
            target_col_changed: Whether target column derivation changed.
            feature_transforms_changed: Whether feature transforms changed.
            reason: Human-readable reason.

        Returns:
            RerunPlanEntry for the compression rerun.
        """
        force_full_reason: str | None = None

        if grouping_cols_changed:
            force_full_reason = "compression_grouping_changed"
        elif target_col_changed:
            force_full_reason = "compression_target_changed"
        elif feature_transforms_changed:
            force_full_reason = "compression_feature_transforms_changed"

        if force_full_reason:
            mode = RerunMode.FULL
            is_safe_partial = False
        else:
            mode = RerunMode.AFFECTED_GROUP if self.policy.enable_affected_group_rerun else RerunMode.FULL
            is_safe_partial = mode != RerunMode.FULL

        return RerunPlanEntry(
            target_dataset_id=target_dataset_id,
            rerun_mode=mode,
            reason=reason or force_full_reason or "scheduled_compression_rerun",
            is_safe_partial=is_safe_partial,
            force_full_reason=force_full_reason,
        )
