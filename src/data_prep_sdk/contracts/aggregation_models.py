"""Aggregation and roll-up contracts (URD 11.4, 13.2)."""

from __future__ import annotations

from typing import Any

from pydantic import Field

from data_prep_sdk.contracts.common_models import ImmutableModel, _new_id
from data_prep_sdk.contracts.enums import AggregationType


class AggregationRule(ImmutableModel):
    """Single column aggregation specification.

    Attributes:
        rule_id: Stable rule identifier.
        source_column: Column to aggregate.
        output_column: Output column name.
        agg_type: Aggregation function.
        weight_column: Column for weighted aggregation.
        percentile: Percentile value (0-100) for PERCENTILE type.
        expression: Custom SQL/pandas expression for CUSTOM_EXPRESSION type.
        condition: Filter expression for CONDITIONAL type.
        null_handling: How to handle nulls ('ignore', 'zero', 'fail').
    """

    rule_id: str = Field(default_factory=_new_id)
    source_column: str
    output_column: str
    agg_type: AggregationType = AggregationType.SUM
    weight_column: str | None = None
    percentile: float | None = None
    expression: str | None = None
    condition: str | None = None
    null_handling: str = "ignore"


class RollupSpec(ImmutableModel):
    """Configuration for a hierarchy roll-up operation (URD 11.4).

    Attributes:
        spec_id: Stable specification identifier.
        source_level: Source hierarchy level name.
        target_level: Target hierarchy level name.
        groupby_keys: Key columns to group by.
        rules: Column-level aggregation rules.
        passthrough_columns: Columns to carry through unchanged (first value).
        pre_filter: Expression to filter source before aggregation.
        sort_before_groupby: Whether to sort deterministically before groupby.
    """

    spec_id: str = Field(default_factory=_new_id)
    source_level: str
    target_level: str
    groupby_keys: list[str]
    rules: list[AggregationRule]
    passthrough_columns: list[str] = Field(default_factory=list)
    pre_filter: str | None = None
    sort_before_groupby: bool = True


class PreImageRecord(ImmutableModel):
    """Aggregation pre-image metadata for one aggregation step (URD 13.2).

    Attributes:
        step_id: The aggregation step this record belongs to.
        rule_id: The rollup/aggregation rule applied.
        grouping_keys: Columns used for grouping.
        source_row_count: Rows in source before aggregation.
        source_row_ids_ref: URI or fingerprint of source row identifier list.
        applied_filter: Filter expression applied before grouping.
        null_handling_rule: Null handling strategy used.
        weighting_rule: Weighting specification used if any.
        join_source_refs: Dataset IDs of joins involved if any.
    """

    step_id: str
    rule_id: str
    grouping_keys: list[str]
    source_row_count: int
    source_row_ids_ref: str | None = None
    applied_filter: str | None = None
    null_handling_rule: str = "ignore"
    weighting_rule: str | None = None
    join_source_refs: list[str] = Field(default_factory=list)
