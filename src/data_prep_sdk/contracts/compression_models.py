"""Compression contracts (URD 12)."""

from __future__ import annotations

from typing import Any

from pydantic import Field, field_validator

from data_prep_sdk.contracts.common_models import ImmutableModel, _new_id
from data_prep_sdk.contracts.enums import CompressionMode, WeightType


class CompressionContract(ImmutableModel):
    """Full compression specification for one compression run (URD 12).

    Attributes:
        contract_id: Stable identifier.
        mode: Compression mode.
        groupby_keys: Columns to group on.
        target_column: Target variable column name.
        weight_type: Whether to emit sample_weight or freq_weight.
        weight_column_name: Name of the output weight column.
        source_row_count_col: Output column for source row count per group.
        rule_id_col: Output column recording this contract_id.
        lineage_ref_col: Output column for lineage reference.
        recon_metadata_col: Output column for reconciliation metadata.
        downstream_compatibility: Compatibility notes for downstream learners.
        allow_approximate: Whether approximate (lossy) compression is allowed.
    """

    contract_id: str = Field(default_factory=_new_id)
    mode: CompressionMode = CompressionMode.EXACT_DUPLICATE
    groupby_keys: list[str] = Field(default_factory=list)
    target_column: str | None = None
    weight_type: WeightType = WeightType.FREQ_WEIGHT
    weight_column_name: str = "weight"
    source_row_count_col: str = "source_row_count"
    rule_id_col: str = "compression_rule_id"
    lineage_ref_col: str = "compression_lineage_ref"
    recon_metadata_col: str = "recon_metadata"
    downstream_compatibility: list[str] = Field(
        default_factory=lambda: [
            "scikit-learn: sample_weight parameter in fit()",
            "statsmodels GLM: freq_weights or var_weights constructor argument",
            "Spark ML: weightCol parameter in estimator",
        ]
    )
    allow_approximate: bool = False


class CompressionGovernanceOutput(ImmutableModel):
    """Governance metadata emitted after each compression run (URD 12.5).

    Attributes:
        contract_id: Compression contract that was applied.
        original_row_count: Rows before compression.
        compressed_row_count: Rows after compression.
        compression_ratio: compressed / original.
        grouping_keys_used: Actual keys used for grouping.
        agg_logic_summary: Summary of aggregation logic applied.
        weight_definition: Description of how weight was computed.
        reconciliation_status: 'passed', 'failed', or 'warning'.
        reconciliation_delta: Numeric delta of control totals.
        warning_flags: Equivalence warnings if any.
        lineage_ref: Pre-image lineage reference URI.
    """

    contract_id: str
    original_row_count: int
    compressed_row_count: int
    compression_ratio: float
    grouping_keys_used: list[str]
    agg_logic_summary: str
    weight_definition: str
    reconciliation_status: str
    reconciliation_delta: float | None = None
    warning_flags: list[str] = Field(default_factory=list)
    lineage_ref: str | None = None

    @field_validator("compression_ratio")
    @classmethod
    def _ratio_must_be_lte_one(cls, v: float) -> float:
        if v < 0.0 or v > 1.0:
            raise ValueError(
                f"compression_ratio must be between 0 and 1, got {v}. "
                "Ensure compressed_row_count <= original_row_count."
            )
        return v
