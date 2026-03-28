"""Unit tests for aggregation and compression."""

from __future__ import annotations

import pytest
import pandas as pd

from data_prep_sdk.aggregate.groupby_engine import run_aggregation
from data_prep_sdk.aggregate.reconciliation import reconcile_sum, reconcile_row_count
from data_prep_sdk.aggregate.compression import compress
from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec
from data_prep_sdk.contracts.compression_models import CompressionContract
from data_prep_sdk.contracts.enums import AggregationType, BackendType, CompressionMode


BACKEND = BackendType.PANDAS


@pytest.fixture
def transactions() -> pd.DataFrame:
    return pd.DataFrame({
        "customer_id": ["C1", "C1", "C2", "C2", "C3"],
        "account_id": ["A1", "A2", "A3", "A4", "A5"],
        "balance": [100.0, 200.0, 150.0, 50.0, 300.0],
        "count": [1, 1, 1, 1, 1],
    })


class TestRunAggregation:
    def test_sum_aggregation(self, transactions: pd.DataFrame) -> None:
        spec = RollupSpec(
            source_level="account",
            target_level="customer",
            groupby_keys=["customer_id"],
            rules=[
                AggregationRule(
                    source_column="balance",
                    output_column="total_balance",
                    agg_type=AggregationType.SUM,
                ),
            ],
        )
        result, preimage = run_aggregation(transactions, spec, BACKEND)
        assert len(result) == 3
        c1_balance = result[result["customer_id"] == "C1"]["total_balance"].iloc[0]
        assert c1_balance == 300.0

    def test_count_aggregation(self, transactions: pd.DataFrame) -> None:
        spec = RollupSpec(
            source_level="account",
            target_level="customer",
            groupby_keys=["customer_id"],
            rules=[
                AggregationRule(
                    source_column="account_id",
                    output_column="account_count",
                    agg_type=AggregationType.COUNT,
                ),
            ],
        )
        result, _ = run_aggregation(transactions, spec, BACKEND)
        c1_count = result[result["customer_id"] == "C1"]["account_count"].iloc[0]
        assert c1_count == 2

    def test_preimage_captures_source_row_count(self, transactions: pd.DataFrame) -> None:
        spec = RollupSpec(
            source_level="account",
            target_level="customer",
            groupby_keys=["customer_id"],
            rules=[
                AggregationRule(source_column="balance", output_column="total_balance"),
            ],
        )
        _, preimage = run_aggregation(transactions, spec, BACKEND)
        assert preimage.source_row_count == 5

    def test_pre_filter_applied(self, transactions: pd.DataFrame) -> None:
        spec = RollupSpec(
            source_level="account",
            target_level="customer",
            groupby_keys=["customer_id"],
            rules=[
                AggregationRule(source_column="balance", output_column="total_balance"),
            ],
            pre_filter="balance > 100",
        )
        result, _ = run_aggregation(transactions, spec, BACKEND)
        assert len(result) <= 3


class TestReconciliation:
    def test_reconcile_sum_passes(self, transactions: pd.DataFrame) -> None:
        spec = RollupSpec(
            source_level="account",
            target_level="customer",
            groupby_keys=["customer_id"],
            rules=[
                AggregationRule(source_column="balance", output_column="balance"),
            ],
        )
        result, _ = run_aggregation(transactions, spec, BACKEND)
        recon = reconcile_sum(transactions, result, "balance", BACKEND, tolerance=0.01)
        assert recon.passed

    def test_reconcile_row_count(self, transactions: pd.DataFrame) -> None:
        result = transactions.head(3)
        recon = reconcile_row_count(transactions, result, BACKEND)
        assert recon.before_value == 5
        assert recon.after_value == 3


class TestCompression:
    def test_exact_duplicate_compression(self) -> None:
        df = pd.DataFrame({
            "feature_a": [1, 1, 2, 2, 2],
            "feature_b": ["x", "x", "y", "y", "y"],
            "target": [0, 0, 1, 1, 1],
        })
        contract = CompressionContract(mode=CompressionMode.EXACT_DUPLICATE)
        result, governance = compress(df, contract, BACKEND)
        assert len(result) < len(df)
        assert governance.original_row_count == 5
        assert governance.compressed_row_count < 5
        assert 0.0 < governance.compression_ratio <= 1.0

    def test_feature_state_compression(self) -> None:
        df = pd.DataFrame({
            "segment": ["A", "A", "B", "B"],
            "risk_band": ["low", "low", "high", "high"],
            "target": [0, 0, 1, 1],
            "balance": [100.0, 200.0, 300.0, 400.0],
        })
        contract = CompressionContract(
            mode=CompressionMode.FEATURE_STATE,
            groupby_keys=["segment", "risk_band"],
            target_column="target",
        )
        result, governance = compress(df, contract, BACKEND)
        assert governance.compression_ratio <= 1.0

    def test_compression_ratio_constraint(self) -> None:
        from data_prep_sdk.contracts.compression_models import CompressionGovernanceOutput
        with pytest.raises(Exception):
            CompressionGovernanceOutput(
                contract_id="x",
                original_row_count=10,
                compressed_row_count=5,
                compression_ratio=1.5,  # invalid
                grouping_keys_used=[],
                agg_logic_summary="",
                weight_definition="",
                reconciliation_status="passed",
            )
