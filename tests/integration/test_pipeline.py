"""Integration tests for end-to-end pipeline flows."""

from __future__ import annotations

import pytest
import pandas as pd
from pathlib import Path

from tests.fixtures.sample_data import (
    make_accounts_df,
    make_transactions_df,
    make_panel_df,
    make_survival_df,
    make_config_dict,
)
from data_prep_sdk.config.loader import load_config
from data_prep_sdk.contracts.enums import BackendType, AggregationType, CompressionMode, StepType, TraceLevel
from data_prep_sdk.contracts.key_models import GrainContract
from data_prep_sdk.transform.grain_manager import check_grain, enforce_grain
from data_prep_sdk.aggregate.groupby_engine import run_aggregation
from data_prep_sdk.aggregate.compression import compress
from data_prep_sdk.aggregate.reconciliation import reconcile_sum
from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec
from data_prep_sdk.contracts.compression_models import CompressionContract
from data_prep_sdk.survival.spell_builder import build_spell_dataset
from data_prep_sdk.config.schemas import SurvivalConfig, SchemaConfig, ColumnSchemaConfig, ValidationConfig
from data_prep_sdk.versioning.version_compare import compare_versions
from data_prep_sdk.config.schemas import ComparePolicyConfig
from data_prep_sdk import prepare, DataPrepBuilder
from data_prep_sdk.validate.pandera_adapter import validate_with_pandera
from data_prep_sdk.lineage.lineage_tracker import LineageTracker
from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
from data_prep_sdk.contracts.dataset_models import RunManifest


BACKEND = BackendType.PANDAS


@pytest.mark.integration
class TestTransactionToCustomerRollup:
    def test_full_rollup_with_reconciliation(self) -> None:
        transactions = make_transactions_df()
        spec = RollupSpec(
            source_level="transaction",
            target_level="account",
            groupby_keys=["account_id"],
            rules=[
                AggregationRule(
                    source_column="amount",
                    output_column="total_amount",
                    agg_type=AggregationType.SUM,
                ),
                AggregationRule(
                    source_column="amount",
                    output_column="tx_count",
                    agg_type=AggregationType.COUNT,
                ),
            ],
        )
        result, preimage = run_aggregation(transactions, spec, BACKEND)
        # Reconcile using the output column name (amount -> total_amount after agg)
        recon = reconcile_sum(transactions, result, "amount", BACKEND, tolerance=0.01)
        # Verify by manual check: sum before == sum of total_amount after
        assert transactions["amount"].sum() == result["total_amount"].sum()
        assert preimage.source_row_count == len(transactions)
        assert preimage.source_row_count == len(transactions)
        assert len(result) == 3  # 3 unique accounts


@pytest.mark.integration
class TestCompressionPipeline:
    def test_compress_and_weight_sum(self) -> None:
        df = pd.DataFrame({
            "segment": ["A"] * 100 + ["B"] * 50,
            "risk": ["low"] * 150,
            "target": [0] * 120 + [1] * 30,
            "value": [100.0] * 150,
        })
        contract = CompressionContract(
            mode=CompressionMode.FEATURE_STATE,
            groupby_keys=["segment", "risk", "target"],
        )
        compressed, governance = compress(df, contract, BACKEND)
        weight_sum = compressed[contract.weight_column_name].sum()
        assert int(weight_sum) == 150
        assert governance.original_row_count == 150
        assert governance.compression_ratio < 1.0


@pytest.mark.integration
class TestSurvivalPipeline:
    def test_survival_spell_summary(self) -> None:
        df = make_survival_df()
        config = SurvivalConfig(
            entity_key="entity_id",
            spell_start_col="start_date",
            spell_end_col="end_date",
            event_col="event",
            event_value=1,
            duration_unit="months",
            output_mode="entity_spell_summary",
        )
        result = build_spell_dataset(df, config, BACKEND)
        assert "duration" in result.columns
        assert "event_indicator" in result.columns
        assert len(result) == 3


@pytest.mark.integration
class TestVersionCompare:
    def test_no_change_no_flags(self) -> None:
        df = make_accounts_df()
        policy = ComparePolicyConfig(
            materiality_threshold_pct=0.01,
            compare_control_totals=True,
            control_total_columns=["balance"],
        )
        result = compare_versions(df, df.copy(), "v1", "v1_copy", policy, BACKEND)
        assert result.row_count_delta == 0
        assert len(result.materiality_flags) == 0


@pytest.mark.integration
class TestPrepareEndpoint:
    def test_prepare_with_default_config(self) -> None:
        df = make_accounts_df()
        result = prepare(df, load_config())
        assert result.success

    def test_data_prep_builder(self) -> None:
        df = make_accounts_df()
        result = DataPrepBuilder().with_backend("pandas").with_dataframe(df).run()
        assert result.success


@pytest.mark.integration
class TestFullChainPandas:
    """Full pipeline: validate -> aggregate -> compress -> lineage bundle."""

    def _make_transactions(self) -> pd.DataFrame:
        """Create a deterministic transactions dataset with duplicates for compression."""
        rows = []
        accounts = ["A001", "A002", "A003"]
        for account_id in accounts:
            for i in range(10):
                rows.append({
                    "account_id": account_id,
                    "transaction_date": pd.Timestamp("2024-01-01"),
                    "amount": float((i + 1) * 10),
                    "product_code": "LOAN_A",
                })
        return pd.DataFrame(rows)

    def test_full_chain_pandas(self, tmp_path: Path) -> None:
        """Validate -> aggregate -> compress -> lineage bundle, end-to-end."""
        df = self._make_transactions()
        backend = BackendType.PANDAS

        # 1. Validate
        schema_config = SchemaConfig(
            columns=[
                ColumnSchemaConfig(name="account_id", dtype="str", nullable=False),
                ColumnSchemaConfig(name="amount", dtype="float", nullable=False),
            ]
        )
        val_config = ValidationConfig(enabled=True, fail_on_error=False)
        val_result = validate_with_pandera(df, schema_config, val_config, backend, "transactions")
        assert val_result.passed, f"Validation failed: {val_result.failures}"

        # 2. Aggregate (rollup to account level)
        spec = RollupSpec(
            source_level="transaction",
            target_level="account",
            groupby_keys=["account_id"],
            rules=[
                AggregationRule(
                    source_column="amount",
                    output_column="total_amount",
                    agg_type=AggregationType.SUM,
                ),
                AggregationRule(
                    source_column="amount",
                    output_column="txn_count",
                    agg_type=AggregationType.COUNT,
                ),
            ],
        )
        df_agg, preimage = run_aggregation(df, spec, backend)
        assert len(df_agg) == 3  # 3 unique accounts
        assert df_agg["total_amount"].sum() == pytest.approx(df["amount"].sum(), abs=0.01)
        assert preimage.source_row_count == len(df)

        # 3. Compress (remove feature-state duplicates and generate weights)
        contract = CompressionContract(
            mode=CompressionMode.FEATURE_STATE,
            groupby_keys=["account_id"],
        )
        df_compressed, governance = compress(df_agg, contract, backend)
        # All 3 rows are unique after aggregation, so weight_sum == original count
        assert governance.original_row_count == len(df_agg)
        assert df_compressed[contract.weight_column_name].sum() == pytest.approx(len(df_agg), abs=0.01)

        # 4. Build lineage manifest and audit bundle
        cfg = load_config()
        tracker = LineageTracker(run_id=cfg.run.run_id, trace_level=TraceLevel.FULL)
        tracker.log_step(tracker.make_step_log(
            "validate",
            StepType.VALIDATE,
            input_dataset_id="transactions_raw",
            output_dataset_id="transactions_validated",
            parameters={"passed": val_result.passed},
        ))
        tracker.log_step(tracker.make_step_log(
            "aggregate",
            StepType.AGGREGATE,
            input_dataset_id="transactions_validated",
            output_dataset_id="transactions_aggregated",
            row_count_before=len(df),
            row_count_after=len(df_agg),
        ))
        tracker.log_step(tracker.make_step_log(
            "compress",
            StepType.COMPRESS,
            input_dataset_id="transactions_aggregated",
            output_dataset_id="transactions_compressed",
            row_count_before=governance.original_row_count,
            row_count_after=governance.compressed_row_count,
        ))
        manifest = tracker.build_manifest()
        assert len(manifest.step_logs) == 3

        # 5. Write audit bundle and verify artifacts on disk
        bundle = AuditBundle(
            run_manifest=RunManifest(run_id=cfg.run.run_id),
            lineage_manifest=manifest,
            validation_results=[val_result],
            compression_summaries=[governance],
            trace_level=TraceLevel.FULL,
        )
        written = write_audit_bundle(bundle, tmp_path / "audit")
        assert "run_manifest" in written
        assert "lineage_manifest" in written
        assert "validation_summary" in written
        assert "compression_summary" in written
        for artifact_path in written.values():
            assert artifact_path.exists()
            assert artifact_path.stat().st_size > 0

    def test_full_chain_with_builder(self) -> None:
        """DataPrepBuilder.validate().compress().run() executes without error."""
        df = self._make_transactions()
        result = (
            DataPrepBuilder()
            .with_backend("pandas")
            .with_dataframe(df)
            .validate()
            .compress()
            .run()
        )
        assert result.success
