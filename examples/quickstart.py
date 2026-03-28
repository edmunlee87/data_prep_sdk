"""End-to-end quickstart for data-prep-sdk (pandas backend, no Spark required).

Demonstrates the complete pipeline:
  1. Build a synthetic transactions DataFrame
  2. Validate schema and data quality
  3. Aggregate (rollup) to account-period level
  4. Compress duplicates for model-ready output
  5. Emit a lineage + audit bundle

Run:
    pip install -e ".[core,validation]"
    python examples/quickstart.py

Output artifacts are written to ./output/quickstart/.
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

# ---------------------------------------------------------------------------
# 0. Setup output directory and configure SDK logging
# ---------------------------------------------------------------------------
OUTPUT_DIR = Path("output/quickstart")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

from data_prep_sdk._logging import configure_logging

configure_logging(level="INFO", json_logs=False)

# ---------------------------------------------------------------------------
# 1. Build synthetic data
# ---------------------------------------------------------------------------
print("\n[1] Generating synthetic transactions dataset ...")

import numpy as np

rng_dates = pd.date_range("2024-01-01", periods=12, freq="MS")
gen = np.random.default_rng(seed=42)
records = []
for account_id in [f"ACC_{i:04d}" for i in range(1, 51)]:
    for period in rng_dates:
        records.append({
            "account_id": account_id,
            "transaction_date": period,
            "amount": round(float(gen.normal(500, 200)), 2),
            "product_code": "LOAN_A",
        })

df = pd.DataFrame(records)
print(f"    Rows: {len(df):,}  |  Columns: {list(df.columns)}")

# ---------------------------------------------------------------------------
# 2. Load config (minimal pipeline.yaml from examples/)
# ---------------------------------------------------------------------------
print("\n[2] Loading pipeline config ...")

from data_prep_sdk.config.loader import load_config, SDKConfig

# Build config programmatically (no YAML file required for this quickstart)
cfg: SDKConfig = load_config()  # loads coded defaults
print(f"    run_id: {cfg.run.run_id}")

# ---------------------------------------------------------------------------
# 3. Validate schema and data quality with pandera
# ---------------------------------------------------------------------------
print("\n[3] Validating dataset ...")

from data_prep_sdk.config.schemas import SchemaConfig, ColumnSchemaConfig, ValidationConfig
from data_prep_sdk.validate.pandera_adapter import validate_with_pandera
from data_prep_sdk.contracts.enums import BackendType

schema_config = SchemaConfig(
    columns=[
        ColumnSchemaConfig(name="account_id", dtype="str", nullable=False),
        ColumnSchemaConfig(name="transaction_date", dtype="datetime", nullable=False),
        ColumnSchemaConfig(name="amount", dtype="float", nullable=False),
    ]
)
validation_config = ValidationConfig(enabled=True, fail_on_error=False)

val_result = validate_with_pandera(
    df,
    schema_config=schema_config,
    validation_config=validation_config,
    backend=BackendType.PANDAS,
    dataset_id="transactions_raw",
)
print(f"    Passed: {val_result.passed}  |  Failures: {val_result.total_failures}")

# ---------------------------------------------------------------------------
# 4. Aggregate (rollup) to account level
# ---------------------------------------------------------------------------
print("\n[4] Aggregating transactions to account level ...")

from data_prep_sdk.aggregate.groupby_engine import run_aggregation
from data_prep_sdk.contracts.aggregation_models import RollupSpec, AggregationRule

from data_prep_sdk.contracts.enums import AggregationType

rollup_spec = RollupSpec(
    source_level="transaction",
    target_level="account_period",
    groupby_keys=["account_id", "transaction_date"],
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
        AggregationRule(
            source_column="amount",
            output_column="avg_amount",
            agg_type=AggregationType.MEAN,
        ),
    ],
    passthrough_columns=["product_code"],
)

df_agg, agg_status = run_aggregation(df, rollup_spec, backend=BackendType.PANDAS)
print(f"    Raw rows: {len(df):,}  ->  Aggregated rows: {len(df_agg):,}")
print(f"    Columns: {list(df_agg.columns)}")

# Reconcile: total_amount sum must match original amount sum
orig_sum = df["amount"].sum()
agg_sum = df_agg["total_amount"].sum()
assert abs(orig_sum - agg_sum) < 0.01, (
    f"Reconciliation failed: orig={orig_sum:.2f} agg={agg_sum:.2f}"
)
print(f"    Reconciliation OK: total_amount sum = {agg_sum:,.2f}")

# ---------------------------------------------------------------------------
# 5. Compress (deduplicate exact duplicates for model-ready dataset)
# ---------------------------------------------------------------------------
print("\n[5] Compressing dataset ...")

from data_prep_sdk.aggregate.compression import compress
from data_prep_sdk.contracts.compression_models import CompressionContract
from data_prep_sdk.contracts.enums import CompressionMode, WeightType

contract = CompressionContract(
    mode=CompressionMode.EXACT_DUPLICATE,
    groupby_keys=["account_id", "transaction_date"],
    weight_type=WeightType.FREQ_WEIGHT,
)
df_compressed, governance = compress(df_agg, contract, backend=BackendType.PANDAS)
print(f"    Aggregated rows: {governance.original_row_count:,}  "
      f"->  Compressed rows: {governance.compressed_row_count:,}")
print(f"    Compression ratio: {governance.compression_ratio:.4f}")

# ---------------------------------------------------------------------------
# 6. Track lineage and emit audit bundle
# ---------------------------------------------------------------------------
print("\n[6] Recording lineage ...")

from data_prep_sdk.lineage.lineage_tracker import LineageTracker
from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
from data_prep_sdk.contracts.enums import TraceLevel, StepType

tracker = LineageTracker(run_id=cfg.run.run_id)

tracker.log_step(tracker.make_step_log(
    "validate",
    StepType.VALIDATE,
    input_dataset_id="transactions_raw",
    output_dataset_id="transactions_validated",
    parameters={"engine": "pandera", "passed": val_result.passed},
))
tracker.log_step(tracker.make_step_log(
    "aggregate",
    StepType.AGGREGATE,
    input_dataset_id="transactions_validated",
    output_dataset_id="transactions_aggregated",
    parameters={"groupby_keys": rollup_spec.groupby_keys},
    row_count_before=len(df),
    row_count_after=len(df_agg),
))
tracker.log_step(tracker.make_step_log(
    "compress",
    StepType.COMPRESS,
    input_dataset_id="transactions_aggregated",
    output_dataset_id="transactions_compressed",
    parameters={"mode": contract.mode.value},
    row_count_before=governance.original_row_count,
    row_count_after=governance.compressed_row_count,
))

manifest = tracker.build_manifest()
print(f"    Steps logged: {len(manifest.step_logs)}")

from data_prep_sdk.contracts.dataset_models import RunManifest

run_manifest = RunManifest(run_id=cfg.run.run_id)
bundle = AuditBundle(
    run_manifest=run_manifest,
    lineage_manifest=manifest,
    validation_results=[val_result],
    compression_summaries=[governance],
    trace_level=TraceLevel.STANDARD,
)
written = write_audit_bundle(bundle, OUTPUT_DIR / "audit")
print(f"    Audit artifacts written: {list(written.keys())}")

# ---------------------------------------------------------------------------
# 7. Write compressed dataset to parquet
# ---------------------------------------------------------------------------
print("\n[7] Writing output ...")

from data_prep_sdk.ingest.writers import write_dataset
from data_prep_sdk.contracts.enums import StorageFormat

out_path = OUTPUT_DIR / "transactions_model_ready"
write_dataset(
    df_compressed,
    str(out_path),
    backend=BackendType.PANDAS,
    format=StorageFormat.PARQUET,
)
print(f"    Parquet written to: {out_path}.parquet")

# ---------------------------------------------------------------------------
# 8. (Optional) Fluent builder style -- same result as above
# ---------------------------------------------------------------------------
print("\n[8] Fluent DataPrepBuilder example ...")

from data_prep_sdk import DataPrepBuilder

result = (
    DataPrepBuilder(config=cfg)
    .with_backend("pandas")
    .with_dataframe(df)
    .validate()
    .run()
)
print(f"    Builder run result: success={result.success}  status={result.status_code.value}")

# ---------------------------------------------------------------------------
# Done
# ---------------------------------------------------------------------------
print(f"\nQuickstart complete. Output at: {OUTPUT_DIR.resolve()}\n")
