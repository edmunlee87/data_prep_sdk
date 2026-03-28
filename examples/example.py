"""Full-featured walkthrough of data-prep-sdk (pandas backend).

Demonstrates: synthetic data, config-driven joins, validation, aggregate, compress,
LineageSession, DatasetCatalog, LineageReproducer, manual LineageTracker + audit bundle,
lineage summary report (build_lineage_summary + JSON artifact),
lineage-driven incremental extension (Phase 4 uses a no-join manifest for replay),
ExtensionEngine, CheckpointStore, RerunPlanner, versioning, compare, transform registry,
panel/survival/timeseries, DataPrepBuilder, MCP validate_dataset.

Run: pip install -e ".[core,validation]"
     python examples/example.py

Artifacts under ./output/example/ (including lineage_summary_phase1.json from Phase 1b).
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

OUTPUT_DIR = Path("output/example")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

from data_prep_sdk._logging import configure_logging

configure_logging(level="INFO", json_logs=False)

from data_prep_sdk.contracts.enums import (
    AggregationType,
    BackendType,
    CompressionMode,
    ExtensionMode,
    StepType,
    WeightType,
)
from data_prep_sdk.contracts.compression_models import CompressionContract


def _section(title: str) -> None:
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")


# Phase 0
_section("Phase 0: Synthetic transactions + product dimension")

RNG = np.random.default_rng(42)
PERIODS = pd.date_range("2023-01-01", periods=12, freq="MS")
accounts = [f"ACC_{i:04d}" for i in range(1, 31)]

rows: list[dict] = []
for aid in accounts:
    for period in PERIODS:
        rows.append(
            {
                "account_id": aid,
                "transaction_date": period,
                "amount": round(float(RNG.normal(400, 150)), 2),
                "product_code": RNG.choice(["P01", "P02"], p=[0.7, 0.3]),
            }
        )

df_raw = pd.DataFrame(rows)
dim_products = pd.DataFrame(
    {
        "product_code": ["P01", "P02"],
        "product_name": ["Standard Loan", "Premium Loan"],
        "risk_tier": [1, 2],
    }
)

transactions_path = (OUTPUT_DIR / "transactions.parquet").resolve()
dim_path = (OUTPUT_DIR / "dim_products.parquet").resolve()

df_raw.to_parquet(transactions_path, index=False)
dim_products.to_parquet(dim_path, index=False)
print(f"Wrote {len(df_raw):,} rows to {transactions_path}")
print(f"Wrote dimension table to {dim_path}")


# Phase 1 ? config-driven join + lineage session
_section("Phase 1: Join (config) + validate + aggregate + compress + LineageSession")

from data_prep_sdk.config.schemas import (
    ColumnSchemaConfig,
    JoinConfig,
    JoinsConfig,
    SchemaConfig,
    ValidationConfig,
)
from data_prep_sdk.ingest.readers import read_dataset
from data_prep_sdk.ingest.schema_standardizer import standardize_column_names
from data_prep_sdk.lineage import (
    build_lineage_summary,
    load_catalog_entries,
    load_manifest_path,
    to_mermaid_flowchart,
    write_summary_json,
)
from data_prep_sdk.lineage.session import LineageSession
from data_prep_sdk.transform.join import apply_joins
from data_prep_sdk.validate.pandera_adapter import validate_with_pandera
from data_prep_sdk.aggregate.groupby_engine import run_aggregation
from data_prep_sdk.aggregate.compression import compress
from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec

run_id_phase1 = "example-phase1"
store_phase1 = OUTPUT_DIR / "catalog_phase1"

schema_cfg = SchemaConfig(
    columns=[
        ColumnSchemaConfig(name="account_id", dtype="str", nullable=False),
        ColumnSchemaConfig(name="transaction_date", dtype="datetime", nullable=False),
        ColumnSchemaConfig(name="amount", dtype="float", nullable=False),
    ]
)
validation_cfg = ValidationConfig(enabled=True, fail_on_error=False)

joins_cfg = JoinsConfig(
    joins=[
        JoinConfig(
            join_id="enrich_product",
            left_dataset="__current__",
            right_dataset=str(dim_path),
            join_type="left",
            on_keys=["product_code"],
            referential_check=True,
            coverage_threshold=0.5,
        )
    ]
)

rollup = RollupSpec(
    source_level="transaction",
    target_level="account_month",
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
    ],
    passthrough_columns=["product_code", "product_name"],
)

contract = CompressionContract(
    mode=CompressionMode.EXACT_DUPLICATE,
    groupby_keys=["account_id", "transaction_date"],
    weight_type=WeightType.FREQ_WEIGHT,
)

with LineageSession(
    run_id=run_id_phase1,
    store_path=store_phase1,
    backend=BackendType.PANDAS,
) as session:
    df = read_dataset(str(transactions_path), backend=BackendType.PANDAS)
    df = standardize_column_names(df, backend=BackendType.PANDAS)
    df = apply_joins(df, joins_cfg, catalog=session.catalog, backend=BackendType.PANDAS)

    val_result = validate_with_pandera(
        df,
        schema_config=schema_cfg,
        validation_config=validation_cfg,
        backend=BackendType.PANDAS,
        dataset_id="transactions_enriched",
    )
    print(f"Validation passed={val_result.passed} failures={val_result.total_failures}")

    df_agg, _pre = run_aggregation(df, rollup, backend=BackendType.PANDAS)
    df_comp, gov = compress(df_agg, contract, backend=BackendType.PANDAS)

    session.catalog.register(
        "example_model_ready",
        df_comp,
        version_id="v-001",
        run_id=run_id_phase1,
        backend=BackendType.PANDAS,
    )

manifest_path_phase1 = store_phase1 / "lineage" / f"lineage_{run_id_phase1}.json"
print(f"Lineage manifest: {manifest_path_phase1}")
print(f"Compressed rows: {gov.compressed_row_count} (from {gov.original_row_count})")


# Phase 1b — merged manifest + catalog lineage summary (JSON artifact)
_section("Phase 1b: Lineage summary (manifest + catalog)")

_manifest = load_manifest_path(manifest_path_phase1)
_catalog_entries = load_catalog_entries(store_phase1)
lineage_report = build_lineage_summary(
    _manifest,
    _catalog_entries,
    manifest_path=manifest_path_phase1,
)
summary_json_path = OUTPUT_DIR / "lineage_summary_phase1.json"
write_summary_json(lineage_report, summary_json_path)
print(f"Lineage summary JSON: {summary_json_path.resolve()}")
print(
    f"Summary: run_id={lineage_report.run.run_id} steps={len(lineage_report.steps)} "
    f"datasets={len(lineage_report.datasets)} edges={len(lineage_report.graph_edges)}"
)
if lineage_report.warnings:
    print(f"Summary warnings ({len(lineage_report.warnings)}): {lineage_report.warnings[:3]}")
_mermaid = to_mermaid_flowchart(lineage_report)
print(f"Mermaid flowchart (first 400 chars):\n{_mermaid[:400]}...\n")

# # Phase 2 - reproducer
_section("Phase 2: LineageReproducer - plan and reproduce")

from data_prep_sdk.lineage.reproducer import LineageReproducer, InsufficientLineageError

reproducer = LineageReproducer.from_manifest_path(manifest_path_phase1)
try:
    plan_summary = reproducer.plan()
    print(
        f"Plan OK: total_steps={plan_summary['total_steps']} "
        f"reproducible={plan_summary['reproducible_steps']}"
    )
except InsufficientLineageError as exc:
    print(f"Plan gaps (fix lineage params): {exc}")
else:
    repro_out = OUTPUT_DIR / "reproduced_phase1"
    repro_out.mkdir(parents=True, exist_ok=True)
    result = reproducer.reproduce(
        backend=BackendType.PANDAS,
        output_dir=str(repro_out),
        fail_fast=False,
    )
    print(
        f"Reproduction overall_status={result.overall_status} "
        f"reproduced={result.reproduced_steps} failed={result.failed_steps}"
    )

# Phase 3 ? manual lineage + audit bundle
_section("Phase 3: Manual LineageTracker + audit bundle")

from data_prep_sdk.config.loader import load_config
from data_prep_sdk.lineage.lineage_tracker import LineageTracker
from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
from data_prep_sdk.contracts.dataset_models import RunManifest
from data_prep_sdk.contracts.enums import TraceLevel

cfg = load_config()
tracker = LineageTracker(run_id="example-manual-001")

tracker.log_step(
    tracker.make_step_log(
        "ingest",
        StepType.INGEST,
        input_dataset_id=None,
        output_dataset_id="transactions_raw",
        parameters={"uri": str(transactions_path), "format": "parquet"},
        row_count_after=len(df_raw),
    )
)
tracker.log_step(
    tracker.make_step_log(
        "aggregate",
        StepType.AGGREGATE,
        input_dataset_id="transactions_raw",
        output_dataset_id="transactions_agg",
        parameters=rollup.model_dump(),
        row_count_before=len(df_raw),
        row_count_after=len(df_agg),
    )
)

manual_manifest = tracker.build_manifest()
audit_dir = OUTPUT_DIR / "audit_manual"
bundle = AuditBundle(
    run_manifest=RunManifest(run_id=tracker.run_id),
    lineage_manifest=manual_manifest,
    validation_results=[val_result],
    compression_summaries=[gov],
    trace_level=TraceLevel.STANDARD,
)
written = write_audit_bundle(bundle, audit_dir)
print(f"Audit bundle components: {list(written.keys())}")


# Phase 4 ? incremental (manifest without JOIN for replay)
_section("Phase 4: Lineage-driven incremental extension (simpler pipeline)")

from data_prep_sdk.config.schemas import ExtensionConfig
from data_prep_sdk.lineage.catalog import DatasetCatalog
from data_prep_sdk.lineage.incremental import LineageIncrementalExtender

run_id_inc = "example-incremental-base"
store_inc = OUTPUT_DIR / "catalog_incremental"
rollup_simple = RollupSpec(
    source_level="transaction",
    target_level="account_month",
    groupby_keys=["account_id", "transaction_date"],
    rules=[
        AggregationRule(
            source_column="amount",
            output_column="total_amount",
            agg_type=AggregationType.SUM,
        ),
    ],
)

with LineageSession(
    run_id=run_id_inc,
    store_path=store_inc,
    backend=BackendType.PANDAS,
) as inc_session:
    df0 = read_dataset(str(transactions_path), backend=BackendType.PANDAS)
    df0 = standardize_column_names(df0, backend=BackendType.PANDAS)
    df_a, _ = run_aggregation(df0, rollup_simple, backend=BackendType.PANDAS)
    df_c, _gov2 = compress(
        df_a,
        CompressionContract(
            mode=CompressionMode.EXACT_DUPLICATE,
            groupby_keys=["account_id", "transaction_date"],
            weight_type=WeightType.FREQ_WEIGHT,
        ),
        backend=BackendType.PANDAS,
    )
    inc_session.catalog.register(
        "mortgages_final",
        df_c,
        version_id="v-base",
        run_id=run_id_inc,
        backend=BackendType.PANDAS,
    )

manifest_inc = store_inc / "lineage" / f"lineage_{run_id_inc}.json"
catalog_inc = DatasetCatalog(store_path=str(store_inc))

new_slice = df_raw.tail(max(5, len(df_raw) // 20)).copy()
extender = LineageIncrementalExtender.from_prior_run(
    manifest_path=manifest_inc,
    catalog=catalog_inc,
    extension_config=ExtensionConfig(mode=ExtensionMode.APPEND_ONLY),
)
inc_result = extender.extend(
    new_data=new_slice,
    dataset_id="mortgages_final",
    backend=BackendType.PANDAS,
)
print(
    f"Incremental extend: prior_rows={inc_result.prior_row_count} "
    f"new_rows={inc_result.new_data_row_count} merged={inc_result.merged_row_count}"
)
print(f"New manifest: {inc_result.new_manifest_path}")


# Phase 5 ? extension engine, checkpoint, rerun planner
_section("Phase 5: ExtensionEngine, CheckpointStore, RerunPlanner")

from data_prep_sdk.extension.extension_engine import ExtensionEngine
from data_prep_sdk.extension.checkpoint_store import CheckpointStore
from data_prep_sdk.contracts.extension_models import CheckpointState
from data_prep_sdk.config.schemas import RerunPolicyConfig
from data_prep_sdk.rerun.rerun_planner import RerunPlanner

ext_engine = ExtensionEngine(
    ExtensionConfig(mode=ExtensionMode.APPEND_ONLY),
    backend=BackendType.PANDAS,
)
batch = df_agg.sample(min(10, len(df_agg)), random_state=0)
extended, journal_entry = ext_engine.extend(df_agg, batch, batch_id="example-batch-001")
print(
    f"ExtensionEngine: {len(df_agg)} + {len(batch)} -> {len(extended)} rows | "
    f"batch={journal_entry.extension_batch_id}"
)

ck_store = CheckpointStore(OUTPUT_DIR / "checkpoints")
state = CheckpointState(
    dataset_id="example_model_ready",
    last_processed_batch_id="example-batch-001",
)
ck_store.save(state)
loaded = ck_store.load("example_model_ready")
print(f"Checkpoint round-trip: batch_id={loaded.last_processed_batch_id if loaded else None}")

planner = RerunPlanner(RerunPolicyConfig())
plan_entry = planner.plan_aggregation_rerun(
    "example_model_ready",
    rule_changed=False,
    join_changed=False,
    reason="demo",
)
print(f"RerunPlanner mode={plan_entry.rerun_mode} safe_partial={plan_entry.is_safe_partial}")

# Phase 6 ? versioning
_section("Phase 6: Version engines + compare_versions")

from data_prep_sdk.versioning.version_engine_base import NullVersionEngine, ManualSnapshotEngine
from data_prep_sdk.versioning.version_compare import compare_versions
from data_prep_sdk.config.schemas import ComparePolicyConfig

null_eng = NullVersionEngine()
v0 = null_eng.create_version("demo_ds", "Demo Dataset")
print(f"NullVersionEngine dataset_version_id={v0.dataset_version_id}")

snap_eng = ManualSnapshotEngine(store_path=str(OUTPUT_DIR / "version_store"))
v1 = snap_eng.create_version("mortgages_agg", "Agg", run_id="run-a")
v2 = snap_eng.create_version(
    "mortgages_agg",
    "Agg",
    parent_version_ids=[v1.dataset_version_id],
    run_id="run-b",
)

cmp = compare_versions(
    df_base=df_agg,
    df_compare=df_agg,
    base_version_id=v1.dataset_version_id,
    compare_version_id=v2.dataset_version_id,
    policy=ComparePolicyConfig(),
    backend=BackendType.PANDAS,
)
print(f"compare_versions row_count_delta={cmp.row_count_delta} schema_delta={cmp.schema_delta}")


# Phase 7 ? registry + panel / survival / timeseries
_section("Phase 7: Transform registry + domain helpers")

from data_prep_sdk.transform.registry import list_transforms, describe_transform
from data_prep_sdk.panel.panel_builder import build_panel
from data_prep_sdk.config.schemas import PanelConfig, TimeSeriesConfig
from data_prep_sdk.survival.spell_builder import build_spell_dataset
from data_prep_sdk.config.schemas import SurvivalConfig
from data_prep_sdk.timeseries.ts_features import build_timeseries_features

print(f"Registered transform groups: {list(list_transforms().keys())[:5]} ...")
_m = describe_transform("add_lag")
print("add_lag", _m.get("signature"), str(_m.get("description", ""))[:120])

panel_cfg = PanelConfig(
    entity_keys=["account_id"],
    period_column="transaction_date",
    origination_date_col="transaction_date",
    generate_months_on_book=False,
)
panel_df = build_panel(df, panel_cfg, backend=BackendType.PANDAS)
print(f"build_panel rows={len(panel_df)}")

surv_cfg = SurvivalConfig(
    entity_key="account_id",
    spell_start_col="transaction_date",
    event_col="product_code",
    event_value="P01",
    duration_unit="months",
    output_mode="entity_spell_summary",
)
spell_df = build_spell_dataset(df.head(200), surv_cfg, backend=BackendType.PANDAS)
print(f"build_spell_dataset rows={len(spell_df)}")

ts_cfg = TimeSeriesConfig(
    index_col="transaction_date",
    lag_periods=[1],
    rolling_windows=[3],
    feature_cols=["total_amount"],
)
ts_df = build_timeseries_features(
    df_agg,
    config=ts_cfg,
    entity_key="account_id",
    backend=BackendType.PANDAS,
)
print(f"build_timeseries_features extra cols sample: {list(ts_df.columns)[-5:]}")

# Phase 8 ? fluent builder
_section("Phase 8: DataPrepBuilder")

from data_prep_sdk import DataPrepBuilder

builder_result = (
    DataPrepBuilder(config=cfg)
    .with_backend("pandas")
    .with_dataframe(df_raw)
    .validate()
    .run()
)
print(f"DataPrepBuilder success={builder_result.success} code={builder_result.status_code}")

# Phase 9 ? MCP-style validation
_section("Phase 9: MCP-style validate_dataset (URI)")

from data_prep_sdk.api.mcp_wrappers import ValidateRequest, validate_dataset

val_uri = str((OUTPUT_DIR / "mcp_validate_target.parquet").resolve())
df_agg.to_parquet(val_uri, index=False)
resp = validate_dataset(
    ValidateRequest(uri=val_uri, config_path=None, backend=BackendType.PANDAS)
)
print(f"validate_dataset status={resp.status}")

print(f"\nDone. Artifacts under: {OUTPUT_DIR.resolve()}\n")

