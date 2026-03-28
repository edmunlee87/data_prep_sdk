---
name: Data Prep SDK Build Plan
overview: Build a regulatory-grade, reuse-first Data Prep SDK with dual pandas/PySpark backends, config-first contracts, deterministic artifacts, deep lineage, incremental extension, rerunnable aggregation/compression, data version control, and MCP-ready interfaces -- covering all 56 URD sections.
todos:
  - id: p0-scaffold
    content: "Phase 0: Project skeleton -- pyproject.toml with extras, src layout, strict mypy/ruff/pytest, structured logger, deterministic CI baseline"
    status: completed
  - id: p0-contracts
    content: "Phase 0: All typed contracts -- enums, grain/hierarchy/key/dataset/aggregation/compression/lineage/execution/response/version models (Pydantic v2)"
    status: completed
  - id: p0-config
    content: "Phase 0: Config system -- PydanticSettings loader, YAML/env/CLI merge, override audit log, defaults registry, redaction policy, all 20+ config sections from URD 26-27+38+53"
    status: completed
  - id: p1-backend
    content: "Phase 1: Backend protocol + pandas/Spark adapters with explicit capability matrix, type-coercion guards, Arrow bridge helpers"
    status: completed
  - id: p1-ingest
    content: "Phase 1: Ingestion -- readers (DataFrame/parquet/csv/Arrow dataset/S3), writers, schema standardizer, metadata capture (URD 11.1)"
    status: completed
  - id: p1-grain-reshape
    content: "Phase 1: Grain management + reshaping primitives (wide-to-long, event-to-panel, panel-to-survival, array explode/collapse) with backend parity"
    status: completed
  - id: p1-aggregation
    content: "Phase 1: Aggregation + hierarchy rollups with pre-image capture, reconciliation hooks, subsegment/temporal-regime propagation"
    status: completed
  - id: p1-validation
    content: "Phase 1: Pandera + GE dual adapter under unified ValidationResult model; schema/grain/time/referential/reconciliation checks"
    status: completed
  - id: p2-compression
    content: "Phase 2: Compression engine -- 5 modes, compression keys taxonomy, weight-column governance, downstream compatibility metadata"
    status: completed
  - id: p2-survival-ts
    content: "Phase 2: Survival/spell builder + time-series features; lifelines/PyDTS/tsfresh/sktime optional adapters; temporal features (lag/lead/rolling/expanding/MOB/AOB)"
    status: completed
  - id: p2-lineage-deep
    content: "Phase 2: Deep lineage -- mandatory lineage entities, column-level derivation metadata, OpenLineage Spark alignment, SDK-native regulatory lineage layer, lineage outputs"
    status: completed
  - id: p2-audit-bundle
    content: "Phase 2: Audit bundle writer -- manifests, fingerprints, schema snapshots, partition summaries, trace levels (minimal/standard/full/regulatory_critical)"
    status: completed
  - id: p3-extension
    content: "Phase 3: Data extension subsystem -- 10 extension modes, extension-aware contracts, watermarks/checkpoints, extension journal, idempotency, late-arrival/restatement policies"
    status: completed
  - id: p3-rerunnable-agg
    content: "Phase 3: Rerunnable aggregation -- 7 rerun modes, affected-scope detection, dependency graph, incremental aggregation strategy, versioned aggregates, safety controls"
    status: completed
  - id: p3-rerunnable-compress
    content: "Phase 3: Rerunnable compression -- 6 rerun modes, incremental compression strategy, compression dependency tracking, safety controls, delta audit outputs"
    status: completed
  - id: p3-incremental-tables
    content: "Phase 3: Incremental table format adapters (Delta Lake, Hudi, Iceberg) -- reuse-first, merge/upsert/CDC, partition replacement"
    status: completed
  - id: p4-version-control
    content: "Phase 4: Data version control -- version metadata contracts, version engine abstraction (DVC/lakeFS/Delta/Hudi/Iceberg/Dolt), version reference normalization"
    status: completed
  - id: p4-version-lineage
    content: "Phase 4: Version-aware lineage, pre-image, extension lineage, rerun lineage -- all lineage binds to dataset version refs"
    status: completed
  - id: p4-snapshot-release
    content: "Phase 4: Snapshot/tagging/release bundles, time-travel reproduction, as-of replay, immutable production refs"
    status: completed
  - id: p4-version-compare
    content: "Phase 4: Version compare engine -- schema diff, row/partition/metric delta, regulatory compare use cases, materiality flags"
    status: completed
  - id: p5-interfaces
    content: "Phase 5: Python SDK fluent API + CLI + FastAPI surface + 13 MCP-candidate wrappers with tool-ready I/O schemas"
    status: completed
  - id: p5-dx-ergonomics
    content: "Phase 5: Developer experience -- sensible defaults, progressive disclosure, clear error messages, import shortcuts, notebook-friendly repr"
    status: completed
  - id: p6-qa-hardening
    content: "Phase 6: Full test suite -- unit/integration/failure-mode/backend-parity/determinism/reconciliation/extension-rerun/version-compare tests + perf benchmarks"
    status: completed
  - id: p6-security-ops
    content: "Phase 6: Security (air-gapped enterprise), observability (structured metrics), plugin registry freeze, release-candidate gate"
    status: completed
isProject: false
---

# Data Prep SDK -- Comprehensive Implementation Plan

## Coverage Statement

This plan covers **all 56 URD sections** including the base URD (1-32), the data lineage / extension / rerunnable addendum (33-41), and the data version control addendum (42-56). Every acceptance criterion from URD 29-30, 40, and 55 is mapped to at least one phase and todo.

## Scope Locked

- Dual `pandas` + `pyspark` backend parity from day 1 (URD 4.3).
- `pandera` + `great_expectations` in v1 via pluggable adapters (URD 9.2, 15.6).
- Reuse-first: build only the thin institutional control layer (URD 6.2, 10.1-10.13).
- Incremental extension, rerunnable aggregation/compression, and data version control are in-scope (URD 33-56).

## Source Baseline

- [reference/URD_V1.0.txt](reference/URD_V1.0.txt) -- full 56-section URD including addenda.

---

## 1. Architecture Overview

```mermaid
flowchart TB
  subgraph userFacing [User-Facing Interfaces]
    pySDK[PythonSDK]
    cliTool[CLI]
    fastAPI[FastAPI]
    mcpWrap[MCPWrappers]
  end

  subgraph orchestration [Orchestration Layer]
    config[ConfigCore PydanticSettings]
    runner[RunOrchestrator]
    policies[ExecutionPolicies]
  end

  subgraph core [Core Data Prep Kernel]
    ingest[Ingest]
    grain[GrainManager]
    reshape[Reshape]
    agg[Aggregation RollUp]
    temporal[TemporalFeatures]
    panel[PanelSnapshotCohort]
    survival[SurvivalSpell]
    compress[CompressionEngine]
    subseg[SubsegmentRegime]
  end

  subgraph governance [Governance Layer]
    validate[Validation Pandera GE]
    lineage[DeepLineage ColumnLevel]
    preimage[PreimageCapture]
    reconcile[Reconciliation]
    audit[AuditBundle]
    fingerprint[Fingerprints]
  end

  subgraph incremental [Incremental and Version Layer]
    extension[DataExtension 10modes]
    rerunAgg[RerunnableAggregation]
    rerunCompress[RerunnableCompression]
    checkpoint[WatermarkCheckpoint]
    journal[ExtensionJournal]
    versionCtrl[VersionControl DVC lakeFS Delta Hudi Iceberg]
    versionLineage[VersionAwareLineage]
    compare[VersionCompare]
    release[SnapshotTagRelease]
  end

  subgraph backends [Backend Adapters]
    pandasBE[PandasBackend]
    sparkBE[SparkBackend]
    arrowUtil[ArrowUtils]
    deltaAdapter[DeltaLakeAdapter]
    hudiAdapter[HudiAdapter]
    icebergAdapter[IcebergAdapter]
  end

  userFacing --> orchestration
  orchestration --> core
  orchestration --> governance
  orchestration --> incremental
  core --> backends
  incremental --> backends
  governance --> backends
```



---

## 2. Dependency Management Strategy

Structure `pyproject.toml` with layered optional extras (URD 9):

- **Core** (always installed): `pydantic>=2.0`, `pydantic-settings`, `pyarrow`, `structlog`, `click`, `pyyaml`
- `**[pandas]`**: `pandas>=2.0`
- `**[spark]`**: `pyspark>=3.4`
- `**[validation]**`: `pandera[pyspark]`
- `**[validation-ge]**`: `great_expectations`
- `**[survival]**`: `lifelines`, optionally `pydts`
- `**[timeseries]**`: `tsfresh`, `sktime`
- `**[features]**`: `featuretools`, `woodwork`
- `**[cleaning]**`: `pyjanitor`
- `**[lineage]**`: `openlineage-python`
- `**[delta]**`: `delta-spark`
- `**[api]**`: `fastapi`, `uvicorn`
- `**[all]**`: union of all above
- `**[dev]**`: `pytest`, `pytest-cov`, `mypy`, `ruff`, `hypothesis`, `pytest-spark`

This keeps the install lean for users who only need pandas locally but allows full-stack installs.

---

## 3. Package Structure (URD 24-25, extended)

Matching URD exactly, plus new modules for extension/versioning:

```
src/data_prep_sdk/
  __init__.py, version.py
  contracts/          -- enums, common/dataset/key/validation/aggregation/compression/lineage/execution/response/version models
  config/             -- loader, merger, validator, defaults (20+ config sections)
  backends/           -- base protocol, pandas_backend, spark_backend, arrow_utils
  ingest/             -- readers, writers, schema_standardizer, metadata_capture
  validate/           -- pandera_adapter, gx_adapter, grain_checks, continuity_checks, reconciliation_checks
  transform/          -- reshape, joins, filters, temporal, hierarchy, arrays, subsegment
  aggregate/          -- groupby_engine, rollup, weighted_agg, compression
  panel/              -- panel_builder, snapshot_builder, cohort_builder
  survival/           -- spell_builder, hazard_panel_builder, censoring, pydts_adapter, lifelines_adapter
  timeseries/         -- ts_alignment, ts_features, tsfresh_adapter, sktime_adapter
  lineage/            -- preimage, manifests, fingerprints, column_lineage, openlineage_adapter
  extension/          -- extension_engine, extension_journal, watermarks, late_arrival, restatement
  rerun/              -- rerun_planner, affected_scope, dependency_graph, rerun_aggregation, rerun_compression
  versioning/         -- version_metadata, version_engine_base, dvc_adapter, lakefs_adapter,
                         delta_adapter, hudi_adapter, iceberg_adapter, dolt_adapter,
                         version_compare, snapshot_manager, release_bundle, time_travel
  execution/          -- runner, statuses, exceptions, metrics
  api/                -- schemas, mcp_wrappers, service_wrappers
  cli/                -- main
tests/
  unit/               -- one test module per source module
  integration/        -- end-to-end pipelines
  fixtures/           -- deterministic small datasets, configs
  parity/             -- pandas vs Spark equivalence tests
```

---

## 4. Contracts Deep Dive (URD 10, 27-28, 33.3, 45)

All Pydantic v2 `BaseModel` with `model_config = ConfigDict(frozen=True)` for immutability where appropriate.

Key contract families:

- **StatusObject**: success, status_code, message, warnings, errors, input/output_manifest_ref, lineage_ref, metrics, artifact_refs (URD 28).
- **RunManifest / DatasetManifest / InputManifest / OutputManifest**: run_id, dataset_id, schema_signature, partition_spec, backend, timestamps, package_version, code_version (URD 13.3).
- **GrainContract**: entity_keys, time_keys, event_keys, effective_dates, reporting_dates, spell_ids, partition_keys (URD 11.2).
- **HierarchyContract**: levels list, roll-up rules, join rules, cross-level propagation rules (URD 11.7, 8.6).
- **CompressionContract**: mode, grouping_keys, target_handling, weight_definition, reconciliation_rule (URD 12).
- **LineageEntity**: dataset_id, dataset_version_id, schema_signature, run_id, step_id, parent/child_dataset_ids, extension_batch_id, rerun_reason_code, column derivations (URD 33.3-33.4).
- **VersionMetadata**: dataset_version_id, version_engine_type, version_reference, snapshot_reference, branch_reference, tag_reference, commit_reference, schema_signature, partition_spec, immutable flag (URD 45).
- **ExtensionPolicy / RerunPolicy / RestatementPolicy**: typed enums + policy config models (URD 34.5, 35.2, 37.4).

---

## 5. Config System (URD 26-27, 38, 53)

Pydantic-Settings v2 with layered merge:

**Precedence**: CLI args > env vars > YAML file > coded defaults. Every override is audit-logged with source tag.

**All config sections** (URD 27 + 38 + 53):
`project`, `run`, `input`, `schema`, `grain`, `time`, `joins`, `filters`, `aggregations`, `panel`, `snapshot`, `cohort`, `survival`, `timeseries`, `compression`, `validation`, `lineage`, `partitioning`, `output`, `extension`, `incremental`, `watermarks`, `rerun_policy`, `lineage_policy`, `checkpointing`, `affected_scope_rules`, `restatement_policy`, `version_control`, `release_management`, `time_travel`, `compare_policy`.

Secret fields use `SecretStr` and are redacted in audit logs.

---

## 6. Backend Abstraction (URD 6.6, 14.2-14.3)

**Protocol-based** (`typing.Protocol`), not ABC inheritance -- lighter, more Pythonic:

- `DataFrameProtocol`: groupby, filter, select, join, sort, window, write, schema introspection.
- `ExecutionContext`: backend type, partition config, cache/persist hints, broadcast hints, memory-sensitive mode, skew-awareness flag (URD 14.2).
- `PandasExecutionContext`: chunked loading flag, categorical casting, Arrow-backed handoff, memory guardrails (URD 14.3).

**Known pitfalls to mitigate** (from research):

- Type coercion mismatches (int->float on nulls in pandas vs Spark). Solution: explicit schema specification at ingestion, coercion audit log entry.
- Serialization overhead on pandas<->Spark conversion. Solution: never auto-convert; load directly into target backend; Arrow as bridge format only.
- Non-deterministic ordering in Spark. Solution: stable sort policy before any groupby/window when determinism is required.

---

## 7. Core Data Prep Kernel

### 7.1 Ingestion and Standardization (URD 11.1)

- Readers: pandas DataFrame, Spark DataFrame, parquet, csv, Arrow dataset (local + S3-compatible).
- Standardization: column rename, type casting, timestamp normalization, null marker unification, categorical normalization, schema signature generation.
- Metadata capture: dataset_id, name, source_system, extraction_timestamp, reporting_date, schema_signature, backend_type, partition_metadata.

### 7.2 Grain Management (URD 11.2)

- Explicit grain declaration via config (entity_keys, time_keys, event_keys, effective_dates, reporting_dates, spell_ids, partition_keys).
- Detection: duplicates at grain, missing components, conflicting grains, invalid one-to-many where one-to-one required, time-index collisions.

### 7.3 Reshaping (URD 11.3)

- wide-to-long, long-to-wide, event-to-panel, event-to-snapshot, snapshot-to-panel, transaction-to-hierarchy summaries, panel-to-survival, survival-to-summary, array explode/collapse.

### 7.4 Aggregation and Roll-Up (URD 11.4)

- Config-driven using native pandas `groupby` / Spark `groupBy`.
- Supported agg types: sum, mean, weighted_mean, min, max, count, distinct_count, first, last, latest_non_null, earliest/latest_date, percentile (where backend supports), custom expressions, conditional aggregations, array aggregations.
- Pre-image link captured per URD 13.2.
- Reconciliation hooks: row-count, sum, balance, exposure, target-count, control totals (URD 15.5).

### 7.5 Temporal Features (URD 11.5)

- lag, lead, rolling windows, expanding windows, trailing counts/sums, moving averages, momentum, period-over-period, months-on-book, age-on-book, recency, YoY, QoQ, calendar alignment, month-end normalization.

### 7.6 Subsegment and Temporal Regime (URD 11.7)

- Static or time-varying assignment of: product segment, subsegment, market, geography, booking center, risk band, policy regime, calendar regime, seasonality markers, macro regime, cohort type.

### 7.7 Arrays and Nested Structures (URD 11.8)

- Explode array/list fields, collect lists during aggregation, flatten nested columns, retain audit references for nested transformations.

### 7.8 Panel / Snapshot / Cohort Builders (URD 8.2, 8.5)

- Panel: entity-period key enforcement, lag/lead, missing-period detection, as-of joins, rolling windows, vintage/age-on-book.
- Snapshot: reporting-date anchoring, cohort-date generation, historical reconstruction, frozen-snapshot construction.
- Cohort: origination alignment, cohort window expansion.

### 7.9 Survival / Spell Builder (URD 8.4, 17)

- Spell construction: spell_id, start/end rules, event logic, censoring rules, duration unit (days/weeks/months/quarters), duration bucketing, recurrent spells, competing events, time-varying covariate alignment.
- Output modes: entity-spell summary, discrete-time hazard panel, event history, censoring summary.
- lifelines compatibility for general survival; PyDTS compatibility for discrete-time competing-risk.

### 7.10 Time-Series Features (URD 16)

- Native: index normalization, resampling, lagging, differencing, rolling, growth rates, calendar alignment, train-val-test slicing.
- Optional adapters: tsfresh for systematic feature extraction, sktime for structured ML workflows.

---

## 8. Compression Engine (URD 12)

### 8.1 Mandatory Modes

- exact duplicate, feature-state, panel-state, spell-state, custom grouping.

### 8.2 Compression Keys (URD 12.3)

- Config-driven grouping on: target variable, binned features, WOE-transformed features, duration bucket, segment, subsegment, time bucket, scenario_id, cohort, reporting_date, other stable state columns.

### 8.3 Output Structure

- compressed features, target/target_representation, sample_weight or freq_weight, source_row_count, compression_rule_id, grouping_keys_used, lineage_reference, reconciliation_metadata.

### 8.4 Downstream Compatibility Metadata

- Emit compatibility notes: scikit-learn `sample_weight`, statsmodels GLM `freq_weights`/`var_weights`, Spark ML `weightCol`.

### 8.5 Governance Outputs (URD 12.5)

- original_row_count, compressed_row_count, compression_ratio, grouping_keys, agg_logic, weight_definition, reconciliation_status, warning_flags.

---

## 9. Validation Layer (URD 15)

Unified `ValidationResult` model returned by both adapters.

- **Pandera path** (default): schema, grain, type, null, allowed-value checks for both pandas and PySpark (`pandera[pyspark]`). Lazy mode collects all errors. Caching config for Spark.
- **GE path** (optional): expectation suites, Data Docs output, richer validation artifacts.
- **SDK-native checks**: grain uniqueness (URD 15.2), time continuity / missing periods / duplicate periods / future-date restrictions (URD 15.4), hierarchy referential checks (URD 15.5), reconciliation control totals.

---

## 10. Deep Lineage (URD 33)

### 10.1 Lineage Scope

Source dataset -> partition -> file -> record-slice -> transformation step -> aggregation -> compression -> rerun -> extension batch -> output artifact.

### 10.2 Mandatory Lineage Entities (URD 33.3)

dataset_id, dataset_version_id, dataset_logical_name, dataset_physical_location, schema_signature, partition_spec, run_id, step_id, step_type, parent/child_dataset_ids, input/output_snapshot_ref, transformation_parameters, aggregation_rule_id, compression_rule_id, extension_batch_id, rerun_reason_code, created_timestamp, created_by_context.

### 10.3 Column-Level Lineage (URD 33.4)

Source columns, derived column name, derivation rule ref, window rule ref, aggregation rule ref, join source ref, null handling rule, filter ref.

### 10.4 OpenLineage Alignment (URD 33.5)

Optional Spark integration via `OpenLineageSparkListener` for generic job/dataset lineage. SDK-native regulatory lineage layer always maintained on top (URD 33.6).

### 10.5 Lineage Outputs (URD 33.7)

lineage_manifest, dataset_dependency_map, step_dependency_map, aggregation_lineage_table, compression_lineage_table, extension_lineage_table, rerun_lineage_table, traceability_summary.

---

## 11. Traceability and Audit Bundle (URD 13)

### 11.1 Transformation Log (URD 13.1)

step_id, step_name, step_type, timestamp, backend, input/output_dataset_id, parameters, config_ref, package_version, function_version, row_count_before/after, warnings, errors.

### 11.2 Trace Levels (URD 13.4-13.5)

`minimal` | `standard` | `full` | `regulatory_critical`. In `regulatory_critical` mode: persist enough metadata to reconstruct or justify each material derived dataset under audit.

### 11.3 Audit Bundle Contents (URD 13.3)

run_manifest, input_manifest, output_manifest, schema_snapshots, transformation_log, validation_summary, reconciliation_summary, compression_summary, partition_summary, warnings, errors, fingerprints.

### 11.4 Optional Persisted Artifacts (URD 21)

Critical intermediate snapshots, source-slice extracts, survival spell summaries, cohort-window summaries, control-total extracts.

---

## 12. Data Extension (URD 34)

### 12.1 Supported Extension Modes (URD 34.3)

append_only, upsert, late_arriving, backfill, restate_and_recompute, partition_replacement, cohort_extension, scenario_extension, survival_spell_continuation, panel_period_extension.

### 12.2 Extension-Aware Contracts (URD 34.4)

Current watermark, max_business_date, max_reporting_date, max_event_timestamp, loaded_partitions, processed_batch_ids, processed_commit_ids, schema_version, extension_policy, rerun_policy.

### 12.3 Extension Policy Modes (URD 34.5)

append_if_new, upsert_on_key, replace_partition, rebuild_affected_partitions_only, recompute_impacted_groups_only, full_rebuild_if_required, strict_fail_on_conflict.

### 12.4 Incremental Table Format Reuse (URD 34.6-34.7)

- Delta Lake: MERGE/upsert, Change Data Feed, schema tracking.
- Hudi: incremental write/query, upsert semantics, record-key+partition indexing.
- Iceberg: snapshot-based incremental reads, changelog metadata.
- SDK focuses on regulatory lineage, affected-scope detection, reconciliation -- not reinventing storage semantics.

### 12.5 Idempotency (URD 37.3)

Reprocessing the same extension_batch_id must not create duplicate outputs. Track applied batch/commit IDs.

### 12.6 Late-Arriving and Restatement (URD 37.4-37.5)

Policies: ignore_if_out_of_scope, append_and_flag, rebuild_affected_periods, rebuild_affected_groups, full_rebuild. Restatements create new version refs and preserve superseded lineage.

---

## 13. Rerunnable Aggregation (URD 35)

### 13.1 Rerun Modes

full, partition, affected_group, affected_window, affected_cohort, affected_spell, dry_run_planning.

### 13.2 Affected Scope Detection (URD 35.3)

Detect what must recompute based on: new/changed partitions, changed keys, changed event dates, changed reporting periods, changed join/hierarchy/subsegment mappings, changed spell boundaries, changed compression grouping state.

### 13.3 Dependency Graph (URD 35.4)

Metadata-driven DAG of which downstream aggregates depend on which upstream datasets and rules. Drives rerun planning.

### 13.4 Incremental Strategy (URD 35.5)

Detect changed source slices -> identify impacted groups -> recompute affected only -> merge back -> reconcile -> persist old+new lineage.

### 13.5 Safety Controls (URD 35.7)

Force full recomputation when: aggregation logic changed, grouping definition changed, join rules changed, null handling changed, business rule changes invalidate partial rerun.

### 13.6 Aggregate Versioning (URD 35.6)

Each aggregate carries: version_id, rule_id, source_version_refs, rerun_mode, rerun_timestamp, rerun_reason, superseded_version_ref.

---

## 14. Rerunnable Compression (URD 36)

### 14.1 Rerun Modes

full, partition, affected_group, incremental_append, incremental_upsert, dry_run_planning.

### 14.2 Incremental Strategy

Detect impacted compression groups -> recompute group-level compressed rows -> replace/merge affected only -> update weights and reconciliation totals -> persist old+new lineage.

### 14.3 Safety Controls (URD 36.5)

Force full recompression when: grouping columns changed, target derivation changed, feature transformations changed, weight semantics changed, prior groups non-reconcilable.

### 14.4 Compression Audit Outputs (URD 36.6)

old/new compressed_row_count, old/new total_weight, delta_summary, affected_groups, reconciliation_result, lineage_references.

---

## 15. Incremental Processing Control (URD 37)

- **Watermarks/Checkpoints** (URD 37.1): last_processed_business_date, reporting_date, event_timestamp, snapshot_id, commit_id, batch_id.
- **Extension Journal** (URD 37.2): extension_batch_id, arrival_timestamp, source_dataset_refs, extension_type, affected_partitions/keys/periods, rerun_actions_triggered, reconciliation_outcome, operator_context.
- **Checkpoint persistence**: configurable store_path + store_backend.

---

## 16. Data Version Control (URD 42-56)

### 16.1 Version Metadata (URD 45)

Every material dataset carries: dataset_version_id, version_engine_type, version_reference, snapshot_reference, branch_reference, tag_reference, commit_reference, schema_signature, partition_spec, immutable flag.

### 16.2 Version Engine Abstraction (URD 44)

Protocol-based adapters for: `none`, `manual_snapshot`, `git_dvc`, `lakefs`, `delta`, `hudi`, `iceberg`, `dolt`, `custom`.

### 16.3 Version Reference Normalization (URD 45.3)

Canonical: engine_type, object_name, branch, commit_or_snapshot_id, tag, logical_path, physical_path, time_travel_reference, is_mutable, is_immutable.

### 16.4 Version-Aware Lineage (URD 46)

All lineage records bind: input_dataset_version, output_dataset_version, transformation_step, config_version, code_version, run_id. Pre-image records include source version refs.

### 16.5 Snapshot / Tagging / Release (URD 47)

- Immutable snapshots for: raw, prepared, aggregate, compressed, validation, production release layers.
- Tags: model_dev_baseline, validation_submission, committee_submission, parallel_run_start/end, production_release, restatement_release, audit_reproduction_pack.
- Release bundle: code_version + config_version + input/output/validation dataset_versions + run_id + approval_tag + fingerprints + reconciliation_summaries.

### 16.6 Version Compare (URD 48)

Compare two dataset versions for: schema diff, row_count delta, partition delta, control_total delta, key-coverage delta, metric delta, aggregation/compression result diffs. Output: base/compare version refs, deltas, affected_downstream_scope estimate, materiality flags.

### 16.7 Time-Travel and Reproduction (URD 49)

- As-of reproduction from version/snapshot/tag reference.
- Historical replay: exact source version + config version + transformation sequence + aggregation/compression logic.
- Production/regulatory outputs always point to immutable version references.

---

## 17. Interfaces (URD 19-20)

### 17.1 Python SDK

- Class-based + function-based API. Fluent builder pattern for complex config assembly.
- Sensible defaults with progressive disclosure for advanced options.
- Clear import paths: `from data_prep_sdk import prepare, validate, compress, rollup`.
- Notebook-friendly `__repr`__ on StatusObject and manifests.

### 17.2 CLI

- `click`-based commands wrapping same orchestrator. Config-file-driven execution.
- Commands: `prepare`, `validate`, `compress`, `rollup`, `extend`, `rerun`, `compare`, `release`.

### 17.3 FastAPI Surface (optional)

- Service wrappers over core functions for microservice deployment.

### 17.4 MCP-Candidate Wrappers (URD 20)

13 functions designed for future MCP exposure:
`profile_dataset`, `validate_dataset`, `standardize_dataset`, `aggregate_transactions`, `rollup_dataset`, `build_panel_dataset`, `build_snapshot_dataset`, `build_cohort_dataset`, `build_survival_dataset`, `generate_temporal_features`, `compress_for_modeling`, `trace_preimage`, `reconcile_dataset`, `write_partitioned_output`.

Each has stable typed request/response contracts. No MCP runtime dependency in core.

---

## 18. Developer Experience (Best Practices from Research)

- **Sensible defaults**: every config section has documented defaults; minimal config runs a valid pipeline.
- **Progressive disclosure**: simple `prepare(df, config="prep.yaml")` for 90% use case; full `RunOrchestrator` for power users.
- **Clear error messages**: every `SDKException` includes config_key_path, expected_value, actual_value, suggestion.
- **Import shortcuts**: top-level `__init__.py` re-exports key classes/functions.
- **Notebook repr**: `StatusObject._repr_html_()` for Jupyter, summary tables for validation results.
- **Logging**: `structlog` with configurable verbosity; audit events are separate from debug logs.
- **Docstrings**: Google-style on every public function/class; params, returns, raises, examples.

---

## 19. Non-Functional Requirements (URD 22, 31)

- **Reliability** (URD 22.1): fail loudly on invalid config, invalid grain, non-reconciling transforms.
- **Reproducibility** (URD 22.2): reproducible from input refs + package version + code version + config.
- **Explainability** (URD 22.3): every material transform attributable to source data.
- **Extensibility** (URD 22.4, 31): plugin-style registration for new backends, new validation packs, new hierarchy rules, new survival constructs, new MCP tools, new artifact types. Use `importlib.metadata` entry points for third-party plugins.
- **Security** (URD 22.5): works in air-gapped enterprise; no runtime internet access assumed; secrets via `SecretStr`.
- **Observability** (URD 22.6): structured StatusObjects, execution metrics, warning/artifact refs.
- **Testability** (URD 22.7): all public logic unit+integration testable.
- **Future-proofing** (URD 31): not hardcoded to one modeling use case; clean backend abstraction for future adapters.

---

## 20. Backend-Specific Pitfalls and Mitigations

From research on dual-backend SDK challenges:


| Challenge                                                          | Mitigation                                                                          |
| ------------------------------------------------------------------ | ----------------------------------------------------------------------------------- |
| Int-to-float coercion on nulls (pandas) vs Spark integer inference | Explicit schema at ingestion; coercion audit log entry                              |
| Serialization overhead on pandas<->Spark conversion                | Never auto-convert; load directly into target backend; Arrow only as bridge format  |
| Non-deterministic ordering in Spark                                | Stable sort policy before groupby/window when determinism required                  |
| Pandera cross-backend type mismatch                                | Separate schema definitions per backend; unified ValidationResult model             |
| Memory explosion on pandas with large data                         | Configurable memory guardrails; chunked loading; categorical casting; Arrow handoff |


---

## 21. Build Phases (Revised)

### Phase 0 -- Foundations (Week 1-2)

- `p0-scaffold`: pyproject.toml with extras, src layout, mypy strict, ruff, pytest, structlog, CI.
- `p0-contracts`: all typed contract families (URD 10, 27-28, 33.3, 45).
- `p0-config`: full config system with all 32+ sections, override audit, redaction.

### Phase 1 -- Core Data Prep Kernel (Weeks 3-5)

- `p1-backend`: backend protocol, pandas/Spark adapters, Arrow utils, capability matrix.
- `p1-ingest`: readers, writers, standardizer, metadata capture.
- `p1-grain-reshape`: grain validation, all reshape primitives, arrays/nested.
- `p1-aggregation`: rollups, pre-image, reconciliation, subsegment/regime propagation.
- `p1-validation`: Pandera + GE dual adapter, all check types.

### Phase 2 -- Regulatory Features (Weeks 6-8)

- `p2-compression`: 5 modes, keys taxonomy, weight governance, downstream metadata.
- `p2-survival-ts`: survival/spell builder, time-series features, optional adapters.
- `p2-lineage-deep`: mandatory entities, column-level, OpenLineage alignment, regulatory layer.
- `p2-audit-bundle`: manifests, fingerprints, trace levels, optional persisted artifacts.

### Phase 3 -- Incremental and Extension (Weeks 9-11)

- `p3-extension`: 10 modes, extension-aware contracts, watermarks, journal, idempotency, late-arrival/restatement.
- `p3-rerunnable-agg`: 7 modes, affected-scope detection, dependency graph, incremental strategy, safety.
- `p3-rerunnable-compress`: 6 modes, incremental strategy, safety, delta audit.
- `p3-incremental-tables`: Delta/Hudi/Iceberg adapters (reuse-first, thin wrapper).

### Phase 4 -- Data Version Control (Weeks 12-14)

- `p4-version-control`: version metadata, engine abstraction, DVC/lakeFS/Delta/Hudi/Iceberg/Dolt adapters.
- `p4-version-lineage`: version-aware lineage for pre-image, extension, rerun.
- `p4-snapshot-release`: snapshot/tagging, release bundles, immutable production refs.
- `p4-version-compare`: schema/metric diff, regulatory compare, materiality flags.

### Phase 5 -- Interfaces and DX (Weeks 15-16)

- `p5-interfaces`: Python SDK fluent API, CLI, FastAPI, 13 MCP wrappers.
- `p5-dx-ergonomics`: defaults, progressive disclosure, notebook repr, error messages, import shortcuts.

### Phase 6 -- Hardening and Release (Weeks 17-18)

- `p6-qa-hardening`: full test matrix (unit, integration, failure-mode, backend-parity, determinism, reconciliation, extension-rerun, version-compare), perf benchmarks.
- `p6-security-ops`: air-gapped enterprise validation, observability, plugin registry freeze, RC gate.

---

## 22. Test and Quality Plan (URD 29)

- **Unit tests** (URD 29.1): every public module, including contracts serialization round-trips.
- **Integration tests** (URD 29.2):
  - transactional -> account rollup
  - transactional -> customer rollup
  - snapshot -> panel
  - event history -> survival panel
  - compression with weight generation
  - pandas backend end-to-end
  - Spark backend end-to-end
  - extension -> rerun aggregation -> rerun compression
  - version-aware lineage chain
- **Reconciliation tests** (URD 29.3): row counts, control totals, group counts, business measures.
- **Backend parity tests** (URD 29.4): same config -> equivalent pandas and Spark outputs on controlled fixtures.
- **Failure-mode tests**: bad config, missing keys, wrong types, empty datasets, unsupported backend ops, conflicting grain, non-reconciling transforms.
- **Determinism tests**: repeated runs -> identical manifest fingerprints.
- **Extension/rerun tests**: idempotent re-extension, partial rerun correctness, safety control triggers.
- **Version compare tests**: schema diff, metric delta, regulatory compare outputs.

---

## 23. Acceptance Criteria Mapping

- **URD 30.1-30.8** (core acceptance): covered by Phases 0-2 + 5.
- **URD 40.1-40.7** (extension/rerun acceptance): covered by Phase 3.
- **URD 55.1-55.6** (version control acceptance): covered by Phase 4.

---

## 24. Metrics and Exit Gates

- Functional: all 22 URD acceptance criteria pass (30.1-30.8, 40.1-40.7, 55.1-55.6).
- Quality: >=90% coverage on core contracts/config/execution/validation/compression/lineage/extension/versioning.
- Reliability: deterministic reruns produce identical manifest fingerprints on benchmark datasets.
- Performance: Spark partition policy benchmarks meet agreed SLA per dataset tier.
- Interface stability: Python SDK + CLI + MCP wrapper schemas frozen for v1.0.0-rc1.
- Security: passes air-gapped enterprise validation; no runtime internet dependency.
- Extensibility: at least one third-party plugin registered via entry points in integration test.

