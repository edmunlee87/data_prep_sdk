---
name: Gap-fill SDK Implementation
overview: Fill all gaps identified between the URD acceptance criteria and the current implementation. Every gap is scoped, prioritized, and mapped to the specific URD sections and files to change.
todos:
  - id: gap4-orchestrator
    content: Wire RunOrchestrator.complete() to call write_audit_bundle for trace_level != MINIMAL (URD §30.6/§13.3)
    status: completed
  - id: gap5-journal
    content: Add persist_journal() to ExtensionEngine and call when journal_output_path is set (URD §40.6)
    status: completed
  - id: gap6-release
    content: Add build_release_bundle() to ManualSnapshotEngine; write bundle JSON to releases/{tag}.json (URD §55.6)
    status: completed
  - id: gap1-tests
    content: "Write unit tests for 8 stub packages: execution, ingest, lineage, rerun, survival, timeseries, validate, parity (URD §29.1)"
    status: completed
  - id: gap2-mcp
    content: Add 9 missing MCP wrapper functions with typed Request/Response models (URD §17.4/§30.8)
    status: completed
  - id: gap3-cli
    content: Add rollup, extend, rerun, release CLI commands to cli/main.py (URD §17.2)
    status: completed
  - id: gap7-spark-continuity
    content: Replace approximate Spark time-continuity check with real window-function implementation (URD §15.4)
    status: completed
  - id: gap8-panel-builders
    content: Create panel/panel_builder.py, snapshot_builder.py, cohort_builder.py as dedicated modules (URD §8.2/§8.5)
    status: completed
  - id: gap9-openlineage
    content: Add openlineage_adapter.py as optional stub (URD §33.5)
    status: completed
isProject: false
---

# Data Prep SDK -- Gap-Fill Plan

## Gap Summary

The [URD](reference/URD_V1.0.txt) acceptance criteria (§30, §40, §55) vs current code:

```
Gap                                     Expected   Found
CLI commands                            8          4  (missing: rollup, extend, rerun, release)
MCP wrappers                            13         4  (missing: 9)
Unit test packages (stub-only)          full       8 packages have only __init__.py
Orchestrator → audit bundle wiring      required   not connected
Extension journal file persistence      §40.6      in-memory only
Release bundle builder                  §55.6      contract exists, no builder or CLI command
Spark time-continuity check             §15.4      always returns passed=True
Panel/Snapshot/Cohort as dedic. modules §8.2/8.5   re-exports only, no dedicated file
OpenLineage adapter                     §33.5      not present (optional)
Parity tests (pandas vs Spark)          §29.4      empty folder
```

---

## Gap 1 -- Unit tests for stub packages (URD §29.1)

Files to create (one per stub package):

- `[tests/unit/execution/test_execution.py](tests/unit/execution/test_execution.py)` -- test `SDKException` hierarchy, `RunOrchestrator` init, `complete()` path
- `[tests/unit/ingest/test_ingest.py](tests/unit/ingest/test_ingest.py)` -- test readers (csv/parquet/DataFrame passthrough), writers, schema standardizer, metadata capture
- `[tests/unit/lineage/test_lineage.py](tests/unit/lineage/test_lineage.py)` -- test `LineageTracker.add_step`, `emit_manifest`, optional JSON persistence
- `[tests/unit/rerun/test_rerun.py](tests/unit/rerun/test_rerun.py)` -- test `RerunPlanner.plan_aggregation_rerun` and `plan_compression_rerun` across each mode, safety triggers
- `[tests/unit/survival/test_survival.py](tests/unit/survival/test_survival.py)` -- test `build_spell_dataset` (basic spell, censoring, hazard panel output)
- `[tests/unit/timeseries/test_timeseries.py](tests/unit/timeseries/test_timeseries.py)` -- test `build_timeseries_features` (lags, rolling, differencing, PoP)
- `[tests/unit/validate/test_validate.py](tests/unit/validate/test_validate.py)` -- test pandera adapter (pass/fail), grain check, time continuity, GE adapter (mocked)
- `[tests/parity/test_pandas_spark_parity.py](tests/parity/test_pandas_spark_parity.py)` -- parametrized grain-check and schema-standardizer parity tests (Spark-session-optional, skipped if PySpark not installed)

Use fixtures from `[tests/fixtures/sample_data.py](tests/fixtures/sample_data.py)`.

---

## Gap 2 -- MCP wrappers: add missing 9 (URD §17.4 / §30.8)

File: `[src/data_prep_sdk/api/mcp_wrappers.py](src/data_prep_sdk/api/mcp_wrappers.py)`

Add typed `Request`/`Response` models and wrapper functions for:

- `standardize_dataset` -- wraps `schema_standardizer`
- `aggregate_transactions` -- wraps `run_aggregation`
- `rollup_dataset` -- wraps `run_aggregation` with hierarchy spec
- `build_panel_dataset` -- wraps `event_to_panel` reshape
- `build_snapshot_dataset` -- wraps `event_to_snapshot`
- `build_cohort_dataset` -- wraps `event_to_panel` with cohort-date alignment
- `build_survival_dataset` -- wraps `build_spell_dataset`
- `generate_temporal_features` -- wraps `build_timeseries_features`
- `trace_preimage` -- returns `PreImageRecord` for a given `run_id` from lineage manifest
- `reconcile_dataset` -- wraps `reconciliation.reconcile_all`
- `write_partitioned_output` -- wraps `writers.write_dataset`

Pattern: each function signature is `def fn(request: FnRequest) -> FnResponse` with `StatusObject` embedded in response. No MCP runtime in core.

Also update `[src/data_prep_sdk/api/__init__.py](src/data_prep_sdk/api/__init__.py)` to export all 13.

---

## Gap 3 -- CLI: add 4 missing commands (URD §17.2)

File: `[src/data_prep_sdk/cli/main.py](src/data_prep_sdk/cli/main.py)`

Add:

- `rollup` -- loads config, reads input, calls `run_aggregation`, writes output
- `extend` -- loads config + watermark path, calls `ExtensionEngine.apply_extension`, writes output + journal
- `rerun` -- loads config + change signals JSON, calls `RerunPlanner`, prints plan (or executes with `--execute` flag)
- `release` -- loads version store path + tag args, calls `ManualSnapshotEngine.tag_version`, writes `ReleaseBundleManifest` as JSON

---

## Gap 4 -- Orchestrator wires audit bundle (URD §30.6 / §13.3-13.4)

File: `[src/data_prep_sdk/execution/runner.py](src/data_prep_sdk/execution/runner.py)`

In `RunOrchestrator.complete()`, after the lineage persist block, call `write_audit_bundle(...)` when `trace_level != TraceLevel.MINIMAL`. Pass: run manifest, lineage manifest, optional validation result, optional compression governance output, output dir from config.

---

## Gap 5 -- Extension journal file persistence (URD §40.6)

File: `[src/data_prep_sdk/extension/extension_engine.py](src/data_prep_sdk/extension/extension_engine.py)`

After `apply_extension` builds journal entries, add `persist_journal(output_path)` method that serializes `journal_entries` list to newline-delimited JSON at `{output_path}/extension_journal.jsonl`. Call it when `ExtensionConfig.journal_output_path` is set.

---

## Gap 6 -- Release bundle builder (URD §55.6)

File: `[src/data_prep_sdk/versioning/version_engine_base.py](src/data_prep_sdk/versioning/version_engine_base.py)`

Add `build_release_bundle(run_id, tag, input_versions, output_versions, validation_result, config_hash) -> ReleaseBundleManifest` to `ManualSnapshotEngine`. Write bundle JSON to `{store_path}/releases/{tag}.json`.

---

## Gap 7 -- Real Spark time-continuity check (URD §15.4)

File: `[src/data_prep_sdk/validate/grain_checks.py](src/data_prep_sdk/validate/grain_checks.py)`

Replace the "approximate" Spark branch in `check_time_continuity` with a real window-function implementation: use `pyspark.sql.functions.lag` over a `Window.partitionBy(entity_keys).orderBy(time_col)`, compute actual gaps, and return failures.

---

## Gap 8 -- Panel/Snapshot/Cohort dedicated modules (URD §8.2 / §8.5)

Files to create:

- `[src/data_prep_sdk/panel/panel_builder.py](src/data_prep_sdk/panel/panel_builder.py)` -- `build_panel(df, config)` enforcing entity-period grain, adding lag/lead, detecting missing periods
- `[src/data_prep_sdk/panel/snapshot_builder.py](src/data_prep_sdk/panel/snapshot_builder.py)` -- `build_snapshot(df, config)` anchored to reporting_date with cohort-date generation
- `[src/data_prep_sdk/panel/cohort_builder.py](src/data_prep_sdk/panel/cohort_builder.py)` -- `build_cohort(df, config)` origination alignment + cohort-window expansion

Update `[src/data_prep_sdk/panel/__init__.py](src/data_prep_sdk/panel/__init__.py)` to export these builders in addition to current re-exports.

---

## Gap 9 -- OpenLineage adapter stub (URD §33.5, optional)

File: `[src/data_prep_sdk/lineage/openlineage_adapter.py](src/data_prep_sdk/lineage/openlineage_adapter.py)`

If `openlineage-python` is installed, emit `RunEvent` with `InputDataset` / `OutputDataset` built from SDK `LineageEntity`. Graceful `ImportError` skip if not installed. No runtime internet access required.

---

## Execution Order

1. Gap 4 (orchestrator wiring) -- minimal change, high URD acceptance impact
2. Gap 5 (journal persistence) -- 1 method addition
3. Gap 6 (release bundle builder) -- 1 method + test
4. Gap 1 (unit tests for 8 stub packages) -- bulk of work, directly closes URD §29.1
5. Gap 2 (9 MCP wrappers) -- closes URD §30.8
6. Gap 3 (4 CLI commands) -- closes URD §17.2
7. Gap 7 (Spark time continuity) -- precision fix
8. Gap 8 (panel/snapshot/cohort builders) -- new dedicated files
9. Gap 9 (OpenLineage stub) -- optional, last

