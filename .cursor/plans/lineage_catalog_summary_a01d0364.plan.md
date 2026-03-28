---
name: Lineage catalog summary
overview: Add a library module plus optional CLI that loads `LineageManifest` JSON and `_catalog.json` (and optionally version-store JSON), merges them into a structured summary, and emits step-wise tables plus Mermaid/HTML visualizations for flow, versioning, schema fingerprints, and row-count statistics.
todos:
  - id: dto-summary
    content: "Add lineage/summary.py: load manifest + catalog (+ optional version_store), merge DTOs, dedupe catalog, graph edges from step_logs/entities"
    status: completed
  - id: mermaid-html
    content: Implement to_mermaid() + write_html_report() / JSON export; sanitize IDs; optional parquet schema inspect behind flag
    status: completed
  - id: cli
    content: Wire Click command in cli/main.py and document entry in pyproject console_scripts if needed
    status: completed
  - id: tests
    content: Fixtures + unit tests for linear pipeline, join multi-input, catalog duplicates
    status: completed
  - id: docs
    content: Brief user_guide RST + public Google-style docstrings on new API
    status: completed
isProject: false
---

# Lineage + catalog summary and visualization

## Existing building blocks

- **Process + params + row deltas**: `[TransformationStepLog](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\src\data_prep_sdk\contracts\lineage_models.py)` in `LineageManifest.step_logs` — `step_name`, `step_type`, `input_dataset_id` / `output_dataset_id`, version ids, `parameters`, `row_count_before` / `row_count_after`.
- **Dataset nodes**: `[LineageEntity](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\src\data_prep_sdk\contracts\lineage_models.py)` — `dataset_id`, `dataset_version_id`, `schema_signature`, `parent_dataset_ids`, URIs.
- **Materialized outputs index**: `[CatalogEntry](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\src\data_prep_sdk\lineage\catalog.py)` in `{store_path}/_catalog.json` — `dataset_id`, `version_id`, `uri`, `run_id`, `row_count`, `schema_signature`, `timestamp`.
- **Replay planning shape** (reuse ideas, not duplicate logic): `[LineageReproducer.plan()](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\src\data_prep_sdk\lineage\reproducer.py)` already summarizes reproducibility; the report layer should stay **read-only** and not depend on loading DataFrames unless optional schema expansion is enabled.
- **CLI pattern**: extend `[src/data_prep_sdk/cli/main.py](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\src\data_prep_sdk\cli\main.py)` (Click) with a `lineage` group or `lineage-report` command.

```mermaid
flowchart LR
  subgraph inputs [Inputs]
    M[LineageManifest JSON]
    C["_catalog.json"]
    V[Optional version_store JSON]
  end
  subgraph core [Summary builder]
    S[Merge and index]
    G[DAG from step_logs]
    T[Version timeline per dataset_id]
  end
  subgraph outputs [Outputs]
    J[summary JSON artifact]
    H[HTML with Mermaid]
    MD[mermaid source file]
  end
  M --> S
  C --> S
  V --> S
  S --> G
  S --> T
  G --> J
  G --> H
  G --> MD
  T --> H
```



## Data model for the summary (new)

Define a small Pydantic (or dataclass) **report DTO** in a new module, e.g. `[src/data_prep_sdk/lineage/summary.py](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\src\data_prep_sdk\lineage\summary.py)` (name can be `summary` or `report` — pick one and export from `[lineage/__init__.py](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\src\data_prep_sdk\lineage\__init__.py)`):


| Section                    | Contents                                                                                                                                                                                                                   |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run`                      | `run_id`, `manifest_path`, `created_at`                                                                                                                                                                                    |
| `steps`                    | Ordered list: step index, `step_id`, `step_name`, `step_type`, inputs/outputs, `parameters` (optional redaction hook for secrets), `row_count_before/after`, computed `row_delta` / `retention_ratio` when both present    |
| `datasets`                 | Union key `(dataset_id, version_id)` — merge from entities + catalog: `uri`, `schema_signature`, `row_count` (prefer catalog when present for written artifacts), `run_id`, `timestamp`                                    |
| `graph`                    | Normalized edges for viz: `from_id`, `to_id`, `via_step_id` (or step index); support **multiple inputs** (joins) as multiple edges into the same logical output node                                                       |
| `versioning`               | Per `dataset_id`: sorted list of versions from catalog (dedupe **duplicate append** rows by `(dataset_id, version_id)` keeping max timestamp or last write — document rule); optional **cross-run** view keyed by `run_id` |
| `version_store` (optional) | If user passes a directory of `*_*.json` version records: nodes for `dataset_version_id`, edges from `parent_dataset_version_ids` — second diagram or merged if IDs align with catalog `version_id`                        |


**Join rule**: Match lineage to catalog primarily on `output_dataset_id` + `output_dataset_version_id` from `step_logs` (and entities’ `dataset_id` / `dataset_version_id`). When version id is missing in logs, fall back to entity URI or latest catalog row for that `dataset_id` under the same `run_id` (document heuristics and emit warnings in summary metadata).

## Visualization strategy

1. **Mermaid `flowchart`** (text-only, no new JS deps in the library): generate stable **sanitized node IDs** (no spaces; alphanumeric + underscore) with labels containing `step_name`, `step_type`, and short stats (e.g. `rows: 360→378`). Edges: `input_dataset` → `output_dataset` labeled with step index or `step_type`.
2. **Optional HTML template**: minimal single file — embed Mermaid via CDN (same family as Sphinx docs already using mermaid in `[pyproject.toml](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\pyproject.toml)` / docs) + HTML tables for `steps` and `datasets`. Write to user-specified path with metadata (`sdk_version`, source paths, generation time) for auditability.
3. **Second diagram for versions**: `flowchart LR` or timeline-style list per dataset showing `version_id` chains; if version-store parents exist, add a small subgraph or separate Mermaid block.

## Optional: richer schema column list

- **Default**: show `schema_signature` + `row_count` only (no I/O).
- **Optional flag** `--inspect-parquet` / `inspect_uris=True`: use PyArrow or existing writers stack to read **file metadata only** (column names + types) when `uri` exists — populates `columns_preview` in summary. Guard with timeout/size limits; skip missing files gracefully.

## CLI and artifacts

- Add e.g. `dataprep lineage report --manifest PATH --catalog-store PATH [--version-store DIR] [--format html,json,mermaid] [--output DIR]`.
- Emit deterministic JSON summary (sorted keys / stable step order) for regression tests and CI.
- Log structured audit events when generating reports (config load path, optional redaction), per project logging conventions.

## Tests

- **Unit tests** with small fixture JSON under `tests/fixtures/lineage_report/` (minimal manifest + catalog mirroring real shapes like `[lineage_example-incremental-base.json](c:\Users\EDMUN\workspace\projects\26_dataprep_sdk\output\example\catalog_incremental\lineage\lineage_example-incremental-base.json)` trimmed).
- Assert: step count, edge count for a linear pipeline, deduped catalog rows, Mermaid string contains expected node labels (sanitized).
- Failure modes: missing catalog file (manifest-only report), empty `step_logs`, duplicate catalog entries.

## Documentation

- One short **user_guide** RST section (or extend existing lineage/reproduction doc) describing artifact layout, CLI usage, and interpretation of diagrams — stay within the user’s doc budget; prefer docstrings on public APIs.

## Out of scope (unless you later expand)

- Live web UI / server.
- OpenLineage UI integration (could consume same summary JSON later).

