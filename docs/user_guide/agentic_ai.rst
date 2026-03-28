Agentic AI Integration
======================

The SDK is designed to be called by an AI agent through three integration
patterns: **Python API**, **CLI subprocess**, and **MCP tool wrappers**.

Why this SDK is AI-agent-friendly
----------------------------------

1. **Typed, JSON-serialisable I/O** — every function accepts and returns
   Pydantic models, making it trivial for an agent to parse outputs.

2. **Config-first** — an agent can construct or modify a ``pipeline.yaml``
   and call ``load_config()`` without knowing internal class names.

3. **15 MCP-candidate wrappers** — ``data_prep_sdk.api`` exposes all major
   operations as standalone functions with stable ``Request``/``Response``
   schemas, ready for MCP JSON-over-stdio transport.

4. **Deterministic outputs** — fixed seeds, stable ordering, immutable config
   models prevent non-deterministic agent behaviour.

5. **Audit trail** — every run writes structured lineage and validation JSON,
   giving the agent verifiable evidence of what was done.

Pattern 1: Python API (direct)
-------------------------------

The agent imports the SDK and calls functions directly:

.. code-block:: python

   from data_prep_sdk.config.loader import load_config
   from data_prep_sdk import DataPrepBuilder

   # Agent constructs config from its internal plan
   cfg = load_config()   # or load_config("agent_pipeline.yaml")

   result = (
       DataPrepBuilder(config=cfg)
       .with_backend("pandas")
       .with_dataframe(raw_df)
       .validate()
       .compress()
       .run()
   )

   # Agent reads structured result
   if not result.success:
       # Agent can inspect failures and retry
       pass

   for ref in result.artifact_refs:
       print(ref.artifact_type, ref.uri)

Pattern 2: CLI subprocess
--------------------------

The agent shells out to ``dataprep`` commands and parses stdout JSON:

.. code-block:: python

   import subprocess, json

   plan = subprocess.run(
       ["dataprep", "rerun",
        "--config", "pipeline.yaml",
        "--target", "transactions_aggregated",
        "--change-signals", "signals.json"],
       capture_output=True, text=True,
   )
   rerun_plan = json.loads(plan.stdout)
   # {"rerun_mode": "partition", "is_safe_partial": true, ...}

   if rerun_plan["is_safe_partial"]:
       subprocess.run(["dataprep", "rollup", "--config", "pipeline.yaml",
                       "--input", "data/", "--output", "output/"], check=True)

Pattern 3: MCP tool wrappers
-----------------------------

``data_prep_sdk.api`` contains 15 functions with ``Request`` / ``Response``
Pydantic models that are compatible with any MCP JSON-over-stdio transport:

.. code-block:: python

   from data_prep_sdk.api import (
       profile_dataset, ProfileRequest,
       validate_dataset, ValidateRequest,
       rollup_dataset, RollupRequest,
       compress_for_modeling, CompressRequest,
       build_panel_dataset, BuildPanelRequest,
       build_survival_dataset, BuildSurvivalRequest,
       generate_temporal_features, GenerateTemporalFeaturesRequest,
       compare_dataset_versions, CompareRequest,
       trace_preimage, TracePreimageRequest,
   )

Each wrapper:

- Accepts a single typed ``Request`` object (JSON-deserialisable).
- Returns a single typed ``Response`` object (JSON-serialisable).
- Has a docstring with ``MCP tool:`` name for agent discovery.

Example — profile then validate:

.. code-block:: python

   # Step 1: Profile
   profile_req = ProfileRequest(uri="data/transactions.parquet")
   profile_resp = profile_dataset(profile_req)

   # Manifest holds row count and schema snapshot (see DatasetManifest).
   print(profile_resp.manifest.row_count)

   # Step 2: Validate (schema/rules come from pipeline YAML via load_config)
   validate_req = ValidateRequest(
       uri="data/transactions.parquet",
       config_path="examples/pipeline.yaml",
   )
   validate_resp = validate_dataset(validate_req)
   print(validate_resp.result.passed)

Exposing as MCP tools (example)
---------------------------------

A runnable **FastMCP** server that registers all ``data_prep_sdk.api`` tools with
flat JSON schemas (one MCP tool per SDK function) lives at
``examples/mcp_data_prep_server.py``. Install extras ``mcp`` plus ``pandas`` /
``validation`` as needed, then run that script (stdio by default). See the
module docstring for Cursor MCP JSON and ``DATAPREP_RUN_ID``. That server sets
per-tool ``title`` and long ``description`` strings (``TOOL_PRESENTATION``),
expanded server ``instructions``, and benefits from ``Field(description=...)`` on
API request models for richer MCP input schemas.

The same integration pattern using the official SDK directly:

.. code-block:: python

   from mcp.server.fastmcp import FastMCP
   from data_prep_sdk.api import profile_dataset, ProfileRequest

   mcp = FastMCP("data-prep-sdk", json_response=True)

   @mcp.tool()
   def profile_dataset_tool(
       uri: str,
       backend: str = "pandas",
       config_path: str | None = None,
   ) -> dict:
       """Profile a dataset; returns manifest and status as JSON."""
       req = ProfileRequest(uri=uri, backend=backend, config_path=config_path)
       return profile_dataset(req).model_dump(mode="json")

   if __name__ == "__main__":
       mcp.run()

Complete agent workflow example
---------------------------------

.. code-block:: text

   Agent receives task: "Prepare monthly credit data for IFRS9 model"
   │
   ├─ [1] profile_dataset(uri="s3://raw/transactions/")
   │       → Agent sees 12M rows, 3 null columns
   │
   ├─ [2] validate_dataset(...)
   │       → passed=True, 0 failures
   │
   ├─ [3] rollup_dataset(groupby=["account_id", "month"], rules=[sum, count, mean])
   │       → 600K rows
   │
   ├─ [4] compress_for_modeling(mode="feature_state", ...)
   │       → 42K compressed rows, compression_ratio=0.07
   │
   ├─ [5] generate_temporal_features(lags=[1,2,3], rolling=[3,6])
   │       → +18 feature columns
   │
   ├─ [6] write_partitioned_output(uri="s3://prepared/", partition_cols=["month"])
   │
   └─ [7] Read audit artifacts → report to human reviewer
