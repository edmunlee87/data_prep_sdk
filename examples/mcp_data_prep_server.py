"""MCP server exposing `data_prep_sdk.api` tools to agents (FastMCP + stdio).

**Routing metadata for humans:** per-tool titles and long descriptions live in
``TOOL_PRESENTATION`` (agent tool list). Server-wide workflow and disambiguation
text is in ``SERVER_INSTRUCTIONS`` inside ``create_server()``—edit those first
when improving discoverability.

Install (pandas + validation + MCP; adjust extras to match your pipelines)::

    pip install -e ".[pandas,validation,mcp]"

Run (default stdio transport for Cursor / Claude Desktop style hosts)::

    python examples/mcp_data_prep_server.py

Optional HTTP transport::

    python examples/mcp_data_prep_server.py --transport streamable-http

Cursor MCP (`.cursor/mcp.json` or user settings): point ``command`` at your
Python executable and pass this file as the script argument, with ``cwd`` set
to the repo root, for example::

    {
      "mcpServers": {
        "data-prep-sdk": {
          "command": "python",
          "args": ["examples/mcp_data_prep_server.py"],
          "cwd": "C:/path/to/26_dataprep_sdk",
          "env": {"DATAPREP_RUN_ID": "optional-run-correlation-id"}
        }
      }
    }

Logging: each tool call logs ``tool_name``, ``run_id`` (from ``DATAPREP_RUN_ID``),
and argument keys; values for keys that look like paths/URIs are logged as
**basenames only** (full URIs may contain secrets or PII).

Implementation: one flat-argument wrapper per ``*Request`` model so MCP JSON
schemas match SDK fields (no nested ``req`` object).
"""

from __future__ import annotations

import argparse
import inspect
import os
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

import structlog
from pydantic import BaseModel

from data_prep_sdk._logging import configure_logging

if TYPE_CHECKING:
    from mcp.server.fastmcp import FastMCP
from data_prep_sdk.api import (
    AggregateTransactionsRequest,
    BuildCohortRequest,
    BuildPanelRequest,
    BuildSnapshotRequest,
    BuildSurvivalRequest,
    CompareRequest,
    CompressRequest,
    GenerateTemporalFeaturesRequest,
    ProfileRequest,
    ReconcileRequest,
    RollupRequest,
    StandardizeRequest,
    TracePreimageRequest,
    ValidateRequest,
    WritePartitionedRequest,
    aggregate_transactions,
    build_cohort_dataset,
    build_panel_dataset,
    build_snapshot_dataset,
    build_survival_dataset,
    compare_dataset_versions,
    compress_for_modeling,
    generate_temporal_features,
    profile_dataset,
    reconcile_dataset,
    rollup_dataset,
    standardize_dataset,
    trace_preimage,
    validate_dataset,
    write_partitioned_output,
)

logger = structlog.get_logger(__name__)

R = TypeVar("R", bound=BaseModel)

# (tool_name, Request model, SDK handler) — order is stable for tests / discovery.
TOOL_REGISTRY: list[tuple[str, type[R], Callable[[R], BaseModel]]] = [
    ("profile_dataset", ProfileRequest, profile_dataset),
    ("validate_dataset", ValidateRequest, validate_dataset),
    ("compress_for_modeling", CompressRequest, compress_for_modeling),
    ("standardize_dataset", StandardizeRequest, standardize_dataset),
    ("aggregate_transactions", AggregateTransactionsRequest, aggregate_transactions),
    ("rollup_dataset", RollupRequest, rollup_dataset),
    ("build_panel_dataset", BuildPanelRequest, build_panel_dataset),
    ("build_snapshot_dataset", BuildSnapshotRequest, build_snapshot_dataset),
    ("build_cohort_dataset", BuildCohortRequest, build_cohort_dataset),
    ("build_survival_dataset", BuildSurvivalRequest, build_survival_dataset),
    ("generate_temporal_features", GenerateTemporalFeaturesRequest, generate_temporal_features),
    ("trace_preimage", TracePreimageRequest, trace_preimage),
    ("reconcile_dataset", ReconcileRequest, reconcile_dataset),
    ("write_partitioned_output", WritePartitionedRequest, write_partitioned_output),
    ("compare_dataset_versions", CompareRequest, compare_dataset_versions),
]

# Human- and agent-facing titles and long descriptions (MCP tool list).
# Keys must match TOOL_REGISTRY.
TOOL_PRESENTATION: dict[str, tuple[str, str]] = {
    "profile_dataset": (
        "Profile dataset (manifest)",
        "Reads the dataset at uri and returns a DatasetManifest with row counts, schema snapshot, "
        "and fingerprints. Use first to understand shape and size before heavier steps. "
        "config_path is optional: load_config uses it for defaults but profiling does not require "
        "pipeline schema. Do not use for validation rules or compression—use validate_dataset or "
        "compress_for_modeling instead.",
    ),
    "validate_dataset": (
        "Validate against pipeline schema",
        "Runs Pandera validation using schema and validation blocks from load_config(config_path). "
        "config_path should point to a pipeline YAML that defines schema rules; without it you "
        "only get defaults, which may not match your data. Use when you need pass/fail and "
        "structured ValidationResult. Do not use for renaming columns or dtype fixes—use "
        "standardize_dataset first if names or types are inconsistent.",
    ),
    "compress_for_modeling": (
        "Compress for modeling (YAML-driven)",
        "Applies CompressionContract from config (mode, groupby_keys, target column) and writes "
        "Parquet to output_uri. config_path is required for meaningful compression settings; "
        "otherwise defaults may not match your modeling grain. Use after aggregation when you "
        "want duplicate/feature-state compression. Not for simple repartitioning—use "
        "write_partitioned_output when you only need hive-style partitions.",
    ),
    "standardize_dataset": (
        "Standardize column names and dtypes",
        "Loads data, optionally lowercases column names and applies dtype_map, then returns a "
        "manifest-style summary. Use when you need mechanical cleanup before validation or "
        "joins. It does not enforce business validation rules—follow with validate_dataset. "
        "Does not change grain; use aggregate or rollup tools if you need fewer rows.",
    ),
    "aggregate_transactions": (
        "Aggregate with explicit groupby and rules",
        "Runs run_aggregation with groupby_keys and agg_rules you pass in the request (dicts "
        "with source_column, output_column, agg_type). Use when you know the keys and "
        "aggregations in code and do not want to rely on pipeline YAML for rollup spec. "
        "For YAML-driven grain and RollupSpec from config, prefer rollup_dataset instead. "
        "Writes output_uri as Parquet.",
    ),
    "rollup_dataset": (
        "Rollup via pipeline YAML",
        "Loads config, reads data, and aggregates using RollupSpec from the pipeline "
        "(groupby_keys from grain/entity_keys in config). config_path is required. Use when "
        "your rollup is defined in YAML and shared across runs. If you need ad hoc groupby "
        "and agg_rules without editing YAML, use aggregate_transactions instead.",
    ),
    "build_panel_dataset": (
        "Build panel from events",
        "Converts event-level data to a panel using entity_key and period_col (event_to_panel). "
        "feature_cols can narrow panel periods. Use for regular entity-time panels. For "
        "as-of reporting dates, use build_snapshot_dataset; for cohort-style alignment with "
        "origination and windows, use build_cohort_dataset.",
    ),
    "build_snapshot_dataset": (
        "Build snapshot as-of dates",
        "Builds snapshot rows at reporting_dates using entity_key and event_col. Use when you "
        "need as-of or cut-off views. For repeated time series panels without explicit "
        "reporting-date snapshots, use build_panel_dataset. Not for survival spells—use "
        "build_survival_dataset.",
    ),
    "build_cohort_dataset": (
        "Build cohort-aligned panel",
        "Uses origin/period semantics via event_to_panel with origination_date_col and "
        "cohort_window_months. Use for cohort-aligned panels. For generic panels use "
        "build_panel_dataset; for snapshot as-of lists use build_snapshot_dataset.",
    ),
    "build_survival_dataset": (
        "Build survival / spell dataset",
        "Loads survival settings from config_path (required) and build_spell_dataset. Use for "
        "time-to-event or spell-style outputs. For ordinary panels or snapshots, use "
        "build_panel_dataset or build_snapshot_dataset instead.",
    ),
    "generate_temporal_features": (
        "Temporal lags and rolling features",
        "Adds lag and rolling features on a panel using entity_key and period_col (timeseries "
        "config). Use on panel-like data after grain is correct. Not a substitute for "
        "aggregation—run aggregate_transactions or rollup_dataset first if the data is "
        "still event-level.",
    ),
    "trace_preimage": (
        "Trace preimage from lineage manifest",
        "Reads a lineage JSON manifest from lineage_manifest_uri and filters step logs for "
        "aggregation preimage records. Use for lineage inspection, not for comparing two "
        "datasets—use compare_dataset_versions for drift or schema diff. Requires run_id "
        "for context.",
    ),
    "reconcile_dataset": (
        "Reconcile column totals before/after",
        "Compares reconcile_sum of a column between before_uri and after_uri with tolerance. "
        "Use for control-total checks between pipeline stages. Not for full dataset version "
        "diffs—use compare_dataset_versions. Does not build panels or features.",
    ),
    "write_partitioned_output": (
        "Write partitioned Parquet (or format)",
        "Reads uri and writes to output_uri with partition_cols. Use for layout/publishing. "
        "Does not apply compression contract from YAML—use compress_for_modeling when you "
        "need SDK compression semantics.",
    ),
    "compare_dataset_versions": (
        "Compare two dataset versions",
        "Loads base and compare URIs and runs compare_versions with policy from config "
        "(config_path optional but recommended). Use for materiality and drift between "
        "outputs. Not for preimage lineage—use trace_preimage. For numeric control totals "
        "between two files, reconcile_dataset may be simpler.",
    ),
}

SERVER_INSTRUCTIONS = (
    "Data Prep SDK MCP tools — selection guide.\n\n"
    "Typical flow (adapt to your task): profile_dataset to inspect size and schema; "
    "validate_dataset when rules live in pipeline YAML; standardize_dataset for name/dtype "
    "cleanup; aggregate_transactions or rollup_dataset to change grain; build_panel_dataset, "
    "build_snapshot_dataset, build_cohort_dataset, or build_survival_dataset for shape; "
    "generate_temporal_features on panel-like inputs; compress_for_modeling; "
    "write_partitioned_output to publish; compare_dataset_versions for drift; trace_preimage "
    "for lineage from a manifest JSON; reconcile_dataset for control totals.\n\n"
    "Disambiguation:\n"
    "- aggregate_transactions vs rollup_dataset: explicit groupby_keys + agg_rules in the "
    "request vs YAML-driven rollup (config_path required; grain from config).\n"
    "- build_panel_dataset vs build_snapshot_dataset vs build_cohort_dataset: panel = "
    "entity-time series; snapshot = as-of reporting dates; cohort = origination/window "
    "alignment.\n"
    "- standardize_dataset vs validate_dataset: mechanical cleanup vs rules from config.\n"
    "- compress_for_modeling vs write_partitioned_output: compression contract from YAML vs "
    "partitioned write only.\n"
    "- trace_preimage vs compare_dataset_versions: lineage manifest preimage steps vs "
    "pairwise dataset comparison.\n"
    "- reconcile_dataset: numeric column total before vs after (two URIs).\n\n"
    "Paths: local paths or file:// URIs. Set DATAPREP_RUN_ID in the environment to correlate "
    "logs across tool calls."
)

_URI_LIKE_KEYS = frozenset(
    {
        "uri",
        "output_uri",
        "base_uri",
        "compare_uri",
        "before_uri",
        "after_uri",
        "lineage_manifest_uri",
        "compressed_uri",
    }
)


def _sanitize_args_for_log(kwargs: dict[str, Any]) -> dict[str, Any]:
    """Log-safe view of tool arguments (path/URI values as basenames only)."""
    out: dict[str, Any] = {}
    for key, value in kwargs.items():
        if isinstance(value, str) and (key in _URI_LIKE_KEYS or key.endswith("_uri")):
            out[key] = Path(value).name or value
        else:
            out[key] = value
    return out


def _log_tool_invocation(tool_name: str, kwargs: dict[str, Any]) -> None:
    run_id = os.environ.get("DATAPREP_RUN_ID")
    logger.info(
        "mcp_tool_call",
        tool_name=tool_name,
        run_id=run_id,
        args=_sanitize_args_for_log(kwargs),
    )


def _build_flat_tool_function(
    tool_name: str,
    request_cls: type[R],
    handler: Callable[[R], BaseModel],
) -> Callable[..., dict[str, Any]]:
    """Wrap SDK handler so FastMCP emits a flat JSON Schema from Request fields."""

    def _impl(**kwargs: Any) -> dict[str, Any]:
        _log_tool_invocation(tool_name, kwargs)
        req = request_cls.model_validate(kwargs)
        return handler(req).model_dump(mode="json")

    params: list[inspect.Parameter] = []
    for fname, finfo in request_cls.model_fields.items():
        ann = finfo.annotation
        default = inspect.Parameter.empty if finfo.is_required() else finfo.default
        params.append(
            inspect.Parameter(
                fname,
                inspect.Parameter.KEYWORD_ONLY,
                annotation=ann,
                default=default,
            ),
        )
    _impl.__signature__ = inspect.Signature(parameters=params)
    _impl.__name__ = tool_name
    doc = (handler.__doc__ or "").strip()
    _impl.__doc__ = doc.split("Args:", 1)[0].strip() if doc else f"MCP tool: {tool_name}."
    ann_map: dict[str, Any] = {p.name: p.annotation for p in params}
    ann_map["return"] = dict[str, Any]
    _impl.__annotations__ = ann_map
    return _impl


def register_tools(mcp: FastMCP) -> None:
    """Register all ``data_prep_sdk.api`` tools on a FastMCP instance."""
    reg_names = {entry[0] for entry in TOOL_REGISTRY}
    pres_names = set(TOOL_PRESENTATION.keys())
    if reg_names != pres_names:
        missing = reg_names - pres_names
        extra = pres_names - reg_names
        msg = "TOOL_REGISTRY and TOOL_PRESENTATION keys must match."
        if missing:
            msg += f" Missing in TOOL_PRESENTATION: {sorted(missing)}."
        if extra:
            msg += f" Extra in TOOL_PRESENTATION: {sorted(extra)}."
        raise ValueError(msg)
    for tool_name, request_cls, handler in TOOL_REGISTRY:
        title, description = TOOL_PRESENTATION[tool_name]
        fn = _build_flat_tool_function(tool_name, request_cls, handler)
        mcp.add_tool(
            fn,
            name=tool_name,
            title=title,
            description=description,
            structured_output=False,
        )


def create_server() -> FastMCP:
    """Build a FastMCP server with Data Prep SDK tools."""
    from mcp.server.fastmcp import FastMCP

    instructions = SERVER_INSTRUCTIONS
    mcp = FastMCP(
        "data-prep-sdk",
        json_response=True,
        instructions=instructions,
    )
    register_tools(mcp)
    return mcp


def main() -> None:
    configure_logging(level="INFO", json_logs=False)
    parser = argparse.ArgumentParser(description="Run Data Prep SDK MCP server (FastMCP).")
    parser.add_argument(
        "--transport",
        choices=("stdio", "sse", "streamable-http"),
        default="stdio",
        help="Transport (default: stdio for desktop agent hosts).",
    )
    args = parser.parse_args()
    mcp = create_server()
    mcp.run(transport=args.transport)


if __name__ == "__main__":
    main()
