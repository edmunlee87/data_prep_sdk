"""CLI entry point using Click (URD 19.2)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import click
import structlog

logger = structlog.get_logger(__name__)


@click.group()
@click.version_option(package_name="data-prep-sdk")
def cli() -> None:
    """Data Prep SDK -- regulatory-grade data preparation pipeline."""


@cli.group("lineage")
def lineage_cli() -> None:
    """Lineage manifest and catalog utilities."""


@lineage_cli.command("report")
@click.option(
    "--manifest",
    "-m",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Path to lineage_<run_id>.json manifest.",
)
@click.option(
    "--catalog-store",
    "-c",
    default=None,
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help="Catalog root directory containing _catalog.json (optional).",
)
@click.option(
    "--version-store",
    "-v",
    default=None,
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help="Optional version-store directory of *.json version records.",
)
@click.option(
    "--output",
    "-o",
    required=True,
    type=click.Path(path_type=Path),
    help="Output directory for report artifacts.",
)
@click.option(
    "--format",
    "output_formats",
    default="json,html,mermaid",
    show_default=True,
    help="Comma-separated: json, html, mermaid.",
)
@click.option(
    "--inspect-parquet",
    is_flag=True,
    default=False,
    help="Read Parquet column metadata for datasets with URIs (file must exist).",
)
def lineage_report(
    manifest: Path,
    catalog_store: Path | None,
    version_store: Path | None,
    output: Path,
    output_formats: str,
    inspect_parquet: bool,
) -> None:
    """Build lineage + catalog summary, Mermaid diagrams, and optional HTML."""
    from data_prep_sdk.lineage.summary import (
        build_lineage_summary,
        load_catalog_entries,
        load_manifest_path,
        to_mermaid_catalog_versions,
        to_mermaid_flowchart,
        to_mermaid_version_graph,
        write_html_report,
        write_summary_json,
    )

    fmt = {x.strip().lower() for x in output_formats.split(",") if x.strip()}
    invalid = fmt - {"json", "html", "mermaid"}
    if invalid:
        raise click.BadParameter(f"Unknown format(s): {invalid}")

    logger.info(
        "lineage_report_start",
        manifest=str(manifest),
        catalog_store=str(catalog_store) if catalog_store else None,
        version_store=str(version_store) if version_store else None,
        output=str(output),
        formats=sorted(fmt),
        inspect_parquet=inspect_parquet,
    )

    m = load_manifest_path(manifest)
    cat = load_catalog_entries(catalog_store) if catalog_store else []
    report = build_lineage_summary(
        m,
        cat,
        manifest_path=manifest,
        version_store_dir=version_store,
        inspect_parquet_uris=inspect_parquet,
    )

    output.mkdir(parents=True, exist_ok=True)
    if "json" in fmt:
        write_summary_json(report, output / "lineage_summary.json")
    if "mermaid" in fmt:
        (output / "lineage_flow.mmd").write_text(
            to_mermaid_flowchart(report), encoding="utf-8"
        )
        vg = to_mermaid_version_graph(report)
        if vg.strip():
            (output / "lineage_version_store.mmd").write_text(vg, encoding="utf-8")
        cg = to_mermaid_catalog_versions(report)
        if cg.strip():
            (output / "lineage_catalog_versions.mmd").write_text(cg, encoding="utf-8")
    if "html" in fmt:
        write_html_report(report, output / "lineage_report.html")

    logger.info(
        "lineage_report_done",
        run_id=report.run.run_id,
        output_dir=str(output),
    )
    click.echo(f"[lineage report] run_id={report.run.run_id} -> {output}")


@cli.command()
@click.option("--config", "-c", type=click.Path(exists=True), help="Path to YAML config file.")
@click.option("--input", "-i", type=click.Path(), help="Input file URI.")
@click.option("--output", "-o", type=click.Path(), help="Output directory.")
@click.option("--backend", default="pandas", type=click.Choice(["pandas", "spark"]), show_default=True)
@click.option("--run-name", default="", help="Optional run name.")
def prepare(
    config: str | None,
    input: str | None,
    output: str | None,
    backend: str,
    run_name: str,
) -> None:
    """Run a data preparation pipeline from a config file."""
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.contracts.enums import BackendType

    cli_overrides: dict[str, Any] = {}
    if input:
        cli_overrides.setdefault("input", {})["sources"] = [{"name": "cli_input", "uri": input}]
    if output:
        cli_overrides.setdefault("output", {})["base_uri"] = output
    if run_name:
        cli_overrides.setdefault("run", {})["run_name"] = run_name

    cfg = load_config(config, cli_overrides=cli_overrides)
    be = BackendType(backend)

    click.echo(f"[prepare] run_id={cfg.run.run_id} backend={be.value}")

    from data_prep_sdk.execution.runner import RunOrchestrator
    orchestrator = RunOrchestrator(cfg, backend=be)
    result = orchestrator.complete()
    click.echo(f"[prepare] {result.status_code.value}: {result.message}")


@cli.command()
@click.option("--config", "-c", type=click.Path(exists=True), required=True)
@click.option("--dataset", "-d", required=True, help="Dataset URI to validate.")
@click.option("--backend", default="pandas", type=click.Choice(["pandas", "spark"]))
def validate(config: str, dataset: str, backend: str) -> None:
    """Validate a dataset against schema rules."""
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.validate.pandera_adapter import validate_with_pandera
    from data_prep_sdk.contracts.enums import BackendType

    cfg = load_config(config)
    be = BackendType(backend)
    df = read_dataset(dataset, backend=be)
    result = validate_with_pandera(df, cfg.schema_, cfg.validation, be)
    click.echo(json.dumps({
        "passed": result.passed,
        "total_failures": result.total_failures,
    }, indent=2))


@cli.command()
@click.option("--config", "-c", type=click.Path(exists=True), required=True)
@click.option("--input", "-i", required=True, help="Input dataset URI.")
@click.option("--output", "-o", required=True, help="Output directory.")
@click.option("--backend", default="pandas", type=click.Choice(["pandas", "spark"]))
def compress(config: str, input: str, output: str, backend: str) -> None:
    """Compress a dataset for modeling."""
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.ingest.writers import write_dataset
    from data_prep_sdk.aggregate.compression import compress as run_compress
    from data_prep_sdk.contracts.compression_models import CompressionContract
    from data_prep_sdk.contracts.enums import BackendType, StorageFormat

    cfg = load_config(config)
    be = BackendType(backend)
    df = read_dataset(input, backend=be)
    contract = CompressionContract(
        mode=cfg.compression.mode,
        groupby_keys=cfg.compression.groupby_keys,
        target_column=cfg.compression.target_column,
        weight_type=cfg.compression.weight_type,
    )
    compressed_df, governance = run_compress(df, contract, be)
    write_dataset(compressed_df, output, backend=be, format=StorageFormat.PARQUET)
    click.echo(f"[compress] {governance.original_row_count} -> {governance.compressed_row_count} rows")


@cli.command()
@click.option("--base", required=True, help="Base version dataset URI.")
@click.option("--compare", required=True, help="Compare version dataset URI.")
@click.option("--base-version-id", default="base")
@click.option("--compare-version-id", default="compare")
@click.option("--config", "-c", type=click.Path(exists=True))
@click.option("--backend", default="pandas", type=click.Choice(["pandas", "spark"]))
def compare(
    base: str, compare: str, base_version_id: str,
    compare_version_id: str, config: str | None, backend: str
) -> None:
    """Compare two dataset versions."""
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.versioning.version_compare import compare_versions
    from data_prep_sdk.contracts.enums import BackendType

    cfg = load_config(config)
    be = BackendType(backend)
    df_base = read_dataset(base, backend=be)
    df_cmp = read_dataset(compare, backend=be)
    result = compare_versions(df_base, df_cmp, base_version_id, compare_version_id, cfg.compare_policy, be)
    click.echo(json.dumps({
        "row_count_delta": result.row_count_delta,
        "materiality_flags": result.materiality_flags,
    }, indent=2))


@cli.command()
@click.option("--config", "-c", type=click.Path(exists=True), required=True)
@click.option("--input", "-i", required=True, help="Input dataset URI.")
@click.option("--output", "-o", required=True, help="Output directory.")
@click.option("--backend", default="pandas", type=click.Choice(["pandas", "spark"]))
def rollup(config: str, input: str, output: str, backend: str) -> None:
    """Run a config-driven rollup/aggregation."""
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.ingest.writers import write_dataset
    from data_prep_sdk.aggregate.groupby_engine import run_aggregation
    from data_prep_sdk.contracts.aggregation_models import RollupSpec
    from data_prep_sdk.contracts.enums import BackendType, StorageFormat

    cfg = load_config(config)
    be = BackendType(backend)
    df = read_dataset(input, backend=be)
    spec = RollupSpec(groupby_keys=cfg.grain.entity_keys or [])
    result_df, _ = run_aggregation(df, spec, be)
    write_dataset(result_df, output, backend=be, format=StorageFormat.PARQUET)
    row_out = len(result_df) if be.value == "pandas" else result_df.count()
    click.echo(f"[rollup] {len(df) if be.value == 'pandas' else '?'} -> {row_out} rows")


@cli.command()
@click.option("--config", "-c", type=click.Path(exists=True), required=True)
@click.option("--existing", "-e", required=True, help="Existing dataset URI.")
@click.option("--new-data", "-n", required=True, help="New batch dataset URI.")
@click.option("--output", "-o", required=True, help="Output directory for extended dataset.")
@click.option("--batch-id", default=None, help="Batch identifier for idempotency.")
@click.option("--backend", default="pandas", type=click.Choice(["pandas", "spark"]))
def extend(config: str, existing: str, new_data: str, output: str, batch_id: str | None, backend: str) -> None:
    """Extend an existing dataset with a new batch (incremental append/upsert)."""
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.ingest.writers import write_dataset
    from data_prep_sdk.extension.extension_engine import ExtensionEngine
    from data_prep_sdk.contracts.enums import BackendType, StorageFormat

    cfg = load_config(config)
    be = BackendType(backend)
    df_existing = read_dataset(existing, backend=be)
    df_new = read_dataset(new_data, backend=be)
    engine = ExtensionEngine(cfg.extension, backend=be)
    result_df, entry = engine.extend(df_existing, df_new, batch_id=batch_id)
    write_dataset(result_df, output, backend=be, format=StorageFormat.PARQUET)
    click.echo(f"[extend] batch_id={entry.extension_batch_id} outcome={entry.reconciliation_outcome}")


@cli.command()
@click.option("--config", "-c", type=click.Path(exists=True), required=True)
@click.option("--target", "-t", required=True, help="Target dataset ID to rerun.")
@click.option("--change-signals", default=None, type=click.Path(exists=True),
              help="JSON file with change signals (rule_changed, schema_break, etc.).")
@click.option("--execute", is_flag=True, default=False, help="Execute the plan (default: dry-run / print plan).")
def rerun(config: str, target: str, change_signals: str | None, execute: bool) -> None:
    """Plan (and optionally execute) a rerun for an aggregation or compression."""
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.rerun.rerun_planner import RerunPlanner

    cfg = load_config(config)
    signals: dict[str, Any] = {}
    if change_signals:
        signals = json.loads(Path(change_signals).read_text())

    planner = RerunPlanner(cfg.rerun_policy)
    plan = planner.plan_aggregation_rerun(
        target_dataset_id=target,
        rule_changed=signals.get("rule_changed", False),
        join_changed=signals.get("join_changed", False),
        schema_break=signals.get("schema_break", False),
        changed_partitions=signals.get("changed_partitions"),
        changed_keys=signals.get("changed_keys"),
        reason=signals.get("reason", "cli_rerun"),
    )
    plan_dict = {
        "target_dataset_id": plan.target_dataset_id,
        "rerun_mode": plan.rerun_mode.value,
        "is_safe_partial": plan.is_safe_partial,
        "force_full_reason": plan.force_full_reason,
        "reason": plan.reason,
    }
    click.echo(json.dumps(plan_dict, indent=2))
    if execute:
        click.echo("[rerun] --execute flag set. Full execution engine not implemented; plan printed above.")


@cli.command()
@click.option("--store-path", required=True, help="Version store directory.")
@click.option("--version-id", required=True, help="Dataset version ID to tag.")
@click.option("--tag", required=True, help="Release tag name.")
@click.option("--run-id", default=None, help="Run ID for the release bundle.")
@click.option("--immutable", is_flag=True, default=True, help="Mark version immutable.")
@click.option("--output", "-o", default=None, help="Path to write ReleaseBundleManifest JSON.")
def release(
    store_path: str,
    version_id: str,
    tag: str,
    run_id: str | None,
    immutable: bool,
    output: str | None,
) -> None:
    """Tag a dataset version and create a release bundle manifest."""
    from data_prep_sdk.versioning.version_engine_base import ManualSnapshotEngine

    engine = ManualSnapshotEngine(store_path=store_path)
    tagged = engine.tag_version(version_id, tag=tag, immutable=immutable)
    bundle = engine.build_release_bundle(
        run_id=run_id or tagged.created_by_run_id or "cli_release",
        tag=tag,
        output_versions=[version_id],
    )
    result = {
        "bundle_id": bundle.bundle_id,
        "approval_tag": bundle.approval_tag,
        "output_dataset_versions": bundle.output_dataset_versions,
        "created_at": str(bundle.created_at),
    }
    click.echo(json.dumps(result, indent=2))
    if output:
        Path(output).write_text(json.dumps(bundle.model_dump(mode="json"), indent=2, default=str))
        click.echo(f"[release] bundle written to {output}")
