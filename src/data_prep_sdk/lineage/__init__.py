"""Lineage package."""

from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
from data_prep_sdk.lineage.catalog import DatasetCatalog
from data_prep_sdk.lineage.lineage_tracker import LineageTracker
from data_prep_sdk.lineage.openlineage_adapter import emit_lineage_event, emit_manifest
from data_prep_sdk.lineage.reproducer import InsufficientLineageError, LineageReproducer
from data_prep_sdk.lineage.session import LineageSession
from data_prep_sdk.lineage.summary import (
    LineageSummaryReport,
    build_lineage_summary,
    load_catalog_entries,
    load_manifest_path,
    load_version_store_dir,
    to_mermaid_catalog_versions,
    to_mermaid_flowchart,
    to_mermaid_version_graph,
    write_html_report,
    write_summary_json,
)

__all__ = [
    "LineageTracker",
    "AuditBundle",
    "write_audit_bundle",
    "emit_lineage_event",
    "emit_manifest",
    "LineageReproducer",
    "InsufficientLineageError",
    "LineageSession",
    "DatasetCatalog",
    "LineageSummaryReport",
    "build_lineage_summary",
    "load_catalog_entries",
    "load_manifest_path",
    "load_version_store_dir",
    "to_mermaid_flowchart",
    "to_mermaid_version_graph",
    "to_mermaid_catalog_versions",
    "write_html_report",
    "write_summary_json",
]
