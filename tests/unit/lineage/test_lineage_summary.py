"""Tests for lineage + catalog summary and Mermaid export."""

from __future__ import annotations

import json
from pathlib import Path

from data_prep_sdk.lineage.summary import (
    build_lineage_summary,
    dedupe_catalog_entries,
    load_catalog_entries,
    load_manifest_path,
    to_mermaid_flowchart,
    write_summary_json,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "lineage_report"


def test_linear_pipeline_steps_and_edges() -> None:
    manifest = load_manifest_path(FIXTURES / "linear_manifest.json")
    raw_cat = json.loads((FIXTURES / "linear_catalog.json").read_text(encoding="utf-8"))
    from data_prep_sdk.lineage.catalog import CatalogEntry

    entries = [CatalogEntry.from_dict(r) for r in raw_cat]
    report = build_lineage_summary(
        manifest,
        entries,
        manifest_path=FIXTURES / "linear_manifest.json",
    )
    assert len(report.steps) == 3
    assert report.steps[0].step_type == "ingest"
    assert report.steps[0].row_delta is None
    assert report.steps[2].row_delta == -90
    # step edges + no entity edges
    assert len([e for e in report.graph_edges if e.step_index >= 0]) == 3


def test_catalog_dedupe() -> None:
    from data_prep_sdk.lineage.catalog import CatalogEntry

    e1 = CatalogEntry(
        "out",
        "v-out",
        "u1",
        run_id="r",
        row_count=10,
        schema_signature="abc",
        timestamp="2026-01-01T00:00:00+00:00",
    )
    e2 = CatalogEntry(
        "out",
        "v-out",
        "u1",
        run_id="r",
        row_count=10,
        schema_signature="abc",
        timestamp="2026-01-01T00:00:01+00:00",
    )
    deduped, notes = dedupe_catalog_entries([e1, e2])
    assert len(deduped) == 1
    assert deduped[0].timestamp == e2.timestamp
    assert notes


def test_mermaid_contains_sanitized_labels() -> None:
    manifest = load_manifest_path(FIXTURES / "linear_manifest.json")
    report = build_lineage_summary(manifest, [], manifest_path=FIXTURES / "linear_manifest.json")
    mm = to_mermaid_flowchart(report)
    assert "flowchart LR" in mm
    assert "standardize" in mm or "clean" in mm
    assert "__source__" in mm


def test_join_entity_parent_edge() -> None:
    manifest = load_manifest_path(FIXTURES / "join_manifest.json")
    report = build_lineage_summary(manifest, [], manifest_path=FIXTURES / "join_manifest.json")
    parents_to_join = [
        e for e in report.graph_edges if e.to_id == "joined" and e.from_id == "right_tbl"
    ]
    assert parents_to_join


def test_manifest_only_no_catalog() -> None:
    manifest = load_manifest_path(FIXTURES / "linear_manifest.json")
    report = build_lineage_summary(manifest, [], manifest_path=FIXTURES / "linear_manifest.json")
    assert report.run.run_id == "test-linear-run"


def test_write_summary_json_roundtrip(tmp_path: Path) -> None:
    manifest = load_manifest_path(FIXTURES / "linear_manifest.json")
    report = build_lineage_summary(manifest, [], manifest_path=FIXTURES / "linear_manifest.json")
    p = tmp_path / "out.json"
    write_summary_json(report, p)
    data = json.loads(p.read_text(encoding="utf-8"))
    assert data["run"]["run_id"] == "test-linear-run"


def test_load_catalog_from_store_path(tmp_path: Path) -> None:
    store = tmp_path / "store"
    store.mkdir()
    cat = [
        {
            "dataset_id": "a",
            "version_id": "v1",
            "uri": "x",
            "run_id": "r",
            "row_count": 1,
            "schema_signature": None,
            "timestamp": "2026-01-01T00:00:00+00:00",
        }
    ]
    (store / "_catalog.json").write_text(json.dumps(cat), encoding="utf-8")
    entries = load_catalog_entries(store)
    assert len(entries) == 1
    assert entries[0].dataset_id == "a"


def test_empty_step_logs() -> None:
    from data_prep_sdk.contracts.lineage_models import LineageManifest

    m = LineageManifest(run_id="empty", entities=[], step_logs=[])
    report = build_lineage_summary(m)
    assert report.steps == []
    assert to_mermaid_flowchart(report).startswith("flowchart LR")
