"""Lineage manifest + catalog summary, Mermaid diagrams, and HTML report."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import structlog
from pydantic import Field

from data_prep_sdk.contracts.common_models import ImmutableModel
from data_prep_sdk.contracts.lineage_models import LineageManifest
from data_prep_sdk.lineage.catalog import CatalogEntry as _CatalogEntry

logger = structlog.get_logger(__name__)

_DEFAULT_REDACT_KEYS = frozenset(
    {"password", "secret", "token", "api_key", "authorization"}
)


def _sanitize_mermaid_id(raw: str) -> str:
    """Build a stable Mermaid node ID (alphanumeric + underscore)."""
    s = re.sub(r"[^a-zA-Z0-9_]+", "_", raw.strip())
    if not s:
        return "node_unknown"
    if s[0].isdigit():
        s = "n_" + s
    return s[:120]


def _escape_mermaid_label(text: str, max_len: int = 200) -> str:
    """Escape text for use inside Mermaid double-quoted labels."""
    t = text.replace("\\", "/").replace('"', "'")
    if len(t) > max_len:
        t = t[: max_len - 3] + "..."
    return t


def _parse_iso_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    v = value.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(v)
    except ValueError:
        return None


def load_manifest_path(path: str | Path) -> LineageManifest:
    """Load a :class:`LineageManifest` from JSON on disk.

    Args:
        path: Path to ``lineage_<run_id>.json``.

    Returns:
        Parsed manifest.

    Raises:
        FileNotFoundError: If the file does not exist.
        pydantic.ValidationError: If JSON does not match the manifest schema.
    """
    p = Path(path)
    raw = json.loads(p.read_text(encoding="utf-8"))
    return LineageManifest.model_validate(raw)


def load_catalog_entries(store_path: str | Path) -> list[_CatalogEntry]:
    """Load ``_catalog.json`` under a catalog store directory.

    If the file is missing, returns an empty list (manifest-only report).

    Args:
        store_path: Root directory that contains or will contain ``_catalog.json``.

    Returns:
        List of catalog entries (possibly empty).
    """
    cat_file = Path(store_path) / "_catalog.json"
    if not cat_file.exists():
        logger.info("lineage_summary_catalog_missing", path=str(cat_file))
        return []
    try:
        raw: list[dict[str, Any]] = json.loads(
            cat_file.read_text(encoding="utf-8")
        )
        return [_CatalogEntry.from_dict(r) for r in raw]
    except Exception as exc:
        logger.warning(
            "lineage_summary_catalog_load_failed",
            path=str(cat_file),
            error=str(exc),
        )
        return []


def dedupe_catalog_entries(
    entries: Iterable[_CatalogEntry],
) -> tuple[list[_CatalogEntry], list[str]]:
    """Keep one row per ``(dataset_id, version_id)`` — latest by timestamp.

    Args:
        entries: Raw catalog rows (may contain duplicates from repeated registers).

    Returns:
        Tuple of deduplicated entries and human-readable notes about deduplication.
    """
    best: dict[tuple[str, str], _CatalogEntry] = {}
    notes: list[str] = []
    for e in entries:
        key = (e.dataset_id, e.version_id)
        prev = best.get(key)
        if prev is None:
            best[key] = e
            continue
        ts_new = _parse_iso_ts(e.timestamp)
        ts_old = _parse_iso_ts(prev.timestamp)
        if ts_new is not None and ts_old is not None:
            if ts_new >= ts_old:
                best[key] = e
                notes.append(
                    f"Deduped catalog: kept newer timestamp for {key[0]}@{key[1]}"
                )
            else:
                notes.append(
                    f"Deduped catalog: kept older timestamp for {key[0]}@{key[1]}"
                )
        else:
            best[key] = e
            notes.append(
                f"Deduped catalog: ambiguous timestamps for {key[0]}@{key[1]}; kept last seen"
            )
    return list(best.values()), notes


def _redact_parameters(
    params: dict[str, Any],
    redact_keys: frozenset[str] | None,
) -> dict[str, Any]:
    keys = redact_keys or _DEFAULT_REDACT_KEYS
    out: dict[str, Any] = {}
    for k, v in params.items():
        lk = k.lower()
        if any(rk in lk for rk in keys):
            out[k] = "<redacted>"
        elif isinstance(v, dict):
            out[k] = _redact_parameters(v, keys)
        else:
            out[k] = v
    return out


class LineageReportRun(ImmutableModel):
    """Run-level metadata for a summary report."""

    run_id: str
    manifest_path: str | None = None
    manifest_created_at: datetime | None = None


class LineageReportStep(ImmutableModel):
    """One transformation step (aligned with ``TransformationStepLog``)."""

    step_index: int
    step_id: str
    step_name: str
    step_type: str
    input_dataset_id: str | None = None
    output_dataset_id: str | None = None
    input_dataset_version_id: str | None = None
    output_dataset_version_id: str | None = None
    parameters: dict[str, Any] = Field(default_factory=dict)
    row_count_before: int | None = None
    row_count_after: int | None = None
    row_delta: int | None = None
    retention_ratio: float | None = None


class LineageReportDataset(ImmutableModel):
    """Merged view of a dataset version (entities + catalog)."""

    dataset_id: str
    version_id: str | None = None
    uri: str | None = None
    schema_signature: str | None = None
    row_count: int | None = None
    run_id: str | None = None
    timestamp: str | None = None
    source: str = "merged"  # "entity" | "catalog" | "merged"
    parent_dataset_ids: list[str] = Field(default_factory=list)


class GraphEdge(ImmutableModel):
    """Directed edge for pipeline visualization."""

    from_id: str
    to_id: str
    via_step_id: str
    step_index: int
    step_type: str
    step_name: str


class DatasetVersionTimeline(ImmutableModel):
    """Ordered versions for one logical dataset from the catalog."""

    dataset_id: str
    versions: list[dict[str, Any]] = Field(default_factory=list)


class VersionStoreRecord(ImmutableModel):
    """Slim view of a version-store JSON file."""

    file_path: str
    dataset_version_id: str
    parent_dataset_version_ids: list[str] = Field(default_factory=list)
    schema_signature: str | None = None
    created_by_run_id: str | None = None


class LineageSummaryReport(ImmutableModel):
    """Full lineage + catalog summary suitable for JSON export.

    Attributes:
        run: Run identifier and manifest path metadata.
        steps: Ordered transformation steps with row deltas and redacted parameters.
        datasets: Merged entity + catalog rows keyed by ``dataset_id`` and ``version_id``.
        graph_edges: Directed edges for pipeline visualization (includes optional
            ``entity_parent`` links for multi-input datasets).
        versioning: Per-dataset version lists from the deduplicated catalog.
        version_store: Optional version-engine JSON records (parent version links).
        warnings: Heuristic match failures and catalog deduplication notes.
        generation_time_utc: When the report was built.
        sdk_version: Installed ``data-prep-sdk`` version when available.
        columns_preview: Optional Parquet column name/type lists keyed by
            ``dataset_id@version_id``.
    """

    run: LineageReportRun
    steps: list[LineageReportStep] = Field(default_factory=list)
    datasets: list[LineageReportDataset] = Field(default_factory=list)
    graph_edges: list[GraphEdge] = Field(default_factory=list)
    versioning: list[DatasetVersionTimeline] = Field(default_factory=list)
    version_store: list[VersionStoreRecord] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    generation_time_utc: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    sdk_version: str = ""
    columns_preview: dict[str, list[dict[str, str]]] = Field(default_factory=dict)


def _catalog_index(
    entries: list[_CatalogEntry],
) -> dict[tuple[str, str], _CatalogEntry]:
    d: dict[tuple[str, str], _CatalogEntry] = {}
    deduped, _ = dedupe_catalog_entries(entries)
    for e in deduped:
        d[(e.dataset_id, e.version_id)] = e
    return d


def _find_catalog_row(
    manifest_run_id: str,
    dataset_id: str | None,
    version_id: str | None,
    cat_index: dict[tuple[str, str], _CatalogEntry],
    entries_by_dataset: dict[str, list[_CatalogEntry]],
) -> _CatalogEntry | None:
    if not dataset_id:
        return None
    if version_id:
        hit = cat_index.get((dataset_id, version_id))
        if hit:
            return hit
    # Fallback: same run_id + dataset_id, latest by timestamp
    cands = [
        e
        for e in entries_by_dataset.get(dataset_id, [])
        if e.run_id == manifest_run_id
    ]
    if not cands:
        cands = entries_by_dataset.get(dataset_id, [])
    if not cands:
        return None
    return max(
        cands,
        key=lambda e: (_parse_iso_ts(e.timestamp) or datetime.min.replace(tzinfo=timezone.utc)),
    )


def _build_entries_by_dataset(
    entries: list[_CatalogEntry],
) -> dict[str, list[_CatalogEntry]]:
    by_ds: dict[str, list[_CatalogEntry]] = {}
    for e in entries:
        by_ds.setdefault(e.dataset_id, []).append(e)
    return by_ds


def load_version_store_dir(
    directory: str | Path | None,
) -> list[VersionStoreRecord]:
    """Load JSON version records from a directory (non-recursive).

    Each ``*.json`` file is expected to contain ``dataset_version_id`` and
    optionally ``parent_dataset_version_ids``.

    Args:
        directory: Path to the version store, or None to skip.

    Returns:
        Parsed records; empty if directory is None or missing.
    """
    if directory is None:
        return []
    root = Path(directory)
    if not root.is_dir():
        logger.warning(
            "lineage_summary_version_store_not_dir",
            path=str(root),
        )
        return []
    out: list[VersionStoreRecord] = []
    for fp in sorted(root.glob("*.json")):
        try:
            raw = json.loads(fp.read_text(encoding="utf-8"))
        except Exception as exc:
            logger.warning(
                "lineage_summary_version_store_file_skip",
                path=str(fp),
                error=str(exc),
            )
            continue
        vid = raw.get("dataset_version_id")
        if not vid:
            continue
        out.append(
            VersionStoreRecord(
                file_path=str(fp),
                dataset_version_id=str(vid),
                parent_dataset_version_ids=list(
                    raw.get("parent_dataset_version_ids") or []
                ),
                schema_signature=raw.get("schema_signature"),
                created_by_run_id=raw.get("created_by_run_id"),
            )
        )
    return out


def build_lineage_summary(
    manifest: LineageManifest,
    catalog_entries: list[_CatalogEntry] | None = None,
    *,
    manifest_path: str | Path | None = None,
    version_store_dir: str | Path | None = None,
    redact_parameter_keys: frozenset[str] | None = None,
    inspect_parquet_uris: bool = False,
    parquet_uri_resolver: Callable[[str], str] | None = None,
) -> LineageSummaryReport:
    """Merge manifest step logs with catalog entries into one report.

    Catalog rows are deduplicated by ``(dataset_id, version_id)`` keeping the
    latest ``timestamp`` when both parse as ISO-8601.

    Args:
        manifest: Parsed lineage manifest.
        catalog_entries: Entries from ``_catalog.json`` (or empty).
        manifest_path: Optional path string for audit metadata.
        version_store_dir: Optional directory of version JSON files.
        redact_parameter_keys: Lowercase substring keys to redact in ``parameters``.
        inspect_parquet_uris: If True, read Parquet file metadata for column previews.
        parquet_uri_resolver: Map catalog URI to filesystem path; defaults to Path(uri).

    Returns:
        :class:`LineageSummaryReport`.

    Example:
        >>> from pathlib import Path
        >>> from data_prep_sdk.lineage.summary import (
        ...     load_manifest_path,
        ...     load_catalog_entries,
        ...     build_lineage_summary,
        ... )
        >>> m = load_manifest_path(Path("output/lineage/lineage_run.json"))
        >>> cat = load_catalog_entries(Path("output/catalog_store"))
        >>> report = build_lineage_summary(m, cat, manifest_path="output/lineage/lineage_run.json")
    """
    from importlib.metadata import version as pkg_version

    catalog_entries = catalog_entries or []
    deduped, dedupe_notes = dedupe_catalog_entries(catalog_entries)
    cat_index = _catalog_index(deduped)
    by_ds = _build_entries_by_dataset(catalog_entries)

    warnings: list[str] = list(dedupe_notes)
    run_meta = LineageReportRun(
        run_id=manifest.run_id,
        manifest_path=str(manifest_path) if manifest_path else None,
        manifest_created_at=manifest.created_at,
    )

    steps_out: list[LineageReportStep] = []
    edges: list[GraphEdge] = []

    for idx, sl in enumerate(manifest.step_logs):
        rb, ra = sl.row_count_before, sl.row_count_after
        delta = None
        ratio = None
        if rb is not None and ra is not None:
            delta = ra - rb
            if rb > 0:
                ratio = round(ra / rb, 6)

        params = _redact_parameters(
            dict(sl.parameters), redact_parameter_keys or _DEFAULT_REDACT_KEYS
        )
        steps_out.append(
            LineageReportStep(
                step_index=idx,
                step_id=sl.step_id,
                step_name=sl.step_name,
                step_type=sl.step_type.value
                if hasattr(sl.step_type, "value")
                else str(sl.step_type),
                input_dataset_id=sl.input_dataset_id,
                output_dataset_id=sl.output_dataset_id,
                input_dataset_version_id=sl.input_dataset_version_id,
                output_dataset_version_id=sl.output_dataset_version_id,
                parameters=params,
                row_count_before=rb,
                row_count_after=ra,
                row_delta=delta,
                retention_ratio=ratio,
            )
        )

        out_ds = sl.output_dataset_id
        in_ds = sl.input_dataset_id
        stname = sl.step_name
        stype = (
            sl.step_type.value
            if hasattr(sl.step_type, "value")
            else str(sl.step_type)
        )
        if out_ds:
            src = in_ds if in_ds else "__source__"
            edges.append(
                GraphEdge(
                    from_id=src,
                    to_id=out_ds,
                    via_step_id=sl.step_id,
                    step_index=idx,
                    step_type=stype,
                    step_name=stname,
                )
            )

    # Supplement edges from entities' parent_dataset_ids (multi-input / joins)
    seen = {(e.from_id, e.to_id, e.via_step_id) for e in edges}
    for ent in manifest.entities:
        cid = ent.dataset_id
        for pid in ent.parent_dataset_ids:
            key = (pid, cid, f"entity:{ent.lineage_id}")
            if key not in seen:
                edges.append(
                    GraphEdge(
                        from_id=pid,
                        to_id=cid,
                        via_step_id=ent.lineage_id,
                        step_index=-1,
                        step_type="entity_parent",
                        step_name="parent_link",
                    )
                )
                seen.add(key)

    # Datasets: entities + catalog matches
    dataset_map: dict[str, LineageReportDataset] = {}

    def upsert_dataset(
        dataset_id: str,
        version_id: str | None,
        *,
        uri: str | None = None,
        schema_sig: str | None = None,
        row_count: int | None = None,
        run_id: str | None = None,
        timestamp: str | None = None,
        source: str,
        parents: list[str] | None = None,
    ) -> None:
        key = f"{dataset_id}::{version_id or ''}"
        prev = dataset_map.get(key)
        parents = parents or []
        if prev is None:
            dataset_map[key] = LineageReportDataset(
                dataset_id=dataset_id,
                version_id=version_id,
                uri=uri,
                schema_signature=schema_sig,
                row_count=row_count,
                run_id=run_id,
                timestamp=timestamp,
                source=source,
                parent_dataset_ids=list(parents),
            )
        else:
            merged_parents = (
                list(dict.fromkeys(prev.parent_dataset_ids + parents))
                if parents
                else list(prev.parent_dataset_ids)
            )
            sig = (
                schema_sig if schema_sig is not None else prev.schema_signature
            )
            dataset_map[key] = prev.model_copy(
                update={
                    "uri": uri if uri is not None else prev.uri,
                    "schema_signature": sig,
                    "row_count": row_count
                    if row_count is not None
                    else prev.row_count,
                    "run_id": run_id if run_id is not None else prev.run_id,
                    "timestamp": timestamp if timestamp is not None else prev.timestamp,
                    "parent_dataset_ids": merged_parents,
                    "source": "merged",
                }
            )

    for ent in manifest.entities:
        upsert_dataset(
            ent.dataset_id,
            ent.dataset_version_id,
            uri=ent.dataset_physical_location,
            schema_sig=ent.schema_signature,
            run_id=ent.run_id,
            parents=list(ent.parent_dataset_ids),
            source="entity",
        )

    for e in deduped:
        upsert_dataset(
            e.dataset_id,
            e.version_id,
            uri=e.uri,
            schema_sig=e.schema_signature,
            row_count=e.row_count,
            run_id=e.run_id,
            timestamp=e.timestamp,
            source="catalog",
        )

    # Enrich step outputs with catalog when version known
    for sl in manifest.step_logs:
        if sl.output_dataset_id and sl.output_dataset_version_id:
            row = cat_index.get((sl.output_dataset_id, sl.output_dataset_version_id))
            if row:
                upsert_dataset(
                    sl.output_dataset_id,
                    sl.output_dataset_version_id,
                    uri=row.uri,
                    schema_sig=row.schema_signature,
                    row_count=row.row_count,
                    run_id=row.run_id,
                    timestamp=row.timestamp,
                    source="catalog",
                )
            else:
                warnings.append(
                    f"No catalog row for output {sl.output_dataset_id}@"
                    f"{sl.output_dataset_version_id}"
                )
        elif sl.output_dataset_id:
            row = _find_catalog_row(
                manifest.run_id,
                sl.output_dataset_id,
                sl.output_dataset_version_id,
                cat_index,
                by_ds,
            )
            if row:
                upsert_dataset(
                    sl.output_dataset_id,
                    row.version_id,
                    uri=row.uri,
                    schema_sig=row.schema_signature,
                    row_count=row.row_count,
                    run_id=row.run_id,
                    timestamp=row.timestamp,
                    source="catalog",
                )
            else:
                warnings.append(
                    f"Heuristic: no catalog match for output dataset "
                    f"{sl.output_dataset_id}"
                )

    datasets_sorted = sorted(
        dataset_map.values(),
        key=lambda d: (d.dataset_id, d.version_id or ""),
    )

    # Versioning timelines per dataset_id from raw catalog order (deduped)
    timelines: dict[str, list[dict[str, Any]]] = {}
    for e in sorted(
        deduped,
        key=lambda x: (_parse_iso_ts(x.timestamp) or datetime.min.replace(tzinfo=timezone.utc)),
    ):
        timelines.setdefault(e.dataset_id, []).append(
            {
                "version_id": e.version_id,
                "uri": e.uri,
                "run_id": e.run_id,
                "row_count": e.row_count,
                "schema_signature": e.schema_signature,
                "timestamp": e.timestamp,
            }
        )

    versioning = [
        DatasetVersionTimeline(dataset_id=ds, versions=vers)
        for ds, vers in sorted(timelines.items())
    ]

    vs_records = load_version_store_dir(version_store_dir)

    sdk_ver = ""
    try:
        sdk_ver = pkg_version("data-prep-sdk")
    except Exception:
        sdk_ver = ""

    columns_preview: dict[str, list[dict[str, str]]] = {}
    if inspect_parquet_uris:
        resolver = parquet_uri_resolver or (lambda u: u)
        for ds in datasets_sorted:
            if not ds.uri:
                continue
            key = f"{ds.dataset_id}@{ds.version_id or 'unknown'}"
            cols = _read_parquet_columns_preview(resolver(ds.uri))
            if cols:
                columns_preview[key] = cols

    return LineageSummaryReport(
        run=run_meta,
        steps=steps_out,
        datasets=datasets_sorted,
        graph_edges=edges,
        versioning=versioning,
        version_store=vs_records,
        warnings=warnings,
        sdk_version=sdk_ver,
        columns_preview=columns_preview,
    )


def _read_parquet_columns_preview(uri: str) -> list[dict[str, str]]:
    """Read column names and types from Parquet metadata only."""
    try:
        import pyarrow.parquet as pq
    except ImportError:
        logger.warning("lineage_summary_pyarrow_missing")
        return []
    path = Path(uri)
    if not path.is_file():
        return []
    try:
        pf = pq.ParquetFile(path)
        sch = pf.schema_arrow
        return [
            {"name": sch.field(i).name, "type": str(sch.field(i).type)}
            for i in range(sch.num_fields)
        ]
    except Exception as exc:
        logger.warning(
            "lineage_summary_parquet_inspect_failed",
            uri=uri,
            error=str(exc),
        )
        return []


def to_mermaid_flowchart(report: LineageSummaryReport) -> str:
    """Render pipeline edges as a Mermaid ``flowchart LR`` diagram.

    One node per logical ``dataset_id`` in the pipeline (catalog may list
    multiple versions of the same id; labels pick the max ``row_count``).

    Args:
        report: Built summary report.

    Returns:
        Mermaid source string.
    """
    lines = ["flowchart LR"]

    def node_label(dataset_id: str) -> str:
        if dataset_id == "__source__":
            return "source"
        return _escape_mermaid_label(dataset_id)

    # One Mermaid node per dataset_id (avoid duplicate defs for multi-version catalog rows)
    by_logical: dict[str, list[LineageReportDataset]] = {}
    for ds in report.datasets:
        by_logical.setdefault(ds.dataset_id, []).append(ds)

    for logical_id, group in sorted(by_logical.items()):
        nid = _sanitize_mermaid_id(logical_id)
        best = max(
            group,
            key=lambda d: (d.row_count or -1, d.timestamp or ""),
        )
        extra = []
        if best.row_count is not None:
            extra.append(f"rows={best.row_count}")
        if best.schema_signature:
            extra.append("schema=..." + best.schema_signature[-8:])
        if len(group) > 1:
            extra.append(f"versions={len(group)}")
        lab = node_label(logical_id)
        if extra:
            lab = f"{lab}<br/>{' | '.join(extra)}"
        lines.append(f'    {nid}["{lab}"]')

    src_id = _sanitize_mermaid_id("__source__")
    if any(e.from_id == "__source__" for e in report.graph_edges):
        lines.append(f'    {src_id}["{_escape_mermaid_label("source")}"]')

    for e in report.graph_edges:
        if e.step_index < 0 and e.step_type == "entity_parent":
            continue
        fid = _sanitize_mermaid_id(e.from_id)
        tid = _sanitize_mermaid_id(e.to_id)
        elab = _escape_mermaid_label(
            f"{e.step_index}: {e.step_type}" + (f" | {e.step_name}" if e.step_name else "")
        )
        lines.append(f"    {fid} -->|\"{elab}\"| {tid}")

    return "\n".join(lines) + "\n"


def to_mermaid_version_graph(report: LineageSummaryReport) -> str:
    """Render version-store parent links as Mermaid ``flowchart TB``."""
    if not report.version_store:
        return ""
    lines: list[str] = ["flowchart TB"]
    for rec in report.version_store:
        nid = _sanitize_mermaid_id(rec.dataset_version_id)
        lab = _escape_mermaid_label(rec.dataset_version_id[:16] + "…")
        lines.append(f'    {nid}["{lab}"]')
    ids = {rec.dataset_version_id for rec in report.version_store}
    for rec in report.version_store:
        tid = _sanitize_mermaid_id(rec.dataset_version_id)
        for pid in rec.parent_dataset_version_ids:
            if pid not in ids:
                pnid = _sanitize_mermaid_id(pid)
                plab = _escape_mermaid_label(pid[:16] + "…")
                lines.append(f'    {pnid}["{plab}"]')
            fid = _sanitize_mermaid_id(pid)
            lines.append(f"    {fid} --> {tid}")
    return "\n".join(lines) + "\n"


def to_mermaid_catalog_versions(report: LineageSummaryReport) -> str:
    """Render catalog version timelines (one chain per dataset_id)."""
    lines: list[str] = ["flowchart LR"]
    for tl in report.versioning:
        ds_safe = _sanitize_mermaid_id(tl.dataset_id)
        prev_nid: str | None = None
        for i, ver in enumerate(tl.versions):
            vid = str(ver.get("version_id", f"v{i}"))
            nid = _sanitize_mermaid_id(f"{tl.dataset_id}_{vid}_{i}")
            rc = ver.get("row_count")
            lab = _escape_mermaid_label(f"{vid} (rows={rc})")
            lines.append(f'    {nid}["{lab}"]')
            if prev_nid:
                lines.append(f"    {prev_nid} --> {nid}")
            prev_nid = nid
        if tl.versions:
            lines.append(
                f'    anchor_{ds_safe}["{_escape_mermaid_label(tl.dataset_id)}"]'
            )
            first = _sanitize_mermaid_id(
                f"{tl.dataset_id}_{tl.versions[0].get('version_id', 'v0')}_0"
            )
            lines.append(f"    anchor_{ds_safe} --> {first}")
    return "\n".join(lines) + "\n" if len(lines) > 1 else ""


HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>Lineage report — {run_id}</title>
  <script type="module">
    import mermaid from 'https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.esm.min.mjs';
    mermaid.initialize({{ startOnLoad: true, theme: 'neutral' }});
  </script>
  <style>
    body {{ font-family: system-ui, sans-serif; margin: 1.5rem; max-width: 1200px; }}
    table {{ border-collapse: collapse; width: 100%; margin: 1rem 0; font-size: 0.9rem; }}
    th, td {{ border: 1px solid #ccc; padding: 0.4rem 0.6rem; text-align: left; }}
    th {{ background: #f0f0f0; }}
    pre.mermaid {{ background: #fafafa; padding: 1rem; overflow: auto; }}
    .meta {{ color: #555; font-size: 0.85rem; }}
    h2 {{ margin-top: 1.5rem; }}
  </style>
</head>
<body>
  <h1>Lineage &amp; catalog summary</h1>
  <p class="meta">run_id: <code>{run_id}</code> | SDK: {sdk_version} | generated: {gen_time}</p>
  <p class="meta">manifest: {manifest_path}</p>
  <h2>Pipeline</h2>
  <pre class="mermaid">
{flow_mermaid}
  </pre>
  <h2>Version store (if provided)</h2>
  <pre class="mermaid">
{version_mermaid}
  </pre>
  <h2>Catalog version chains</h2>
  <pre class="mermaid">
{catalog_mermaid}
  </pre>
  <h2>Steps</h2>
  {steps_table}
  <h2>Datasets</h2>
  {datasets_table}
  <h2>Warnings</h2>
  <ul>{warnings_html}</ul>
</body>
</html>
"""


def _html_table_rows(headers: list[str], rows: list[list[Any]]) -> str:
    th = "".join(f"<th>{h}</th>" for h in headers)
    body = ""
    for row in rows:
        cells = "".join(f"<td>{_html_escape(str(c))}</td>" for c in row)
        body += f"<tr>{cells}</tr>"
    return f"<thead><tr>{th}</tr></thead><tbody>{body}</tbody>"


def _html_escape(s: str) -> str:
    return (
        s.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def write_html_report(
    report: LineageSummaryReport,
    output_path: str | Path,
    *,
    flow_mermaid: str | None = None,
    version_mermaid: str | None = None,
    catalog_mermaid: str | None = None,
) -> Path:
    """Write a standalone HTML file with Mermaid diagrams and tables.

    Args:
        report: Summary report.
        output_path: Destination ``.html`` path.
        flow_mermaid: Override pipeline diagram (default: :func:`to_mermaid_flowchart`).
        version_mermaid: Override version-store diagram.
        catalog_mermaid: Override catalog timeline diagram.

    Returns:
        Path written.
    """
    flow_mermaid = flow_mermaid or to_mermaid_flowchart(report)
    version_mermaid = version_mermaid or to_mermaid_version_graph(report)
    if not version_mermaid.strip():
        version_mermaid = "flowchart TB\\n    empty[\"(no version store files)\"]"
    catalog_mermaid = catalog_mermaid or to_mermaid_catalog_versions(report)
    if not catalog_mermaid.strip():
        catalog_mermaid = "flowchart TB\\n    empty2[\"(no catalog versions)\"]"

    step_headers = [
        "idx",
        "step_name",
        "step_type",
        "input",
        "output",
        "rows_before",
        "rows_after",
        "delta",
    ]
    step_rows: list[list[Any]] = []
    for s in report.steps:
        step_rows.append(
            [
                s.step_index,
                s.step_name,
                s.step_type,
                s.input_dataset_id or "",
                s.output_dataset_id or "",
                s.row_count_before,
                s.row_count_after,
                s.row_delta,
            ]
        )
    steps_table = f"<table>{_html_table_rows(step_headers, step_rows)}</table>"

    ds_headers = [
        "dataset_id",
        "version_id",
        "row_count",
        "schema_signature",
        "uri",
    ]
    ds_rows = [
        [
            d.dataset_id,
            d.version_id or "",
            d.row_count,
            (d.schema_signature or "")[:24] + "…"
            if d.schema_signature and len(d.schema_signature) > 24
            else (d.schema_signature or ""),
            d.uri or "",
        ]
        for d in report.datasets
    ]
    datasets_table = f"<table>{_html_table_rows(ds_headers, ds_rows)}</table>"

    warnings_html = "".join(
        f"<li>{_html_escape(w)}</li>" for w in report.warnings
    ) or "<li>(none)</li>"

    html = HTML_TEMPLATE.format(
        run_id=_html_escape(report.run.run_id),
        sdk_version=_html_escape(report.sdk_version or "unknown"),
        gen_time=_html_escape(
            report.generation_time_utc.isoformat().replace("+00:00", "Z")
        ),
        manifest_path=_html_escape(report.run.manifest_path or "(inline)"),
        flow_mermaid=flow_mermaid.rstrip(),
        version_mermaid=version_mermaid.rstrip(),
        catalog_mermaid=catalog_mermaid.rstrip(),
        steps_table=steps_table,
        datasets_table=datasets_table,
        warnings_html=warnings_html,
    )
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(html, encoding="utf-8")
    logger.info("lineage_html_report_written", path=str(out))
    return out


def write_summary_json(
    report: LineageSummaryReport,
    output_path: str | Path,
) -> Path:
    """Serialize report to deterministic JSON (``sort_keys`` at all object levels)."""
    raw = report.model_dump(mode="json")
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(raw, indent=2, sort_keys=True, default=str),
        encoding="utf-8",
    )
    logger.info("lineage_summary_json_written", path=str(path))
    return path
