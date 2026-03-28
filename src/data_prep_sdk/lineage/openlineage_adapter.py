"""Optional OpenLineage adapter for Spark listener integration (URD 33.5).

Emits ``RunEvent`` / ``InputDataset`` / ``OutputDataset`` records compatible
with the OpenLineage specification if ``openlineage-python`` is installed.
No runtime internet access is required.  All emission is attempted locally
or via the configured transport URL.

Usage::

    from data_prep_sdk.lineage.openlineage_adapter import emit_lineage_event

    emit_lineage_event(entity, namespace="my_company", transport_url=None)

If ``openlineage-python`` is not installed the call is a no-op and a debug
message is logged.  This keeps the SDK fully air-gapped compatible.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import structlog

if TYPE_CHECKING:
    from data_prep_sdk.contracts.lineage_models import LineageEntity, LineageManifest

logger = structlog.get_logger(__name__)


def _openlineage_available() -> bool:
    try:
        import openlineage.client  # noqa: F401
        return True
    except ImportError:
        return False


def emit_lineage_event(
    entity: "LineageEntity",
    *,
    namespace: str = "data_prep_sdk",
    transport_url: str | None = None,
    job_name: str | None = None,
) -> bool:
    """Emit an OpenLineage RunEvent for a single LineageEntity.

    If ``openlineage-python`` is not installed, logs a debug message and
    returns False without raising.

    Args:
        entity: SDK LineageEntity to translate into an OpenLineage event.
        namespace: OpenLineage namespace (typically the company or team name).
        transport_url: Optional HTTP transport URL.  If None, emits to stdout
            or any ambient OpenLineage transport configured via environment vars.
        job_name: Optional job name override (defaults to entity.dataset_logical_name).

    Returns:
        True if the event was emitted, False if openlineage-python is not installed.

    Example:
        >>> success = emit_lineage_event(entity, namespace="acme_corp")
    """
    if not _openlineage_available():
        logger.debug(
            "openlineage_skipped",
            reason="openlineage-python not installed",
            install_hint="pip install 'data-prep-sdk[lineage]'",
        )
        return False

    try:
        from openlineage.client import OpenLineageClient
        from openlineage.client.run import (
            RunEvent,
            RunState,
            Run,
            Job,
        )
        from openlineage.client.facet import (
            DataSourceDatasetFacet,
        )
        from openlineage.client.dataset import Dataset as OLDataset

        client = OpenLineageClient.from_environment()
        if transport_url:
            from openlineage.client.transport.http import HttpTransport, HttpConfig
            client = OpenLineageClient(transport=HttpTransport(HttpConfig(url=transport_url)))

        name = job_name or entity.dataset_logical_name or entity.dataset_id or "unknown_job"

        input_datasets = [
            OLDataset(
                namespace=namespace,
                name=pid,
                facets={
                    "dataSource": DataSourceDatasetFacet(
                        name=pid,
                        uri=entity.dataset_physical_location or pid,
                    )
                },
            )
            for pid in (entity.parent_dataset_ids or [])
        ]

        output_datasets = [
            OLDataset(
                namespace=namespace,
                name=entity.dataset_id,
                facets={
                    "dataSource": DataSourceDatasetFacet(
                        name=entity.dataset_id,
                        uri=entity.dataset_physical_location or entity.dataset_id,
                    )
                },
            )
        ]

        event = RunEvent(
            eventType=RunState.COMPLETE,
            eventTime=str(entity.created_timestamp) if entity.created_timestamp else "",
            run=Run(runId=entity.run_id or ""),
            job=Job(namespace=namespace, name=name),
            inputs=input_datasets,
            outputs=output_datasets,
        )

        client.emit(event)
        logger.info(
            "openlineage_event_emitted",
            dataset_id=entity.dataset_id,
            run_id=entity.run_id,
            namespace=namespace,
        )
        return True

    except Exception as exc:
        logger.warning("openlineage_emit_failed", error=str(exc))
        return False


def emit_manifest(
    manifest: "LineageManifest",
    *,
    namespace: str = "data_prep_sdk",
    transport_url: str | None = None,
) -> int:
    """Emit OpenLineage events for all entities in a LineageManifest.

    Args:
        manifest: SDK LineageManifest.
        namespace: OpenLineage namespace.
        transport_url: Optional HTTP transport URL.

    Returns:
        Number of events successfully emitted.

    Example:
        >>> count = emit_manifest(manifest, namespace="acme")
    """
    if not _openlineage_available():
        logger.debug("openlineage_manifest_skipped", reason="openlineage-python not installed")
        return 0
    emitted = 0
    for entity in manifest.entities:
        if emit_lineage_event(entity, namespace=namespace, transport_url=transport_url):
            emitted += 1
    logger.info("openlineage_manifest_emitted", count=emitted, total=len(manifest.entities))
    return emitted
