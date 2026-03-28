"""Snapshot dataset builder (URD 8.5)."""

from __future__ import annotations

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType
from data_prep_sdk.config.schemas import SnapshotConfig

logger = structlog.get_logger(__name__)


def build_snapshot(
    df: AnyDataFrame,
    entity_key: str,
    event_date_col: str,
    config: SnapshotConfig,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Build one or more point-in-time snapshots from event-level data.

    For each reporting date in config, filters events to that cutoff date and
    appends a ``reporting_date`` column.  Unions across all dates to produce
    a multi-snapshot panel.

    Args:
        df: Event-level DataFrame.
        entity_key: Entity identifier column.
        event_date_col: Event date column.
        config: Snapshot configuration with reporting_date_col and/or
            reporting_dates list.
        backend: Execution backend.

    Returns:
        Snapshot DataFrame with a ``reporting_date`` column identifying the
        snapshot, sorted by (entity_key, reporting_date).

    Raises:
        ValueError: If neither reporting_date_col nor reporting_dates is set.

    Example:
        >>> snapshot_df = build_snapshot(df, "account_id", "event_date", config)
    """
    if not config.reporting_dates and not config.reporting_date_col:
        raise ValueError(
            "SnapshotConfig requires at least one of: reporting_dates list or "
            "reporting_date_col.  Set snapshot.reporting_dates in your config."
        )

    reporting_dates = config.reporting_dates
    if not reporting_dates and config.reporting_date_col:
        # Derive from the column in df
        if backend == BackendType.PANDAS:
            reporting_dates = (
                df[config.reporting_date_col].drop_duplicates().astype(str).sort_values().tolist()
            )
        elif backend == BackendType.SPARK:
            reporting_dates = [
                row[0]
                for row in df.select(config.reporting_date_col).distinct().orderBy(config.reporting_date_col).collect()
            ]

    if not reporting_dates:
        raise ValueError("No reporting dates could be resolved from SnapshotConfig.")

    snapshots = [
        _single_snapshot(df, entity_key, event_date_col, str(d), backend)
        for d in reporting_dates
    ]
    result = _union_snapshots(snapshots, backend)

    logger.info(
        "snapshots_built",
        reporting_dates=reporting_dates,
        backend=backend.value,
    )

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "build_snapshot",
            StepType.SNAPSHOT_BUILD,
            df,
            result,
            {
                "entity_key": entity_key,
                "event_date_col": event_date_col,
                **config.model_dump(),
            },
        )

    return result


def _single_snapshot(
    df: AnyDataFrame,
    entity_key: str,
    event_date_col: str,
    snapshot_date: str,
    backend: BackendType,
) -> AnyDataFrame:
    """Filter df to events on or before snapshot_date and tag with reporting_date."""
    if backend == BackendType.PANDAS:
        import pandas as pd
        cutoff = pd.Timestamp(snapshot_date)
        col = pd.to_datetime(df[event_date_col])
        # Handle tz-aware columns by making cutoff tz-aware too
        if col.dt.tz is not None and cutoff.tzinfo is None:
            cutoff = cutoff.tz_localize(col.dt.tz)
        snap = df[col <= cutoff].copy()
        snap["reporting_date"] = snapshot_date
        return snap
    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import lit
        snap = df.filter(f"{event_date_col} <= '{snapshot_date}'")
        return snap.withColumn("reporting_date", lit(snapshot_date))
    raise ValueError(f"Unsupported backend: {backend}")


def _union_snapshots(
    snapshots: list[AnyDataFrame],
    backend: BackendType,
) -> AnyDataFrame:
    if not snapshots:
        raise ValueError("No snapshot DataFrames to union.")
    if backend == BackendType.PANDAS:
        import pandas as pd
        return pd.concat(snapshots, ignore_index=True)
    result = snapshots[0]
    for snap in snapshots[1:]:
        result = result.union(snap)
    return result
