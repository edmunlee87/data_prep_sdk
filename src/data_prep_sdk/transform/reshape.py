"""Reshape transformations (URD 11.3).

Supports all reshape modes: wide-to-long, long-to-wide, event-to-panel,
event-to-snapshot, snapshot-to-panel, panel-to-survival, array explode/collapse.
"""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, ReshapeMode

logger = structlog.get_logger(__name__)


def reshape(
    df: AnyDataFrame,
    mode: ReshapeMode,
    backend: BackendType = BackendType.PANDAS,
    **kwargs: Any,
) -> AnyDataFrame:
    """Dispatcher for all reshape transformations.

    Args:
        df: Input DataFrame.
        mode: Reshape mode to apply.
        backend: Execution backend.
        **kwargs: Mode-specific parameters passed to the underlying function.

    Returns:
        Reshaped DataFrame.

    Raises:
        ValueError: If mode is not supported.

    Example:
        >>> long_df = reshape(wide_df, ReshapeMode.WIDE_TO_LONG,
        ...     id_vars=["account_id"], value_vars=["bal_1", "bal_2"])
    """
    _dispatch = {
        ReshapeMode.WIDE_TO_LONG: wide_to_long,
        ReshapeMode.LONG_TO_WIDE: long_to_wide,
        ReshapeMode.EVENT_TO_PANEL: event_to_panel,
        ReshapeMode.EVENT_TO_SNAPSHOT: event_to_snapshot,
        ReshapeMode.SNAPSHOT_TO_PANEL: snapshot_to_panel,
        ReshapeMode.PANEL_TO_SURVIVAL: panel_to_survival,
        ReshapeMode.ARRAY_EXPLODE: array_explode,
        ReshapeMode.ARRAY_COLLAPSE: array_collapse,
    }
    fn = _dispatch.get(mode)
    if fn is None:
        raise ValueError(
            f"Reshape mode '{mode.value}' is not implemented. "
            f"Supported modes: {[m.value for m in _dispatch]}"
        )
    logger.info("reshape", mode=mode.value, backend=backend.value)
    return fn(df, backend=backend, **kwargs)


def wide_to_long(
    df: AnyDataFrame,
    id_vars: list[str],
    value_vars: list[str],
    var_name: str = "variable",
    value_name: str = "value",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Melt wide DataFrame to long format.

    Args:
        df: Wide-format DataFrame.
        id_vars: Columns to keep as identifiers.
        value_vars: Columns to melt.
        var_name: Name of the variable column.
        value_name: Name of the value column.
        backend: Execution backend.

    Returns:
        Long-format DataFrame.
    """
    if backend == BackendType.PANDAS:
        import pandas as pd
        return pd.melt(df, id_vars=id_vars, value_vars=value_vars,
                       var_name=var_name, value_name=value_name)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import array, col as sc, lit, struct

        all_cols = [struct(lit(c).alias(var_name), sc(c).cast("string").alias(value_name))
                    for c in value_vars]
        stacked = df.select(*id_vars, array(*all_cols).alias("_tmp"))
        from pyspark.sql.functions import explode
        return (
            stacked
            .select(*id_vars, explode("_tmp").alias("_row"))
            .select(*id_vars, sc("_row." + var_name), sc("_row." + value_name))
        )
    raise ValueError(f"Unsupported backend: {backend}")


def long_to_wide(
    df: AnyDataFrame,
    index_cols: list[str],
    columns_col: str,
    values_col: str,
    agg_func: str = "first",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Pivot long DataFrame to wide format.

    Args:
        df: Long-format DataFrame.
        index_cols: Columns to use as index (grain keys).
        columns_col: Column whose values become new column names.
        values_col: Column whose values populate the pivot.
        agg_func: Aggregation function for duplicate grain ('first', 'sum', 'mean').
        backend: Execution backend.

    Returns:
        Wide-format DataFrame.
    """
    if backend == BackendType.PANDAS:
        import pandas as pd
        pivoted = df.pivot_table(
            index=index_cols, columns=columns_col, values=values_col, aggfunc=agg_func
        )
        pivoted.columns = [str(c) for c in pivoted.columns]
        return pivoted.reset_index()

    elif backend == BackendType.SPARK:
        agg_map = {"first": "first", "sum": "sum", "mean": "avg"}
        spark_agg = agg_map.get(agg_func, "first")
        return df.groupBy(index_cols).pivot(columns_col).agg({values_col: spark_agg})

    raise ValueError(f"Unsupported backend: {backend}")


def event_to_panel(
    df: AnyDataFrame,
    entity_key: str,
    event_date_col: str,
    panel_periods: list[str] | None = None,
    period_col: str = "period",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Convert event-level data to entity-period panel.

    Creates one row per (entity, period) where the period comes from
    the event date, optionally filtered to specified periods.

    Args:
        df: Event-level DataFrame.
        entity_key: Entity identifier column.
        event_date_col: Event date column (cast to period if needed).
        panel_periods: Explicit list of period strings to include.
        period_col: Output period column name.
        backend: Execution backend.

    Returns:
        Panel DataFrame with one row per (entity_key, period_col).
    """
    if backend == BackendType.PANDAS:
        import pandas as pd
        result = df.copy()
        result[period_col] = pd.to_datetime(result[event_date_col]).dt.to_period("M").astype(str)
        if panel_periods:
            result = result[result[period_col].isin(panel_periods)]
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, date_format
        result = df.withColumn(period_col, date_format(sc(event_date_col), "yyyy-MM"))
        if panel_periods:
            result = result.filter(sc(period_col).isin(panel_periods))
        return result

    raise ValueError(f"Unsupported backend: {backend}")


def event_to_snapshot(
    df: AnyDataFrame,
    entity_key: str,
    event_date_col: str,
    snapshot_date: str,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Filter events to produce a point-in-time snapshot.

    Args:
        df: Event-level DataFrame.
        entity_key: Entity identifier column.
        event_date_col: Event date column.
        snapshot_date: Snapshot cutoff date string (YYYY-MM-DD).
        backend: Execution backend.

    Returns:
        Snapshot DataFrame (events on or before snapshot_date).
    """
    if backend == BackendType.PANDAS:
        import pandas as pd
        cutoff = pd.Timestamp(snapshot_date)
        return df[pd.to_datetime(df[event_date_col]) <= cutoff].copy()

    elif backend == BackendType.SPARK:
        return df.filter(f"{event_date_col} <= '{snapshot_date}'")

    raise ValueError(f"Unsupported backend: {backend}")


def snapshot_to_panel(
    df: AnyDataFrame,
    entity_key: str,
    snapshot_date_col: str,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Convert snapshot data (one row per entity per snapshot date) to panel format.

    Ensures sorted entity-date ordering for lag/lead computation.

    Args:
        df: Snapshot DataFrame.
        entity_key: Entity identifier column.
        snapshot_date_col: Snapshot date column.
        backend: Execution backend.

    Returns:
        Panel DataFrame sorted by (entity_key, snapshot_date_col).
    """
    if backend == BackendType.PANDAS:
        return df.sort_values([entity_key, snapshot_date_col]).reset_index(drop=True)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc
        return df.orderBy(entity_key, snapshot_date_col)

    raise ValueError(f"Unsupported backend: {backend}")


def panel_to_survival(
    df: AnyDataFrame,
    entity_key: str,
    period_col: str,
    event_col: str,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Convert entity-period panel to survival-ready format.

    Groups panel rows into spells, assigns spell_id and duration.

    Args:
        df: Entity-period panel DataFrame.
        entity_key: Entity identifier column.
        period_col: Period column (sorted within entity).
        event_col: Event indicator column (0/1).
        backend: Execution backend.

    Returns:
        Survival DataFrame with spell_id and duration columns added.
    """
    if backend == BackendType.PANDAS:
        import pandas as pd
        result = df.sort_values([entity_key, period_col]).copy()
        result["spell_id"] = (
            result.groupby(entity_key)[event_col]
            .transform(lambda x: x.shift(1).fillna(0).cumsum())
            .astype(int)
        )
        result["spell_id"] = result[entity_key].astype(str) + "_" + result["spell_id"].astype(str)
        result["duration"] = result.groupby([entity_key, "spell_id"]).cumcount() + 1
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, lag, sum as spark_sum
        from pyspark.sql.window import Window

        w = Window.partitionBy(entity_key).orderBy(period_col)
        result = df.withColumn(
            "_event_lag", lag(sc(event_col), 1, 0).over(w)
        )
        w_cum = Window.partitionBy(entity_key).orderBy(period_col).rowsBetween(
            Window.unboundedPreceding, 0
        )
        result = result.withColumn("spell_id", spark_sum("_event_lag").over(w_cum).cast("int"))
        w_spell = Window.partitionBy([entity_key, "spell_id"]).orderBy(period_col)
        from pyspark.sql.functions import row_number
        result = result.withColumn("duration", row_number().over(w_spell))
        return result.drop("_event_lag")

    raise ValueError(f"Unsupported backend: {backend}")


def array_explode(
    df: AnyDataFrame,
    array_col: str,
    output_col: str = "element",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Explode an array/list column into individual rows.

    Args:
        df: Input DataFrame with array column.
        array_col: Column containing arrays/lists.
        output_col: Output element column name.
        backend: Execution backend.

    Returns:
        Exploded DataFrame.
    """
    if backend == BackendType.PANDAS:
        result = df.explode(array_col)
        if output_col != array_col:
            result = result.rename(columns={array_col: output_col})
        return result.reset_index(drop=True)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, explode
        return df.withColumn(output_col, explode(sc(array_col))).drop(array_col)

    raise ValueError(f"Unsupported backend: {backend}")


def array_collapse(
    df: AnyDataFrame,
    groupby_keys: list[str],
    collect_col: str,
    output_col: str = "collected",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Collapse a column into arrays per group.

    Args:
        df: Input DataFrame.
        groupby_keys: Columns to group by.
        collect_col: Column to collect into arrays.
        output_col: Output array column name.
        backend: Execution backend.

    Returns:
        Collapsed DataFrame with one row per group.
    """
    if backend == BackendType.PANDAS:
        return (
            df.groupby(groupby_keys)[collect_col]
            .apply(list)
            .reset_index()
            .rename(columns={collect_col: output_col})
        )

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import collect_list
        return df.groupBy(groupby_keys).agg(collect_list(collect_col).alias(output_col))

    raise ValueError(f"Unsupported backend: {backend}")
