"""Panel dataset builder (URD 8.2)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType
from data_prep_sdk.config.schemas import PanelConfig

logger = structlog.get_logger(__name__)


def build_panel(
    df: AnyDataFrame,
    config: PanelConfig,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Build an entity-period panel dataset.

    Enforces entity-period grain, detects missing periods, and optionally
    computes lag features and months-on-book.

    Args:
        df: Source event or account-level DataFrame.
        config: Panel configuration.
        backend: Execution backend.

    Returns:
        Panel DataFrame with one row per (entity, period), sorted and
        optionally enriched with lag and months-on-book columns.

    Raises:
        ValueError: If required config fields (entity_keys, period_column) are missing.

    Example:
        >>> panel_df = build_panel(df, config)
    """
    if not config.entity_keys:
        raise ValueError(
            "PanelConfig.entity_keys is required for build_panel. "
            "Set panel.entity_keys in your config."
        )
    if not config.period_column:
        raise ValueError(
            "PanelConfig.period_column is required for build_panel. "
            "Set panel.period_column in your config."
        )

    result = _sort_panel(df, config.entity_keys, config.period_column, backend)

    if config.generate_months_on_book and config.origination_date_col:
        from data_prep_sdk.transform.temporal import add_months_on_book
        result = add_months_on_book(
            result,
            config.origination_date_col,
            config.period_column,
            output_col=config.months_on_book_col,
            backend=backend,
        )

    if config.lag_columns and config.max_lag > 0:
        from data_prep_sdk.transform.temporal import add_lag
        lags = list(range(1, config.max_lag + 1))
        result = add_lag(
            result,
            config.entity_keys[0],
            config.period_column,
            config.lag_columns,
            lags,
            backend,
        )

    if config.rolling_window and config.lag_columns:
        from data_prep_sdk.transform.temporal import add_rolling
        result = add_rolling(
            result,
            config.entity_keys[0],
            config.period_column,
            config.lag_columns,
            [config.rolling_window],
            "mean",
            backend,
        )

    _log_missing_periods(result, config, backend)
    logger.info(
        "panel_built",
        entity_keys=config.entity_keys,
        period_column=config.period_column,
        backend=backend.value,
    )

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "build_panel",
            StepType.PANEL_BUILD,
            df,
            result,
            config.model_dump(),
        )

    return result


def build_balanced_panel(
    df: AnyDataFrame,
    entity_key: str | list[str],
    period_col: str,
    period_values: list | None = None,
    fill_value: float | None = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Create a balanced panel where every entity has a row for every period.

    Performs a cross-join of all unique entity values × all unique period
    values (or a supplied ``period_values`` list), then left-joins the
    existing data.  Missing cells are filled with ``fill_value`` (default
    ``NaN``).

    Args:
        df: Input panel DataFrame (may be unbalanced).
        entity_key: Entity identifier column(s).
        period_col: Period column.
        period_values: Explicit list of periods to use.  If ``None``, the
            set of all periods already present in ``df`` is used.
        fill_value: Value to fill into numeric columns where a
            (entity, period) combination did not exist.  ``None`` keeps
            ``NaN``.
        backend: Execution backend.

    Returns:
        Balanced panel DataFrame with one row per (entity × period).

    Example:
        >>> balanced = build_balanced_panel(df, "account_id", "period")
    """
    keys = [entity_key] if isinstance(entity_key, str) else list(entity_key)
    logger.info("build_balanced_panel", entity_key=keys, period_col=period_col)

    if backend == BackendType.PANDAS:
        import pandas as pd

        entities = df[keys].drop_duplicates()
        periods = pd.DataFrame(
            {period_col: period_values if period_values is not None else df[period_col].unique()}
        )
        entities["_cross_key"] = 1
        periods["_cross_key"] = 1
        full_grid = entities.merge(periods, on="_cross_key").drop(columns="_cross_key")
        result = full_grid.merge(df, on=keys + [period_col], how="left")
        if fill_value is not None:
            numeric_cols = result.select_dtypes(include="number").columns.tolist()
            for col in numeric_cols:
                if col not in keys + [period_col]:
                    result[col] = result[col].fillna(fill_value)
        result = result.sort_values(keys + [period_col]).reset_index(drop=True)

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, lit

        spark = df.sparkSession
        entities = df.select(*keys).distinct()
        if period_values is not None:
            periods = spark.createDataFrame(
                [{period_col: p} for p in period_values]
            )
        else:
            periods = df.select(period_col).distinct()

        entities = entities.withColumn("_ck", lit(1))
        periods = periods.withColumn("_ck", lit(1))
        full_grid = entities.join(periods, on="_ck").drop("_ck")
        result = full_grid.join(df, on=keys + [period_col], how="left")
        if fill_value is not None:
            numeric_cols = [
                f.name for f in result.schema.fields
                if str(f.dataType) in ("DoubleType()", "FloatType()",
                                       "LongType()", "IntegerType()")
                and f.name not in keys + [period_col]
            ]
            result = result.fillna(fill_value, subset=numeric_cols)
        result = result.orderBy(*keys, period_col)
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "build_balanced_panel",
            StepType.BALANCED_PANEL_BUILD,
            df,
            result,
            {
                "entity_key": keys,
                "period_col": period_col,
                "fill_value": fill_value,
            },
        )

    return result


def compute_transition_matrix(
    df: AnyDataFrame,
    entity_key: str | list[str],
    period_col: str,
    state_col: str,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Compute a period-over-period state transition (migration) matrix.

    Self-joins the panel on consecutive periods by entity to find every
    ``(state_t → state_t+1)`` transition.  Returns a tidy DataFrame with
    columns ``state_from``, ``state_to``, and ``count``, which can be
    pivoted to the familiar roll-rate / migration matrix format.

    Args:
        df: Panel DataFrame with one row per (entity, period) containing
            a discrete state column.
        entity_key: Entity identifier column(s).
        period_col: Period column (must be sortable/orderable).
        state_col: Discrete state column (e.g. delinquency bucket,
            credit grade, product status).
        backend: Execution backend.

    Returns:
        Tidy transition count DataFrame with columns
        ``["state_from", "state_to", "count"]``.

    Example:
        >>> matrix = compute_transition_matrix(df, "account_id", "period", "dq_bucket")
        >>> matrix.pivot(index="state_from", columns="state_to", values="count")
    """
    keys = [entity_key] if isinstance(entity_key, str) else list(entity_key)
    logger.info("compute_transition_matrix", entity_key=keys, state_col=state_col)

    if backend == BackendType.PANDAS:
        sorted_df = df.sort_values(keys + [period_col])
        # Add next-period state within each entity
        sorted_df = sorted_df.copy()
        sorted_df["_state_next"] = sorted_df.groupby(keys)[state_col].shift(-1)
        transitions = sorted_df.dropna(subset=["_state_next"]).copy()
        transitions = transitions.rename(columns={state_col: "state_from", "_state_next": "state_to"})
        result = (
            transitions.groupby(["state_from", "state_to"], as_index=False)
            .size()
            .rename(columns={"size": "count"})
            .sort_values(["state_from", "state_to"])
            .reset_index(drop=True)
        )

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import lag as spark_lag, col as sc
        from pyspark.sql.window import Window

        w = Window.partitionBy(*keys).orderBy(period_col)
        result = df.withColumn(
            "_state_next", spark_lag(state_col, -1).over(w)
        )
        result = result.dropna(subset=["_state_next"])
        result = (
            result
            .withColumnRenamed(state_col, "state_from")
            .withColumnRenamed("_state_next", "state_to")
            .groupBy("state_from", "state_to")
            .count()
            .orderBy("state_from", "state_to")
        )
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "compute_transition_matrix",
            StepType.TRANSITION_MATRIX,
            df,
            result,
            {
                "entity_key": keys,
                "period_col": period_col,
                "state_col": state_col,
            },
        )

    return result


def _sort_panel(
    df: AnyDataFrame,
    entity_keys: list[str],
    period_col: str,
    backend: BackendType,
) -> AnyDataFrame:
    if backend == BackendType.PANDAS:
        return df.sort_values(entity_keys + [period_col]).reset_index(drop=True)
    elif backend == BackendType.SPARK:
        return df.orderBy(*entity_keys, period_col)
    raise ValueError(f"Unsupported backend: {backend}")


def _log_missing_periods(
    df: AnyDataFrame,
    config: PanelConfig,
    backend: BackendType,
) -> None:
    """Log a warning if any entity appears to have missing periods."""
    if backend != BackendType.PANDAS or not config.entity_keys or not config.period_column:
        return
    try:
        import pandas as pd
        entity_col = config.entity_keys[0]
        counts = df.groupby(entity_col)[config.period_column].nunique()
        min_count = int(counts.min())
        max_count = int(counts.max())
        if min_count != max_count:
            logger.warning(
                "panel_unbalanced",
                min_periods=min_count,
                max_periods=max_count,
                note="Some entities have fewer periods than others.",
            )
    except Exception:
        pass
