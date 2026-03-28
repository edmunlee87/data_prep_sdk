"""Cohort dataset builder (URD 8.5)."""

from __future__ import annotations

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType
from data_prep_sdk.config.schemas import CohortConfig

logger = structlog.get_logger(__name__)


def build_cohort(
    df: AnyDataFrame,
    entity_key: str,
    config: CohortConfig,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Build a cohort-aligned panel from origination-anchored data.

    Assigns each entity to a cohort based on its origination date and expands
    the data across a cohort window, adding ``cohort_label`` and
    ``months_since_origination`` columns.

    Args:
        df: Source DataFrame with entity and origination date columns.
        entity_key: Entity identifier column.
        config: Cohort configuration with origination_date_col and
            cohort_window_months.
        backend: Execution backend.

    Returns:
        Cohort-aligned DataFrame with cohort_label and months_since_origination.

    Raises:
        ValueError: If origination_date_col is not set in config.

    Example:
        >>> cohort_df = build_cohort(df, "account_id", config)
    """
    if not config.origination_date_col:
        raise ValueError(
            "CohortConfig.origination_date_col is required. "
            "Set cohort.origination_date_col in your config."
        )

    orig_col = config.origination_date_col

    if backend == BackendType.PANDAS:
        import pandas as pd
        result = df.copy()
        result[orig_col] = pd.to_datetime(result[orig_col])

        # Cohort label: year-month of origination
        result["cohort_label"] = result[orig_col].dt.to_period("M").astype(str)

        # Expand across cohort window: create one row per (entity, month_offset)
        expanded_rows = []
        for _, row in result.iterrows():
            orig = row[orig_col]
            for m in range(config.cohort_window_months + 1):
                new_row = row.to_dict()
                new_row["months_since_origination"] = m
                expanded_rows.append(new_row)
        if expanded_rows:
            result = pd.DataFrame(expanded_rows).reset_index(drop=True)
        else:
            result["months_since_origination"] = 0

        logger.info(
            "cohort_built",
            cohort_window_months=config.cohort_window_months,
            entity_count=result[entity_key].nunique(),
            backend=backend.value,
        )

        from data_prep_sdk.lineage.session import LineageSession

        session = LineageSession.get()
        if session is not None:
            session.capture_step(
                "build_cohort",
                StepType.COHORT_BUILD,
                df,
                result,
                {"origination_date_col": orig_col, **config.model_dump()},
            )
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import (
            col as sc,
            date_format,
            lit,
            sequence,
            explode,
            add_months,
        )
        # Cohort label from origination date
        result = df.withColumn("cohort_label", date_format(sc(orig_col).cast("date"), "yyyy-MM"))
        # Expand window using sequence + explode
        result = result.withColumn(
            "_month_offsets",
            sequence(lit(0), lit(config.cohort_window_months)),
        ).withColumn(
            "months_since_origination",
            explode("_month_offsets"),
        ).drop("_month_offsets")
        logger.info(
            "cohort_built",
            cohort_window_months=config.cohort_window_months,
            backend=backend.value,
        )

        from data_prep_sdk.lineage.session import LineageSession

        session = LineageSession.get()
        if session is not None:
            session.capture_step(
                "build_cohort",
                StepType.COHORT_BUILD,
                df,
                result,
                {"origination_date_col": orig_col, **config.model_dump()},
            )
        return result

    raise ValueError(f"Unsupported backend: {backend}")
