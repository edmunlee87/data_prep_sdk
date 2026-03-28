"""Survival/spell dataset builder (URD 8.4, 17)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, DurationUnit, StepType, SurvivalOutputMode
from data_prep_sdk.config.schemas import SurvivalConfig

logger = structlog.get_logger(__name__)


def build_spell_dataset(
    df: AnyDataFrame,
    config: SurvivalConfig,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Build a survival/spell dataset from entity-level records.

    Supports:
    - spell_id assignment
    - duration calculation
    - censoring marker
    - optional discrete-time hazard panel output

    Args:
        df: Input entity-level or entity-period DataFrame.
        config: Survival configuration.
        backend: Execution backend.

    Returns:
        Survival dataset in the requested output mode.

    Raises:
        ValueError: If required config fields are missing.

    Example:
        >>> survival_df = build_spell_dataset(accounts_df, config)
    """
    _validate_config(config)

    if config.output_mode == SurvivalOutputMode.DISCRETE_TIME_HAZARD_PANEL.value:
        result = _build_discrete_time_panel(df, config, backend)
    elif config.output_mode == SurvivalOutputMode.ENTITY_SPELL_SUMMARY.value:
        result = _build_entity_spell_summary(df, config, backend)
    elif config.output_mode == SurvivalOutputMode.EVENT_HISTORY.value:
        result = _build_event_history(df, config, backend)
    else:
        result = _build_entity_spell_summary(df, config, backend)

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "build_spell_dataset",
            StepType.SURVIVAL_SPELL,
            df,
            result,
            config.model_dump(),
        )

    return result


def _validate_config(config: SurvivalConfig) -> None:
    if not config.entity_key:
        raise ValueError(
            "SurvivalConfig.entity_key is required. "
            "Set survival.entity_key in your config."
        )
    if not config.spell_start_col:
        raise ValueError(
            "SurvivalConfig.spell_start_col is required. "
            "Set survival.spell_start_col in your config."
        )


def _build_entity_spell_summary(
    df: AnyDataFrame, config: SurvivalConfig, backend: BackendType
) -> AnyDataFrame:
    """Build entity-spell summary with duration and event indicator."""
    if backend == BackendType.PANDAS:
        import pandas as pd
        result = df.copy()
        start = pd.to_datetime(result[config.spell_start_col])
        if config.spell_end_col and config.spell_end_col in result.columns:
            end = pd.to_datetime(result[config.spell_end_col])
        else:
            # Broadcast scalar to Series, matching tz of start if needed
            now = pd.Timestamp.now()
            if start.dt.tz is not None:
                now = now.tz_localize(start.dt.tz)
            end = pd.Series([now] * len(result), index=result.index)

        if config.duration_unit == DurationUnit.DAYS.value:
            result["duration"] = (end - start).dt.days
        elif config.duration_unit == DurationUnit.WEEKS.value:
            result["duration"] = (end - start).dt.days // 7
        elif config.duration_unit == DurationUnit.MONTHS.value:
            result["duration"] = (
                (end.dt.year - start.dt.year) * 12 + (end.dt.month - start.dt.month)
            )
        else:
            result["duration"] = (end - start).dt.days // 90

        if config.event_col and config.event_col in result.columns:
            result["event_indicator"] = (result[config.event_col] == config.event_value).astype(int)
            result["censored"] = (result[config.event_col] == config.censoring_value).astype(int)

        return result
    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, datediff, months_between, lit, when
        result = df
        start_col = config.spell_start_col
        end_col = config.spell_end_col or "current_date()"

        if config.duration_unit == DurationUnit.DAYS.value:
            result = result.withColumn("duration", datediff(sc(end_col), sc(start_col)))
        elif config.duration_unit == DurationUnit.MONTHS.value:
            result = result.withColumn(
                "duration", months_between(sc(end_col), sc(start_col)).cast("int")
            )
        else:
            result = result.withColumn("duration", datediff(sc(end_col), sc(start_col)))

        if config.event_col and config.event_col in df.columns:
            result = result.withColumn(
                "event_indicator",
                when(sc(config.event_col) == config.event_value, 1).otherwise(0),
            )
        return result
    raise ValueError(f"Unsupported backend: {backend}")


def _build_discrete_time_panel(
    df: AnyDataFrame, config: SurvivalConfig, backend: BackendType
) -> AnyDataFrame:
    """Build discrete-time hazard panel (one row per entity per period)."""
    # Build spell summary first, then expand to panel
    summary = _build_entity_spell_summary(df, config, backend)

    if backend == BackendType.PANDAS:
        import pandas as pd
        rows = []
        for _, row in summary.iterrows():
            duration = int(row.get("duration", 1))
            event_indicator = int(row.get("event_indicator", 0))
            for t in range(1, max(1, duration) + 1):
                new_row = row.to_dict()
                new_row["period"] = t
                new_row["event_at_period"] = 1 if (t == duration and event_indicator == 1) else 0
                rows.append(new_row)
        return pd.DataFrame(rows)

    elif backend == BackendType.SPARK:
        # Spark: generate sequence of periods using array + explode
        from pyspark.sql.functions import sequence, lit, col as sc, explode, when
        result = summary.withColumn(
            "_periods", sequence(lit(1), sc("duration").cast("int"))
        )
        result = result.select("*", explode("_periods").alias("period")).drop("_periods")
        result = result.withColumn(
            "event_at_period",
            when((sc("period") == sc("duration")) & (sc("event_indicator") == 1), 1).otherwise(0)
        )
        return result
    raise ValueError(f"Unsupported backend: {backend}")


def _build_event_history(
    df: AnyDataFrame, config: SurvivalConfig, backend: BackendType
) -> AnyDataFrame:
    """Return event history -- pass-through with standard columns enforced."""
    return _build_entity_spell_summary(df, config, backend)


def add_censoring_flag(
    df: AnyDataFrame,
    duration_col: str,
    event_col: str,
    max_duration: float,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Add a right-censoring indicator column.

    A record is right-censored when the event was not observed (``event == 0``)
    and its duration has reached the study's maximum follow-up horizon
    (``duration >= max_duration``).

    Adds a boolean column ``is_censored``.

    Args:
        df: Survival DataFrame with one row per spell.
        duration_col: Column containing observed duration (time-to-event or
            time-to-censoring).
        event_col: Binary event indicator column (1 = event occurred, 0 = no event).
        max_duration: Maximum study duration (administrative censoring horizon).
        backend: Execution backend.

    Returns:
        DataFrame with an ``is_censored`` boolean column added.

    Example:
        >>> df = add_censoring_flag(df, "duration", "default_flag", max_duration=60)
    """
    logger.debug(
        "add_censoring_flag",
        duration_col=duration_col,
        event_col=event_col,
        max_duration=max_duration,
    )
    if backend == BackendType.PANDAS:
        result = df.copy()
        result["is_censored"] = (
            (result[event_col] == 0) & (result[duration_col] >= max_duration)
        )
    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import col as sc, when

        result = df.withColumn(
            "is_censored",
            when((sc(event_col) == 0) & (sc(duration_col) >= max_duration), True).otherwise(False),
        )
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "add_censoring_flag",
            StepType.CENSORING_FLAG,
            df,
            result,
            {
                "duration_col": duration_col,
                "event_col": event_col,
                "max_duration": max_duration,
            },
        )

    return result


def compute_empirical_hazard(
    df: AnyDataFrame,
    duration_col: str,
    event_col: str,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Compute empirical discrete-time hazard rates.

    Calculates ``h(t) = events_at_t / at_risk_at_t`` for each distinct
    duration value.  "At risk" at time ``t`` means all spells with
    ``duration >= t``.

    Returns a summary DataFrame with columns:
    ``["duration", "at_risk", "events", "hazard_rate", "survival"]``.

    ``survival`` is the Kaplan-Meier product limit estimator cumulated
    over the returned duration values.

    Args:
        df: Survival DataFrame with one row per spell.
        duration_col: Observed duration column.
        event_col: Binary event indicator (1 = event, 0 = censored/no event).
        backend: Execution backend.  For Spark, the computation is collected
            to the driver (the result is always a small summary table).

    Returns:
        Tidy summary DataFrame with empirical hazard and survival estimates.

    Example:
        >>> hazard_df = compute_empirical_hazard(survival_df, "duration", "default_flag")
    """
    logger.debug("compute_empirical_hazard", duration_col=duration_col, event_col=event_col)

    if backend == BackendType.PANDAS:
        import pandas as pd

        durations = sorted(df[duration_col].dropna().unique())
        rows = []
        for t in durations:
            at_risk = int((df[duration_col] >= t).sum())
            events = int(
                ((df[duration_col] == t) & (df[event_col] == 1)).sum()
            )
            hazard = events / at_risk if at_risk > 0 else float("nan")
            rows.append(
                {"duration": t, "at_risk": at_risk, "events": events, "hazard_rate": hazard}
            )
        result = pd.DataFrame(rows)
        # Kaplan-Meier product-limit survival
        survival = 1.0
        survivals = []
        for hz in result["hazard_rate"]:
            survival *= 1 - (hz if not pd.isna(hz) else 0)
            survivals.append(survival)
        result["survival"] = survivals

    elif backend == BackendType.SPARK:
        # Collect to driver — result is always a small table
        import pandas as pd

        pdf = df.select(duration_col, event_col).toPandas()
        result = compute_empirical_hazard(pdf, duration_col, event_col, backend=BackendType.PANDAS)
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    # empirical_hazard is a summary side-output; we still log the step for audit
    from data_prep_sdk.lineage.session import LineageSession

    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            "compute_empirical_hazard",
            StepType.EMPIRICAL_HAZARD,
            df,
            result,
            {"duration_col": duration_col, "event_col": event_col},
        )

    return result


# Optional: lifelines integration adapter
def fit_kaplan_meier(
    df: AnyDataFrame,
    duration_col: str = "duration",
    event_col: str = "event_indicator",
) -> Any:
    """Fit a Kaplan-Meier survival curve using lifelines.

    Args:
        df: pandas survival DataFrame with duration and event columns.
        duration_col: Duration column name.
        event_col: Event indicator column name (1=event, 0=censored).

    Returns:
        lifelines.KaplanMeierFitter instance (fitted).

    Raises:
        ImportError: If lifelines is not installed.

    Example:
        >>> kmf = fit_kaplan_meier(survival_df)
        >>> kmf.plot_survival_function()
    """
    try:
        from lifelines import KaplanMeierFitter
    except ImportError as exc:
        raise ImportError(
            "lifelines is required for Kaplan-Meier fitting. "
            "Install with: pip install 'data-prep-sdk[survival]'"
        ) from exc

    kmf = KaplanMeierFitter()
    kmf.fit(df[duration_col], event_observed=df[event_col])
    return kmf
