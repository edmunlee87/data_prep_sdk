"""Config-driven join and append engine.

Supports left, right, inner, outer, anti, semi, cross, and append (union)
for both pandas and PySpark backends.  Auto-captures lineage when a
:class:`~data_prep_sdk.lineage.session.LineageSession` is active.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StepType

if TYPE_CHECKING:
    from data_prep_sdk.config.schemas import JoinConfig, JoinsConfig
    from data_prep_sdk.lineage.catalog import DatasetCatalog

logger = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Public constants
# ---------------------------------------------------------------------------

SUPPORTED_JOIN_TYPES: frozenset[str] = frozenset(
    {"left", "right", "inner", "outer", "anti", "semi", "cross", "append"}
)

# Patterns that indicate a string is a file URI rather than a catalog dataset_id
_URI_SCHEMES = re.compile(r"^(s3://|gs://|hdfs://|abfss://|file://)", re.IGNORECASE)
_FILE_EXTENSIONS = re.compile(r"\.(parquet|csv|json|avro|orc|delta)$", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _is_uri(value: str) -> bool:
    """Return True if *value* looks like a file URI rather than a catalog ID."""
    return bool(_URI_SCHEMES.match(value) or _FILE_EXTENSIONS.search(value))


def _load_right(
    right_dataset: str,
    catalog: "DatasetCatalog | None",
    backend: BackendType,
) -> AnyDataFrame:
    """Resolve and load the right-side DataFrame **without** lineage capture.

    Right-side datasets are loaded raw (bypassing ``read_dataset``) because
    their URI is already stored inside the JOIN step's lineage params — we do
    not want a separate INGEST step polluting the lineage chain.

    Args:
        right_dataset: Either a file URI / path or a catalog dataset_id.
        catalog: Optional :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog`.
            Required if ``right_dataset`` is not a file URI.
        backend: Execution backend.

    Returns:
        Loaded right-side DataFrame.

    Raises:
        ValueError: If ``right_dataset`` is not URI-like and no catalog is provided.
    """
    if _is_uri(right_dataset):
        logger.debug("join_load_right_uri", uri=right_dataset, backend=backend.value)
        return _raw_read(right_dataset, backend)

    if catalog is None:
        raise ValueError(
            f"right_dataset '{right_dataset}' is not a file URI and no catalog was "
            "provided.  Either pass a file path / URI, or supply a DatasetCatalog."
        )

    logger.debug("join_load_right_catalog", dataset_id=right_dataset, backend=backend.value)
    return catalog.load(right_dataset, backend=backend)


def _raw_read(uri: str, backend: BackendType) -> AnyDataFrame:
    """Read a dataset directly without triggering lineage capture.

    Uses the lowest-level reader available for the detected format.
    """
    lower = uri.lower()
    if backend == BackendType.PANDAS:
        if ".csv" in lower:
            import pandas as pd
            return pd.read_csv(uri)
        if ".json" in lower:
            import pandas as pd
            return pd.read_json(uri)
        # Default: parquet (covers .parquet, .snappy.parquet, S3 paths, etc.)
        import pandas as pd
        return pd.read_parquet(uri)
    # Spark backend
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.contracts.enums import StorageFormat

    fmt = StorageFormat.CSV if ".csv" in lower else (
        StorageFormat.JSON if ".json" in lower else StorageFormat.PARQUET
    )
    return read_dataset(uri, backend=backend, format=fmt)


def _resolve_keys(
    join_cfg: "JoinConfig",
) -> tuple[list[str], list[str], list[str]]:
    """Return (on_keys, left_keys, right_keys) normalised from a JoinConfig.

    ``on_keys`` takes precedence when ``left_keys``/``right_keys`` are empty.
    """
    on = join_cfg.on_keys
    lk = join_cfg.left_keys or on
    rk = join_cfg.right_keys or on
    return on, lk, rk


def _row_count(df: AnyDataFrame, backend: BackendType) -> int:
    if backend == BackendType.PANDAS:
        return len(df)
    return df.count()


# ---------------------------------------------------------------------------
# Core join implementations
# ---------------------------------------------------------------------------


def _pandas_join(left, right, jtype: str, left_keys, right_keys, on_keys) -> "AnyDataFrame":
    import pandas as pd

    if on_keys and not left_keys and not right_keys:
        return pd.merge(left, right, how=jtype, on=on_keys)
    return pd.merge(left, right, how=jtype, left_on=left_keys or None, right_on=right_keys or None)


def _pandas_anti(left, right, left_keys, right_keys, on_keys) -> "AnyDataFrame":
    import pandas as pd

    lk = left_keys or on_keys
    rk = right_keys or on_keys
    right_sub = right[rk].drop_duplicates().rename(
        columns=dict(zip(rk, lk))
    ) if (lk != rk) else right[rk].drop_duplicates()
    merged = pd.merge(left, right_sub, how="left", on=lk, indicator=True)
    result = merged.loc[merged["_merge"] == "left_only"].drop(columns=["_merge"])
    return result.reset_index(drop=True)


def _pandas_semi(left, right, left_keys, right_keys, on_keys) -> "AnyDataFrame":
    import pandas as pd

    lk = left_keys or on_keys
    rk = right_keys or on_keys
    right_sub = right[rk].drop_duplicates().rename(
        columns=dict(zip(rk, lk))
    ) if (lk != rk) else right[rk].drop_duplicates()
    result = pd.merge(left, right_sub, how="inner", on=lk)
    return result.reset_index(drop=True)


def _pandas_cross(left, right) -> "AnyDataFrame":
    import pandas as pd

    left = left.copy()
    right = right.copy()
    left["__cross_key__"] = 1
    right["__cross_key__"] = 1
    merged = pd.merge(left, right, on="__cross_key__").drop(columns=["__cross_key__"])
    return merged.reset_index(drop=True)


def _pandas_append(left, right) -> "AnyDataFrame":
    import pandas as pd

    return pd.concat([left, right], ignore_index=True)


def _spark_join(left, right, jtype: str, left_keys, right_keys, on_keys):
    # Spark join types: left, right, inner, outer (full), left_outer, right_outer
    spark_type = jtype if jtype != "outer" else "full"
    if on_keys and not left_keys and not right_keys:
        return left.join(right, on=on_keys, how=spark_type)
    # Asymmetric keys — use column equality expressions
    from pyspark.sql import functions as F

    conditions = [F.col(f"l.{lk}") == F.col(f"r.{rk}") for lk, rk in zip(left_keys, right_keys)]
    combined = conditions[0]
    for c in conditions[1:]:
        combined = combined & c
    return left.alias("l").join(right.alias("r"), combined, how=spark_type)


def _spark_anti(left, right, left_keys, right_keys, on_keys):
    lk = left_keys or on_keys
    rk = right_keys or on_keys
    if lk == rk:
        return left.join(right, on=lk, how="left_anti")
    from pyspark.sql import functions as F

    conditions = [F.col(f"l.{lk_}") == F.col(f"r.{rk_}") for lk_, rk_ in zip(lk, rk)]
    combined = conditions[0]
    for c in conditions[1:]:
        combined = combined & c
    return left.alias("l").join(right.alias("r"), combined, how="left_anti")


def _spark_semi(left, right, left_keys, right_keys, on_keys):
    lk = left_keys or on_keys
    rk = right_keys or on_keys
    if lk == rk:
        return left.join(right, on=lk, how="left_semi")
    from pyspark.sql import functions as F

    conditions = [F.col(f"l.{lk_}") == F.col(f"r.{rk_}") for lk_, rk_ in zip(lk, rk)]
    combined = conditions[0]
    for c in conditions[1:]:
        combined = combined & c
    return left.alias("l").join(right.alias("r"), combined, how="left_semi")


def _spark_cross(left, right):
    return left.crossJoin(right)


def _spark_append(left, right):
    try:
        return left.unionByName(right, allowMissingColumns=True)
    except TypeError:
        return left.unionByName(right)


# ---------------------------------------------------------------------------
# Public functions
# ---------------------------------------------------------------------------


def run_join(
    left: AnyDataFrame,
    right: AnyDataFrame,
    join_cfg: "JoinConfig",
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Execute a single join / append operation.

    Args:
        left: Primary (left-side) DataFrame.
        right: Secondary (right-side) DataFrame.
        join_cfg: :class:`~data_prep_sdk.config.schemas.JoinConfig` describing
            the join.
        backend: Execution backend.

    Returns:
        Resulting DataFrame after the join.

    Raises:
        ValueError: If ``join_type`` is not in :data:`SUPPORTED_JOIN_TYPES`.
        ValueError: If ``referential_check=True`` and coverage is below
            ``coverage_threshold``.

    Examples:
        >>> import pandas as pd
        >>> from data_prep_sdk.config.schemas import JoinConfig
        >>> left = pd.DataFrame({"id": [1, 2, 3], "val": ["a", "b", "c"]})
        >>> right = pd.DataFrame({"id": [1, 2], "extra": [10, 20]})
        >>> cfg = JoinConfig(join_id="ex", left_dataset="__current__",
        ...                  right_dataset="mem", join_type="left", on_keys=["id"])
        >>> result = run_join(left, right, cfg)
        >>> len(result)
        3
    """
    jtype = join_cfg.join_type.lower()
    if jtype not in SUPPORTED_JOIN_TYPES:
        raise ValueError(
            f"Unsupported join_type '{jtype}'. "
            f"Allowed values: {sorted(SUPPORTED_JOIN_TYPES)}"
        )

    on_keys, left_keys, right_keys = _resolve_keys(join_cfg)
    left_rows = _row_count(left, backend)

    logger.debug(
        "join_start",
        join_id=join_cfg.join_id,
        join_type=jtype,
        left_rows=left_rows,
        backend=backend.value,
    )

    if backend == BackendType.PANDAS:
        if jtype == "append":
            result = _pandas_append(left, right)
        elif jtype == "cross":
            result = _pandas_cross(left, right)
        elif jtype == "anti":
            result = _pandas_anti(left, right, left_keys, right_keys, on_keys)
        elif jtype == "semi":
            result = _pandas_semi(left, right, left_keys, right_keys, on_keys)
        else:
            result = _pandas_join(left, right, jtype, left_keys, right_keys, on_keys)
    else:
        if jtype == "append":
            result = _spark_append(left, right)
        elif jtype == "cross":
            result = _spark_cross(left, right)
        elif jtype == "anti":
            result = _spark_anti(left, right, left_keys, right_keys, on_keys)
        elif jtype == "semi":
            result = _spark_semi(left, right, left_keys, right_keys, on_keys)
        else:
            result = _spark_join(left, right, jtype, left_keys, right_keys, on_keys)

    result_rows = _row_count(result, backend)

    # Referential integrity check (not applicable for append / cross)
    if join_cfg.referential_check and jtype not in ("append", "cross") and left_rows > 0:
        coverage = result_rows / left_rows
        if coverage < join_cfg.coverage_threshold:
            raise ValueError(
                f"Join '{join_cfg.join_id}' coverage {coverage:.4f} is below "
                f"required threshold {join_cfg.coverage_threshold:.4f}. "
                f"left_rows={left_rows}, result_rows={result_rows}."
            )

    logger.info(
        "join_complete",
        join_id=join_cfg.join_id,
        join_type=jtype,
        left_rows=left_rows,
        result_rows=result_rows,
    )
    return result


def apply_joins(
    primary_df: AnyDataFrame,
    joins_cfg: "JoinsConfig",
    catalog: "DatasetCatalog | None" = None,
    backend: BackendType = BackendType.PANDAS,
) -> AnyDataFrame:
    """Apply all configured joins sequentially to *primary_df*.

    Each join in ``joins_cfg.joins`` is executed in order; the output of each
    join becomes the left-side input for the next.  The resolved right-dataset
    URI is stored in lineage params for deterministic reproduction.

    Args:
        primary_df: Working DataFrame at the start of the join stage.
        joins_cfg: :class:`~data_prep_sdk.config.schemas.JoinsConfig` from
            ``SDKConfig.joins``.
        catalog: Optional :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog`
            used to resolve catalog dataset IDs.
        backend: Execution backend.

    Returns:
        DataFrame after all joins are applied.

    Examples:
        >>> from data_prep_sdk.config.schemas import JoinConfig, JoinsConfig
        >>> import pandas as pd
        >>> left = pd.DataFrame({"id": [1, 2], "x": [10, 20]})
        >>> right = pd.DataFrame({"id": [1, 2], "y": [100, 200]})
        >>> right.to_parquet("/tmp/right.parquet", index=False)
        >>> cfg = JoinsConfig(joins=[
        ...     JoinConfig(join_id="j1", left_dataset="__current__",
        ...                right_dataset="/tmp/right.parquet",
        ...                join_type="left", on_keys=["id"]),
        ... ])
        >>> result = apply_joins(left, cfg)
        >>> "y" in result.columns
        True
    """
    from data_prep_sdk.lineage.session import LineageSession

    df = primary_df
    for jcfg in joins_cfg.joins:
        df_before = df
        right_df = _load_right(jcfg.right_dataset, catalog, backend)
        df = run_join(df_before, right_df, jcfg, backend)

        session = LineageSession.get()
        if session is not None:
            on_keys, left_keys, right_keys = _resolve_keys(jcfg)
            session.capture_step(
                f"join_{jcfg.join_id}",
                StepType.JOIN,
                df_before,
                df,
                {
                    "join_id": jcfg.join_id,
                    "join_type": jcfg.join_type,
                    "right_dataset": jcfg.right_dataset,
                    "on_keys": on_keys,
                    "left_keys": left_keys,
                    "right_keys": right_keys,
                    "referential_check": jcfg.referential_check,
                    "coverage_threshold": jcfg.coverage_threshold,
                },
            )

    return df
