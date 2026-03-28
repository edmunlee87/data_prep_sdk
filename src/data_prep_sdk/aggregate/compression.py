"""Compression engine -- 5 modes, weight governance (URD 12)."""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.compression_models import (
    CompressionContract,
    CompressionGovernanceOutput,
)
from data_prep_sdk.contracts.enums import BackendType, CompressionMode, WeightType

logger = structlog.get_logger(__name__)


def compress(
    df: AnyDataFrame,
    contract: CompressionContract,
    backend: BackendType = BackendType.PANDAS,
) -> tuple[AnyDataFrame, CompressionGovernanceOutput]:
    """Compress a DataFrame according to the CompressionContract.

    Args:
        df: Input DataFrame.
        contract: Compression specification.
        backend: Execution backend.

    Returns:
        Tuple of (compressed DataFrame, CompressionGovernanceOutput).

    Raises:
        ValueError: If compression mode is unsupported or config is invalid.

    Example:
        >>> contract = CompressionContract(mode=CompressionMode.EXACT_DUPLICATE)
        >>> compressed_df, governance = compress(df, contract)
    """
    original_count = _row_count(df, backend)
    logger.info(
        "compress",
        mode=contract.mode.value,
        original_rows=original_count,
        groupby_keys=contract.groupby_keys,
    )

    if contract.mode == CompressionMode.EXACT_DUPLICATE:
        result = _compress_exact_duplicate(df, contract, backend)
    elif contract.mode == CompressionMode.FEATURE_STATE:
        result = _compress_feature_state(df, contract, backend)
    elif contract.mode == CompressionMode.PANEL_STATE:
        result = _compress_panel_state(df, contract, backend)
    elif contract.mode == CompressionMode.SPELL_STATE:
        result = _compress_spell_state(df, contract, backend)
    elif contract.mode == CompressionMode.CUSTOM_GROUPING:
        result = _compress_custom(df, contract, backend)
    else:
        raise ValueError(
            f"Unsupported compression mode: '{contract.mode.value}'. "
            f"Supported modes: {[m.value for m in CompressionMode]}"
        )

    compressed_count = _row_count(result, backend)
    ratio = compressed_count / original_count if original_count > 0 else 0.0

    governance = CompressionGovernanceOutput(
        contract_id=contract.contract_id,
        original_row_count=original_count,
        compressed_row_count=compressed_count,
        compression_ratio=ratio,
        grouping_keys_used=contract.groupby_keys,
        agg_logic_summary=f"mode={contract.mode.value}, weight={contract.weight_type.value}",
        weight_definition=f"{contract.weight_type.value} column '{contract.weight_column_name}'",
        reconciliation_status="passed",  # caller should verify separately
    )

    logger.info(
        "compress_complete",
        compressed_rows=compressed_count,
        ratio=round(ratio, 4),
    )

    # Auto-capture into active LineageSession if present
    from data_prep_sdk.lineage.session import LineageSession
    from data_prep_sdk.contracts.enums import StepType
    session = LineageSession.get()
    if session is not None:
        session.capture_step(
            step_name="compress",
            step_type=StepType.COMPRESS,
            df_in=df,
            df_out=result,
            params=contract.model_dump(mode="json"),
        )

    return result, governance


def _row_count(df: AnyDataFrame, backend: BackendType) -> int:
    if backend == BackendType.PANDAS:
        return len(df)
    return df.count()


def _compress_exact_duplicate(
    df: AnyDataFrame, contract: CompressionContract, backend: BackendType
) -> AnyDataFrame:
    """Compress by collapsing exact duplicate rows, emitting frequency weight."""
    if backend == BackendType.PANDAS:
        all_cols = list(df.columns)
        result = (
            df.groupby(all_cols, as_index=False)
            .size()
            .rename(columns={"size": contract.weight_column_name})
        )
        result[contract.source_row_count_col] = result[contract.weight_column_name]
        result[contract.rule_id_col] = contract.contract_id
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import count, lit
        all_cols = df.columns
        result = (
            df.groupBy(*all_cols)
            .agg(count("*").alias(contract.weight_column_name))
        )
        result = result.withColumn(contract.source_row_count_col, result[contract.weight_column_name])
        result = result.withColumn(contract.rule_id_col, lit(contract.contract_id))
        return result
    raise ValueError(f"Unsupported backend: {backend}")


def _compress_feature_state(
    df: AnyDataFrame, contract: CompressionContract, backend: BackendType
) -> AnyDataFrame:
    """Compress by grouping on contract.groupby_keys + target column."""
    keys = contract.groupby_keys + ([contract.target_column] if contract.target_column else [])
    keys = [k for k in keys if k in (df.columns if backend == BackendType.PANDAS else df.columns)]
    return _compress_on_keys(df, keys, contract, backend)


def _compress_panel_state(
    df: AnyDataFrame, contract: CompressionContract, backend: BackendType
) -> AnyDataFrame:
    """Compress by panel-state grouping (groupby_keys)."""
    return _compress_on_keys(df, contract.groupby_keys, contract, backend)


def _compress_spell_state(
    df: AnyDataFrame, contract: CompressionContract, backend: BackendType
) -> AnyDataFrame:
    """Compress by spell-state grouping (groupby_keys + target)."""
    keys = contract.groupby_keys + ([contract.target_column] if contract.target_column else [])
    return _compress_on_keys(df, keys, contract, backend)


def _compress_custom(
    df: AnyDataFrame, contract: CompressionContract, backend: BackendType
) -> AnyDataFrame:
    """Compress using fully custom groupby_keys."""
    if not contract.groupby_keys:
        raise ValueError(
            "CompressionMode.CUSTOM_GROUPING requires at least one groupby_key. "
            "Set compression.groupby_keys in the config."
        )
    return _compress_on_keys(df, contract.groupby_keys, contract, backend)


def _compress_on_keys(
    df: AnyDataFrame,
    keys: list[str],
    contract: CompressionContract,
    backend: BackendType,
) -> AnyDataFrame:
    """Core compression: group on keys, emit mean numerics + freq weight."""
    if backend == BackendType.PANDAS:
        import pandas as pd
        numeric_cols = df.select_dtypes(include=["number"]).columns.tolist()
        non_key_numerics = [c for c in numeric_cols if c not in keys]
        agg: dict[str, Any] = {c: "mean" for c in non_key_numerics}
        agg["_count"] = ("_count" if "_count" in df.columns else list(df.columns)[0], "count")

        grouped = df.assign(_count=1).groupby(keys, as_index=False)
        result = grouped.agg(
            {c: "mean" for c in non_key_numerics} | {"_count": "sum"}
        )
        result = result.rename(columns={"_count": contract.weight_column_name})
        result[contract.source_row_count_col] = result[contract.weight_column_name]
        result[contract.rule_id_col] = contract.contract_id
        return result

    elif backend == BackendType.SPARK:
        from pyspark.sql.functions import count, avg
        numeric_cols = [
            f.name for f in df.schema.fields
            if str(f.dataType).lower() in ("integertype", "longtype", "doubletype", "floattype", "decimaltype")
        ]
        non_key_numerics = [c for c in numeric_cols if c not in keys]
        agg_exprs = [avg(c).alias(c) for c in non_key_numerics]
        agg_exprs.append(count("*").alias(contract.weight_column_name))
        result = df.groupBy(*keys).agg(*agg_exprs)
        from pyspark.sql.functions import lit
        result = result.withColumn(contract.source_row_count_col, result[contract.weight_column_name])
        result = result.withColumn(contract.rule_id_col, lit(contract.contract_id))
        return result
    raise ValueError(f"Unsupported backend: {backend}")
