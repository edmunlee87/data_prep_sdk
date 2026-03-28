"""Pandera validation adapter (URD 15, 9.2).

Provides schema, data, and grain checks via pandera.  Supports both
pandas and PySpark backends (pandera[pyspark]).  Returns a unified
ValidationResult regardless of backend.
"""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, ValidationEngine
from data_prep_sdk.contracts.validation_models import (
    ValidationCheckResult,
    ValidationResult,
)
from data_prep_sdk.config.schemas import SchemaConfig, ValidationConfig

logger = structlog.get_logger(__name__)


def validate_with_pandera(
    df: AnyDataFrame,
    schema_config: SchemaConfig,
    validation_config: ValidationConfig,
    backend: BackendType = BackendType.PANDAS,
    dataset_id: str | None = None,
) -> ValidationResult:
    """Run Pandera schema and data checks on a DataFrame.

    Args:
        df: Input DataFrame.
        schema_config: Column schema rules.
        validation_config: Validation settings (depth, fail behaviour).
        backend: Execution backend.
        dataset_id: Optional dataset identifier for the result.

    Returns:
        Unified ValidationResult.

    Raises:
        ImportError: If pandera is not installed.
    """
    try:
        import pandera.pandas as pa  # pandera >= 0.19 preferred import
    except ImportError:
        try:
            import pandera as pa  # type: ignore[no-redef]
        except ImportError as exc:
            raise ImportError(
                "pandera is required for schema validation. "
                "Install with: pip install 'data-prep-sdk[validation]'"
            ) from exc

    checks: list[ValidationCheckResult] = []
    all_passed = True

    schema = _build_pandera_schema(schema_config, pa)

    try:
        if backend == BackendType.PANDAS:
            schema.validate(df, lazy=True)
        elif backend == BackendType.SPARK:
            # pandera[pyspark] uses pa.DataFrameSchema with PySpark DataTypes
            from pandera.pyspark import DataFrameModel
            schema.validate(df)
        checks.append(
            ValidationCheckResult(
                check_name="pandera_schema",
                passed=True,
                engine=ValidationEngine.PANDERA,
            )
        )
    except Exception as exc:
        all_passed = False
        failure_msgs = _extract_pandera_failures(exc)
        checks.append(
            ValidationCheckResult(
                check_name="pandera_schema",
                passed=False,
                engine=ValidationEngine.PANDERA,
                failures=failure_msgs,
                failure_count=len(failure_msgs),
            )
        )
        logger.warning("pandera validation failed", failures=len(failure_msgs))

    total_failures = sum(1 for c in checks if not c.passed)
    result = ValidationResult(
        dataset_id=dataset_id,
        passed=all_passed,
        engine=ValidationEngine.PANDERA,
        schema_checks=checks,
        total_failures=total_failures,
    )

    # Auto-capture into active LineageSession if present (validate is non-mutating)
    from data_prep_sdk.lineage.session import LineageSession
    from data_prep_sdk.contracts.enums import StepType
    session = LineageSession.get()
    if session is not None:
        columns_params = [c.model_dump(mode="json") for c in schema_config.columns]
        session.capture_step(
            step_name="validate_with_pandera",
            step_type=StepType.VALIDATE,
            df_in=df,
            df_out=df,  # non-mutating
            params={"columns": columns_params, "dataset_id": dataset_id},
        )

    return result


def _build_pandera_schema(schema_config: SchemaConfig, pa: Any) -> Any:
    """Build a pandera DataFrameSchema from SchemaConfig.

    Args:
        schema_config: Column schema rules.
        pa: pandera module reference.

    Returns:
        pandera.DataFrameSchema.
    """
    columns: dict[str, Any] = {}
    for col in schema_config.columns:
        column_checks: list[Any] = []
        if col.min_value is not None:
            column_checks.append(pa.Check.ge(col.min_value))
        if col.max_value is not None:
            column_checks.append(pa.Check.le(col.max_value))
        if col.allowed_values:
            column_checks.append(pa.Check.isin(col.allowed_values))
        columns[col.name] = pa.Column(
            pa.String if col.dtype == "str" else None,
            checks=column_checks if column_checks else None,
            nullable=col.nullable,
            coerce=schema_config.coerce_types,
        )
    return pa.DataFrameSchema(
        columns=columns,
        strict=schema_config.strict,
    )


def _extract_pandera_failures(exc: Exception) -> list[str]:
    """Extract failure messages from a pandera SchemaErrors exception."""
    try:
        import pandera.errors as pa_errors
        if isinstance(exc, pa_errors.SchemaErrors):
            return [str(e) for e in exc.schema_errors]
    except Exception:
        pass
    return [str(exc)]
