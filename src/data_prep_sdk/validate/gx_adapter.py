"""Great Expectations validation adapter (URD 15.6, 9.2).

Optional adapter -- only active when great_expectations is installed.
Returns a unified ValidationResult consistent with the pandera adapter.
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
from data_prep_sdk.config.schemas import ValidationConfig

logger = structlog.get_logger(__name__)


def validate_with_great_expectations(
    df: AnyDataFrame,
    expectation_suite_name: str,
    expectations_store_path: str | None = None,
    data_docs_enabled: bool = False,
    backend: BackendType = BackendType.PANDAS,
    dataset_id: str | None = None,
) -> ValidationResult:
    """Run Great Expectations validation on a pandas DataFrame.

    Args:
        df: Input pandas DataFrame (GE v0.18+ is pandas-first for in-memory).
        expectation_suite_name: Name of the GE expectation suite to use.
        expectations_store_path: Path to the GE stores directory.
        data_docs_enabled: Whether to build GE Data Docs after validation.
        backend: Execution backend (pandas only for in-memory GE).
        dataset_id: Optional dataset identifier.

    Returns:
        Unified ValidationResult.

    Raises:
        ImportError: If great_expectations is not installed.
        NotImplementedError: If called with Spark backend.

    Example:
        >>> result = validate_with_great_expectations(df, "accounts_suite")
    """
    if backend == BackendType.SPARK:
        raise NotImplementedError(
            "Great Expectations in-memory validation is pandas-only. "
            "Use pandera adapter for PySpark validation."
        )

    try:
        import great_expectations as gx
    except ImportError as exc:
        raise ImportError(
            "great_expectations is required. "
            "Install with: pip install 'data-prep-sdk[validation-ge]'"
        ) from exc

    checks: list[ValidationCheckResult] = []
    ge_docs_uri: str | None = None

    try:
        context = gx.get_context()

        batch = context.sources.pandas_default.read_dataframe(df)
        checkpoint_result = batch.validate(expectation_suite_name=expectation_suite_name)

        success = checkpoint_result["success"]
        results = checkpoint_result.get("results", [])

        for r in results:
            expectation_type = r.get("expectation_config", {}).get("expectation_type", "unknown")
            passed = r.get("success", False)
            checks.append(
                ValidationCheckResult(
                    check_name=expectation_type,
                    passed=passed,
                    engine=ValidationEngine.GREAT_EXPECTATIONS,
                    failures=[] if passed else [str(r.get("result", ""))],
                    failure_count=0 if passed else 1,
                )
            )

        if data_docs_enabled:
            context.build_data_docs()
            ge_docs_uri = str(context.get_docs_sites_urls()[0].get("site_url", ""))

    except Exception as exc:
        logger.error("Great Expectations validation error", error=str(exc))
        checks.append(
            ValidationCheckResult(
                check_name="ge_validation_error",
                passed=False,
                engine=ValidationEngine.GREAT_EXPECTATIONS,
                failures=[str(exc)],
                failure_count=1,
            )
        )
        success = False

    total_failures = sum(1 for c in checks if not c.passed)
    return ValidationResult(
        dataset_id=dataset_id,
        passed=bool(success),
        engine=ValidationEngine.GREAT_EXPECTATIONS,
        schema_checks=checks,
        total_failures=total_failures,
        ge_data_docs_uri=ge_docs_uri,
    )
