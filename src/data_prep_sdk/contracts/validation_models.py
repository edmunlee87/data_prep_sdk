"""Validation result contracts (URD 15)."""

from __future__ import annotations

from typing import Any

from pydantic import Field

from data_prep_sdk.contracts.common_models import ImmutableModel, _new_id
from data_prep_sdk.contracts.enums import ValidationEngine


class ValidationCheckResult(ImmutableModel):
    """Result of a single validation check.

    Attributes:
        check_id: Unique check identifier.
        check_name: Human-readable check description.
        passed: Whether the check passed.
        engine: Validation engine that ran this check.
        failures: List of failure descriptions.
        failure_count: Number of failing rows or records.
        context: Additional context dict.
    """

    check_id: str = Field(default_factory=_new_id)
    check_name: str
    passed: bool
    engine: ValidationEngine = ValidationEngine.PANDERA
    failures: list[str] = Field(default_factory=list)
    failure_count: int = 0
    context: dict[str, Any] = Field(default_factory=dict)


class ReconciliationCheckResult(ImmutableModel):
    """Result of a single reconciliation control-total check (URD 15.5).

    Attributes:
        check_name: Description of the reconciliation check.
        passed: Whether control totals reconcile.
        before_value: Value before transformation.
        after_value: Value after transformation.
        delta: Absolute difference.
        tolerance: Permitted tolerance.
        context: Additional context.
    """

    check_name: str
    passed: bool
    before_value: float | int | None = None
    after_value: float | int | None = None
    delta: float | None = None
    tolerance: float = 0.0
    context: dict[str, Any] = Field(default_factory=dict)


class ValidationResult(ImmutableModel):
    """Unified validation result returned by all validation adapters (URD 15).

    Attributes:
        dataset_id: Dataset that was validated.
        passed: Overall pass/fail.
        engine: Primary validation engine used.
        schema_checks: Schema-level check results.
        data_checks: Data-level check results.
        grain_checks: Grain uniqueness check results.
        time_checks: Time continuity check results.
        referential_checks: Referential integrity check results.
        reconciliation_checks: Control-total reconciliation results.
        total_failures: Total number of failing checks.
        error_report: Raw engine error report if available.
        ge_data_docs_uri: Great Expectations Data Docs URI if generated.
    """

    dataset_id: str | None = None
    passed: bool
    engine: ValidationEngine = ValidationEngine.PANDERA
    schema_checks: list[ValidationCheckResult] = Field(default_factory=list)
    data_checks: list[ValidationCheckResult] = Field(default_factory=list)
    grain_checks: list[ValidationCheckResult] = Field(default_factory=list)
    time_checks: list[ValidationCheckResult] = Field(default_factory=list)
    referential_checks: list[ValidationCheckResult] = Field(default_factory=list)
    reconciliation_checks: list[ReconciliationCheckResult] = Field(default_factory=list)
    total_failures: int = 0
    error_report: dict[str, Any] | None = None
    ge_data_docs_uri: str | None = None

    def __repr_html__(self) -> str:
        """Jupyter-friendly HTML summary."""
        status_color = "#2ecc71" if self.passed else "#e74c3c"
        status_text = "PASSED" if self.passed else "FAILED"
        rows = [
            f"<tr><td><b>overall</b></td><td style='color:{status_color}'><b>{status_text}</b></td></tr>",
            f"<tr><td><b>engine</b></td><td>{self.engine.value}</td></tr>",
            f"<tr><td><b>failures</b></td><td>{self.total_failures}</td></tr>",
            f"<tr><td><b>schema_checks</b></td><td>{len(self.schema_checks)}</td></tr>",
            f"<tr><td><b>data_checks</b></td><td>{len(self.data_checks)}</td></tr>",
            f"<tr><td><b>grain_checks</b></td><td>{len(self.grain_checks)}</td></tr>",
            f"<tr><td><b>recon_checks</b></td><td>{len(self.reconciliation_checks)}</td></tr>",
        ]
        inner = "".join(rows)
        return f"<table>{inner}</table>"
