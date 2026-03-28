"""Status and response contracts (URD 28)."""

from __future__ import annotations

from typing import Any

from pydantic import Field

from data_prep_sdk.contracts.common_models import (
    ExecutionMetrics,
    ImmutableModel,
    SDKError,
    SDKWarning,
)
from data_prep_sdk.contracts.enums import StatusCode


class ArtifactRef(ImmutableModel):
    """A reference to a produced artifact.

    Attributes:
        artifact_type: Type label (e.g. 'run_manifest', 'audit_bundle').
        uri: Physical location URI.
        fingerprint: SHA-256 fingerprint if available.
    """

    artifact_type: str
    uri: str
    fingerprint: str | None = None


class StatusObject(ImmutableModel):
    """Structured result returned by every major SDK action (URD 28).

    Attributes:
        success: True if operation completed without error.
        status_code: Canonical status code.
        message: Human-readable summary.
        warnings: List of structured warnings.
        errors: List of structured errors.
        input_manifest_ref: URI of the input manifest artifact.
        output_manifest_ref: URI of the output manifest artifact.
        lineage_ref: URI of the lineage manifest artifact.
        metrics: Execution performance metrics.
        artifact_refs: All produced artifact references.
        extra: Additional structured result data.
    """

    success: bool
    status_code: StatusCode
    message: str = ""
    warnings: list[SDKWarning] = Field(default_factory=list)
    errors: list[SDKError] = Field(default_factory=list)
    input_manifest_ref: str | None = None
    output_manifest_ref: str | None = None
    lineage_ref: str | None = None
    metrics: ExecutionMetrics | None = None
    artifact_refs: list[ArtifactRef] = Field(default_factory=list)
    extra: dict[str, Any] = Field(default_factory=dict)

    # ------------------------------------------------------------------
    # Convenience constructors
    # ------------------------------------------------------------------

    @classmethod
    def ok(
        cls,
        message: str = "Success",
        metrics: ExecutionMetrics | None = None,
        **extra: Any,
    ) -> "StatusObject":
        """Create a success StatusObject.

        Args:
            message: Success message.
            metrics: Optional execution metrics.
            **extra: Additional fields.

        Returns:
            A StatusObject with status_code=SUCCESS.
        """
        return cls(
            success=True,
            status_code=StatusCode.SUCCESS,
            message=message,
            metrics=metrics,
            extra=extra,
        )

    @classmethod
    def fail(
        cls,
        message: str,
        errors: list[SDKError] | None = None,
        warnings: list[SDKWarning] | None = None,
        **extra: Any,
    ) -> "StatusObject":
        """Create a failure StatusObject.

        Args:
            message: Failure message.
            errors: List of structured errors.
            warnings: List of structured warnings.
            **extra: Additional fields.

        Returns:
            A StatusObject with status_code=FAILED.
        """
        return cls(
            success=False,
            status_code=StatusCode.FAILED,
            message=message,
            errors=errors or [],
            warnings=warnings or [],
            extra=extra,
        )

    @classmethod
    def warn(
        cls,
        message: str,
        warnings: list[SDKWarning],
        metrics: ExecutionMetrics | None = None,
        **extra: Any,
    ) -> "StatusObject":
        """Create a warning StatusObject (succeeded with caveats).

        Args:
            message: Warning summary message.
            warnings: List of structured warnings.
            metrics: Optional execution metrics.
            **extra: Additional fields.

        Returns:
            A StatusObject with status_code=WARNING.
        """
        return cls(
            success=True,
            status_code=StatusCode.WARNING,
            message=message,
            warnings=warnings,
            metrics=metrics,
            extra=extra,
        )

    def __repr_html__(self) -> str:
        """Jupyter-friendly HTML representation."""
        rows = [
            f"<tr><td><b>status</b></td><td>{self.status_code.value}</td></tr>",
            f"<tr><td><b>success</b></td><td>{self.success}</td></tr>",
            f"<tr><td><b>message</b></td><td>{self.message}</td></tr>",
            f"<tr><td><b>warnings</b></td><td>{len(self.warnings)}</td></tr>",
            f"<tr><td><b>errors</b></td><td>{len(self.errors)}</td></tr>",
        ]
        if self.metrics:
            rows += [
                f"<tr><td><b>rows_in</b></td><td>{self.metrics.row_count_in}</td></tr>",
                f"<tr><td><b>rows_out</b></td><td>{self.metrics.row_count_out}</td></tr>",
                f"<tr><td><b>elapsed_s</b></td><td>{self.metrics.elapsed_seconds}</td></tr>",
            ]
        inner = "".join(rows)
        return f"<table>{inner}</table>"
