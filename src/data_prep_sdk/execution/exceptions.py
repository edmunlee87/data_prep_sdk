"""SDK exception hierarchy."""

from __future__ import annotations

from typing import Any


class SDKException(Exception):
    """Base SDK exception with structured context.

    Attributes:
        code: Machine-readable error code.
        config_key_path: Config path that triggered the error if applicable.
        expected: Expected value or type description.
        actual: Actual value or type description.
        suggestion: Actionable fix suggestion.
        context: Additional context dict.
    """

    def __init__(
        self,
        message: str,
        code: str = "SDK_ERROR",
        config_key_path: str | None = None,
        expected: str | None = None,
        actual: str | None = None,
        suggestion: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> None:
        """Initialise exception.

        Args:
            message: Human-readable error message.
            code: Machine-readable error code.
            config_key_path: Config path that triggered the error.
            expected: Expected value/type.
            actual: Actual value/type.
            suggestion: Actionable fix.
            context: Additional context.
        """
        super().__init__(message)
        self.code = code
        self.config_key_path = config_key_path
        self.expected = expected
        self.actual = actual
        self.suggestion = suggestion
        self.context = context or {}

    def __str__(self) -> str:
        parts = [super().__str__()]
        if self.config_key_path:
            parts.append(f"  config_key: {self.config_key_path}")
        if self.expected:
            parts.append(f"  expected:   {self.expected}")
        if self.actual:
            parts.append(f"  actual:     {self.actual}")
        if self.suggestion:
            parts.append(f"  suggestion: {self.suggestion}")
        return "\n".join(parts)


class ConfigError(SDKException):
    """Raised for configuration errors."""

    def __init__(self, message: str, **kwargs: Any) -> None:
        super().__init__(message, code="CONFIG_ERROR", **kwargs)


class GrainError(SDKException):
    """Raised when data does not conform to declared grain."""

    def __init__(self, message: str, **kwargs: Any) -> None:
        super().__init__(message, code="GRAIN_ERROR", **kwargs)


class ValidationError(SDKException):
    """Raised when data validation fails and fail_on_error=True."""

    def __init__(self, message: str, **kwargs: Any) -> None:
        super().__init__(message, code="VALIDATION_ERROR", **kwargs)


class ReconciliationError(SDKException):
    """Raised when reconciliation fails."""

    def __init__(self, message: str, **kwargs: Any) -> None:
        super().__init__(message, code="RECONCILIATION_ERROR", **kwargs)


class BackendError(SDKException):
    """Raised for backend-level errors."""

    def __init__(self, message: str, **kwargs: Any) -> None:
        super().__init__(message, code="BACKEND_ERROR", **kwargs)


class VersionError(SDKException):
    """Raised for version control errors."""

    def __init__(self, message: str, **kwargs: Any) -> None:
        super().__init__(message, code="VERSION_ERROR", **kwargs)
