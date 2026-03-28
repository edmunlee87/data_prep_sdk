"""Common base models shared across contracts."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


def _utcnow() -> datetime:
    return datetime.now(tz=timezone.utc)


def _new_id() -> str:
    return str(uuid4())


class ImmutableModel(BaseModel):
    """Base for immutable value objects."""

    model_config = ConfigDict(frozen=True)


class MutableModel(BaseModel):
    """Base for mutable state objects."""

    model_config = ConfigDict(frozen=False, validate_assignment=True)


class SDKWarning(ImmutableModel):
    """A structured warning emitted during SDK execution.

    Attributes:
        code: Machine-readable warning code.
        message: Human-readable description.
        step_id: Originating step identifier.
        context: Additional structured context.
    """

    code: str
    message: str
    step_id: str | None = None
    context: dict[str, Any] = Field(default_factory=dict)


class SDKError(ImmutableModel):
    """A structured error emitted during SDK execution.

    Attributes:
        code: Machine-readable error code.
        message: Human-readable description.
        step_id: Originating step identifier.
        config_key_path: Config path that caused the error if applicable.
        expected: Expected value or type description.
        actual: Actual value or type description.
        suggestion: Actionable fix suggestion.
        context: Additional structured context.
    """

    code: str
    message: str
    step_id: str | None = None
    config_key_path: str | None = None
    expected: str | None = None
    actual: str | None = None
    suggestion: str | None = None
    context: dict[str, Any] = Field(default_factory=dict)


class ExecutionMetrics(ImmutableModel):
    """Execution performance metrics for a run or step.

    Attributes:
        row_count_in: Input row count.
        row_count_out: Output row count.
        elapsed_seconds: Wall-clock elapsed time.
        backend: Backend used.
        partition_count: Number of output partitions.
    """

    row_count_in: int | None = None
    row_count_out: int | None = None
    elapsed_seconds: float | None = None
    backend: str | None = None
    partition_count: int | None = None
    extra: dict[str, Any] = Field(default_factory=dict)
