"""Unit tests for execution exceptions and RunOrchestrator (URD §29.1)."""

from __future__ import annotations

import pytest

from data_prep_sdk.execution.exceptions import (
    BackendError,
    ConfigError,
    GrainError,
    ReconciliationError,
    SDKException,
    ValidationError,
    VersionError,
)
from tests.fixtures.sample_data import make_config_dict


# ---------------------------------------------------------------------------
# Exception hierarchy
# ---------------------------------------------------------------------------


def test_sdk_exception_basic():
    exc = SDKException("Something failed", code="MY_CODE")
    assert exc.code == "MY_CODE"
    assert "Something failed" in str(exc)


def test_sdk_exception_structured_fields():
    exc = SDKException(
        "Bad value",
        code="BAD",
        config_key_path="grain.entity_keys",
        expected="list[str]",
        actual="str",
        suggestion="Pass a list.",
    )
    text = str(exc)
    assert "config_key: grain.entity_keys" in text
    assert "expected:   list[str]" in text
    assert "actual:     str" in text
    assert "suggestion: Pass a list." in text


def test_config_error():
    exc = ConfigError("bad config")
    assert exc.code == "CONFIG_ERROR"
    assert isinstance(exc, SDKException)


def test_grain_error():
    exc = GrainError("duplicate grain")
    assert exc.code == "GRAIN_ERROR"


def test_validation_error():
    exc = ValidationError("schema fail")
    assert exc.code == "VALIDATION_ERROR"


def test_reconciliation_error():
    exc = ReconciliationError("sum mismatch")
    assert exc.code == "RECONCILIATION_ERROR"


def test_backend_error():
    exc = BackendError("spark down")
    assert exc.code == "BACKEND_ERROR"


def test_version_error():
    exc = VersionError("no version")
    assert exc.code == "VERSION_ERROR"


def test_exception_context():
    exc = SDKException("err", context={"key": "value"})
    assert exc.context == {"key": "value"}


# ---------------------------------------------------------------------------
# RunOrchestrator
# ---------------------------------------------------------------------------


def test_orchestrator_init():
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.execution.runner import RunOrchestrator
    from data_prep_sdk.contracts.enums import BackendType

    cfg = load_config(cli_overrides=make_config_dict())
    orc = RunOrchestrator(cfg, backend=BackendType.PANDAS)
    assert orc.run_id
    assert orc.backend == BackendType.PANDAS
    assert orc.tracker is not None


def test_orchestrator_run_id_from_config():
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.execution.runner import RunOrchestrator

    cfg = load_config(cli_overrides=make_config_dict({"run": {"run_id": "fixed-run-001"}}))
    orc = RunOrchestrator(cfg)
    assert orc.run_id == "fixed-run-001"


def test_orchestrator_complete_returns_status():
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.execution.runner import RunOrchestrator
    from data_prep_sdk.contracts.enums import StatusCode

    cfg = load_config(cli_overrides=make_config_dict())
    orc = RunOrchestrator(cfg)
    result = orc.complete()
    assert result.success is True
    assert result.status_code == StatusCode.SUCCESS


def test_orchestrator_complete_with_failure_status():
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.execution.runner import RunOrchestrator
    from data_prep_sdk.contracts.enums import StatusCode

    cfg = load_config(cli_overrides=make_config_dict())
    orc = RunOrchestrator(cfg)
    result = orc.complete(status=StatusCode.FAILED, message="Pipeline aborted.")
    assert result.success is False
    assert result.status_code == StatusCode.FAILED
    assert "aborted" in result.message


def test_orchestrator_metrics_populated():
    from data_prep_sdk.config.loader import load_config
    from data_prep_sdk.execution.runner import RunOrchestrator

    cfg = load_config(cli_overrides=make_config_dict())
    orc = RunOrchestrator(cfg)
    result = orc.complete()
    assert result.metrics is not None
    assert result.metrics.elapsed_seconds >= 0.0
