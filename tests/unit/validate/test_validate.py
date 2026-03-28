"""Unit tests for validation adapters and native checks (URD §29.1, §15)."""

from __future__ import annotations

import pandas as pd
import pytest

from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.validate.grain_checks import check_no_future_dates, check_time_continuity
from tests.fixtures.sample_data import make_panel_df


# ---------------------------------------------------------------------------
# Pandera adapter
# ---------------------------------------------------------------------------


def test_pandera_passes_on_valid_data():
    from data_prep_sdk.config.schemas import SchemaConfig, ValidationConfig
    from data_prep_sdk.validate.pandera_adapter import validate_with_pandera

    df = pd.DataFrame({"name": ["Alice", "Bob"], "age": [30, 25]})
    schema_cfg = SchemaConfig()  # no column rules -> permissive
    val_cfg = ValidationConfig(enabled=True, fail_on_error=False)
    result = validate_with_pandera(df, schema_cfg, val_cfg, BackendType.PANDAS)
    assert result.passed is True


def test_pandera_fails_on_null_in_non_nullable_col():
    from data_prep_sdk.config.schemas import SchemaConfig, ValidationConfig, ColumnSchemaConfig
    from data_prep_sdk.validate.pandera_adapter import validate_with_pandera

    df = pd.DataFrame({"amount": [1.0, None, 3.0]})
    col_cfg = ColumnSchemaConfig(name="amount", dtype="float", nullable=False)
    schema_cfg = SchemaConfig(columns=[col_cfg])
    val_cfg = ValidationConfig(enabled=True, fail_on_error=False)
    result = validate_with_pandera(df, schema_cfg, val_cfg, BackendType.PANDAS)
    assert result.passed is False
    assert result.total_failures > 0


def test_pandera_result_has_checks():
    from data_prep_sdk.config.schemas import SchemaConfig, ValidationConfig
    from data_prep_sdk.validate.pandera_adapter import validate_with_pandera

    df = pd.DataFrame({"x": [1, 2, 3]})
    result = validate_with_pandera(df, SchemaConfig(), ValidationConfig(), BackendType.PANDAS)
    assert isinstance(result.schema_checks, list)
    assert len(result.schema_checks) >= 1


def test_pandera_result_engine_label():
    from data_prep_sdk.config.schemas import SchemaConfig, ValidationConfig
    from data_prep_sdk.validate.pandera_adapter import validate_with_pandera
    from data_prep_sdk.contracts.enums import ValidationEngine

    df = pd.DataFrame({"x": [1]})
    result = validate_with_pandera(df, SchemaConfig(), ValidationConfig(), BackendType.PANDAS)
    assert result.engine == ValidationEngine.PANDERA


# ---------------------------------------------------------------------------
# Grain / time checks
# ---------------------------------------------------------------------------


def test_time_continuity_no_gaps():
    df = make_panel_df()  # E1 and E2 each have 2023-01, 2023-02, 2023-03 -- complete
    checks = check_time_continuity(df, "entity_id", "period", frequency="MS", backend=BackendType.PANDAS)
    assert len(checks) > 0
    assert checks[0].passed is True


def test_time_continuity_detects_gap():
    df = pd.DataFrame({
        "entity_id": ["E1", "E1", "E1"],
        "period": ["2023-01-01", "2023-03-01", "2023-04-01"],  # gap at Feb
        "value": [1.0, 3.0, 4.0],
    })
    checks = check_time_continuity(df, "entity_id", "period", frequency="MS", backend=BackendType.PANDAS)
    assert checks[0].passed is False
    assert checks[0].failure_count > 0


def test_time_continuity_single_period_skipped():
    """Entities with only one period cannot have gaps -- should pass."""
    df = pd.DataFrame({"entity_id": ["E1"], "period": ["2023-01-01"], "v": [1]})
    checks = check_time_continuity(df, "entity_id", "period", frequency="MS", backend=BackendType.PANDAS)
    assert checks[0].passed is True


def test_no_future_dates_passes():
    df = pd.DataFrame({"date": pd.to_datetime(["2020-01-01", "2021-06-01"])})
    checks = check_no_future_dates(df, ["date"], reference_date="2030-01-01", backend=BackendType.PANDAS)
    assert all(c.passed for c in checks)


def test_no_future_dates_fails():
    df = pd.DataFrame({"date": pd.to_datetime(["2020-01-01", "2099-01-01"])})
    checks = check_no_future_dates(df, ["date"], reference_date="2024-01-01", backend=BackendType.PANDAS)
    assert not all(c.passed for c in checks)
    fail_checks = [c for c in checks if not c.passed]
    assert fail_checks[0].failure_count == 1


def test_no_future_dates_missing_col_skipped():
    df = pd.DataFrame({"other": [1, 2]})
    checks = check_no_future_dates(df, ["date"], backend=BackendType.PANDAS)
    # Missing column should be silently skipped -> no checks returned
    assert len(checks) == 0


# ---------------------------------------------------------------------------
# GE adapter (mocked -- just ensure interface works)
# ---------------------------------------------------------------------------


def test_gx_adapter_returns_validation_result():
    from data_prep_sdk.validate.gx_adapter import validate_with_great_expectations
    from data_prep_sdk.config.schemas import ValidationConfig

    df = pd.DataFrame({"a": [1, 2, 3]})
    val_cfg = ValidationConfig(enabled=True, fail_on_error=False)
    try:
        import great_expectations  # noqa: F401
        result = validate_with_great_expectations(df, val_cfg, BackendType.PANDAS)
        assert hasattr(result, "passed")
    except ImportError:
        pytest.skip("great_expectations not installed")
