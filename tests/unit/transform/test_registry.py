"""Unit tests for the transform registry."""

from __future__ import annotations

import pytest

from data_prep_sdk.transform.registry import describe_transform, list_transforms


class TestListTransforms:
    def test_returns_non_empty_dict(self) -> None:
        result = list_transforms()
        assert isinstance(result, dict)
        assert len(result) > 0

    def test_all_values_are_lists(self) -> None:
        result = list_transforms()
        for module, fns in result.items():
            assert isinstance(fns, list), f"Module {module} should have a list"
            assert len(fns) > 0

    def test_expected_modules_present(self) -> None:
        result = list_transforms()
        expected_modules = {
            "transform.temporal",
            "transform.reshape",
            "transform.cumulative",
            "panel.panel_builder",
            "survival.spell_builder",
            "timeseries.ts_features",
        }
        for module in expected_modules:
            assert module in result, f"Expected module '{module}' in registry"

    def test_each_entry_has_required_keys(self) -> None:
        result = list_transforms()
        required_keys = {"name", "module", "signature", "description"}
        for module, fns in result.items():
            for fn in fns:
                missing = required_keys - set(fn.keys())
                assert not missing, (
                    f"Entry '{fn.get('name')}' in module '{module}' missing keys: {missing}"
                )

    def test_total_count_at_least_30(self) -> None:
        result = list_transforms()
        total = sum(len(fns) for fns in result.values())
        assert total >= 30, f"Expected >= 30 transforms, got {total}"

    def test_new_functions_registered(self) -> None:
        result = list_transforms()
        all_names = {fn["name"] for fns in result.values() for fn in fns}
        new_fns = {
            "add_date_features", "fill_missing", "clip_outliers", "add_ewm",
            "add_cumulative", "add_expanding_stats",
            "build_balanced_panel", "compute_transition_matrix",
            "add_censoring_flag", "compute_empirical_hazard",
            "add_fourier_features", "add_expanding_features", "detect_anomalies",
        }
        missing = new_fns - all_names
        assert not missing, f"New functions not in registry: {missing}"


class TestDescribeTransform:
    def test_known_function_returns_metadata(self) -> None:
        meta = describe_transform("add_lag")
        assert meta["name"] == "add_lag"
        assert "signature" in meta
        assert "description" in meta
        assert "parameters" in meta
        assert "returns" in meta
        assert "example" in meta

    def test_all_required_keys_present(self) -> None:
        required = {"name", "module", "signature", "description", "parameters", "returns", "example"}
        meta = describe_transform("add_rolling")
        assert set(meta.keys()) >= required

    def test_unknown_function_raises_key_error(self) -> None:
        with pytest.raises(KeyError, match="not found in registry"):
            describe_transform("nonexistent_function")

    def test_new_functions_describable(self) -> None:
        for fn_name in [
            "add_date_features", "fill_missing", "clip_outliers", "add_ewm",
            "add_cumulative", "add_expanding_stats",
            "build_balanced_panel", "compute_transition_matrix",
            "add_censoring_flag", "compute_empirical_hazard",
            "add_fourier_features", "add_expanding_features", "detect_anomalies",
        ]:
            meta = describe_transform(fn_name)
            assert meta["name"] == fn_name, f"describe_transform('{fn_name}') returned wrong name"

    def test_module_field_correct_format(self) -> None:
        meta = describe_transform("build_balanced_panel")
        assert meta["module"] == "panel.panel_builder"

    def test_signature_contains_function_name(self) -> None:
        meta = describe_transform("detect_anomalies")
        assert "detect_anomalies" in meta["signature"]
