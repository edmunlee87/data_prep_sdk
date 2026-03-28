"""Unit tests for all contract models."""

from __future__ import annotations

import pytest

from data_prep_sdk.contracts import (
    CompressionContract,
    CompressionMode,
    ExecutionContext,
    GrainContract,
    HierarchyContract,
    HierarchyLevel,
    LineageEntity,
    RunManifest,
    SchemaField,
    SchemaSnapshot,
    StatusCode,
    StatusObject,
    ValidationResult,
    VersionMetadata,
    VersionEngineType,
    WeightType,
)


class TestGrainContract:
    def test_basic_construction(self) -> None:
        grain = GrainContract(entity_keys=["account_id"], time_keys=["period"])
        assert grain.entity_keys == ["account_id"]

    def test_all_grain_keys_deduplicates(self) -> None:
        grain = GrainContract(entity_keys=["a", "b"], time_keys=["b", "c"])
        assert grain.all_grain_keys == ["a", "b", "c"]

    def test_empty_strings_rejected(self) -> None:
        with pytest.raises(ValueError, match="empty"):
            GrainContract(entity_keys=[""])

    def test_immutable(self) -> None:
        grain = GrainContract(entity_keys=["id"])
        with pytest.raises(Exception):
            grain.entity_keys = ["other"]  # type: ignore


class TestHierarchyContract:
    def test_requires_two_levels(self) -> None:
        with pytest.raises(ValueError, match="at least 2 levels"):
            HierarchyContract(
                levels=[HierarchyLevel(name="account", key_column="account_id")]
            )

    def test_get_level(self) -> None:
        h = HierarchyContract(
            levels=[
                HierarchyLevel(name="account", key_column="account_id"),
                HierarchyLevel(name="customer", key_column="customer_id"),
            ]
        )
        lv = h.get_level("account")
        assert lv.key_column == "account_id"

    def test_get_level_missing_raises(self) -> None:
        h = HierarchyContract(
            levels=[
                HierarchyLevel(name="account", key_column="account_id"),
                HierarchyLevel(name="customer", key_column="customer_id"),
            ]
        )
        with pytest.raises(KeyError):
            h.get_level("nonexistent")


class TestSchemaSnapshot:
    def test_signature_computed(self) -> None:
        snap = SchemaSnapshot(
            dataset_id="ds1",
            fields=[SchemaField(name="col_a", dtype="int64")],
        )
        assert len(snap.signature) == 64  # sha256 hex

    def test_signature_changes_with_schema(self) -> None:
        snap1 = SchemaSnapshot(
            dataset_id="ds1",
            fields=[SchemaField(name="col_a", dtype="int64")],
        )
        snap2 = SchemaSnapshot(
            dataset_id="ds1",
            fields=[SchemaField(name="col_b", dtype="float64")],
        )
        assert snap1.signature != snap2.signature


class TestStatusObject:
    def test_ok_factory(self) -> None:
        s = StatusObject.ok("done")
        assert s.success is True
        assert s.status_code == StatusCode.SUCCESS

    def test_fail_factory(self) -> None:
        s = StatusObject.fail("oops")
        assert s.success is False
        assert s.status_code == StatusCode.FAILED

    def test_warn_factory(self) -> None:
        from data_prep_sdk.contracts import SDKWarning
        w = SDKWarning(code="W001", message="watch out")
        s = StatusObject.warn("with warnings", warnings=[w])
        assert s.success is True
        assert len(s.warnings) == 1

    def test_repr_html(self) -> None:
        s = StatusObject.ok("done")
        html = s.__repr_html__()
        assert "<table>" in html


class TestCompressionContract:
    def test_default_construction(self) -> None:
        c = CompressionContract()
        assert c.mode == CompressionMode.EXACT_DUPLICATE
        assert c.weight_type == WeightType.FREQ_WEIGHT

    def test_downstream_compatibility_populated(self) -> None:
        c = CompressionContract()
        assert any("scikit-learn" in s for s in c.downstream_compatibility)


class TestVersionMetadata:
    def test_construction_with_none_engine(self) -> None:
        vm = VersionMetadata(
            dataset_logical_name="test_dataset",
            version_engine_type=VersionEngineType.NONE,
        )
        assert vm.is_immutable_release is False

    def test_serialisation_round_trip(self) -> None:
        vm = VersionMetadata(dataset_logical_name="ds")
        data = vm.model_dump(mode="json")
        restored = VersionMetadata.model_validate(data)
        assert restored.dataset_logical_name == "ds"
