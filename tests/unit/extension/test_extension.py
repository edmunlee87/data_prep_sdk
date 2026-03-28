"""Unit tests for extension and checkpoint modules."""

from __future__ import annotations

import pytest
import pandas as pd
from pathlib import Path

from data_prep_sdk.contracts.enums import BackendType
from data_prep_sdk.contracts.extension_models import CheckpointState, ExtensionAwareMetadata
from data_prep_sdk.config.schemas import ExtensionConfig
from data_prep_sdk.contracts.enums import ExtensionMode, LateArrivalPolicy
from data_prep_sdk.extension.extension_engine import ExtensionEngine
from data_prep_sdk.extension.checkpoint_store import CheckpointStore


BACKEND = BackendType.PANDAS


@pytest.fixture
def base_df() -> pd.DataFrame:
    return pd.DataFrame({"id": [1, 2, 3], "value": [10, 20, 30]})


@pytest.fixture
def new_df() -> pd.DataFrame:
    return pd.DataFrame({"id": [4, 5], "value": [40, 50]})


class TestExtensionEngine:
    def test_append_only(self, base_df: pd.DataFrame, new_df: pd.DataFrame) -> None:
        config = ExtensionConfig(mode=ExtensionMode.APPEND_ONLY)
        engine = ExtensionEngine(config, BACKEND)
        result, entry = engine.extend(base_df, new_df, batch_id="batch_1")
        assert len(result) == 5
        assert entry.extension_batch_id == "batch_1"

    def test_upsert_replaces_on_key(self, base_df: pd.DataFrame) -> None:
        new = pd.DataFrame({"id": [2, 6], "value": [999, 60]})
        config = ExtensionConfig(
            mode=ExtensionMode.UPSERT, key_columns=["id"]
        )
        engine = ExtensionEngine(config, BACKEND)
        result, _ = engine.extend(base_df, new, batch_id="batch_2")
        assert len(result) == 4
        assert result[result["id"] == 2]["value"].iloc[0] == 999

    def test_idempotency_skips_processed_batch(
        self, base_df: pd.DataFrame, new_df: pd.DataFrame
    ) -> None:
        config = ExtensionConfig(mode=ExtensionMode.APPEND_ONLY)
        engine = ExtensionEngine(config, BACKEND)
        metadata = ExtensionAwareMetadata(processed_batch_ids=["batch_dup"])
        result, entry = engine.extend(base_df, new_df, batch_id="batch_dup", metadata=metadata)
        assert len(result) == len(base_df)
        assert entry.reconciliation_outcome == "skipped_duplicate"

    def test_upsert_requires_key_columns(
        self, base_df: pd.DataFrame, new_df: pd.DataFrame
    ) -> None:
        config = ExtensionConfig(mode=ExtensionMode.UPSERT, key_columns=[])
        engine = ExtensionEngine(config, BACKEND)
        with pytest.raises(ValueError, match="key_columns"):
            engine.extend(base_df, new_df)


class TestCheckpointStore:
    def test_save_and_load(self, tmp_path: Path) -> None:
        store = CheckpointStore(store_path=tmp_path)
        state = CheckpointState(
            dataset_id="ds1",
            last_processed_business_date="2024-01-31",
        )
        store.save(state)
        loaded = store.load("ds1")
        assert loaded is not None
        assert loaded.last_processed_business_date == "2024-01-31"

    def test_load_missing_returns_none(self, tmp_path: Path) -> None:
        store = CheckpointStore(store_path=tmp_path)
        assert store.load("nonexistent") is None

    def test_update_watermarks(self, tmp_path: Path) -> None:
        store = CheckpointStore(store_path=tmp_path)
        state = store.update_watermarks("ds1", business_date="2024-02-29")
        assert state.last_processed_business_date == "2024-02-29"
        reloaded = store.load("ds1")
        assert reloaded is not None
        assert reloaded.last_processed_business_date == "2024-02-29"
