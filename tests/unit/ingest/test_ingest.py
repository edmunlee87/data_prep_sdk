"""Unit tests for ingest: readers, writers, standardizer, metadata capture (URD §29.1)."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pandas as pd
import pytest

from tests.fixtures.sample_data import make_accounts_df, make_transactions_df


# ---------------------------------------------------------------------------
# schema_standardizer
# ---------------------------------------------------------------------------


def test_standardize_column_names_lowercase():
    from data_prep_sdk.ingest.schema_standardizer import standardize_column_names
    from data_prep_sdk.contracts.enums import BackendType

    df = pd.DataFrame({"Account ID": [1], "Balance $": [100.0]})
    result = standardize_column_names(df, backend=BackendType.PANDAS)
    assert list(result.columns) == ["account_id", "balance_"]


def test_standardize_column_names_no_op_when_clean():
    from data_prep_sdk.ingest.schema_standardizer import standardize_column_names
    from data_prep_sdk.contracts.enums import BackendType

    df = make_accounts_df()
    result = standardize_column_names(df, backend=BackendType.PANDAS)
    assert list(result.columns) == list(df.columns)


def test_standardize_dtypes():
    from data_prep_sdk.ingest.schema_standardizer import standardize_dtypes
    from data_prep_sdk.contracts.enums import BackendType

    df = pd.DataFrame({"val": ["1", "2", "3"]})
    result = standardize_dtypes(df, {"val": "int64"}, BackendType.PANDAS)
    assert result["val"].dtype == "int64"


def test_standardize_dtypes_missing_col_skips():
    from data_prep_sdk.ingest.schema_standardizer import standardize_dtypes
    from data_prep_sdk.contracts.enums import BackendType

    df = pd.DataFrame({"a": [1]})
    # Should not raise; missing columns are skipped
    result = standardize_dtypes(df, {"nonexistent": "float"}, BackendType.PANDAS)
    assert "nonexistent" not in result.columns


def test_normalize_timestamps():
    from data_prep_sdk.ingest.schema_standardizer import normalize_timestamps
    from data_prep_sdk.contracts.enums import BackendType

    df = pd.DataFrame({"ts": ["2024-01-01", "2024-06-15"]})
    result = normalize_timestamps(df, ["ts"], backend=BackendType.PANDAS)
    assert pd.api.types.is_datetime64_any_dtype(result["ts"])


# ---------------------------------------------------------------------------
# metadata_capture
# ---------------------------------------------------------------------------


def test_capture_dataset_metadata_pandas():
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.contracts.enums import BackendType

    df = make_accounts_df()
    manifest = capture_dataset_metadata(
        df,
        dataset_logical_name="accounts",
        backend=BackendType.PANDAS,
    )
    assert manifest.dataset_logical_name == "accounts"
    assert manifest.row_count == len(df)
    assert manifest.schema_snapshot is not None
    assert len(manifest.schema_snapshot.fields) == len(df.columns)


def test_capture_dataset_metadata_row_count():
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.contracts.enums import BackendType

    df = make_transactions_df()
    manifest = capture_dataset_metadata(df, dataset_logical_name="tx", backend=BackendType.PANDAS)
    assert manifest.row_count == 5


def test_capture_dataset_metadata_with_run_id():
    from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata
    from data_prep_sdk.contracts.enums import BackendType

    df = make_accounts_df()
    manifest = capture_dataset_metadata(
        df, dataset_logical_name="accounts", backend=BackendType.PANDAS, run_id="run-xyz"
    )
    assert manifest.run_id == "run-xyz"


# ---------------------------------------------------------------------------
# readers  (DataFrame passthrough path — no file I/O)
# ---------------------------------------------------------------------------


def test_read_dataset_dataframe_passthrough():
    """read_dataset on an in-memory path should fail with FileNotFoundError (expected)."""
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.contracts.enums import BackendType, StorageFormat

    with pytest.raises(Exception):
        read_dataset("nonexistent_file.parquet", backend=BackendType.PANDAS, format=StorageFormat.PARQUET)


def test_read_dataset_csv_roundtrip():
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.contracts.enums import BackendType, StorageFormat

    df = make_accounts_df()
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as f:
        df.to_csv(f.name, index=False)
        result = read_dataset(f.name, backend=BackendType.PANDAS, format=StorageFormat.CSV)
    assert list(result.columns) == list(df.columns)
    assert len(result) == len(df)


# ---------------------------------------------------------------------------
# writers
# ---------------------------------------------------------------------------


def test_write_and_read_parquet():
    from data_prep_sdk.ingest.writers import write_dataset
    from data_prep_sdk.ingest.readers import read_dataset
    from data_prep_sdk.contracts.enums import BackendType, StorageFormat

    df = make_accounts_df()
    with tempfile.TemporaryDirectory() as tmpdir:
        out_path = str(Path(tmpdir) / "accounts.parquet")
        write_dataset(df, out_path, backend=BackendType.PANDAS, format=StorageFormat.PARQUET)
        result = read_dataset(out_path, backend=BackendType.PANDAS, format=StorageFormat.PARQUET)
    assert len(result) == len(df)


def test_write_dataset_nonexistent_path_raises():
    from data_prep_sdk.ingest.writers import write_dataset
    from data_prep_sdk.contracts.enums import BackendType, StorageFormat

    df = make_accounts_df()
    # Writing to an invalid (non-existent nested) path should raise some OS/IOError
    with pytest.raises(Exception):
        write_dataset(
            df,
            "/this/path/does/not/exist/out.parquet",
            backend=BackendType.PANDAS,
            format=StorageFormat.PARQUET,
        )
