"""Unit tests for pandas backend."""

from __future__ import annotations

import pytest
import pandas as pd

from data_prep_sdk.backends.pandas_backend import PandasBackend
from data_prep_sdk.contracts.enums import BackendType


@pytest.fixture
def be() -> PandasBackend:
    return PandasBackend()


@pytest.fixture
def df() -> pd.DataFrame:
    return pd.DataFrame({
        "id": [1, 2, 3],
        "value": [10.0, 20.0, 30.0],
        "name": ["a", "b", "c"],
    })


class TestPandasBackend:
    def test_backend_type(self, be: PandasBackend) -> None:
        assert be.backend_type == BackendType.PANDAS

    def test_schema_of(self, be: PandasBackend, df: pd.DataFrame) -> None:
        schema = be.schema_of(df)
        assert len(schema) == 3
        names = [s["name"] for s in schema]
        assert "id" in names

    def test_row_count(self, be: PandasBackend, df: pd.DataFrame) -> None:
        assert be.row_count(df) == 3

    def test_column_names(self, be: PandasBackend, df: pd.DataFrame) -> None:
        assert be.column_names(df) == ["id", "value", "name"]

    def test_select_existing(self, be: PandasBackend, df: pd.DataFrame) -> None:
        result = be.select(df, ["id", "value"])
        assert list(result.columns) == ["id", "value"]

    def test_select_missing_raises(self, be: PandasBackend, df: pd.DataFrame) -> None:
        with pytest.raises(KeyError, match="not found"):
            be.select(df, ["id", "nonexistent"])

    def test_filter_rows(self, be: PandasBackend, df: pd.DataFrame) -> None:
        result = be.filter_rows(df, "value > 15")
        assert len(result) == 2

    def test_filter_invalid_raises(self, be: PandasBackend, df: pd.DataFrame) -> None:
        with pytest.raises(ValueError, match="invalid expression"):
            be.filter_rows(df, "INVALID SYNTAX !!!!")

    def test_sort(self, be: PandasBackend, df: pd.DataFrame) -> None:
        result = be.sort(df, ["value"], [False])
        assert result["value"].iloc[0] == 30.0

    def test_cast_column(self, be: PandasBackend, df: pd.DataFrame) -> None:
        result = be.cast_column(df, "id", "float64")
        assert str(result["id"].dtype) == "float64"

    def test_add_literal_column(self, be: PandasBackend, df: pd.DataFrame) -> None:
        result = be.add_literal_column(df, "constant", 42)
        assert (result["constant"] == 42).all()

    def test_rename_columns(self, be: PandasBackend, df: pd.DataFrame) -> None:
        result = be.rename_columns(df, {"id": "entity_id"})
        assert "entity_id" in result.columns
        assert "id" not in result.columns

    def test_drop_columns(self, be: PandasBackend, df: pd.DataFrame) -> None:
        result = be.drop_columns(df, ["name"])
        assert "name" not in result.columns

    def test_drop_missing_column_no_error(self, be: PandasBackend, df: pd.DataFrame) -> None:
        result = be.drop_columns(df, ["nonexistent"])
        assert list(result.columns) == list(df.columns)

    def test_deduplicate(self, be: PandasBackend) -> None:
        df = pd.DataFrame({"a": [1, 1, 2], "b": [1, 1, 2]})
        result = be.deduplicate(df)
        assert len(result) == 2

    def test_check_duplicates(self, be: PandasBackend) -> None:
        df = pd.DataFrame({"a": [1, 1, 2]})
        assert be.check_duplicates(df, ["a"]) == 1

    def test_to_from_arrow(self, be: PandasBackend, df: pd.DataFrame) -> None:
        tbl = be.to_arrow(df)
        restored = be.from_arrow(tbl)
        assert list(restored.columns) == list(df.columns)
        assert len(restored) == len(df)
