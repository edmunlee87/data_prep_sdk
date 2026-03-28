"""pandas backend adapter (URD 4.3, 14.3).

Wraps pandas DataFrame operations behind the DataFrameBackend protocol.
Includes type-coercion guards and memory-usage warnings.
"""

from __future__ import annotations

import warnings
from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame, BackendType
from data_prep_sdk.contracts.enums import BackendType as BT

logger = structlog.get_logger(__name__)


class PandasBackend:
    """pandas execution backend.

    Attributes:
        backend_type: Always BackendType.PANDAS.
        memory_limit_mb: Soft limit -- warn if DataFrame exceeds this.
        dtype_optimization: Apply memory-efficient downcasting on load.
    """

    def __init__(
        self,
        memory_limit_mb: int | None = None,
        dtype_optimization: bool = True,
    ) -> None:
        """Initialise the pandas backend.

        Args:
            memory_limit_mb: Soft memory limit in megabytes for warnings.
            dtype_optimization: Downcast numeric dtypes to save memory.
        """
        self._memory_limit_mb = memory_limit_mb
        self._dtype_optimization = dtype_optimization

    @property
    def backend_type(self) -> BackendType:
        """Return PANDAS backend type."""
        return BT.PANDAS

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _import_pandas(self) -> Any:
        try:
            import pandas as pd
            return pd
        except ImportError as exc:
            raise ImportError(
                "pandas is required for PandasBackend. "
                "Install with: pip install 'data-prep-sdk[pandas]'"
            ) from exc

    def _check_memory(self, df: AnyDataFrame) -> None:
        if self._memory_limit_mb is None:
            return
        try:
            size_mb = df.memory_usage(deep=True).sum() / (1024 * 1024)
            if size_mb > self._memory_limit_mb:
                logger.warning(
                    "DataFrame exceeds memory limit",
                    size_mb=round(size_mb, 2),
                    limit_mb=self._memory_limit_mb,
                )
        except Exception:
            pass

    # ------------------------------------------------------------------
    # Protocol implementation
    # ------------------------------------------------------------------

    def schema_of(self, df: AnyDataFrame) -> list[dict[str, Any]]:
        """Return schema as a list of field dicts.

        Args:
            df: pandas DataFrame.

        Returns:
            List of dicts with 'name', 'dtype', 'nullable' keys.
        """
        result = []
        for col in df.columns:
            result.append(
                {
                    "name": str(col),
                    "dtype": str(df[col].dtype),
                    "nullable": bool(df[col].isna().any()),
                }
            )
        return result

    def row_count(self, df: AnyDataFrame) -> int:
        """Return number of rows.

        Args:
            df: pandas DataFrame.

        Returns:
            Row count.
        """
        return len(df)

    def column_names(self, df: AnyDataFrame) -> list[str]:
        """Return list of column names.

        Args:
            df: pandas DataFrame.

        Returns:
            Column names as strings.
        """
        return [str(c) for c in df.columns]

    def select(self, df: AnyDataFrame, columns: list[str]) -> AnyDataFrame:
        """Select a subset of columns.

        Args:
            df: pandas DataFrame.
            columns: Columns to retain.

        Returns:
            DataFrame with only the requested columns.

        Raises:
            KeyError: If any requested column is absent.
        """
        missing = [c for c in columns if c not in df.columns]
        if missing:
            raise KeyError(
                f"select(): columns not found in DataFrame: {missing}. "
                f"Available: {list(df.columns)}"
            )
        return df[columns].copy()

    def filter_rows(self, df: AnyDataFrame, expression: str) -> AnyDataFrame:
        """Filter rows using a pandas query expression.

        Args:
            df: pandas DataFrame.
            expression: Query string passed to DataFrame.query().

        Returns:
            Filtered DataFrame.

        Raises:
            ValueError: If the expression is invalid.
        """
        try:
            return df.query(expression).copy()
        except Exception as exc:
            raise ValueError(
                f"filter_rows(): invalid expression '{expression}': {exc}"
            ) from exc

    def sort(
        self, df: AnyDataFrame, by: list[str], ascending: list[bool] | None = None
    ) -> AnyDataFrame:
        """Sort DataFrame.

        Args:
            df: pandas DataFrame.
            by: Columns to sort by.
            ascending: Per-column ascending flag.

        Returns:
            Sorted DataFrame with reset index.
        """
        asc = ascending if ascending is not None else [True] * len(by)
        return df.sort_values(by=by, ascending=asc).reset_index(drop=True)

    def cast_column(
        self, df: AnyDataFrame, column: str, dtype: str
    ) -> AnyDataFrame:
        """Cast a column to a dtype string.

        Includes coercion guard: logs a warning if any null values
        would be introduced by the cast (int->float promotion risk).

        Args:
            df: pandas DataFrame.
            column: Column to cast.
            dtype: Target dtype string.

        Returns:
            DataFrame with column cast.
        """
        pd = self._import_pandas()
        before_nulls = df[column].isna().sum()
        result = df.copy()
        try:
            result[column] = result[column].astype(dtype)
        except (ValueError, TypeError) as exc:
            raise ValueError(
                f"cast_column(): cannot cast '{column}' to '{dtype}': {exc}. "
                "Check source data for incompatible values."
            ) from exc
        after_nulls = result[column].isna().sum()
        if after_nulls > before_nulls:
            logger.warning(
                "cast_column introduced nulls (type coercion)",
                column=column,
                dtype=dtype,
                new_nulls=int(after_nulls - before_nulls),
            )
        return result

    def add_literal_column(
        self, df: AnyDataFrame, column: str, value: Any
    ) -> AnyDataFrame:
        """Add a constant-value column.

        Args:
            df: pandas DataFrame.
            column: New column name.
            value: Literal value.

        Returns:
            DataFrame with new column.
        """
        result = df.copy()
        result[column] = value
        return result

    def rename_columns(
        self, df: AnyDataFrame, mapping: dict[str, str]
    ) -> AnyDataFrame:
        """Rename columns.

        Args:
            df: pandas DataFrame.
            mapping: Old-name -> new-name.

        Returns:
            DataFrame with renamed columns.
        """
        return df.rename(columns=mapping)

    def drop_columns(
        self, df: AnyDataFrame, columns: list[str]
    ) -> AnyDataFrame:
        """Drop columns (silently skips missing columns).

        Args:
            df: pandas DataFrame.
            columns: Columns to drop.

        Returns:
            DataFrame without the dropped columns.
        """
        to_drop = [c for c in columns if c in df.columns]
        return df.drop(columns=to_drop)

    def deduplicate(
        self, df: AnyDataFrame, subset: list[str] | None = None
    ) -> AnyDataFrame:
        """Remove duplicate rows.

        Args:
            df: pandas DataFrame.
            subset: Columns for dedup (None = all columns).

        Returns:
            Deduplicated DataFrame.
        """
        return df.drop_duplicates(subset=subset).reset_index(drop=True)

    def check_duplicates(
        self, df: AnyDataFrame, subset: list[str]
    ) -> int:
        """Return number of duplicate rows at given grain.

        Args:
            df: pandas DataFrame.
            subset: Grain key columns.

        Returns:
            Count of duplicate rows (0 = no duplicates).
        """
        return int(df.duplicated(subset=subset).sum())

    def to_arrow(self, df: AnyDataFrame) -> Any:
        """Convert pandas DataFrame to PyArrow Table.

        Args:
            df: pandas DataFrame.

        Returns:
            pyarrow.Table.
        """
        try:
            import pyarrow as pa
        except ImportError as exc:
            raise ImportError(
                "pyarrow is required. Install with: pip install pyarrow"
            ) from exc
        return pa.Table.from_pandas(df)

    def from_arrow(self, table: Any) -> AnyDataFrame:
        """Construct a pandas DataFrame from a PyArrow Table.

        Args:
            table: pyarrow.Table.

        Returns:
            pandas DataFrame.
        """
        return table.to_pandas()

    def optimize_dtypes(self, df: AnyDataFrame) -> AnyDataFrame:
        """Apply memory-efficient dtype downcasting.

        Converts int64 -> smallest int, float64 -> float32 where safe.
        Only applied when dtype_optimization=True.

        Args:
            df: pandas DataFrame.

        Returns:
            DataFrame with optimised dtypes.
        """
        if not self._dtype_optimization:
            return df
        pd = self._import_pandas()
        result = df.copy()
        for col in result.select_dtypes(include=["int64"]).columns:
            result[col] = pd.to_numeric(result[col], downcast="integer")
        for col in result.select_dtypes(include=["float64"]).columns:
            result[col] = pd.to_numeric(result[col], downcast="float")
        return result
