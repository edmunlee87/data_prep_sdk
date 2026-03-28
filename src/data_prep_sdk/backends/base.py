"""Backend protocol and capability matrix (URD 6.6, 14.2-14.3).

Uses typing.Protocol (structural subtyping) rather than ABC inheritance
so that backends remain lightweight and Pythonic.  Any object that
satisfies the protocol can act as a DataFrame backend without subclassing.
"""

from __future__ import annotations

from enum import Enum
from typing import Any, Protocol, runtime_checkable

from data_prep_sdk.contracts.enums import BackendType


class BackendCapability(str, Enum):
    """Feature flags per backend (used to guard calls at runtime)."""

    GROUPBY = "groupby"
    WINDOW = "window"
    BROADCAST_JOIN = "broadcast_join"
    PERCENTILE_AGG = "percentile_agg"
    ARRAY_OPERATIONS = "array_operations"
    PARTITION_WRITE = "partition_write"
    ARROW_HANDOFF = "arrow_handoff"
    CHUNKED_READING = "chunked_reading"
    TIME_TRAVEL = "time_travel"
    OPENLINEAGE = "openlineage"


# Explicit capability matrix per backend ──────────────────────────────────
BACKEND_CAPABILITY_MATRIX: dict[BackendType, frozenset[BackendCapability]] = {
    BackendType.PANDAS: frozenset(
        [
            BackendCapability.GROUPBY,
            BackendCapability.ARRAY_OPERATIONS,
            BackendCapability.ARROW_HANDOFF,
            BackendCapability.CHUNKED_READING,
        ]
    ),
    BackendType.SPARK: frozenset(
        [
            BackendCapability.GROUPBY,
            BackendCapability.WINDOW,
            BackendCapability.BROADCAST_JOIN,
            BackendCapability.PERCENTILE_AGG,
            BackendCapability.ARRAY_OPERATIONS,
            BackendCapability.PARTITION_WRITE,
            BackendCapability.ARROW_HANDOFF,
            BackendCapability.OPENLINEAGE,
            BackendCapability.TIME_TRAVEL,
        ]
    ),
}


def supports(backend: BackendType, capability: BackendCapability) -> bool:
    """Check whether a backend supports a given capability.

    Args:
        backend: Target backend type.
        capability: Capability to check.

    Returns:
        True if supported, False otherwise.

    Example:
        >>> supports(BackendType.PANDAS, BackendCapability.BROADCAST_JOIN)
        False
    """
    return capability in BACKEND_CAPABILITY_MATRIX.get(backend, frozenset())


def require_capability(backend: BackendType, capability: BackendCapability) -> None:
    """Assert that a backend supports a capability, raising clearly if not.

    Args:
        backend: Target backend type.
        capability: Required capability.

    Raises:
        NotImplementedError: If the backend does not support the capability,
            with a clear actionable message.
    """
    if not supports(backend, capability):
        available = sorted(c.value for c in BACKEND_CAPABILITY_MATRIX.get(backend, frozenset()))
        raise NotImplementedError(
            f"Backend '{backend.value}' does not support '{capability.value}'. "
            f"Available capabilities: {available}. "
            "Switch to a backend that supports this feature or restructure the pipeline."
        )


# ---------------------------------------------------------------------------
# DataFrame type aliases (avoid hard importing pandas/pyspark at module level)
# ---------------------------------------------------------------------------

# These are string-annotated to avoid hard dependencies at import time.
# Callers validate the actual runtime type when needed.
AnyDataFrame = Any  # pandas.DataFrame | pyspark.sql.DataFrame


@runtime_checkable
class DataFrameBackend(Protocol):
    """Structural protocol that every backend adapter must satisfy.

    All methods take and return AnyDataFrame.  Backend-specific
    behaviour (Spark persist, pandas chunking) is handled inside
    the concrete implementations.
    """

    @property
    def backend_type(self) -> BackendType:
        """Return this backend's type identifier."""
        ...

    def schema_of(self, df: AnyDataFrame) -> list[dict[str, Any]]:
        """Return schema as a list of {name, dtype, nullable} dicts.

        Args:
            df: Input DataFrame.

        Returns:
            List of field dicts with 'name', 'dtype', 'nullable' keys.
        """
        ...

    def row_count(self, df: AnyDataFrame) -> int:
        """Return row count of the DataFrame.

        Args:
            df: Input DataFrame.

        Returns:
            Number of rows.
        """
        ...

    def column_names(self, df: AnyDataFrame) -> list[str]:
        """Return list of column names.

        Args:
            df: Input DataFrame.

        Returns:
            Column names.
        """
        ...

    def select(self, df: AnyDataFrame, columns: list[str]) -> AnyDataFrame:
        """Select a subset of columns.

        Args:
            df: Input DataFrame.
            columns: Columns to retain.

        Returns:
            DataFrame with only requested columns.
        """
        ...

    def filter_rows(self, df: AnyDataFrame, expression: str) -> AnyDataFrame:
        """Filter rows using a string expression.

        Args:
            df: Input DataFrame.
            expression: Filter expression (SQL-compatible string).

        Returns:
            Filtered DataFrame.
        """
        ...

    def sort(
        self, df: AnyDataFrame, by: list[str], ascending: list[bool] | None = None
    ) -> AnyDataFrame:
        """Sort the DataFrame.

        Args:
            df: Input DataFrame.
            by: Column names to sort by.
            ascending: Per-column ascending flag (default all True).

        Returns:
            Sorted DataFrame.
        """
        ...

    def cast_column(
        self, df: AnyDataFrame, column: str, dtype: str
    ) -> AnyDataFrame:
        """Cast a column to a new dtype.

        Args:
            df: Input DataFrame.
            column: Column to cast.
            dtype: Target dtype string.

        Returns:
            DataFrame with column cast.
        """
        ...

    def add_literal_column(
        self, df: AnyDataFrame, column: str, value: Any
    ) -> AnyDataFrame:
        """Add a new column with a constant literal value.

        Args:
            df: Input DataFrame.
            column: New column name.
            value: Literal value.

        Returns:
            DataFrame with new column.
        """
        ...

    def rename_columns(
        self, df: AnyDataFrame, mapping: dict[str, str]
    ) -> AnyDataFrame:
        """Rename columns.

        Args:
            df: Input DataFrame.
            mapping: Old-name -> new-name mapping.

        Returns:
            DataFrame with renamed columns.
        """
        ...

    def drop_columns(
        self, df: AnyDataFrame, columns: list[str]
    ) -> AnyDataFrame:
        """Drop columns.

        Args:
            df: Input DataFrame.
            columns: Columns to drop.

        Returns:
            DataFrame without the dropped columns.
        """
        ...

    def deduplicate(
        self, df: AnyDataFrame, subset: list[str] | None = None
    ) -> AnyDataFrame:
        """Remove duplicate rows.

        Args:
            df: Input DataFrame.
            subset: Columns to consider for deduplication (None = all).

        Returns:
            Deduplicated DataFrame.
        """
        ...

    def check_duplicates(
        self, df: AnyDataFrame, subset: list[str]
    ) -> int:
        """Return count of duplicate rows at given grain keys.

        Args:
            df: Input DataFrame.
            subset: Key columns defining the grain.

        Returns:
            Number of duplicate rows (0 = no duplicates at grain).
        """
        ...

    def to_arrow(self, df: AnyDataFrame) -> Any:
        """Convert DataFrame to PyArrow Table.

        Args:
            df: Input DataFrame.

        Returns:
            pyarrow.Table.
        """
        ...

    def from_arrow(self, table: Any) -> AnyDataFrame:
        """Construct a DataFrame from a PyArrow Table.

        Args:
            table: pyarrow.Table.

        Returns:
            Backend-native DataFrame.
        """
        ...
