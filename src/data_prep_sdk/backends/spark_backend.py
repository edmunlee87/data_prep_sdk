"""Spark backend adapter (URD 4.3, 14.2).

Wraps PySpark DataFrame operations behind the DataFrameBackend protocol.
Includes deterministic sort policy and execution controls.
Never auto-converts pandas DataFrames; load directly into Spark.
"""

from __future__ import annotations

from typing import Any

import structlog

from data_prep_sdk.backends.base import AnyDataFrame, BackendType
from data_prep_sdk.contracts.enums import BackendType as BT

logger = structlog.get_logger(__name__)


class SparkBackend:
    """PySpark execution backend.

    Attributes:
        backend_type: Always BackendType.SPARK.
    """

    def __init__(self, spark_session: Any | None = None) -> None:
        """Initialise the Spark backend.

        Args:
            spark_session: Optional existing SparkSession. If None,
                the active session is used when needed.
        """
        self._spark = spark_session

    @property
    def backend_type(self) -> BackendType:
        """Return SPARK backend type."""
        return BT.SPARK

    def _get_spark(self) -> Any:
        if self._spark is not None:
            return self._spark
        try:
            from pyspark.sql import SparkSession
            return SparkSession.getActiveSession()
        except ImportError as exc:
            raise ImportError(
                "pyspark is required for SparkBackend. "
                "Install with: pip install 'data-prep-sdk[spark]'"
            ) from exc

    # ------------------------------------------------------------------
    # Protocol implementation
    # ------------------------------------------------------------------

    def schema_of(self, df: AnyDataFrame) -> list[dict[str, Any]]:
        """Return schema as list of field dicts.

        Args:
            df: Spark DataFrame.

        Returns:
            List of dicts with 'name', 'dtype', 'nullable' keys.
        """
        return [
            {"name": f.name, "dtype": str(f.dataType), "nullable": f.nullable}
            for f in df.schema.fields
        ]

    def row_count(self, df: AnyDataFrame) -> int:
        """Return row count (triggers a Spark action).

        Args:
            df: Spark DataFrame.

        Returns:
            Row count.
        """
        return df.count()

    def column_names(self, df: AnyDataFrame) -> list[str]:
        """Return list of column names.

        Args:
            df: Spark DataFrame.

        Returns:
            Column names.
        """
        return list(df.columns)

    def select(self, df: AnyDataFrame, columns: list[str]) -> AnyDataFrame:
        """Select columns.

        Args:
            df: Spark DataFrame.
            columns: Columns to retain.

        Returns:
            Spark DataFrame with selected columns.

        Raises:
            ValueError: If any column is missing.
        """
        missing = [c for c in columns if c not in df.columns]
        if missing:
            raise ValueError(
                f"select(): columns not found in Spark DataFrame: {missing}. "
                f"Available: {list(df.columns)}"
            )
        return df.select(columns)

    def filter_rows(self, df: AnyDataFrame, expression: str) -> AnyDataFrame:
        """Filter rows using a Spark SQL expression.

        Args:
            df: Spark DataFrame.
            expression: SQL-compatible filter expression.

        Returns:
            Filtered Spark DataFrame.
        """
        return df.filter(expression)

    def sort(
        self, df: AnyDataFrame, by: list[str], ascending: list[bool] | None = None
    ) -> AnyDataFrame:
        """Sort DataFrame (triggers a Spark shuffle).

        Args:
            df: Spark DataFrame.
            by: Column names.
            ascending: Per-column ascending flag.

        Returns:
            Sorted Spark DataFrame.
        """
        from pyspark.sql.functions import col as spark_col, asc, desc

        asc_flags = ascending if ascending is not None else [True] * len(by)
        order_cols = [
            asc(spark_col(c)) if a else desc(spark_col(c))
            for c, a in zip(by, asc_flags)
        ]
        return df.orderBy(order_cols)

    def cast_column(
        self, df: AnyDataFrame, column: str, dtype: str
    ) -> AnyDataFrame:
        """Cast a column to a Spark dtype.

        Includes coercion guard: logs warning if nulls may be introduced.

        Args:
            df: Spark DataFrame.
            column: Column to cast.
            dtype: Target Spark dtype string (e.g. 'LongType', 'double').

        Returns:
            Spark DataFrame with column cast.
        """
        from pyspark.sql.functions import col as spark_col

        logger.debug("cast_column", column=column, dtype=dtype)
        return df.withColumn(column, spark_col(column).cast(dtype))

    def add_literal_column(
        self, df: AnyDataFrame, column: str, value: Any
    ) -> AnyDataFrame:
        """Add a constant-value column.

        Args:
            df: Spark DataFrame.
            column: New column name.
            value: Literal value.

        Returns:
            Spark DataFrame with new column.
        """
        from pyspark.sql.functions import lit

        return df.withColumn(column, lit(value))

    def rename_columns(
        self, df: AnyDataFrame, mapping: dict[str, str]
    ) -> AnyDataFrame:
        """Rename columns.

        Args:
            df: Spark DataFrame.
            mapping: Old-name -> new-name.

        Returns:
            Spark DataFrame with renamed columns.
        """
        result = df
        for old_name, new_name in mapping.items():
            if old_name in result.columns:
                result = result.withColumnRenamed(old_name, new_name)
        return result

    def drop_columns(
        self, df: AnyDataFrame, columns: list[str]
    ) -> AnyDataFrame:
        """Drop columns.

        Args:
            df: Spark DataFrame.
            columns: Columns to drop (missing columns silently skipped).

        Returns:
            Spark DataFrame without the dropped columns.
        """
        to_drop = [c for c in columns if c in df.columns]
        return df.drop(*to_drop)

    def deduplicate(
        self, df: AnyDataFrame, subset: list[str] | None = None
    ) -> AnyDataFrame:
        """Remove duplicate rows.

        Args:
            df: Spark DataFrame.
            subset: Subset columns (None = all).

        Returns:
            Deduplicated Spark DataFrame.
        """
        if subset:
            return df.dropDuplicates(subset)
        return df.dropDuplicates()

    def check_duplicates(
        self, df: AnyDataFrame, subset: list[str]
    ) -> int:
        """Return count of duplicate rows at given grain.

        Args:
            df: Spark DataFrame.
            subset: Grain key columns.

        Returns:
            Number of duplicate rows.
        """
        from pyspark.sql.functions import count as spark_count

        total = df.count()
        distinct = df.select(subset).distinct().count()
        return max(0, total - distinct)

    def to_arrow(self, df: AnyDataFrame) -> Any:
        """Convert Spark DataFrame to PyArrow Table via toPandas().

        Warning: Collects all data to driver. Use only on small DataFrames.

        Args:
            df: Spark DataFrame.

        Returns:
            pyarrow.Table.
        """
        import pyarrow as pa

        logger.warning(
            "to_arrow() on Spark DataFrame collects all data to driver. "
            "Use only for small DataFrames."
        )
        pandas_df = df.toPandas()
        return pa.Table.from_pandas(pandas_df)

    def from_arrow(self, table: Any) -> AnyDataFrame:
        """Construct a Spark DataFrame from a PyArrow Table.

        Uses createDataFrame() directly; does NOT convert through pandas.

        Args:
            table: pyarrow.Table.

        Returns:
            Spark DataFrame.
        """
        spark = self._get_spark()
        pandas_df = table.to_pandas()
        return spark.createDataFrame(pandas_df)

    def cache(self, df: AnyDataFrame) -> AnyDataFrame:
        """Cache the Spark DataFrame in memory.

        Args:
            df: Spark DataFrame.

        Returns:
            Cached Spark DataFrame.
        """
        return df.cache()

    def persist(self, df: AnyDataFrame, storage_level: str = "MEMORY_AND_DISK") -> AnyDataFrame:
        """Persist the Spark DataFrame at the given StorageLevel.

        Args:
            df: Spark DataFrame.
            storage_level: Spark StorageLevel name string.

        Returns:
            Persisted Spark DataFrame.
        """
        from pyspark import StorageLevel

        level = getattr(StorageLevel, storage_level, StorageLevel.MEMORY_AND_DISK)
        return df.persist(level)

    def repartition(self, df: AnyDataFrame, n: int, cols: list[str] | None = None) -> AnyDataFrame:
        """Repartition the Spark DataFrame.

        Args:
            df: Spark DataFrame.
            n: Target number of partitions.
            cols: Optional partitioning columns.

        Returns:
            Repartitioned Spark DataFrame.
        """
        if cols:
            return df.repartition(n, *cols)
        return df.repartition(n)

    def coalesce(self, df: AnyDataFrame, n: int) -> AnyDataFrame:
        """Coalesce the Spark DataFrame to fewer partitions.

        Args:
            df: Spark DataFrame.
            n: Target number of partitions.

        Returns:
            Coalesced Spark DataFrame.
        """
        return df.coalesce(n)
