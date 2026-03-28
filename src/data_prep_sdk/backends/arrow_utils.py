"""PyArrow utility helpers (URD 4.4, 14.1).

Provides partition-aware dataset reading/writing and schema utilities
using PyArrow Datasets API.  Arrow is used as the interchange format
between backends -- never auto-converting between pandas and Spark.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import structlog

logger = structlog.get_logger(__name__)


def read_partitioned_dataset(
    base_dir: str | Path,
    partitioning: str = "hive",
    filters: list[Any] | None = None,
    columns: list[str] | None = None,
) -> Any:
    """Read a partitioned columnar dataset using PyArrow Datasets API.

    Supports HivePartitioning and DirectoryPartitioning.
    Uses predicate pushdown (filters) and column pruning.

    Args:
        base_dir: Root directory of the partitioned dataset.
        partitioning: Partitioning scheme ('hive' or 'directory').
        filters: PyArrow dataset filter expression(s) for predicate pushdown.
        columns: Columns to project (None = all).

    Returns:
        pyarrow.Table with the selected data.

    Raises:
        ImportError: If pyarrow is not installed.
        FileNotFoundError: If base_dir does not exist.

    Example:
        >>> tbl = read_partitioned_dataset(
        ...     "s3://bucket/data",
        ...     filters=[("year", "=", 2023)],
        ...     columns=["account_id", "balance"],
        ... )
    """
    try:
        import pyarrow.dataset as ds
    except ImportError as exc:
        raise ImportError(
            "pyarrow is required. Install with: pip install pyarrow"
        ) from exc

    path = Path(base_dir)
    if not str(base_dir).startswith(("s3://", "gs://", "abfss://")) and not path.exists():
        raise FileNotFoundError(f"Dataset directory not found: {base_dir}")

    partition_scheme: Any
    if partitioning == "hive":
        partition_scheme = "hive"
    else:
        partition_scheme = "directory"

    dataset = ds.dataset(str(base_dir), format="parquet", partitioning=partition_scheme)

    logger.debug(
        "read_partitioned_dataset",
        base_dir=str(base_dir),
        partitioning=partitioning,
        filters=str(filters),
        columns=columns,
    )

    return dataset.to_table(filter=_build_filter(filters, ds), columns=columns)


def _build_filter(filters: list[Any] | None, ds_module: Any) -> Any | None:
    """Construct a PyArrow filter expression from a list of tuples.

    Args:
        filters: List of (col, op, val) tuples or None.
        ds_module: pyarrow.dataset module reference.

    Returns:
        PyArrow filter expression or None.
    """
    if not filters:
        return None
    try:
        import pyarrow.compute as pc
        exprs = []
        for item in filters:
            if hasattr(item, "__call__") or hasattr(item, "equals"):
                exprs.append(item)
            elif isinstance(item, tuple) and len(item) == 3:
                col, op, val = item
                field = ds_module.field(col)
                op_map = {
                    "=": field == val,
                    "==": field == val,
                    "!=": field != val,
                    "<": field < val,
                    "<=": field <= val,
                    ">": field > val,
                    ">=": field >= val,
                    "in": field.isin(val),
                }
                expr = op_map.get(op)
                if expr is None:
                    raise ValueError(f"Unsupported filter operator: '{op}'")
                exprs.append(expr)
        if not exprs:
            return None
        result = exprs[0]
        for e in exprs[1:]:
            result = result & e
        return result
    except Exception as exc:
        logger.warning("Could not build PyArrow filter", error=str(exc))
        return None


def write_partitioned_dataset(
    table: Any,
    base_dir: str | Path,
    partition_cols: list[str],
    format_: str = "parquet",
    existing_data_behavior: str = "overwrite_or_ignore",
) -> None:
    """Write a PyArrow Table as a Hive-partitioned dataset.

    Args:
        table: pyarrow.Table to write.
        base_dir: Output root directory.
        partition_cols: Columns to partition by.
        format_: Output format ('parquet' or 'csv').
        existing_data_behavior: One of 'overwrite_or_ignore',
            'error', 'delete_matching'.
    """
    try:
        import pyarrow.dataset as ds
    except ImportError as exc:
        raise ImportError("pyarrow is required.") from exc

    ds.write_dataset(
        table,
        str(base_dir),
        format=format_,
        partitioning=partition_cols,
        partitioning_flavor="hive",
        existing_data_behavior=existing_data_behavior,
    )
    logger.info(
        "write_partitioned_dataset",
        base_dir=str(base_dir),
        partition_cols=partition_cols,
        rows=len(table),
    )


def schema_from_arrow(table: Any) -> list[dict[str, Any]]:
    """Extract a field list from a PyArrow Table schema.

    Args:
        table: pyarrow.Table.

    Returns:
        List of dicts with 'name', 'dtype', 'nullable' keys.
    """
    return [
        {
            "name": field.name,
            "dtype": str(field.type),
            "nullable": field.nullable,
        }
        for field in table.schema
    ]
