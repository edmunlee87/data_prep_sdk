"""Backends package."""

from data_prep_sdk.backends.base import (
    BACKEND_CAPABILITY_MATRIX,
    AnyDataFrame,
    BackendCapability,
    DataFrameBackend,
    require_capability,
    supports,
)
from data_prep_sdk.backends.pandas_backend import PandasBackend
from data_prep_sdk.backends.spark_backend import SparkBackend
from data_prep_sdk.backends.arrow_utils import (
    read_partitioned_dataset,
    schema_from_arrow,
    write_partitioned_dataset,
)

__all__ = [
    "BACKEND_CAPABILITY_MATRIX",
    "AnyDataFrame",
    "BackendCapability",
    "DataFrameBackend",
    "PandasBackend",
    "SparkBackend",
    "require_capability",
    "supports",
    "read_partitioned_dataset",
    "schema_from_arrow",
    "write_partitioned_dataset",
]
