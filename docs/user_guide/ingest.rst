Ingestion & Egress
==================

The SDK provides unified readers and writers that work identically across
local filesystems, S3, and Azure Blob Storage via ``fsspec``.

Reading data
------------

.. code-block:: python

   from data_prep_sdk.ingest.readers import read_dataset
   from data_prep_sdk.contracts.enums import BackendType, StorageFormat

   # CSV (pandas)
   df = read_dataset("data/transactions.csv", backend=BackendType.PANDAS,
                     format=StorageFormat.CSV)

   # Parquet partition on S3 (Spark)
   df = read_dataset("s3://my-lake/raw/transactions/",
                     backend=BackendType.SPARK,
                     format=StorageFormat.PARQUET,
                     partition_filter="reporting_date >= '2024-01-01'")

Supported formats: ``csv``, ``parquet``, ``json``, ``delta``, ``arrow``.

Writing data
------------

.. code-block:: python

   from data_prep_sdk.ingest.writers import write_dataset

   write_dataset(
       df,
       "output/transactions_model_ready",
       backend=BackendType.PANDAS,
       format=StorageFormat.PARQUET,
       partition_cols=["reporting_date"],   # optional Hive partitioning
   )

Schema standardisation
----------------------

``standardize_column_names`` lowercases and snake_cases all column headers.
``standardize_dtypes`` casts columns to requested dtypes.

.. code-block:: python

   from data_prep_sdk.ingest.schema_standardizer import (
       standardize_column_names,
       standardize_dtypes,
   )
   from data_prep_sdk.config.schemas import SchemaConfig, ColumnSchemaConfig

   df = standardize_column_names(df)  # "Account ID" → "account_id"

   schema = SchemaConfig(columns=[
       ColumnSchemaConfig(name="amount", dtype="float"),
       ColumnSchemaConfig(name="transaction_date", dtype="datetime"),
   ])
   df = standardize_dtypes(df, schema)

Metadata capture
----------------

After reading a dataset, capture a ``DatasetManifest`` for lineage:

.. code-block:: python

   from data_prep_sdk.ingest.metadata_capture import capture_dataset_metadata

   manifest = capture_dataset_metadata(
       df,
       dataset_id="transactions_raw",
       uri="data/transactions.csv",
       backend=BackendType.PANDAS,
   )
   print(manifest.row_count, manifest.column_count)
