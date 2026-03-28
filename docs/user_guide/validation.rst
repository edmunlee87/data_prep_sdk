Validation
==========

The SDK validates at three levels: **schema** (types, nullability),
**data quality** (value ranges, custom checks), and **grain** (uniqueness,
time continuity).

Pandera adapter
---------------

The primary validation engine is `pandera <https://pandera.readthedocs.io>`_.

.. code-block:: python

   from data_prep_sdk.validate.pandera_adapter import validate_with_pandera
   from data_prep_sdk.config.schemas import (
       SchemaConfig, ColumnSchemaConfig, ValidationConfig
   )
   from data_prep_sdk.contracts.enums import BackendType, ValidationDepth

   schema_config = SchemaConfig(columns=[
       ColumnSchemaConfig(name="account_id",      dtype="str",      nullable=False),
       ColumnSchemaConfig(name="amount",           dtype="float",    nullable=False),
       ColumnSchemaConfig(name="transaction_date", dtype="datetime", nullable=False),
   ])

   val_config = ValidationConfig(
       enabled=True,
       depth=ValidationDepth.SCHEMA_AND_DATA,
       fail_on_error=True,
   )

   result = validate_with_pandera(df, schema_config, val_config, BackendType.PANDAS)
   print(result.passed)           # True / False
   print(result.total_failures)   # int
   for f in result.failures:
       print(f)

The ``ValidationResult`` is a Pydantic model — serialisable to JSON and
included automatically in the audit bundle.

Grain checks
------------

Check that a dataset has no duplicate rows at its declared grain (entity × period):

.. code-block:: python

   from data_prep_sdk.validate.grain_checks import check_grain_uniqueness

   checks = check_grain_uniqueness(
       df,
       keys=["account_id", "reporting_date"],
       backend=BackendType.PANDAS,
   )
   for c in checks:
       print(c.check_name, c.passed, c.failure_count)

Time continuity check (no missing periods):

.. code-block:: python

   from data_prep_sdk.validate.grain_checks import check_time_continuity

   checks = check_time_continuity(
       df,
       keys=["account_id"],
       period_col="reporting_date",
       frequency="MS",
       backend=BackendType.PANDAS,
   )

Validation depth levels
-----------------------

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Depth
     - What is checked
   * - ``schema_only``
     - Column names and dtypes only (fastest)
   * - ``schema_and_data``
     - Schema + null counts, basic value range checks
   * - ``full``
     - Schema + data + grain uniqueness + time continuity

Great Expectations (optional)
------------------------------

If ``great-expectations`` is installed, you can run an Expectations Suite
against a pandas DataFrame:

.. code-block:: python

   from data_prep_sdk.validate.gx_adapter import validate_with_great_expectations

   result = validate_with_great_expectations(
       df,
       expectation_suite={
           "expectations": [
               {"expectation_type": "expect_column_values_to_not_be_null",
                "kwargs": {"column": "account_id"}},
               {"expectation_type": "expect_column_values_to_be_between",
                "kwargs": {"column": "amount", "min_value": 0}},
           ]
       },
       dataset_id="transactions",
   )
   print(result.passed)

.. note::
   The GX adapter is pandas-only in v0.1 and uses in-memory context.
   It requires ``pip install 'data-prep-sdk[validation-ge]'``.

Integrating with the builder
-----------------------------

When you call ``.validate()`` on a ``DataPrepBuilder``, validation is run
automatically before execution:

.. code-block:: python

   result = (
       DataPrepBuilder(config=cfg)
       .with_dataframe(df)
       .validate()   # runs pandera with cfg.schema_ and cfg.validation
       .run()
   )
   # If validation fails and cfg.validation.fail_on_error=True,
   # result.success == False and result.status_code == "failed"
