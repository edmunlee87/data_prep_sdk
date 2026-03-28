Quickstart
==========

This page shows the complete, working end-to-end pipeline from synthetic
data to a validated, aggregated, compressed, lineage-tracked parquet file.

.. note::
   No Spark is required. Everything here runs on a standard pandas backend.
   See the ``examples/quickstart.py`` file in the repo for the full runnable script.

Install
-------

.. code-block:: bash

   pip install -e ".[pandas,validation]"

Minimal example (15 lines)
---------------------------

.. code-block:: python

   import pandas as pd
   from data_prep_sdk import DataPrepBuilder, load_config

   df = pd.read_csv("transactions.csv")
   cfg = load_config("examples/pipeline.yaml")

   result = (
       DataPrepBuilder(config=cfg)
       .with_backend("pandas")
       .with_dataframe(df)
       .validate()
       .compress()
       .run()
   )

   print(result.success)           # True
   print(result.artifact_refs)     # paths to lineage + audit JSONs

Step-by-step walkthrough
------------------------

1. Build a synthetic dataset
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   import numpy as np
   import pandas as pd

   rng = np.random.default_rng(seed=42)
   rng_dates = pd.date_range("2024-01-01", periods=12, freq="MS")

   records = []
   for account_id in [f"ACC_{i:04d}" for i in range(1, 51)]:
       for period in rng_dates:
           records.append({
               "account_id": account_id,
               "transaction_date": period,
               "amount": round(float(rng.normal(500, 200)), 2),
               "product_code": "LOAN_A",
           })

   df = pd.DataFrame(records)   # 600 rows × 4 columns

2. Load config
^^^^^^^^^^^^^^^

.. code-block:: python

   from data_prep_sdk.config.loader import load_config

   cfg = load_config("examples/pipeline.yaml")
   print(cfg.run.run_id)   # e.g. "3f1a9c..."  (auto UUID)

   # Or build config from code (no YAML needed):
   cfg = load_config()     # loads coded defaults

3. Validate schema and data quality
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   from data_prep_sdk.config.schemas import SchemaConfig, ColumnSchemaConfig, ValidationConfig
   from data_prep_sdk.validate.pandera_adapter import validate_with_pandera
   from data_prep_sdk.contracts.enums import BackendType

   schema_config = SchemaConfig(columns=[
       ColumnSchemaConfig(name="account_id",       dtype="str",      nullable=False),
       ColumnSchemaConfig(name="transaction_date",  dtype="datetime", nullable=False),
       ColumnSchemaConfig(name="amount",            dtype="float",    nullable=False),
   ])
   val_result = validate_with_pandera(
       df, schema_config, ValidationConfig(), backend=BackendType.PANDAS
   )
   assert val_result.passed

4. Aggregate to account level
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   from data_prep_sdk.aggregate.groupby_engine import run_aggregation
   from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec
   from data_prep_sdk.contracts.enums import AggregationType

   spec = RollupSpec(
       source_level="transaction",
       target_level="account_period",
       groupby_keys=["account_id", "transaction_date"],
       rules=[
           AggregationRule(source_column="amount", output_column="total_amount",
                           agg_type=AggregationType.SUM),
           AggregationRule(source_column="amount", output_column="txn_count",
                           agg_type=AggregationType.COUNT),
       ],
   )
   df_agg, preimage = run_aggregation(df, spec, BackendType.PANDAS)
   # 50 accounts × 12 months = 600 rows (already grain-unique here)

5. Compress for model-ready output
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   from data_prep_sdk.aggregate.compression import compress
   from data_prep_sdk.contracts.compression_models import CompressionContract
   from data_prep_sdk.contracts.enums import CompressionMode

   contract = CompressionContract(
       mode=CompressionMode.EXACT_DUPLICATE,
       groupby_keys=["account_id", "transaction_date"],
   )
   df_compressed, governance = compress(df_agg, contract, BackendType.PANDAS)
   print(governance.compression_ratio)   # ≤ 1.0; weight column added

6. Track lineage and write audit bundle
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   from data_prep_sdk.lineage.lineage_tracker import LineageTracker
   from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
   from data_prep_sdk.contracts.dataset_models import RunManifest
   from data_prep_sdk.contracts.enums import TraceLevel, StepType

   tracker = LineageTracker(run_id=cfg.run.run_id)
   tracker.log_step(tracker.make_step_log("aggregate", StepType.AGGREGATE,
       input_dataset_id="transactions_raw",
       output_dataset_id="transactions_aggregated",
       row_count_before=len(df), row_count_after=len(df_agg),
   ))

   bundle = AuditBundle(
       run_manifest=RunManifest(run_id=cfg.run.run_id),
       lineage_manifest=tracker.build_manifest(),
       validation_results=[val_result],
       compression_summaries=[governance],
       trace_level=TraceLevel.STANDARD,
   )
   write_audit_bundle(bundle, "output/audit")

7. Write parquet output
^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   from data_prep_sdk.ingest.writers import write_dataset
   from data_prep_sdk.contracts.enums import StorageFormat

   write_dataset(df_compressed, "output/transactions_model_ready",
                 backend=BackendType.PANDAS, format=StorageFormat.PARQUET)

What you get
------------

After running the pipeline, the ``output/`` directory contains:

.. code-block:: text

   output/
   ├── transactions_model_ready.parquet      # model-ready dataset
   └── audit/
       ├── run_manifest_<run_id>.json        # run metadata
       ├── lineage_manifest_<run_id>.json    # step-level lineage
       └── validation_summary_<run_id>.json  # pandera check results

Next steps
----------

- :doc:`configuration` — learn every YAML key
- :doc:`validation` — depth, grain checks, Great Expectations
- :doc:`aggregation` — complex rollup rules and reconciliation
- :doc:`compression` — all five compression modes
- :doc:`lineage_audit` — full vs. regulatory-critical trace levels
