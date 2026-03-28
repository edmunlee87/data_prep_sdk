Aggregation
===========

The aggregation engine rolls up granular data to a coarser grain using a
declarative ``RollupSpec``. It supports multiple aggregation rules on the
same source column, passthrough columns, pre-filters, and reconciliation.

Basic rollup
------------

.. code-block:: python

   from data_prep_sdk.aggregate.groupby_engine import run_aggregation
   from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec
   from data_prep_sdk.contracts.enums import AggregationType, BackendType

   spec = RollupSpec(
       source_level="transaction",
       target_level="account_month",
       groupby_keys=["account_id", "reporting_date"],
       rules=[
           AggregationRule(
               source_column="amount",
               output_column="total_amount",
               agg_type=AggregationType.SUM,
           ),
           AggregationRule(
               source_column="amount",
               output_column="txn_count",
               agg_type=AggregationType.COUNT,
           ),
           AggregationRule(
               source_column="amount",
               output_column="avg_amount",
               agg_type=AggregationType.MEAN,
           ),
       ],
       passthrough_columns=["product_code"],  # carry first-value columns
   )

   df_agg, preimage = run_aggregation(df, spec, BackendType.PANDAS)

The function returns:

- ``df_agg`` — the aggregated DataFrame.
- ``preimage`` — a ``PreImageRecord`` for full lineage traceability.

Supported aggregation types
----------------------------

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - ``AggregationType``
     - Behaviour
   * - ``SUM``
     - ``sum()``
   * - ``COUNT``
     - ``count()``
   * - ``MEAN``
     - ``mean()``
   * - ``MIN``
     - ``min()``
   * - ``MAX``
     - ``max()``
   * - ``STD``
     - ``std()``
   * - ``VAR``
     - ``var()``
   * - ``FIRST``
     - ``first()``
   * - ``LAST``
     - ``last()``
   * - ``NUNIQUE``
     - ``nunique()``
   * - ``MEDIAN``
     - ``median()``
   * - ``PERCENTILE``
     - ``quantile(p)`` — set ``rule.percentile``
   * - ``WEIGHTED_MEAN``
     - weighted mean — set ``rule.weight_column``
   * - ``CUSTOM_EXPRESSION``
     - arbitrary expression — set ``rule.expression``

Pre-filter
----------

Apply a filter before grouping without modifying the source dataset:

.. code-block:: python

   spec = RollupSpec(
       source_level="transaction",
       target_level="credit_account_month",
       groupby_keys=["account_id"],
       rules=[...],
       pre_filter="type == 'credit'",
   )

Reconciliation
--------------

After aggregation, verify that control totals match:

.. code-block:: python

   from data_prep_sdk.aggregate.reconciliation import reconcile_sum

   recon = reconcile_sum(
       source_df=df,
       target_df=df_agg,
       column="amount",
       backend=BackendType.PANDAS,
       tolerance=0.01,
   )
   assert recon.passed, recon.details

Config-driven aggregation
--------------------------

Aggregate from YAML config without writing any Python:

.. code-block:: yaml

   # pipeline.yaml
   aggregations:
     groupby_keys: [account_id, reporting_date]
     rules:
       - source_column: amount
         output_column: total_amount
         function: sum
       - source_column: amount
         output_column: txn_count
         function: count

Then run via CLI:

.. code-block:: bash

   dataprep rollup --config pipeline.yaml --input data/txn.csv --output output/
