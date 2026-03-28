Compression
===========

Compression deduplicates rows and attaches frequency or sample weights so
downstream models see the correct row population without carrying redundant
observations.

The five modes
--------------

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Mode
     - When to use
   * - ``exact_duplicate``
     - All columns identical — collapse to one row, weight = count.
   * - ``feature_state``
     - Collapse rows where every **feature** column is identical
       (ignore ID / date columns). Preserves one row per unique
       feature vector, weight = count.
   * - ``panel_state``
     - Panel datasets — collapse rows where state has not changed
       between consecutive periods for an entity. Weight = number of
       periods compressed.
   * - ``spell_state``
     - Survival / spell data — collapse contiguous same-state periods
       into a single spell row. Weight = spell duration.
   * - ``custom_grouping``
     - Define your own groupby keys for compression. Weights reflect
       how many rows each group represents.

Basic usage
-----------

.. code-block:: python

   from data_prep_sdk.aggregate.compression import compress
   from data_prep_sdk.contracts.compression_models import CompressionContract
   from data_prep_sdk.contracts.enums import CompressionMode, WeightType, BackendType

   contract = CompressionContract(
       mode=CompressionMode.FEATURE_STATE,
       groupby_keys=["segment", "risk_band", "product_code"],
       weight_type=WeightType.FREQ_WEIGHT,
       weight_column_name="weight",
   )

   df_compressed, governance = compress(df, contract, BackendType.PANDAS)

   print(governance.original_row_count)    # e.g. 10_000
   print(governance.compressed_row_count)  # e.g. 42
   print(governance.compression_ratio)     # 0.0042

Governance output
-----------------

``CompressionGovernanceOutput`` is a Pydantic model that records:

- ``original_row_count``
- ``compressed_row_count``
- ``compression_ratio``
- ``weight_sum`` — must equal ``original_row_count``
- ``mode`` — compression mode used
- ``groupby_keys`` — keys used for compression

It is included in the :class:`~data_prep_sdk.lineage.audit_bundle.AuditBundle`
automatically when ``trace_level`` is ``FULL`` or higher.

Reconciliation after compression
---------------------------------

Enable automatic reconciliation to verify weight sum == original row count:

.. code-block:: yaml

   # pipeline.yaml
   compression:
     enabled: true
     mode: feature_state
     groupby_keys: [segment, risk_band]
     reconcile_after_compression: true   # default: true

Panel state example
-------------------

For a monthly panel dataset, ``panel_state`` collapses months where no
feature changed for an entity:

.. code-block:: python

   contract = CompressionContract(
       mode=CompressionMode.PANEL_STATE,
       groupby_keys=["account_id"],
       # weight = number of consecutive unchanged months
   )
   df_comp, gov = compress(panel_df, contract, BackendType.PANDAS)

Custom grouping
---------------

For model-ready aggregated datasets where you control the key:

.. code-block:: python

   contract = CompressionContract(
       mode=CompressionMode.CUSTOM_GROUPING,
       groupby_keys=["segment", "mob_band", "product_code", "default_flag"],
   )
