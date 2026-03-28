Data Extension & Rerun
======================

Data extension (incremental loads)
------------------------------------

``ExtensionEngine`` appends, upserts, or replaces data incrementally while
maintaining an idempotency journal.

.. code-block:: python

   from data_prep_sdk.extension.extension_engine import ExtensionEngine
   from data_prep_sdk.config.schemas import ExtensionConfig
   from data_prep_sdk.contracts.enums import ExtensionMode, BackendType

   config = ExtensionConfig(
       mode=ExtensionMode.UPSERT,
       key_columns=["account_id", "reporting_date"],
       watermark_column="reporting_date",
       allow_late_arrivals=True,
       late_arrival_policy="append_and_flag",
       journal_output_path="output/extension_journals/",
   )

   engine = ExtensionEngine(config, backend=BackendType.PANDAS)
   df_extended, journal_entry = engine.extend(
       existing_df=df_prev_month,
       new_df=df_new_batch,
       batch_id="2024-02",
   )

   print(journal_entry.extension_batch_id)      # "2024-02"
   print(journal_entry.reconciliation_outcome)  # "passed"

The engine automatically writes the journal to
``output/extension_journals/extension_journal.jsonl`` if
``journal_output_path`` is set. Re-submitting the same ``batch_id`` is a
no-op (idempotent).

Extension modes
^^^^^^^^^^^^^^^

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Mode
     - Behaviour
   * - ``append_only``
     - Concatenate new rows; raise on key conflicts.
   * - ``upsert``
     - Insert new rows; update existing rows by key.
   * - ``late_arriving``
     - Accept out-of-order rows; flag with ``_late_arrival``.
   * - ``partition_replace``
     - Replace entire partition(s) identified by ``partition_columns``.
   * - ``delete_flagged``
     - Hard-delete rows where a tombstone flag is set.

CLI:

.. code-block:: bash

   dataprep extend \
     --config pipeline.yaml \
     --existing  output/prev_month.parquet \
     --new-data  data/new_batch.parquet \
     --output    output/extended/ \
     --batch-id  2024-02

Rerun planning
--------------

``RerunPlanner`` determines whether a rerun should be a full refresh or
a targeted partial rerun (partition-level or affected-group).

.. code-block:: python

   from data_prep_sdk.rerun.rerun_planner import RerunPlanner
   from data_prep_sdk.config.schemas import RerunPolicyConfig

   policy = RerunPolicyConfig(
       default_mode="full",
       force_full_on_rule_change=True,
       enable_partition_rerun=True,
   )
   planner = RerunPlanner(policy)

   plan = planner.plan_aggregation_rerun(
       target_dataset_id="transactions_aggregated",
       rule_changed=False,
       join_changed=False,
       schema_break=False,
       changed_partitions=["2024-01", "2024-02"],
       reason="upstream partition refresh",
   )

   print(plan.rerun_mode.value)   # "partition" or "full"
   print(plan.is_safe_partial)    # True
   print(plan.force_full_reason)  # None if partial is safe

CLI (dry-run):

.. code-block:: bash

   dataprep rerun \
     --config  pipeline.yaml \
     --target  transactions_aggregated \
     --change-signals signals.json

   # signals.json:
   # {"changed_partitions": ["2024-01", "2024-02"], "reason": "data fix"}
