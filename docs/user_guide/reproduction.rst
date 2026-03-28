Lineage-Driven Reproduction
===========================

The :class:`~data_prep_sdk.lineage.reproducer.LineageReproducer` replays every
step of a recorded pipeline from a persisted
:class:`~data_prep_sdk.contracts.lineage_models.LineageManifest`.  It verifies
that the reproduced output matches the recorded row counts and schema
fingerprints, making it straightforward to audit, validate, or debug a past
run.

.. note::

   Reproduction requires that each step's input dataset is either written to
   disk and registered via
   :meth:`~data_prep_sdk.lineage.lineage_tracker.LineageTracker.register_dataset_write`,
   **or** produced by an immediately preceding step in the same manifest
   (in which case the in-memory DataFrame is forwarded automatically).

Overview
--------

.. mermaid::

   flowchart TD
       A["LineageManifest (JSON)"] --> B["LineageReproducer.from_manifest_path()"]
       B --> C["plan() — validate gaps"]
       C -->|gaps found| D["InsufficientLineageError"]
       C -->|ok| E["reproduce(backend)"]
       E --> F["Step Dispatcher per StepType"]
       F --> G_ingest["read_dataset — INGEST"]
       F --> G_agg["run_aggregation — AGGREGATE / ROLLUP"]
       F --> G_comp["compress — COMPRESS"]
       F --> G_val["validate_with_pandera — VALIDATE"]
       F --> G_std["standardize_column_names — STANDARDIZE"]
       F --> G_skip["skipped — other types"]
       G_ingest & G_agg & G_comp & G_val & G_std --> H["Verify row_count + schema_signature"]
       H --> I["ReproductionResult"]


Populating Lineage for Reproducibility
---------------------------------------

For the reproducer to resolve input URIs, you must call
:meth:`~data_prep_sdk.lineage.lineage_tracker.LineageTracker.register_dataset_write`
immediately after every dataset write:

.. code-block:: python

   from data_prep_sdk.lineage import LineageTracker
   from data_prep_sdk.contracts.enums import StepType

   tracker = LineageTracker(run_id="run-abc")

   # Write raw data
   df.to_parquet("output/txn_raw.parquet", index=False)
   tracker.register_dataset_write(
       dataset_id="txn_raw",
       dataset_version_id="v-001",
       uri="output/txn_raw.parquet",
       parameters={"format": "parquet"},
   )

.. important::

   Intermediate datasets produced by steps in the **same manifest** are
   forwarded automatically — you only need to register the initial source
   dataset(s) with URIs.  Registering intermediate outputs is recommended for
   full reproducibility but not strictly required.


Required ``parameters`` per Step Type
--------------------------------------

Each :class:`~data_prep_sdk.contracts.enums.StepType` that the reproducer can
replay requires specific keys in
:attr:`~data_prep_sdk.contracts.lineage_models.TransformationStepLog.parameters`:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - StepType
     - Required ``parameters`` keys
   * - ``INGEST``
     - ``format`` (optional; defaults to ``parquet``)
   * - ``AGGREGATE``, ``ROLLUP``
     - ``source_level``, ``target_level``, ``groupby_keys``, ``rules``
   * - ``COMPRESS``
     - ``mode`` (``CompressionMode`` value), ``groupby_keys``
   * - ``VALIDATE``
     - ``columns`` (list of column schema dicts; optional)
   * - ``STANDARDIZE``
     - (none required)
   * - all others
     - not reproducible — step is skipped with status ``skipped``

Pass the ``parameters`` dict when recording the step:

.. code-block:: python

   step = tracker.make_step_log(
       "aggregate",
       StepType.AGGREGATE,
       input_dataset_id="txn_raw",
       output_dataset_id="txn_agg",
       parameters={
           "source_level": "transaction",
           "target_level": "account",
           "groupby_keys": ["account_id"],
           "rules": [
               {"source_column": "amount", "output_column": "total_amount",
                "agg_type": "sum"},
           ],
       },
       row_count_before=len(df),
       row_count_after=len(df_agg),
   )
   tracker.log_step(step)


Validating the Manifest: ``plan()``
-------------------------------------

Call :meth:`~data_prep_sdk.lineage.reproducer.LineageReproducer.plan` before
``reproduce()`` to surface all gaps at once:

.. code-block:: python

   from data_prep_sdk.lineage import LineageReproducer, InsufficientLineageError

   reproducer = LineageReproducer.from_manifest_path("output/lineage/lineage_run-abc.json")

   try:
       summary = reproducer.plan()
       print(f"Reproducible steps: {summary['reproducible_steps']}")
       print(f"Skipped steps     : {summary['skipped_steps']}")
   except InsufficientLineageError as exc:
       for gap in exc.gaps:
           print("GAP:", gap)

The ``plan()`` summary dict contains:

.. code-block:: text

   {
     "run_id": "run-abc",
     "total_steps": 3,
     "reproducible_steps": 3,
     "skipped_steps": 0,
     "step_summaries": [
       {"step_id": "...", "step_name": "aggregate", "step_type": "aggregate",
        "reproducible": true, "gaps": []}
     ]
   }


Running the Reproduction: ``reproduce()``
------------------------------------------

.. code-block:: python

   from data_prep_sdk.contracts.enums import BackendType

   result = reproducer.reproduce(
       backend=BackendType.PANDAS,
       output_dir="output/reproduced/",   # optional — writes reproduced parquets
       fail_fast=False,                   # continue through all steps
   )

   print(result.overall_status)          # "ok" | "partial" | "failed"
   print(f"Reproduced : {result.reproduced_steps}")
   print(f"Skipped    : {result.skipped_steps}")
   print(f"Failed     : {result.failed_steps}")

   for sr in result.step_results:
       print(f"  {sr.step_name:20s}  {sr.status}")


Interpreting Results
---------------------

:class:`~data_prep_sdk.contracts.lineage_models.ReproductionResult` exposes:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Field
     - Meaning
   * - ``overall_status``
     - ``ok`` — all reproducible steps matched; ``partial`` — some were skipped;
       ``failed`` — at least one mismatch or error.
   * - ``reproduced_steps``
     - Steps executed and verified successfully.
   * - ``skipped_steps``
     - Steps whose ``StepType`` has no handler (not an error).
   * - ``failed_steps``
     - Steps with a ``row_count_mismatch``, ``schema_mismatch``, or ``error``.
   * - ``step_results``
     - List of :class:`~data_prep_sdk.contracts.lineage_models.ReproductionStepResult`
       with per-step ``expected_row_count``, ``actual_row_count``, signatures, and
       ``error_message``.


End-to-End Example
-------------------

.. code-block:: python

   import pandas as pd
   from data_prep_sdk.lineage import LineageTracker, LineageReproducer
   from data_prep_sdk.contracts.enums import BackendType, StepType
   from data_prep_sdk.aggregate.groupby_engine import run_aggregation
   from data_prep_sdk.contracts.aggregation_models import AggregationRule, RollupSpec
   from data_prep_sdk.contracts.enums import AggregationType

   # ---- Original pipeline ----
   df = pd.read_parquet("data/transactions.parquet")

   tracker = LineageTracker(run_id="run-prod-001")

   # 1. Register raw input
   tracker.register_dataset_write(
       "txn_raw", "v-001", "data/transactions.parquet",
       parameters={"format": "parquet"},
   )

   # 2. Aggregate
   spec = RollupSpec(
       source_level="transaction",
       target_level="account",
       groupby_keys=["account_id"],
       rules=[
           AggregationRule(source_column="balance", output_column="avg_balance",
                           agg_type=AggregationType.MEAN),
       ],
   )
   df_agg, _ = run_aggregation(df, spec, BackendType.PANDAS)

   step = tracker.make_step_log(
       "aggregate", StepType.AGGREGATE,
       input_dataset_id="txn_raw",
       output_dataset_id="txn_agg",
       parameters=spec.model_dump(),
       row_count_before=len(df),
       row_count_after=len(df_agg),
   )
   tracker.log_step(step)

   # 3. Persist manifest
   manifest_path = tracker.persist_manifest("output/lineage/")

   # ---- Reproduction ----
   reproducer = LineageReproducer.from_manifest_path(manifest_path)
   reproducer.plan()   # raises InsufficientLineageError if gaps

   result = reproducer.reproduce(
       backend=BackendType.PANDAS,
       output_dir="output/reproduced/",
   )
   assert result.overall_status in ("ok", "partial"), result.overall_status


Using Auto-Session for Zero-Effort Reproducibility
----------------------------------------------------

The easiest way to ensure a run is always reproducer-ready is to use
:class:`~data_prep_sdk.lineage.session.LineageSession`.  The session
automatically captures every step and registers each dataset write in the
:class:`~data_prep_sdk.lineage.catalog.DatasetCatalog` — no manual
``register_dataset_write()`` calls required.

.. code-block:: python

   from data_prep_sdk.lineage import LineageSession, LineageReproducer
   from data_prep_sdk.aggregate.groupby_engine import run_aggregation
   from data_prep_sdk.contracts.enums import BackendType

   # ---- Original run (lineage auto-captured) ----
   with LineageSession(run_id="run-001", store_path="output/datasets/") as session:
       df_agg, _ = run_aggregation(df, spec)

   # ---- Reproduce from the persisted manifest ----
   reproducer = LineageReproducer.from_manifest_path(
       "output/datasets/lineage/lineage_run-001.json"
   )
   reproducer.plan()   # validates — should pass because session captured URIs
   result = reproducer.reproduce(backend=BackendType.PANDAS)
   print(result.overall_status)   # "ok"

.. tip::

   When using ``LineageSession``, you rarely need to call
   :meth:`~data_prep_sdk.lineage.lineage_tracker.LineageTracker.register_dataset_write`
   manually.  The session handles it on every ``write_dataset()`` call.


Cross-references
-----------------

* :doc:`lineage_audit` — ``LineageSession`` auto-capture, ``DatasetCatalog``,
  and manual ``LineageTracker`` usage.
* :class:`~data_prep_sdk.lineage.lineage_tracker.LineageTracker` — tracker API.
* :class:`~data_prep_sdk.lineage.session.LineageSession` — auto-session API.
* :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog` — catalog API.
* :class:`~data_prep_sdk.lineage.reproducer.LineageReproducer` — reproducer API reference.
