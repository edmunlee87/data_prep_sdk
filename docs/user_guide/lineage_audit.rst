Lineage & Audit
===============

The SDK records full column-level lineage and emits regulatory-grade audit
bundles that are JSON-serialisable and re-loadable.

LineageTracker
--------------

``LineageTracker`` accumulates step logs and entity registrations for a run.

.. code-block:: python

   from data_prep_sdk.lineage.lineage_tracker import LineageTracker
   from data_prep_sdk.contracts.enums import TraceLevel, StepType

   tracker = LineageTracker(
       run_id="my-run-001",
       trace_level=TraceLevel.FULL,
   )

   tracker.log_step(tracker.make_step_log(
       step_name="aggregate",
       step_type=StepType.AGGREGATE,
       input_dataset_id="transactions_raw",
       output_dataset_id="transactions_aggregated",
       row_count_before=10_000,
       row_count_after=600,
       parameters={"groupby_keys": ["account_id", "reporting_date"]},
   ))

   manifest = tracker.build_manifest()
   print(len(manifest.step_logs))   # 1

   # Persist to disk:
   tracker.persist_manifest("output/lineage/")

Audit bundle
------------

An ``AuditBundle`` collects all run artifacts into one object:

.. code-block:: python

   from data_prep_sdk.lineage.audit_bundle import AuditBundle, write_audit_bundle
   from data_prep_sdk.contracts.dataset_models import RunManifest
   from data_prep_sdk.contracts.enums import TraceLevel

   bundle = AuditBundle(
       run_manifest=RunManifest(run_id=cfg.run.run_id),
       lineage_manifest=manifest,
       validation_results=[val_result],
       compression_summaries=[governance],
       trace_level=TraceLevel.FULL,
   )

   written = write_audit_bundle(bundle, "output/audit/")
   # Returns dict of component_name -> Path

Trace levels
------------

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Level
     - Files written
   * - ``MINIMAL``
     - ``run_manifest_<run_id>.json`` only
   * - ``STANDARD``
     - + ``lineage_manifest_<run_id>.json``
       + ``validation_summary_<run_id>.json``
   * - ``FULL``
     - + ``compression_summary_<run_id>.json``
       + ``step_logs`` embedded in lineage manifest
   * - ``REGULATORY_CRITICAL``
     - All of the above, with non-null enforcement on every step field

OpenLineage integration (optional)
------------------------------------

If ``openlineage-python`` is installed, emit standardised OpenLineage events:

.. code-block:: python

   from data_prep_sdk.lineage.openlineage_adapter import emit_manifest

   count = emit_manifest(
       manifest,
       namespace="my_company",
       transport_url="http://marquez:5000",
   )
   print(f"Emitted {count} events")

If ``openlineage-python`` is not installed, the call is a **no-op** — no
import error, no crash. The SDK is fully air-gapped compatible.

RunOrchestrator
---------------

``RunOrchestrator`` wraps a pipeline run and calls ``write_audit_bundle``
automatically on ``.complete()``:

.. code-block:: python

   from data_prep_sdk.execution.runner import RunOrchestrator

   orchestrator = RunOrchestrator(cfg)
   # ... do work, optionally register steps on orchestrator.tracker ...
   result = orchestrator.complete(
       validation_results=[val_result],
       compression_summaries=[governance],
   )
   print(result.artifact_refs)   # list of ArtifactRef with URIs


Automatic Lineage Session
--------------------------

For most use-cases the manual ``make_step_log`` / ``register_dataset_write``
calls are not necessary.  Wrap your pipeline in a
:class:`~data_prep_sdk.lineage.session.LineageSession` and every SDK function
call is captured automatically using Python's ``contextvars`` mechanism — the
same pattern used by MLflow and OpenTelemetry.

**Basic usage:**

.. code-block:: python

   from data_prep_sdk.lineage import LineageSession
   from data_prep_sdk.aggregate.groupby_engine import run_aggregation
   from data_prep_sdk.aggregate.compression import compress
   from data_prep_sdk.ingest.writers import write_dataset

   with LineageSession(run_id="run-001", store_path="output/datasets/") as session:
       df_agg, _ = run_aggregation(df, spec)            # AGGREGATE auto-logged
       df_comp, _ = compress(df_agg, contract)          # COMPRESS auto-logged
       write_dataset(df_comp, "output/result.parquet")  # entity auto-registered

   # output/datasets/lineage/lineage_run-001.json written automatically

**Functions that auto-capture:**

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Function
     - Captured as
   * - ``read_dataset(uri, ...)``
     - ``INGEST`` step + source entity with URI
   * - ``run_aggregation(df, spec, ...)``
     - ``AGGREGATE`` step; ``spec.model_dump()`` stored as parameters
   * - ``compress(df, contract, ...)``
     - ``COMPRESS`` step; ``contract.model_dump()`` stored as parameters
   * - ``validate_with_pandera(df, ...)``
     - ``VALIDATE`` step (non-mutating)
   * - ``standardize_column_names(df, ...)``
     - ``STANDARDIZE`` step
   * - ``write_dataset(df, uri, ...)``
     - ``WRITE`` step + ``LineageEntity`` with physical URI

**Accessing the active session** from any code in the call stack:

.. code-block:: python

   from data_prep_sdk.lineage.session import LineageSession

   session = LineageSession.get()   # returns None if no session active
   if session is not None:
       print(session.run_id)

**Backward compatibility:** All functions behave identically when no session
is active.  Adding a session later is non-breaking.

**Centralized Dataset Catalog:**

Every ``write_dataset()`` call inside a session also registers the output in
the :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog`:

.. code-block:: python

   from data_prep_sdk.lineage import DatasetCatalog

   catalog = DatasetCatalog("output/datasets/")
   print(catalog.list_datasets())             # ["result"]
   df_loaded = catalog.load("result")         # re-load latest version
   print(catalog.latest_uri("result"))        # "output/.../data.parquet"

The catalog stores all versions under
``{store_path}/{dataset_id}/{version_id}/data.parquet`` and maintains a
``_catalog.json`` index.  This makes every intermediate dataset immediately
re-loadable for debugging, diff, or reproduction.

**Config:**

Set the catalog root in ``pipeline.yaml``:

.. code-block:: yaml

   output:
     base_uri: "./output"
     dataset_store_path: "./output/datasets"   # default

Cross-references
^^^^^^^^^^^^^^^^

* :doc:`reproduction` — the reproducer reads from the same catalog URIs
  that the session auto-registers.
* :class:`~data_prep_sdk.lineage.session.LineageSession` — full API reference.
* :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog` — catalog API reference.
