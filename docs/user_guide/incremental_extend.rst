Incremental Dataset Extension via Lineage
==========================================

The :class:`~data_prep_sdk.lineage.incremental.LineageIncrementalExtender` lets
you append a **new slice of raw data** to an existing prepared dataset without
re-running the full pipeline from scratch.  The prior pipeline's lineage is
replayed automatically on the new data, so the same transformations are applied
consistently, and the merged result is stored as a new version in the
:class:`~data_prep_sdk.lineage.catalog.DatasetCatalog`.

Use case
--------

Your model development dataset covers **Jun-2021 → Jun-2026**.  Twelve months
later you receive Jul-2026 → Jun-2027 raw data.  You want to:

1. Re-apply the exact same transformations (panel build, time-series features,
   aggregation, etc.) to the new slice.
2. Merge the result with the existing prepared data.
3. Store a new versioned snapshot with a lineage record that traces both the
   original run and the extension.

All of this is achieved with a single ``extend()`` call.

Architecture overview
----------------------

.. mermaid::

   flowchart TD
       A["Prior LineageManifest (JSON)"] --> B["LineageIncrementalExtender.from_prior_run()"]
       B --> C["Load prior dataset from DatasetCatalog"]
       C --> D["Filter new raw data by date range"]
       D --> E["Replay pipeline steps on new data (LineageReproducer logic)"]
       E --> F["ExtensionEngine — merge prior + new"]
       F --> G["DatasetCatalog — save new version"]
       G --> H["Persist new LineageManifest (links prior run)"]
       H --> I["IncrementalExtendResult"]


Configuration-driven extension
--------------------------------

Add an ``incremental_extend`` section to ``pipeline.yaml``:

.. code-block:: yaml

   incremental_extend:
     enabled: true
     target_dataset_id: "mortgage_panel"
     prior_manifest_path: "output/datasets/lineage/lineage_run-prod-001.json"
     date_filter_col: "snapshot_date"
     date_from: "2027-07-01"
     date_to:   "2028-06-30"
     extension_mode: "append_only"

Then use :class:`~data_prep_sdk.execution.runner.RunOrchestrator`:

.. code-block:: python

   from data_prep_sdk.config.loader import load_config
   from data_prep_sdk.execution.runner import RunOrchestrator

   cfg = load_config("pipeline.yaml")
   runner = RunOrchestrator(cfg)

   result = runner.extend(new_data_uri="s3://my-bucket/raw/2027_data.parquet")

   print(result.prior_run_id)        # original run that produced the base data
   print(result.extension_run_id)    # this extension's run ID
   print(result.prior_row_count)     # rows in the original dataset
   print(result.new_data_row_count)  # rows processed from the new slice
   print(result.merged_row_count)    # combined rows
   print(result.new_version_id)      # catalog version of the merged dataset
   print(result.catalog_uri)         # path to the new parquet snapshot


Programmatic extension (no YAML required)
------------------------------------------

.. code-block:: python

   import pandas as pd
   from data_prep_sdk.lineage.incremental import LineageIncrementalExtender
   from data_prep_sdk.contracts.enums import BackendType, ExtensionMode
   from data_prep_sdk.config.schemas import IncrementalExtendConfig

   # Load the prior manifest (produced by the original full pipeline run)
   extender = LineageIncrementalExtender.from_prior_run(
       manifest_path="output/datasets/lineage/lineage_run-prod-001.json",
       extension_config=IncrementalExtendConfig(
           enabled=True,
           target_dataset_id="mortgage_panel",
           date_filter_col="snapshot_date",
           date_from="2027-07-01",
           date_to="2028-06-30",
           extension_mode=ExtensionMode.APPEND_ONLY,
       ),
   )

   # Supply new raw data as a DataFrame (or pass new_data_uri instead)
   new_raw = pd.read_parquet("data/raw_2027.parquet")

   result = extender.extend(
       new_data=new_raw,
       dataset_id="mortgage_panel",
       backend=BackendType.PANDAS,
   )

   print(f"Extended {result.prior_row_count:,} → {result.merged_row_count:,} rows")
   print(f"New version : {result.new_version_id}")
   print(f"Catalog URI : {result.catalog_uri}")


``IncrementalExtendResult`` fields
------------------------------------

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Description
   * - ``prior_run_id``
     - Run ID of the original pipeline that produced the base dataset.
   * - ``extension_run_id``
     - Auto-generated UUID for this extension operation.
   * - ``dataset_id``
     - Logical name of the dataset being extended.
   * - ``prior_version_id``
     - Catalog version of the dataset before extension.
   * - ``new_version_id``
     - Catalog version of the merged dataset after extension.
   * - ``prior_row_count``
     - Row count of the pre-extension dataset.
   * - ``new_data_row_count``
     - Row count of the processed new data slice.
   * - ``merged_row_count``
     - Row count of the final merged dataset.
   * - ``extension_mode``
     - Extension strategy used (``append_only``, ``upsert``, etc.).
   * - ``new_manifest_path``
     - Path to the new ``LineageManifest`` JSON file.
   * - ``catalog_uri``
     - File path / URI of the saved merged parquet snapshot.
   * - ``extended_at``
     - UTC timestamp of the extension operation.


Extension modes
----------------

The ``extension_mode`` field maps to
:class:`~data_prep_sdk.contracts.enums.ExtensionMode`:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Mode
     - Behaviour
   * - ``append_only``
     - Rows from the new slice are appended; no deduplication.
   * - ``upsert``
     - New rows overwrite existing rows for matching primary keys.
   * - ``late_arriving``
     - Late-arriving records are inserted at the correct temporal position.
   * - ``partition_replace``
     - Entire partitions (e.g., month) are replaced with the new data.
   * - *(others)*
     - See :class:`~data_prep_sdk.contracts.enums.ExtensionMode` for the full list.


Lineage chain
--------------

Every extension operation produces a new
:class:`~data_prep_sdk.contracts.lineage_models.LineageManifest` that stores:

* A ``parent_run_id`` pointing to the original run's manifest.
* All replay steps applied to the new data slice.
* The ``IncrementalExtendResult`` metadata.

This creates an auditable chain: *run-001 → extension-run-002 → extension-run-003 …*
which can itself be reproduced with
:class:`~data_prep_sdk.lineage.reproducer.LineageReproducer`.


Full example: year-on-year panel extension
-------------------------------------------

.. code-block:: python

   from data_prep_sdk.config.loader import load_config
   from data_prep_sdk.execution.runner import RunOrchestrator
   import pandas as pd

   # ── Step 1: original run (Jun-21 to Jun-26) ────────────────────────────────
   cfg = load_config("pipeline.yaml")
   runner = RunOrchestrator(cfg)

   raw_historical = pd.read_parquet("data/historical_2021_2026.parquet")
   status = runner.run(df=raw_historical)
   print("Original pipeline:", status.status)
   # manifest saved automatically to output/datasets/lineage/

   # ── Step 2: extend with new year (Jul-26 to Jun-27) ────────────────────────
   # Update pipeline.yaml to add incremental_extend section, then:
   cfg2 = load_config("pipeline_extend.yaml")
   runner2 = RunOrchestrator(cfg2)

   ext_result = runner2.extend(new_data_uri="data/new_2026_2027.parquet")
   print(f"Rows before : {ext_result.prior_row_count:,}")
   print(f"New rows    : {ext_result.new_data_row_count:,}")
   print(f"Rows after  : {ext_result.merged_row_count:,}")
   print(f"New version : {ext_result.new_version_id}")


Cross-references
-----------------

* :doc:`lineage_audit` — ``LineageSession`` auto-capture and ``DatasetCatalog``.
* :doc:`reproduction` — replaying a past pipeline for audit or validation.
* :doc:`extension_rerun` — ``ExtensionEngine`` for append, upsert, and more.
* :class:`~data_prep_sdk.lineage.incremental.LineageIncrementalExtender` — API reference.
* :class:`~data_prep_sdk.contracts.lineage_models.IncrementalExtendResult` — result model.
* :class:`~data_prep_sdk.config.schemas.IncrementalExtendConfig` — config reference.
