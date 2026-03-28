Config-Driven Joins and Appends
================================

The ``joins`` config section lets you declaratively join or append datasets
as part of the data preparation pipeline.  Joins are executed after column
standardisation and before validation — so enrichment columns are visible to
schema checks and all subsequent builder stages.

Every join operation is automatically captured by
:class:`~data_prep_sdk.lineage.session.LineageSession` (``StepType.JOIN``) and
is fully reproducible via
:class:`~data_prep_sdk.lineage.reproducer.LineageReproducer`.


Overview
--------

.. mermaid::

   flowchart LR
       ingest["Ingest"] --> std["Standardise"]
       std --> joins["_stage_joins\napply_joins"]
       joins --> validate["Validate"]
       joins --> session["LineageSession\nStepType.JOIN"]
       session --> reproducer["LineageReproducer\n_execute_join"]


Supported join types
---------------------

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - ``join_type``
     - Behaviour
   * - ``left``
     - All rows from the left (working) DataFrame; null-fill for unmatched right rows.
   * - ``right``
     - All rows from the right DataFrame; null-fill for unmatched left rows.
   * - ``inner``
     - Only rows that match on both sides.
   * - ``outer``
     - All rows from both sides; null-fill for unmatched rows on either side.
   * - ``anti``
     - Left rows that have **no** match on the right (equivalent to SQL ``LEFT ANTI JOIN``).
   * - ``semi``
     - Left rows that **do** have a match on the right; right columns are not added.
   * - ``cross``
     - Cartesian product of every left row × every right row.
   * - ``append``
     - Union (stack) both DataFrames row-wise (``UNION ALL``).


YAML configuration
-------------------

.. code-block:: yaml

   joins:
     joins:
       # Enrichment join — add product dimensions
       - join_id: "enrich_products"
         left_dataset: "__current__"       # always "__current__" in the pipeline
         right_dataset: "data/dim_product.parquet"  # file URI
         join_type: "left"
         on_keys: ["product_id"]
         referential_check: true
         coverage_threshold: 0.95          # fail if < 95% of left rows matched

       # Asymmetric key join — left uses "cust_id", right uses "customer_id"
       - join_id: "enrich_customers"
         left_dataset: "__current__"
         right_dataset: "dim_customer"     # catalog dataset_id
         join_type: "left"
         left_keys: ["cust_id"]
         right_keys: ["customer_id"]
         referential_check: false

       # Append historical data
       - join_id: "append_prior_year"
         left_dataset: "__current__"
         right_dataset: "data/historical_2025.parquet"
         join_type: "append"


``JoinConfig`` fields
----------------------

.. list-table::
   :header-rows: 1
   :widths: 25 15 60

   * - Field
     - Default
     - Description
   * - ``join_id``
     - *(required)*
     - Unique identifier.  Used as the lineage step name (``join_{join_id}``).
   * - ``left_dataset``
     - *(required)*
     - Use ``"__current__"`` to reference the working DataFrame in the pipeline.
   * - ``right_dataset``
     - *(required)*
     - File path / URI **or** catalog dataset_id.
       URIs ending in ``.parquet``, ``.csv``, ``.json`` (or starting with
       ``s3://``, ``gs://``, etc.) are loaded from disk; anything else is
       looked up in the :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog`.
   * - ``join_type``
     - ``"left"``
     - One of ``left``, ``right``, ``inner``, ``outer``, ``anti``, ``semi``,
       ``cross``, ``append``.  See the join types table above.
   * - ``on_keys``
     - ``[]``
     - Shared join keys (used when ``left_keys`` and ``right_keys`` are empty).
   * - ``left_keys``
     - ``[]``
     - Left-side join keys for asymmetric key names.
   * - ``right_keys``
     - ``[]``
     - Right-side join keys for asymmetric key names.
   * - ``referential_check``
     - ``true``
     - If ``true``, validates coverage after the join (not applicable for
       ``append`` / ``cross``).
   * - ``coverage_threshold``
     - ``1.0``
     - Minimum acceptable ratio of result rows to left rows (0–1).
       A ``ValueError`` is raised if coverage is below this value.


Programmatic usage
-------------------

.. code-block:: python

   import pandas as pd
   from data_prep_sdk.config.schemas import JoinConfig, JoinsConfig
   from data_prep_sdk.contracts.enums import BackendType
   from data_prep_sdk.transform.join import apply_joins, run_join

   left = pd.DataFrame({"id": [1, 2, 3], "amount": [100, 200, 300]})
   right = pd.DataFrame({"id": [1, 2], "segment": ["A", "B"]})

   # Single join
   cfg = JoinConfig(
       join_id="enrich",
       left_dataset="__current__",
       right_dataset="mem",    # in-memory; pass right df directly to run_join
       join_type="left",
       on_keys=["id"],
       referential_check=False,
   )
   result = run_join(left, right, cfg, backend=BackendType.PANDAS)
   print(result)
   #    id  amount segment
   # 0   1     100       A
   # 1   2     200       B
   # 2   3     300     NaN

   # Multiple joins via apply_joins (loads right side from disk)
   right.to_parquet("/tmp/segments.parquet", index=False)
   joins_cfg = JoinsConfig(joins=[
       JoinConfig(join_id="j1", left_dataset="__current__",
                  right_dataset="/tmp/segments.parquet",
                  join_type="left", on_keys=["id"]),
   ])
   enriched = apply_joins(left, joins_cfg, backend=BackendType.PANDAS)


Config-driven pipeline
-----------------------

.. code-block:: python

   from data_prep_sdk.config.loader import load_config
   from data_prep_sdk.execution.runner import RunOrchestrator

   cfg = load_config("pipeline.yaml")   # includes joins: section
   runner = RunOrchestrator(cfg)
   status = runner.run()
   print(status.success)   # True


Lineage and reproducibility
-----------------------------

Every ``apply_joins`` call inside a
:class:`~data_prep_sdk.lineage.session.LineageSession` automatically records
a ``StepType.JOIN`` step with the following parameters:

.. code-block:: text

   {
     "join_id":           "enrich_products",
     "join_type":         "left",
     "right_dataset":     "data/dim_product.parquet",
     "on_keys":           ["product_id"],
     "left_keys":         [],
     "right_keys":        [],
     "referential_check": true,
     "coverage_threshold": 0.95
   }

The :class:`~data_prep_sdk.lineage.reproducer.LineageReproducer` uses
``right_dataset`` and ``join_type`` to reload and re-execute the join during
reproduction:

.. code-block:: python

   from data_prep_sdk.lineage.reproducer import LineageReproducer
   from data_prep_sdk.contracts.enums import BackendType

   reproducer = LineageReproducer.from_manifest_path(
       "output/lineage/lineage_run-001.json"
   )
   reproducer.plan()   # validates all JOIN steps have required params
   result = reproducer.reproduce(backend=BackendType.PANDAS)
   print(result.overall_status)   # "ok"

.. note::

   ``referential_check`` is automatically disabled during reproduction to
   avoid spurious coverage failures when replaying on slightly different data.


Anti-join and semi-join examples
----------------------------------

.. code-block:: yaml

   # Anti-join: keep records that have no match in a blocklist
   - join_id: "remove_blocklisted"
     left_dataset: "__current__"
     right_dataset: "data/blocklist.parquet"
     join_type: "anti"
     on_keys: ["customer_id"]

   # Semi-join: keep only records for customers in a target segment
   - join_id: "target_segment_filter"
     left_dataset: "__current__"
     right_dataset: "data/target_customers.parquet"
     join_type: "semi"
     on_keys: ["customer_id"]


Cross-references
-----------------

* :doc:`lineage_audit` — ``LineageSession`` auto-capture.
* :doc:`reproduction` — replaying a full pipeline including JOIN steps.
* :doc:`incremental_extend` — appending new data using prior lineage.
* :class:`~data_prep_sdk.transform.join.run_join` — single-join API.
* :class:`~data_prep_sdk.transform.join.apply_joins` — multi-join orchestrator.
* :class:`~data_prep_sdk.config.schemas.JoinConfig` — config model.
* :class:`~data_prep_sdk.config.schemas.JoinsConfig` — list wrapper.
