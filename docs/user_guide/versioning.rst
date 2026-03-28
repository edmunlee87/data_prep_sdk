Data Version Control
====================

The SDK provides a pluggable versioning layer that records dataset snapshots,
tags releases, and enables point-in-time reproduction.

Version engines
---------------

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Engine
     - Description
   * - ``NullVersionEngine``
     - No-op. All calls succeed silently. Use for development pipelines
       that don't need versioning.
   * - ``ManualSnapshotEngine``
     - File-based versioning. Writes version manifests as JSON to a local
       or cloud-mounted ``store_path``.

ManualSnapshotEngine
--------------------

.. code-block:: python

   from data_prep_sdk.versioning.version_engine_base import ManualSnapshotEngine

   engine = ManualSnapshotEngine(store_path="output/versions")

   # Register a new version
   version = engine.register_version(
       run_id=cfg.run.run_id,
       dataset_id="transactions_aggregated",
       uri="output/transactions_aggregated.parquet",
       row_count=600,
       column_count=5,
   )
   print(version.version_id)   # e.g. "v-3f1a9c..."

   # Tag a version for release
   tagged = engine.tag_version(version.version_id, tag="v1.0-prod", immutable=True)

   # Build a release bundle manifest
   bundle = engine.build_release_bundle(
       run_id=cfg.run.run_id,
       tag="v1.0-prod",
       output_versions=[version.version_id],
       config_hash="sha256:abc...",
   )
   # Written to: output/versions/releases/v1.0-prod.json

Comparing versions
------------------

.. code-block:: python

   from data_prep_sdk.versioning.version_compare import compare_versions
   from data_prep_sdk.config.schemas import ComparePolicyConfig

   policy = ComparePolicyConfig(
       materiality_threshold_pct=0.01,
       compare_control_totals=True,
       control_total_columns=["total_amount", "txn_count"],
   )

   result = compare_versions(df_v1, df_v2, "v1.0", "v1.1", policy, BackendType.PANDAS)
   print(result.row_count_delta)      # integer
   print(result.materiality_flags)    # list of flagged columns

CLI:

.. code-block:: bash

   dataprep compare \
     --version-a  output/versions/v1.0.parquet \
     --version-b  output/versions/v1.1.parquet \
     --control-cols total_amount,txn_count

Release CLI
-----------

Tag a version and write a release bundle manifest:

.. code-block:: bash

   dataprep release \
     --store-path output/versions \
     --version-id v-3f1a9c... \
     --tag        v1.0-prod \
     --run-id     run-001 \
     --output     output/release_bundle.json

YAML config:

.. code-block:: yaml

   version_control:
     enabled: true
     engine_type: manual_snapshot
     tag_on_release: true
     compare_on_extension: true
     persist_version_manifest: true
     release_tag_pattern: "release-{run_id}"

   release_management:
     auto_tag: false
     approval_required: true
     release_tag_template: "v{version}-{env}"
