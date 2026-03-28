CLI Reference
=============

After installing the package, two CLI entry points are available:

.. code-block:: bash

   dataprep <command> [options]
   data-prep-sdk <command> [options]

Both names invoke the same commands. ``data-prep-sdk`` is the canonical name
for documentation; ``dataprep`` is a convenience shorthand.

Global help:

.. code-block:: bash

   dataprep --help

Commands
--------

profile
^^^^^^^

Profile a dataset and emit a JSON summary (row count, column stats, nulls).

.. code-block:: bash

   dataprep profile \
     --input   data/transactions.parquet \
     --output  output/profile.json \
     --backend pandas

validate
^^^^^^^^

Validate a dataset against a YAML schema and emit a ``ValidationResult``.

.. code-block:: bash

   dataprep validate \
     --config  pipeline.yaml \
     --input   data/transactions.parquet \
     --output  output/validation_result.json \
     --backend pandas

compress
^^^^^^^^

Compress a dataset using the compression mode from config.

.. code-block:: bash

   dataprep compress \
     --config  pipeline.yaml \
     --input   data/transactions_aggregated.parquet \
     --output  output/compressed/ \
     --backend pandas

rollup
^^^^^^

Aggregate a transactions dataset according to the ``aggregations`` config
section.

.. code-block:: bash

   dataprep rollup \
     --config  pipeline.yaml \
     --input   data/transactions.csv \
     --output  output/aggregated/ \
     --backend pandas

extend
^^^^^^

Extend an existing dataset with a new batch (incremental append / upsert).

.. code-block:: bash

   dataprep extend \
     --config    pipeline.yaml \
     --existing  output/prev.parquet \
     --new-data  data/new_batch.parquet \
     --output    output/extended/ \
     --batch-id  2024-02

compare
^^^^^^^

Compare two parquet files and flag materiality breaches.

.. code-block:: bash

   dataprep compare \
     --version-a  output/v1.parquet \
     --version-b  output/v2.parquet \
     --control-cols total_amount,txn_count \
     --threshold 0.01

rerun
^^^^^

Plan (and optionally execute) a rerun for an aggregation or compression.
By default, prints the plan JSON (dry-run).

.. code-block:: bash

   dataprep rerun \
     --config  pipeline.yaml \
     --target  transactions_aggregated \
     --change-signals signals.json
     # --execute   # add this flag to actually run

release
^^^^^^^

Tag a version in a ``ManualSnapshotEngine`` store and write a
``ReleaseBundleManifest``.

.. code-block:: bash

   dataprep release \
     --store-path output/versions \
     --version-id v-abc123 \
     --tag        v1.0-prod \
     --run-id     run-001 \
     --output     output/release_bundle.json

lineage report
^^^^^^^^^^^^^^

Build a merged lineage + catalog summary (JSON, HTML, Mermaid). See
:doc:`lineage_summary`.

.. code-block:: bash

   dataprep lineage report \
     --manifest      output/lineage/lineage_my-run.json \
     --catalog-store output/catalog_store \
     --version-store output/version_store \
     --output        output/lineage_report

Environment variables
---------------------

Any config key can be overridden via ``DATAPREP__`` env vars:

.. code-block:: bash

   export DATAPREP__RUN__BACKEND=spark
   export DATAPREP__OUTPUT__BASE_URI=s3://prod/prepared/
   dataprep rollup --config pipeline.yaml --input data/ --output s3://prod/output/
