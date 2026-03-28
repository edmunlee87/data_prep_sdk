Lineage and catalog summary
============================

After a pipeline run, the SDK can write a **lineage manifest** (``lineage_<run_id>.json``)
under the output ``lineage/`` folder and maintain a **dataset catalog** (``_catalog.json``)
at the catalog store root. Together they describe step order, parameters, row counts,
schema fingerprints, and materialized URIs.

The summary layer **merges** manifest step logs with catalog rows (and optionally
version-store JSON files) into a single structured report plus **Mermaid** diagrams
and an optional **HTML** viewer.

CLI
---

.. code-block:: bash

   dataprep lineage report \
     --manifest path/to/lineage_<run_id>.json \
     --catalog-store path/to/catalog_root \
     --version-store path/to/version_store \
     --output path/to/report_dir

``--catalog-store`` and ``--version-store`` are optional. Outputs (default: all three):

* ``lineage_summary.json`` — full :class:`~data_prep_sdk.lineage.summary.LineageSummaryReport`
* ``lineage_report.html`` — embedded Mermaid + tables
* ``lineage_flow.mmd`` — pipeline flowchart; ``lineage_catalog_versions.mmd`` and
  ``lineage_version_store.mmd`` when data exists

Use ``--format json,html`` to restrict formats. Add ``--inspect-parquet`` to attach
column name/type previews from Parquet footers (files must exist on disk).

Interpreting diagrams
---------------------

* **Pipeline flowchart** — nodes are logical ``dataset_id`` values from step logs; edges
  are labeled with step index and ``step_type``. Ingest steps originate from a synthetic
  ``source`` node. Multiple catalog versions of the same ``dataset_id`` are collapsed to
  one node; the label shows ``versions=N`` when applicable.

* **Catalog version chains** — ordered versions per ``dataset_id`` from the deduplicated
  catalog (duplicate ``(dataset_id, version_id)`` rows keep the latest ``timestamp``).

* **Version store graph** — parent links from optional version-store ``*.json`` records
  (``parent_dataset_version_ids``).

Python API
----------

Use :func:`data_prep_sdk.lineage.summary.load_manifest_path`,
:func:`data_prep_sdk.lineage.summary.load_catalog_entries`, and
:func:`data_prep_sdk.lineage.summary.build_lineage_summary` to build a report in code.
See :doc:`../api/lineage` for autodoc of the ``summary`` submodule.
