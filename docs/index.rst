.. Data Prep SDK documentation master file

Data Prep SDK
=============

**Version:** |release| — Regulatory-grade, reuse-first data preparation for model development.

.. admonition:: What is Data Prep SDK?

   A Python library for transforming raw data into model-ready datasets.
   It handles the hard parts — grain management, aggregation, compression,
   validation, lineage, and incremental extension — so your teams can focus on
   modelling rather than plumbing.

.. grid:: 2
   :gutter: 2

   .. grid-item-card:: 🚀 Quickstart
      :link: user_guide/quickstart
      :link-type: doc

      Get from raw CSV to a validated, compressed, parquet dataset in under 30 lines.

   .. grid-item-card:: ⚙️ Configuration Reference
      :link: user_guide/configuration
      :link-type: doc

      All 30+ YAML config keys explained with defaults and examples.

   .. grid-item-card:: 🤖 Agentic AI Integration
      :link: user_guide/agentic_ai
      :link-type: doc

      How to expose the SDK as MCP tools inside an AI agent.

   .. grid-item-card:: 📖 API Reference
      :link: api/index
      :link-type: doc

      Auto-generated API docs for every public class and function.

----

.. toctree::
   :maxdepth: 2
   :caption: User Guide
   :hidden:

   user_guide/installation
   user_guide/quickstart
   user_guide/configuration
   user_guide/ingest
   user_guide/joins
   user_guide/validation
   user_guide/transform
   user_guide/aggregation
   user_guide/compression
   user_guide/panel_snapshot_cohort
   user_guide/survival_timeseries
   user_guide/lineage_audit
   user_guide/lineage_summary
   user_guide/reproduction
   user_guide/incremental_extend
   user_guide/extension_rerun
   user_guide/versioning
   user_guide/cli
   user_guide/agentic_ai

.. toctree::
   :maxdepth: 3
   :caption: API Reference
   :hidden:

   api/index

.. toctree::
   :maxdepth: 1
   :caption: Project
   :hidden:

   changelog
