Configuration
=============

The SDK is entirely config-driven. A single ``SDKConfig`` object controls
every aspect of the pipeline. You can load it from a YAML file, environment
variables, or code — or combine all three (CLI > env > YAML > defaults).

Loading config
--------------

.. code-block:: python

   from data_prep_sdk.config.loader import load_config

   # From a YAML file:
   cfg = load_config("pipeline.yaml")

   # From code only (uses all defaults):
   cfg = load_config()

   # With runtime overrides (e.g. from CLI or an agent):
   cfg = load_config("pipeline.yaml", overrides={"run": {"backend": "spark"}})

   # Run ID is auto-injected as a UUID4 unless you set it explicitly:
   print(cfg.run.run_id)

Load precedence (highest wins):

1. ``overrides`` dict passed to ``load_config()``
2. Environment variables with prefix ``DATAPREP__`` (e.g. ``DATAPREP__RUN__BACKEND=spark``)
3. YAML config file
4. Coded defaults

All overrides are **audit-logged** — source, old value, new value, timestamp.

Pipeline YAML structure
-----------------------

The minimal pipeline config you need is just ``project`` and ``output``:

.. code-block:: yaml

   project:
     name: my_project
     environment: development

   output:
     base_uri: output/my_project
     format: parquet

Copy ``examples/pipeline.yaml`` for a minimal template, or
``examples/pipeline_production.yaml`` for the full 30+ section reference.

Config sections
---------------

project
^^^^^^^

Project metadata. None of these affect runtime behaviour.

.. code-block:: yaml

   project:
     name: credit_portfolio_prep   # string, required
     version: "1.0.0"
     environment: production       # development | staging | production
     team: model_risk
     data_domain: credit
     regulatory_scope: IFRS9

run
^^^

Per-run execution settings.

.. code-block:: yaml

   run:
     backend: pandas    # pandas | spark  (default: pandas)
     dry_run: false     # log only, no writes
     # run_id: <uuid>   # set for reproducibility; auto-generated if omitted
     random_seed: 42    # used where applicable

input
^^^^^

Define one or more input sources.

.. code-block:: yaml

   input:
     sources:
       - name: transactions
         uri: data/transactions.csv
         format: csv         # csv | parquet | json | delta
         partition_keys: []  # optional; speeds up predicate pushdown

schema\_
^^^^^^^^

.. note::
   The YAML key is ``schema_`` (trailing underscore) because ``schema`` is a
   reserved attribute in Pydantic. In Python the field is accessed as
   ``cfg.schema_``.

.. code-block:: yaml

   schema_:
     columns:
       - name: account_id
         dtype: str
         nullable: false
       - name: amount
         dtype: float
         nullable: false
     enforce_column_order: false
     fail_on_extra_columns: false

grain
^^^^^

Declares the primary key and time structure of your dataset.

.. code-block:: yaml

   grain:
     entity_keys: [account_id]          # list of key columns
     period_column: reporting_date      # time/period column
     frequency: MS                      # D | W | MS | M | Q | Y
     allow_duplicates: false
     enforce_grain: true

time
^^^^

Maps your physical date columns to logical SDK roles.

.. code-block:: yaml

   time:
     event_timestamp_col: transaction_date
     reporting_date_col: reporting_date
     snapshot_date_col: snapshot_date
     tz: UTC
     normalize_to_utc: true

aggregations
^^^^^^^^^^^^

Config-driven rollup — equivalent to constructing a ``RollupSpec`` in code.

.. code-block:: yaml

   aggregations:
     groupby_keys: [account_id, reporting_date]
     rules:
       - source_column: amount
         output_column: total_amount
         function: sum
       - source_column: amount
         output_column: txn_count
         function: count

Supported functions: ``sum``, ``count``, ``mean``, ``min``, ``max``,
``std``, ``var``, ``first``, ``last``, ``nunique``, ``median``.

compression
^^^^^^^^^^^

.. code-block:: yaml

   compression:
     enabled: true
     mode: feature_state      # exact_duplicate | feature_state | panel_state
                              # spell_state | custom_grouping
     groupby_keys: [account_id, reporting_date]
     weight_type: freq_weight # freq_weight | sample_weight
     weight_column_name: weight
     reconcile_after_compression: true

See :doc:`compression` for a deep-dive into each mode.

validation
^^^^^^^^^^

.. code-block:: yaml

   validation:
     enabled: true
     engine: pandera          # pandera | great_expectations
     depth: schema_and_data   # schema_only | schema_and_data | full
     fail_on_error: true
     fail_on_grain_duplicate: true
     fail_on_time_gaps: false
     reconciliation_tolerance: 0.001

lineage
^^^^^^^

.. code-block:: yaml

   lineage:
     trace_level: full        # minimal | standard | full | regulatory_critical
     persist_step_logs: true
     persist_preimage: true
     persist_column_lineage: true
     openlineage_enabled: false

output
^^^^^^

.. code-block:: yaml

   output:
     base_uri: s3://my-lake/prepared/
     format: parquet
     write_audit_bundle: true
     write_lineage_manifest: true
     write_compression_summary: true

extension
^^^^^^^^^

.. code-block:: yaml

   extension:
     mode: upsert             # append_only | upsert | late_arriving
                              # partition_replace | delete_flagged
     key_columns: [account_id, reporting_date]
     watermark_column: reporting_date
     allow_late_arrivals: true
     late_arrival_policy: append_and_flag
     journal_output_path: output/extension_journals/

version_control
^^^^^^^^^^^^^^^

.. code-block:: yaml

   version_control:
     enabled: true
     engine_type: manual_snapshot  # none | manual_snapshot
     tag_on_release: true
     compare_on_extension: true
     persist_version_manifest: true

Accessing config in code
------------------------

All config objects are **immutable Pydantic models**. Access fields by attribute:

.. code-block:: python

   cfg = load_config("pipeline.yaml")

   print(cfg.project.name)
   print(cfg.grain.entity_keys)
   print(cfg.compression.mode.value)
   print(cfg.output.base_uri)

   # The full config is JSON-serialisable:
   import json
   print(json.dumps(cfg.model_dump(mode="json"), indent=2, default=str))

Environment variable overrides
-------------------------------

Any config key can be overridden with an env var using ``DATAPREP__`` prefix
and double-underscore separators for nesting:

.. code-block:: bash

   export DATAPREP__RUN__BACKEND=spark
   export DATAPREP__OUTPUT__BASE_URI=s3://prod-lake/prepared/
   export DATAPREP__VALIDATION__FAIL_ON_ERROR=true
