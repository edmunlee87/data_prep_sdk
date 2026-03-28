Changelog
=========

0.4.0 (2026-03)
----------------

**Config-driven join stage with auto lineage capture and reproducibility**

New module: ``transform/join.py``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Eight join types now supported for both pandas and PySpark backends:

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Type
     - Behaviour
   * - ``left``
     - Standard left join; null-fills unmatched right columns.
   * - ``right``
     - All right rows; null-fills unmatched left columns.
   * - ``inner``
     - Intersection; only matched rows.
   * - ``outer``
     - Union of both sides; null-fills mismatches.
   * - ``anti``
     - Left rows with **no** right match.
   * - ``semi``
     - Left rows that **do** match; right columns not added.
   * - ``cross``
     - Cartesian product.
   * - ``append``
     - Row-wise union (``UNION ALL``).

New public functions:

- ``run_join(left, right, join_cfg, backend)`` — execute a single join.
- ``apply_joins(primary_df, joins_cfg, catalog, backend)`` — apply all
  configured joins sequentially; loads right-side from a file URI or
  :class:`~data_prep_sdk.lineage.catalog.DatasetCatalog`.

Both functions are re-exported from ``data_prep_sdk.transform``.

Referential integrity check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When ``referential_check=True`` (default), ``run_join`` validates that the
coverage ratio ``result_rows / left_rows >= coverage_threshold``.  A
``ValueError`` is raised if below threshold.  Disabled for ``append`` and
``cross`` joins and automatically suppressed during lineage reproduction.

Config: ``JoinConfig`` improvements
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

- Added ``@field_validator("join_type")`` — rejects invalid types with a
  clear error message.
- Added ``@field_validator("coverage_threshold")`` — validates 0 ≤ threshold ≤ 1.
- Improved docstring covering all fields and the ``__current__`` sentinel.

Config: ``RunOrchestrator._stage_joins``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``RunOrchestrator.run()`` now executes a ``_stage_joins`` stage between
``_stage_standardize`` and ``_stage_validate(pre)``.  The stage is skipped
automatically when ``config.joins.joins`` is empty.

Auto lineage capture
~~~~~~~~~~~~~~~~~~~~~

``apply_joins`` emits a ``StepType.JOIN`` step to the active
:class:`~data_prep_sdk.lineage.session.LineageSession` for every join in the
config, storing ``join_id``, ``join_type``, resolved ``right_dataset`` URI,
and key columns in the step parameters.

Reproducer support
~~~~~~~~~~~~~~~~~~~

:class:`~data_prep_sdk.lineage.reproducer.LineageReproducer` now handles
``StepType.JOIN``:

- Added ``StepType.JOIN: ["join_type", "right_dataset"]`` to
  ``_REQUIRED_PARAMS``.
- New ``_execute_join`` handler loads the right side from the recorded URI
  and re-executes the join.

Tests
~~~~~~

39 new unit tests in ``tests/unit/transform/test_join.py`` covering:

- All 8 join types (pandas backend).
- Coverage referential-integrity check (pass and fail cases).
- ``_is_uri`` and ``_load_right`` helpers.
- ``apply_joins`` sequencing and catalog-ID resolution.
- ``LineageSession`` auto-capture (3 tests).
- ``LineageReproducer`` replay for left, inner, and append joins.

0.3.0 (2026-03)
----------------

**Full auto config-driven pipeline + lineage-driven incremental extension**

New: fully automatic, reproducible pipeline via ``RunOrchestrator.run()``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

- ``RunOrchestrator.run(df)`` — single-call entry point that orchestrates the
  full data preparation pipeline (ingest → standardize → validate → builders →
  aggregate → compress → write), all wrapped in a
  :class:`~data_prep_sdk.lineage.session.LineageSession` for zero-effort
  lineage capture.
- ``RunOrchestrator.extend(new_data_uri, new_data)`` — single-call incremental
  extension that loads prior lineage and replays transformations on new data.
- ``_stage_builders`` dispatches to ``panel``, ``survival``, and ``timeseries``
  builder functions driven entirely by YAML config (no code changes needed to
  add new builder stages).

New: ``LineageIncrementalExtender``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

- New module ``lineage/incremental.py`` implementing
  :class:`~data_prep_sdk.lineage.incremental.LineageIncrementalExtender`.
- ``from_prior_run(manifest_path, extension_config)`` — loads a past
  ``LineageManifest`` and initialises the extender.
- ``extend(new_data, dataset_id, backend)`` — replays the prior pipeline on
  the new data slice, merges with the existing prepared dataset via
  :class:`~data_prep_sdk.extension.extension_engine.ExtensionEngine`, saves a
  new catalog version, and persists a new ``LineageManifest`` that chains back
  to the original run.
- Returns :class:`~data_prep_sdk.contracts.lineage_models.IncrementalExtendResult`
  with ``prior_run_id``, ``extension_run_id``, row counts, ``new_version_id``,
  and ``catalog_uri``.

New: ``IncrementalExtendConfig`` YAML section
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

New config section in ``SDKConfig`` and ``pipeline.yaml``:

.. code-block:: yaml

   incremental_extend:
     enabled: true
     target_dataset_id: "mortgage_panel"
     prior_manifest_path: "output/datasets/lineage/lineage_run-prod-001.json"
     date_filter_col: "snapshot_date"
     date_from: "2027-07-01"
     date_to:   "2028-06-30"
     extension_mode: "append_only"

New: expanded ``LineageSession`` auto-capture hooks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:class:`~data_prep_sdk.lineage.session.LineageSession` now automatically
captures every step across:

- ``panel/panel_builder.py``: ``build_panel``, ``build_balanced_panel``,
  ``compute_transition_matrix``.
- ``panel/cohort_builder.py``: ``build_cohort``.
- ``panel/snapshot_builder.py``: ``build_snapshot``.
- ``survival/spell_builder.py``: ``build_spell_dataset``, ``add_censoring_flag``,
  ``compute_empirical_hazard``.
- ``timeseries/ts_features.py``: ``build_timeseries_features``,
  ``add_fourier_features``, ``add_expanding_features``, ``detect_anomalies``.
- ``transform/temporal.py``: ``add_lag``, ``add_rolling``, ``add_date_features``,
  ``fill_missing``, ``clip_outliers``, ``add_ewm``.
- ``transform/cumulative.py``: ``add_cumulative``, ``add_expanding_stats``.

New ``StepType`` values added to support lineage capture for all the above
(``TIMESERIES_FEATURES``, ``BALANCED_PANEL_BUILD``, ``TRANSITION_MATRIX``,
``CENSORING_FLAG``, ``EMPIRICAL_HAZARD``, ``TEMPORAL_TRANSFORM``,
``ANOMALY_DETECT``, ``FOURIER_FEATURES``, ``CROSS_SECTION_BUILD``,
``INCREMENTAL_EXTEND``).

New: expanded ``LineageReproducer`` dispatch
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

:class:`~data_prep_sdk.lineage.reproducer.LineageReproducer` can now replay
all new ``StepType``s including panel builders, survival builders, timeseries
feature functions, and generic temporal transforms.

Config schema additions
~~~~~~~~~~~~~~~~~~~~~~~~

- ``PanelConfig.build_balanced: bool = False`` — auto-build a balanced panel
  after ``build_panel`` when ``True``.
- ``TimeSeriesConfig.entity_key: str | None`` — entity key for time-series
  operations.
- ``TimeSeriesConfig.feature_cols: list[str]`` — columns to pass to the
  time-series feature builder.
- ``LineageSession.__init__`` now accepts an optional ``tracker`` argument to
  share an external ``LineageTracker`` instance.

Tests
~~~~~

- ``tests/unit/lineage/test_session_extended.py`` — 12 tests for auto-capture
  hooks across panel, survival, and timeseries builders.
- ``tests/unit/lineage/test_reproducer_extended.py`` — 13 tests for reproducer
  dispatch of new step types.
- ``tests/unit/lineage/test_incremental_extend.py`` — 6 tests for
  ``LineageIncrementalExtender``.
- ``tests/integration/test_full_pipeline.py`` — 5 integration tests for
  ``RunOrchestrator.run()`` and ``RunOrchestrator.extend()``.

0.2.0 (2026-03)
----------------

**Transform enhancements — 13 new functions + discovery registry**

New functions in ``transform/temporal.py``:

- ``add_date_features`` — extract calendar components (year, month, quarter,
  day_of_week, is_weekend, etc.) as integer columns.
- ``fill_missing`` — structured imputation with ``forward_fill``,
  ``backward_fill``, ``mean``, ``median``, ``constant`` strategies;
  group-aware when ``group_keys`` supplied.
- ``clip_outliers`` — percentile-based cap/floor (winsorisation); uses
  ``approxQuantile`` for Spark.
- ``add_ewm`` — exponentially weighted moving average within each entity;
  Spark uses a weighted-sum approximation.

New module ``transform/cumulative.py``:

- ``add_cumulative`` — cumulative sum/count/max/min/mean within each entity
  ordered by time; adds ``{col}_cumulative_{agg}``.
- ``add_expanding_stats`` — expanding (inception-to-date) statistics per
  entity; adds ``{col}_expanding_{agg}`` for a configurable list.

New functions in ``panel/panel_builder.py``:

- ``build_balanced_panel`` — cross-join entity × period to create a
  structurally balanced panel; null-fills missing cells.
- ``compute_transition_matrix`` — period-over-period state transitions
  (roll-rate / migration matrix); returns tidy
  ``[state_from, state_to, count]`` DataFrame.

New functions in ``survival/spell_builder.py``:

- ``add_censoring_flag`` — adds ``is_censored`` boolean for right-censored
  records (``event=0`` and ``duration >= max_duration``).
- ``compute_empirical_hazard`` — computes discrete-time empirical hazard
  rates ``h(t)`` and a Kaplan-Meier product-limit survival estimate.

New functions in ``timeseries/ts_features.py``:

- ``add_fourier_features`` — sin/cos cyclical encoding for calendar periods;
  adds ``{date_col}_{name}_sin/cos`` columns.
- ``add_expanding_features`` — thin wrapper over ``add_expanding_stats``
  from the timeseries module for convenience.
- ``detect_anomalies`` — flags statistical outliers with z-score or IQR
  method; adds ``{col}_is_anomaly`` boolean columns.

New module ``transform/registry.py``:

- ``list_transforms()`` — returns all 30+ transforms grouped by module.
- ``describe_transform(name)`` — returns full metadata (signature,
  description, parameters, returns, example) for any registered transform.

All new functions support both pandas and PySpark backends and follow the
existing ``{col}_{transform}_{param}`` column naming convention.

**Tests:** 86 new unit tests across 6 test files covering all new functions
and the registry.

0.1.0 (2024)
------------

Initial release.

- Dual pandas / PySpark backends with a unified ``DataFrameBackend`` protocol.
- Config-driven pipeline via 30+ YAML sections and ``SDKConfig``.
- Layered config loading: CLI > env vars > YAML > coded defaults.
- Fluent ``DataPrepBuilder`` with ``validate()``, ``compress()``, ``run()``.
- Ingestion: CSV, Parquet, JSON, Arrow, S3-compatible readers and writers.
- Schema standardisation, dtype casting, timestamp normalisation.
- Aggregation engine with ``RollupSpec`` / ``AggregationRule``.
- Five compression modes: ``exact_duplicate``, ``feature_state``, ``panel_state``,
  ``spell_state``, ``custom_grouping``.
- Validation via pandera (schema, data, grain checks) and Great Expectations (optional).
- Deep lineage: ``LineageTracker``, ``AuditBundle``, OpenLineage adapter.
- Panel, snapshot, and cohort builders.
- Survival / spell dataset builder (``build_spell_dataset``).
- Time-series feature engine (lags, rolling, differencing, tsfresh optional).
- Data extension engine: append, upsert, late-arriving, partition replace.
- Rerun planner with safety controls (full / partition / affected-group).
- Version control: ``NullVersionEngine`` and ``ManualSnapshotEngine``.
- CLI: ``dataprep`` / ``data-prep-sdk`` with profile, validate, compress,
  compare, rollup, extend, rerun, release commands.
- 15 MCP-candidate wrappers in ``data_prep_sdk.api``.
