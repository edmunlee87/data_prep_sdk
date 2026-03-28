Panel, Snapshot & Cohort Builders
==================================

These builders create the three most common analytical dataset shapes used in
credit risk and retail analytics.

Panel datasets
--------------

A **panel** has one row per (entity, period). Use it for longitudinal models
that need lagged features and months-on-book.

.. code-block:: python

   from data_prep_sdk.panel.panel_builder import build_panel
   from data_prep_sdk.config.schemas import PanelConfig
   from data_prep_sdk.contracts.enums import BackendType

   config = PanelConfig(
       entity_keys=["account_id"],
       period_column="reporting_date",
       frequency="MS",
       lag_columns=["balance", "total_amount"],
       max_lag=3,
       rolling_window=3,
       generate_months_on_book=True,
       months_on_book_col="mob",
   )

   panel_df = build_panel(df, config, BackendType.PANDAS)

Output columns added automatically:

- ``mob`` — months on book
- ``balance_lag_1``, ``balance_lag_2``, ``balance_lag_3``
- ``total_amount_lag_1``, ``total_amount_lag_2``, ``total_amount_lag_3``
- ``balance_rolling_3_mean`` (if ``rolling_window`` set)

.. tip::
   A warning is logged if the panel is unbalanced (some entities have fewer
   periods than others).

Point-in-time snapshots
-----------------------

A **snapshot** filters all events up to each reporting date and tags each
row with a ``reporting_date`` column. Use it for vintage-level analysis.

.. code-block:: python

   from data_prep_sdk.panel.snapshot_builder import build_snapshot
   from data_prep_sdk.config.schemas import SnapshotConfig

   config = SnapshotConfig(
       reporting_dates=["2024-03-31", "2024-06-30", "2024-09-30"],
       freeze_history=True,
   )

   snapshot_df = build_snapshot(
       df,
       entity_key="account_id",
       event_date_col="transaction_date",
       config=config,
       backend=BackendType.PANDAS,
   )
   # snapshot_df has a "reporting_date" column; one row per (entity, reporting_date)

You can also derive reporting dates from a column in your data:

.. code-block:: python

   config = SnapshotConfig(reporting_date_col="snapshot_date")

Cohort datasets
---------------

A **cohort** aligns all entities by their origination date and expands them
across a window of ``months_since_origination``:

.. code-block:: python

   from data_prep_sdk.panel.cohort_builder import build_cohort
   from data_prep_sdk.config.schemas import CohortConfig

   config = CohortConfig(
       origination_date_col="account_open_date",
       cohort_window_months=24,
       anchor_type="origination",
   )

   cohort_df = build_cohort(
       df,
       entity_key="account_id",
       config=config,
       backend=BackendType.PANDAS,
   )
   # New columns: cohort_label (e.g. "2023-01"), months_since_origination (0–24)

All three builders also work with a Spark backend — just pass
``BackendType.SPARK``.

Balanced panels
---------------

``build_balanced_panel`` ensures every entity has exactly one row for
every period, null-filling gaps where no observation existed:

.. code-block:: python

   from data_prep_sdk.panel.panel_builder import build_balanced_panel

   # Infer period set from data
   balanced = build_balanced_panel(df, "account_id", "period")

   # Explicit period list + fill zeros
   balanced = build_balanced_panel(
       df,
       entity_key="account_id",
       period_col="period",
       period_values=["2024-01", "2024-02", "2024-03"],
       fill_value=0.0,
   )

The function cross-joins all distinct entity values × all periods and
left-joins the source data, so the result is guaranteed to be balanced.

Transition (migration) matrices
---------------------------------

``compute_transition_matrix`` builds period-over-period state transition
counts — the foundation of roll-rate analysis and migration matrices in
credit risk modelling:

.. code-block:: python

   from data_prep_sdk.panel.panel_builder import compute_transition_matrix

   transitions = compute_transition_matrix(
       df,
       entity_key="account_id",
       period_col="period",
       state_col="dq_bucket",
   )
   # Returns: DataFrame with [state_from, state_to, count]

   # Pivot to matrix form
   matrix = transitions.pivot(
       index="state_from", columns="state_to", values="count"
   ).fillna(0)

The tidy output format is easy to normalise into probability matrices or
to visualise as a heatmap.

.. tip::
   Combine with ``build_balanced_panel`` first to ensure every entity ×
   period cell exists before computing transitions — otherwise missing
   periods will silently drop transitions.
