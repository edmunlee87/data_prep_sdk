Transforms
==========

The transform layer covers reshaping, grain management, temporal feature
generation, imputation, outlier handling, cumulative/expanding statistics,
and a discovery registry.

Discover available transforms
------------------------------

Use the built-in registry to explore all 30+ transforms without reading
source code:

.. code-block:: python

   from data_prep_sdk.transform import list_transforms, describe_transform

   # All transforms grouped by module
   for module, fns in list_transforms().items():
       print(module, [f["name"] for f in fns])

   # Full metadata for a specific transform
   meta = describe_transform("add_lag")
   print(meta["signature"])
   print(meta["description"])
   print(meta["example"])

Reshaping
---------

.. code-block:: python

   from data_prep_sdk.transform.reshape import (
       wide_to_long,
       long_to_wide,
       event_to_panel,
       event_to_snapshot,
       snapshot_to_panel,
       panel_to_survival,
       array_explode,
       array_collapse,
   )

``event_to_panel``
^^^^^^^^^^^^^^^^^^

Converts event-level data to a balanced entity × period panel by
filling forward or marking missing periods:

.. code-block:: python

   panel = event_to_panel(
       df,
       entity_key="account_id",
       start_col="open_date",
       end_col="close_date",
       period_col="period",
       freq="MS",
   )

``event_to_snapshot``
^^^^^^^^^^^^^^^^^^^^^

Produces a single point-in-time snapshot from event-level history:

.. code-block:: python

   snapshot = event_to_snapshot(
       df,
       entity_key="account_id",
       event_date_col="event_date",
       snapshot_dates=["2024-06-30"],
       date_col="snapshot_date",
   )

Grain management
----------------

.. code-block:: python

   from data_prep_sdk.transform.grain_manager import check_grain, enforce_grain

   result = check_grain(df, ["account_id", "reporting_date"])
   if not result.is_unique:
       df = enforce_grain(df, ["account_id", "reporting_date"], dedup_strategy="keep_last")

Temporal features
-----------------

.. code-block:: python

   from data_prep_sdk.transform.temporal import (
       add_lag,
       add_rolling,
       add_months_on_book,
       add_period_over_period,
       add_date_features,
       fill_missing,
       clip_outliers,
       add_ewm,
   )

``add_lag``
^^^^^^^^^^^

.. code-block:: python

   df = add_lag(
       df,
       entity_key="account_id",
       time_col="reporting_date",
       value_cols=["balance", "total_amount"],
       lag_periods=[1, 2, 3],
   )
   # New columns: balance_lag_1, balance_lag_2, ..., total_amount_lag_3

``add_rolling``
^^^^^^^^^^^^^^^

.. code-block:: python

   df = add_rolling(
       df,
       entity_key="account_id",
       time_col="reporting_date",
       value_cols=["balance"],
       windows=[3, 6],
       agg="mean",
   )
   # New columns: balance_rolling_3_mean, balance_rolling_6_mean

``add_months_on_book``
^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   df = add_months_on_book(
       df,
       origination_date_col="origination_date",
       reporting_date_col="report_date",
       output_col="months_on_book",
   )

``add_date_features``
^^^^^^^^^^^^^^^^^^^^^

Extracts calendar components from a date column as integer columns:

.. code-block:: python

   df = add_date_features(
       df,
       date_col="origination_date",
       features=["year", "month", "quarter", "day_of_week", "is_weekend"],
   )
   # Adds: origination_date_year, origination_date_month, etc.

Supported features: ``year``, ``month``, ``quarter``, ``day``,
``day_of_week``, ``day_of_year``, ``week_of_year``, ``is_weekend``.

``fill_missing``
^^^^^^^^^^^^^^^^

Structured imputation with optional group-awareness:

.. code-block:: python

   # Forward-fill within each entity
   df = fill_missing(
       df,
       columns=["balance", "income"],
       strategy="forward_fill",
       group_keys=["account_id"],
   )

   # Global mean fill
   df = fill_missing(df, columns=["score"], strategy="mean")

Strategies: ``"forward_fill"``, ``"backward_fill"``, ``"mean"``,
``"median"``, ``"constant"``.

``clip_outliers``
^^^^^^^^^^^^^^^^^

Cap and floor at percentile boundaries (winsorisation):

.. code-block:: python

   df = clip_outliers(
       df,
       columns=["income", "balance"],
       lower_pct=0.01,
       upper_pct=0.99,
   )

``add_ewm``
^^^^^^^^^^^

Exponentially weighted moving average within each entity:

.. code-block:: python

   df = add_ewm(
       df,
       entity_key="account_id",
       time_col="period",
       value_cols=["balance"],
       halflife=6,
   )
   # Adds: balance_ewm_6

Cumulative and expanding statistics
-------------------------------------

.. code-block:: python

   from data_prep_sdk.transform.cumulative import add_cumulative, add_expanding_stats

``add_cumulative``
^^^^^^^^^^^^^^^^^^

Inception-to-date running totals within each entity:

.. code-block:: python

   df = add_cumulative(
       df,
       entity_key="account_id",
       time_col="period",
       value_cols=["payment"],
       agg="sum",   # "sum" | "count" | "max" | "min" | "mean"
   )
   # Adds: payment_cumulative_sum

``add_expanding_stats``
^^^^^^^^^^^^^^^^^^^^^^^

Multiple expanding statistics in one call:

.. code-block:: python

   df = add_expanding_stats(
       df,
       entity_key="account_id",
       time_col="period",
       value_cols=["balance"],
       agg=["mean", "std", "min", "max"],
   )
   # Adds: balance_expanding_mean, balance_expanding_std, etc.

Subsegment assignment
---------------------

Assigns rows to named subsegments based on configurable cut conditions:

.. code-block:: python

   from data_prep_sdk.transform.subsegment import assign_subsegment

   df = assign_subsegment(
       df,
       rules=[
           {"name": "high_value", "condition": "balance >= 10000"},
           {"name": "low_value",  "condition": "balance < 10000"},
       ],
       output_col="segment",
   )
