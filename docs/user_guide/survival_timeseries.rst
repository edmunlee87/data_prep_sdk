Survival Analysis & Time-Series Features
==========================================

Survival / spell datasets
--------------------------

The ``build_spell_dataset`` function converts event-level data into survival
analysis formats accepted by ``lifelines``, ``pydts``, or any Cox/logistic
regression library.

.. code-block:: python

   from data_prep_sdk.survival.spell_builder import build_spell_dataset
   from data_prep_sdk.config.schemas import SurvivalConfig
   from data_prep_sdk.contracts.enums import BackendType

   config = SurvivalConfig(
       entity_key="account_id",
       spell_start_col="account_open_date",
       spell_end_col="account_close_date",
       event_col="default_flag",
       event_value=1,
       censoring_value=0,
       duration_unit="months",
       output_mode="entity_spell_summary",
   )

   survival_df = build_spell_dataset(df, config, BackendType.PANDAS)
   # Columns: account_id, duration, event_indicator, censored

Output modes
^^^^^^^^^^^^

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - ``output_mode``
     - Description
   * - ``entity_spell_summary``
     - One row per entity spell with ``duration`` and ``event_indicator``.
   * - ``discrete_time_hazard_panel``
     - One row per (entity, time_period) with a binary ``event_at_t`` indicator.
       Ready for logistic regression or piecewise-exponential models.

Discrete-time hazard panel
^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

   config = SurvivalConfig(
       entity_key="account_id",
       spell_start_col="account_open_date",
       spell_end_col="account_close_date",
       event_col="default_flag",
       duration_unit="months",
       output_mode="discrete_time_hazard_panel",
   )

   hazard_df = build_spell_dataset(df, config, BackendType.PANDAS)
   # One row per (account_id, mob) with columns: mob, event_at_t, censored_at_t

Time-series features
--------------------

The time-series engine generates lagged and rolling features on a
time-indexed DataFrame:

.. code-block:: python

   from data_prep_sdk.timeseries.ts_features import build_timeseries_features
   from data_prep_sdk.config.schemas import TimeSeriesConfig

   ts_config = TimeSeriesConfig(
       index_col="reporting_date",
       frequency="MS",
       lag_periods=[1, 2, 3, 6, 12],
       rolling_windows=[3, 6, 12],
       differencing_orders=[1],
       growth_rate=True,
   )

   df_ts = build_timeseries_features(df, ts_config, BackendType.PANDAS)

New columns added (example for ``balance``):

- ``balance_lag_1``, ``balance_lag_2``, …, ``balance_lag_12``
- ``balance_rolling_3_mean``, ``balance_rolling_6_mean``, ``balance_rolling_12_mean``
- ``balance_diff_1`` (first differencing)
- ``balance_growth_rate``

Censoring flags
^^^^^^^^^^^^^^^

``add_censoring_flag`` marks right-censored observations — spells where
the event was never observed and the entity has reached the study's
maximum follow-up horizon:

.. code-block:: python

   from data_prep_sdk.survival.spell_builder import add_censoring_flag

   survival_df = add_censoring_flag(
       survival_df,
       duration_col="duration",
       event_col="default_flag",
       max_duration=60,   # 60-month study horizon
   )
   # Adds: is_censored (True when event=0 and duration >= 60)

Empirical hazard rates
^^^^^^^^^^^^^^^^^^^^^^

``compute_empirical_hazard`` computes discrete-time empirical hazard
rates and a product-limit survival estimate — useful for EDA and
comparing observed vs. modelled default rates:

.. code-block:: python

   from data_prep_sdk.survival.spell_builder import compute_empirical_hazard

   hazard_df = compute_empirical_hazard(
       survival_df,
       duration_col="duration",
       event_col="default_flag",
   )
   # Columns: duration, at_risk, events, hazard_rate, survival

   import matplotlib.pyplot as plt
   plt.plot(hazard_df["duration"], hazard_df["survival"])
   plt.title("Kaplan-Meier (empirical)")

Time-series features
--------------------

The time-series engine generates lagged and rolling features on a
time-indexed DataFrame:

.. code-block:: python

   from data_prep_sdk.timeseries.ts_features import build_timeseries_features
   from data_prep_sdk.config.schemas import TimeSeriesConfig

   ts_config = TimeSeriesConfig(
       index_col="reporting_date",
       frequency="MS",
       lag_periods=[1, 2, 3, 6, 12],
       rolling_windows=[3, 6, 12],
       differencing_orders=[1],
       growth_rate=True,
   )

   df_ts = build_timeseries_features(df, ts_config, BackendType.PANDAS)

New columns added (example for ``balance``):

- ``balance_lag_1``, ``balance_lag_2``, …, ``balance_lag_12``
- ``balance_rolling_3_mean``, ``balance_rolling_6_mean``, ``balance_rolling_12_mean``
- ``balance_diff_1`` (first differencing)
- ``balance_growth_rate``

Fourier (cyclical) features
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Encode calendar periodicity without ordinal assumptions using sin/cos
pairs:

.. code-block:: python

   from data_prep_sdk.timeseries.ts_features import add_fourier_features

   df = add_fourier_features(
       df,
       date_col="report_date",
       periods={"month": 12, "quarter_of_year": 4, "day_of_week": 7},
   )
   # Adds: report_date_month_sin, report_date_month_cos,
   #        report_date_quarter_of_year_sin, report_date_quarter_of_year_cos, etc.

Fourier features ensure December and January are numerically adjacent,
which improves model performance for seasonal patterns.

Expanding features
^^^^^^^^^^^^^^^^^^

Compute inception-to-date statistics per entity — useful as long-range
memory signals:

.. code-block:: python

   from data_prep_sdk.timeseries.ts_features import add_expanding_features

   df = add_expanding_features(
       df,
       entity_key="series_id",
       time_col="date",
       value_cols=["value"],
       agg=["mean", "std", "min", "max"],
   )
   # Adds: value_expanding_mean, value_expanding_std, etc.

Anomaly detection
^^^^^^^^^^^^^^^^^

Flag statistical outliers in time-series values:

.. code-block:: python

   from data_prep_sdk.timeseries.ts_features import detect_anomalies

   # Z-score method (default)
   df = detect_anomalies(df, ["daily_spend"], method="zscore", threshold=3.0)

   # IQR method
   df = detect_anomalies(df, ["daily_spend"], method="iqr", threshold=1.5)
   # Adds: daily_spend_is_anomaly (bool)

tsfresh integration (optional)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

If ``tsfresh`` is installed:

.. code-block:: python

   from data_prep_sdk.timeseries.ts_features import extract_tsfresh_features

   tsfresh_df = extract_tsfresh_features(
       df,
       column_id="account_id",
       column_sort="reporting_date",
   )
   # Returns ~700 statistical features per column from tsfresh's MinimalFCParameters
