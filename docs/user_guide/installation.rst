Installation
============

Requirements
------------

- Python 3.10 or later
- pip 23+

The SDK core has no heavy runtime dependencies (no pandas, no Spark required until you
use them). Install only what you need via **extras**.

.. code-block:: bash

   pip install "data-prep-sdk[core]"

Available extras
----------------

.. list-table::
   :header-rows: 1
   :widths: 20 50 30

   * - Extra
     - What it adds
     - Key packages
   * - ``pandas``
     - pandas backend
     - ``pandas>=2.0``
   * - ``spark``
     - PySpark backend
     - ``pyspark>=3.4``
   * - ``validation``
     - pandera schema / data checks
     - ``pandera>=0.18``
   * - ``validation-ge``
     - Great Expectations checks (optional)
     - ``great-expectations>=0.18``
   * - ``survival``
     - Survival / spell dataset builder
     - ``lifelines>=0.27``
   * - ``timeseries``
     - tsfresh + sktime feature engines
     - ``tsfresh>=0.20``
   * - ``lineage``
     - OpenLineage event emission
     - ``openlineage-python>=1.5``
   * - ``delta``
     - Delta Lake reader / writer
     - ``delta-spark>=3.0``
   * - ``api``
     - FastAPI surface (optional)
     - ``fastapi>=0.110``
   * - ``docs``
     - Build this documentation
     - ``sphinx``, ``myst-parser``, …
   * - ``dev``
     - Full dev toolchain (test, lint, type-check)
     - ``pytest``, ``ruff``, ``mypy``
   * - ``all``
     - Every optional dependency
     - (all of the above)

Recommended installs
--------------------

**Pandas-only (local dev, no Spark):**

.. code-block:: bash

   pip install -e ".[pandas,validation]"

**Full production stack:**

.. code-block:: bash

   pip install -e ".[pandas,spark,validation,survival,lineage]"

**Documentation contributors:**

.. code-block:: bash

   pip install -e ".[docs]"
   sphinx-build -b html docs docs/_build/html

Verifying the install
---------------------

.. code-block:: python

   from data_prep_sdk import load_config
   cfg = load_config()
   print(cfg.run.run_id)   # auto-generated UUID4
