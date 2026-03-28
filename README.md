# Data Prep SDK

Regulatory-grade, reuse-first data preparation SDK with dual pandas/PySpark backends.

## Quick start

```python
from data_prep_sdk import prepare, load_config

cfg = load_config("pipeline.yaml")
result = prepare(df, cfg)
```

## Install

```bash
pip install -e ".[pandas,validation]"
```
