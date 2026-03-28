---
name: Pre-docs SDK enhancements
overview: Fix 5 concrete issues discovered during readiness audit before playbooks and docs are written. Every item is a broken promise, missing artifact, or misleading API that would confuse users or fail in a quickstart.
todos:
  - id: pre-docs-builder
    content: Implement DataPrepBuilder.validate() and .compress() chainable methods to match module docstring example
    status: completed
  - id: pre-docs-cli-name
    content: Add data-prep-sdk alias to pyproject.toml CLI entry points to match usage examples
    status: completed
  - id: pre-docs-yaml
    content: Create examples/pipeline.yaml (minimal) and examples/pipeline_production.yaml (full) committed example configs
    status: completed
  - id: pre-docs-quickstart
    content: Create examples/quickstart.py end-to-end working script using pandas backend
    status: completed
  - id: pre-docs-e2e-test
    content: "Add TestFullChainPandas integration test: validate -> transform -> aggregate -> compress -> lineage bundle"
    status: completed
isProject: false
---

# Pre-Docs SDK Enhancements

## Issues Found

### Issue 1 -- `DataPrepBuilder` advertises methods that don't exist

The module-level docstring in `[src/data_prep_sdk/__init__.py](src/data_prep_sdk/__init__.py)` (lines 10-20) shows:

```python
DataPrepBuilder(config="pipeline.yaml")
    .with_backend("pandas")
    .validate()    # does NOT exist
    .compress()    # does NOT exist
    .run()
```

The class only has `__init__`, `with_backend`, `with_dataframe`, `run`. A user copying the quickstart will get `AttributeError`. Fix: implement `.validate()` and `.compress()` chainable methods.

### Issue 2 -- CLI entry point name mismatch

`pyproject.toml` line 67-68 registers:

```
dataprep = "data_prep_sdk.cli.main:cli"
```

But every code example in the previous conversation used `data-prep-sdk`. One of these must be canonical before docs are written. Recommended fix: add `data-prep-sdk` as a second alias, or pick one and standardize.

### Issue 3 -- No committed `pipeline.yaml` example

`load_config("pipeline.yaml")` is referenced in README, module docstring, and 4 other places, but no actual `pipeline.yaml` exists in the repo. First-time users will fail immediately. Fix: create `examples/pipeline.yaml` (minimal) and `examples/pipeline_production.yaml` (full).

### Issue 4 -- No `examples/` directory or working scripts

There are no `examples/` scripts showing end-to-end usage. Fix: create at minimum:

- `examples/quickstart.py` (pandas-local, no Spark required)
- `examples/pipeline.yaml` (the minimal config above)

### Issue 5 -- No end-to-end integration test

`[tests/integration/test_pipeline.py](tests/integration/test_pipeline.py)` has isolated sub-flow tests but no single test that runs:
`validate → transform → aggregate → compress → lineage bundle`

This means the full chain has never been proven to work together. Fix: add one `TestFullChainPandas` integration test class covering that path.

---

## What is NOT a blocker

- FastAPI service wrappers: marked optional in URD; skip for v1 docs.
- `defaults.py` lacks inline comments: cosmetic; fix in a later pass.
- README is thin (19 lines): addressed as part of docs phase, not a pre-doc blocker.

---

## Execution Order

1. Fix `DataPrepBuilder.validate()` and `.compress()` in `[src/data_prep_sdk/__init__.py](src/data_prep_sdk/__init__.py)`
2. Standardize CLI entry point in `[pyproject.toml](pyproject.toml)` (add `data-prep-sdk` alias)
3. Create `examples/pipeline.yaml` (minimal) + `examples/pipeline_production.yaml`
4. Create `examples/quickstart.py` end-to-end script
5. Add `TestFullChainPandas` in `[tests/integration/test_pipeline.py](tests/integration/test_pipeline.py)`

