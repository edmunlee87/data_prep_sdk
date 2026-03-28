---
name: MCP example server
overview: Add a new runnable example under `examples/` that uses the official MCP Python SDK (`FastMCP`) to expose all `data_prep_sdk.api` Pydantic-backed tools with minimal glue code (registry + validation + JSON responses), plus an optional `[mcp]` extra so agents can install deps in one shot.
todos:
  - id: add-mcp-extra
    content: Add `mcp` optional dependency to pyproject.toml
    status: completed
  - id: implement-server
    content: Create examples/mcp_data_prep_server.py with FastMCP + registry over all data_prep_sdk.api tools
    status: completed
  - id: docstring-ops
    content: "Top-of-file: install, run, Cursor MCP config snippet, logging/redaction notes"
    status: completed
  - id: optional-tests-docs
    content: "Optional: smoke test + agentic_ai.rst link/fix (confirm with user)"
    status: completed
isProject: false
---

# MCP integration example for `data_prep_sdk.api`

## Context

- **Existing surface**: `[src/data_prep_sdk/api/mcp_wrappers.py](src/data_prep_sdk/api/mcp_wrappers.py)` already implements 15 MCP-oriented functions (`profile_dataset`, `validate_dataset`, `compress_for_modeling`, …) with stable `*Request` / `*Response` Pydantic models and `model_dump(mode="json")`-friendly outputs. Public re-exports live in `[src/data_prep_sdk/api/__init__.py](src/data_prep_sdk/api/__init__.py)`.
- **Docs**: `[docs/user_guide/agentic_ai.rst](docs/user_guide/agentic_ai.rst)` describes the pattern but uses pseudocode (`MCPServer`) and a **stale** `ValidateRequest` example (`columns=...` does not match the real `[ValidateRequest](src/data_prep_sdk/api/mcp_wrappers.py)` fields). The new example should be the **canonical** runnable reference.
- **Gap**: No `mcp` dependency in `[pyproject.toml](pyproject.toml)`; no `examples/*` file that actually runs an MCP server.

## Deliverable

Add `**examples/mcp_data_prep_server.py`** (name can be adjusted to match repo naming) that:

1. **Uses official SDK**: `from mcp.server.fastmcp import FastMCP` (per [python-sdk README](https://github.com/modelcontextprotocol/python-sdk)) with `json_response=True` so tool results are JSON objects agents can parse reliably.
2. **Registers all API tools efficiently (DRY)**
  - Define a single registry: `list[tuple[str, type[ImmutableModel], Callable]]` mapping MCP tool name → `Request` model → `data_prep_sdk.api` handler (import handlers with aliases where names collide, e.g. `profile_dataset as profile_dataset_impl`).  
  - Implement `**register_tools(mcp: FastMCP) -> None`** that loops the registry and registers each tool **without** copy-pasting 15 full function bodies:
    - Validate inputs with `request_cls.model_validate(kwargs)` (lets Pydantic coerce enums like `BackendType` from strings).
    - Return `handler(request).model_dump(mode="json")`.
    - Preserve discoverability: set each registered function’s `__name__` / `__doc__` from the underlying handler’s docstring (first line or full “MCP tool:” line).
  - If FastMCP’s decorator API makes pure dynamic registration awkward, fallback: **thin explicit `@mcp.tool(name=...)`** per entry that each call into a shared `_dispatch(request_cls, handler, **kwargs)` — still one place for validation/serialization.
3. **Operational concerns** (aligned with your logging/audit preferences, without bloating scope):
  - `configure_logging` from `[data_prep_sdk._logging](src/data_prep_sdk/_logging.py)` at import or `main`, structured log line per tool invocation: tool name, run_id if passed in env (optional `DATAPREP_RUN_ID`), **no** full URIs if they may contain secrets (log `uri` basename or hash only, or omit).
4. **Entrypoint**: `if __name__ == "__main__":` → `mcp.run()` (default **stdio** transport — matches Cursor / Claude Desktop style per SDK docs; optional `argparse` for `--transport streamable-http` is a nice extra if trivial).
5. **Docstring at top of file** (not a new markdown doc): install line, run line, and a **minimal Cursor MCP JSON snippet** pointing at `python` + this script path so users can wire the server without hunting.
6. **Optional dependency** in `[pyproject.toml](pyproject.toml)`: new extra, e.g.
  `mcp = ["mcp>=1.0"]`  
   and include `pandas` / `pandera` only if you want one-shot install for pandas-backed tools — recommend `**mcp` + document `pip install -e ".[pandas,validation,mcp]"`** in the example docstring since validation tools need the same extras as `[examples/quickstart.py](examples/quickstart.py)`.

## Optional follow-ups (out of scope unless you want them)

- **Smoke test**: `tests/test_mcp_example_import.py` that imports the module and asserts the registry length is 15 (no subprocess).
- **Docs fix**: one small edit to `[docs/user_guide/agentic_ai.rst](docs/user_guide/agentic_ai.rst)` linking to the new example and correcting the `ValidateRequest` sample to match real fields.

## Architecture (high level)

```mermaid
flowchart LR
  Agent[MCP client]
  FastMCP[FastMCP stdio]
  Registry[tool registry]
  API[data_prep_sdk.api handlers]
  Agent --> FastMCP
  FastMCP --> Registry
  Registry --> API
  API --> PydanticResp[Response model_dump JSON]
  PydanticResp --> FastMCP
```



## Files to touch


| File                                                                   | Action                                                                                                                        |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `[examples/mcp_data_prep_server.py](examples/mcp_data_prep_server.py)` | **Create** — server + registry                                                                                                |
| `[pyproject.toml](pyproject.toml)`                                     | **Add** `[project.optional-dependencies]` entry `mcp = ["mcp>=1.0"]` (pin lower bound only; align with SDK when implementing) |


No new markdown files per your repo rules unless you explicitly want the docs follow-up.