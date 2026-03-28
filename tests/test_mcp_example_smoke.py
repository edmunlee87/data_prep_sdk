"""Smoke tests for the MCP example server (registry + import)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path


def _load_mcp_example_module():
    repo = Path(__file__).resolve().parents[1]
    examples_dir = repo / "examples"
    path = examples_dir / "mcp_data_prep_server.py"
    spec = importlib.util.spec_from_file_location("mcp_data_prep_server", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["mcp_data_prep_server"] = mod
    spec.loader.exec_module(mod)
    return mod


def test_mcp_example_tool_registry_count() -> None:
    mod = _load_mcp_example_module()
    assert len(mod.TOOL_REGISTRY) == 15


def test_mcp_example_tool_presentation_matches_registry() -> None:
    mod = _load_mcp_example_module()
    reg = {entry[0] for entry in mod.TOOL_REGISTRY}
    pres = set(mod.TOOL_PRESENTATION.keys())
    assert reg == pres
    assert len(mod.TOOL_PRESENTATION) == 15


def test_mcp_example_create_server_registers_tools() -> None:
    mod = _load_mcp_example_module()
    mcp = mod.create_server()
    names = {t.name for t in mcp._tool_manager.list_tools()}
    assert names == {entry[0] for entry in mod.TOOL_REGISTRY}
