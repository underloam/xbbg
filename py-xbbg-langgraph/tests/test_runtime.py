"""Observable LangChain invocation boundaries independent of a Bloomberg session."""

from __future__ import annotations

import asyncio
from contextvars import ContextVar
import os
import subprocess
import sys
import textwrap

from pydantic import Field
import pytest

from xbbg_langgraph import BloombergToolsOptions, create_bdp_tool
from xbbg_langgraph._runtime import ToolInput, make_tool


class Input(ToolInput):
    value: int = Field(gt=0)


@pytest.mark.asyncio
async def test_timeout_restores_engine_scope_and_finishes_handler_cleanup():
    active = ContextVar("active", default="application")
    cleaned = asyncio.Event()

    class ScopedEngine:
        def __enter__(self):
            self.token = active.set("tool")
            return self

        def __exit__(self, *_args):
            active.reset(self.token)

    async def blocked(_input):
        assert active.get() == "tool"
        try:
            await asyncio.Event().wait()
        finally:
            cleaned.set()

    tool = make_tool(
        "xbbg_bdp",
        "A bounded request",
        Input,
        blocked,
        BloombergToolsOptions(engine=ScopedEngine(), request_timeout=0.01),
    )
    with pytest.raises(asyncio.TimeoutError):
        await tool.ainvoke({"value": 1})
    assert cleaned.is_set()
    assert active.get() == "application"


def test_helper_tools_run_without_a_bloomberg_runtime():
    """Only tools that request data may need Bloomberg's library; the rest compute locally."""
    pytest.importorskip("xbbg._native", reason="xbbg 1.9 and earlier load the runtime with the native module")
    script = textwrap.dedent(
        """
        from xbbg import _sdk

        from xbbg_langgraph import create_all_bloomberg_tools


        def no_runtime(core):
            raise ImportError("no Bloomberg runtime", name="xbbg._core")


        _sdk.load_runtime = no_runtime
        tools = {tool.name: tool for tool in create_all_bloomberg_tools()}


        def data(name, **arguments):
            return tools[name].invoke({"type": "tool_call", "id": "1", "name": name, "args": arguments}).artifact["data"]


        assert data("xbbg_ext_ticker", operation="parse_ticker", ticker="ES1 Index")["prefix"] == "ES"
        query = data("xbbg_ext_bql_builder", operation="build_preferreds_query", equity_ticker="TEST US Equity")
        assert "TEST US Equity" in query
        assert data("xbbg_ext_constants", operation="get_month_name", code="H")

        try:
            data("xbbg_bdp", securities=["TEST US Equity"], fields=["PX_LAST"])
        except ImportError as exc:
            assert str(exc) == "no Bloomberg runtime"
        else:
            raise SystemExit("a data request ran without a Bloomberg runtime")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(path for path in sys.path if path)},
        timeout=180,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.asyncio
async def test_sync_invocation_inside_loop_does_not_start_a_request():
    # No Bloomberg import or connection is needed to reject the wrong entry point.
    with pytest.raises(RuntimeError, match="ainvoke"):
        create_bdp_tool().invoke({"securities": ["IBM US Equity"], "fields": ["PX_LAST"]})
