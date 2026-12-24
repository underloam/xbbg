<!-- markdownlint-disable MD033 MD041 -->
<div align="center">

<a href="https://xbbg.org/python/guides/langgraph">
  <img src="https://raw.githubusercontent.com/underloam/xbbg/main/.github/assets/readme-hero-flat.svg" alt="xbbg banner" width="100%">
</a>

[![LangGraph](https://xbbg.org/badges/xbbg/langgraph-py.svg)](https://xbbg.org/python/guides/langgraph)
[![CI](https://xbbg.org/badges/xbbg/ci.svg)](https://github.com/underloam/xbbg/actions/workflows/ci-rust.yml)
[![Documentation](https://xbbg.org/badges/xbbg/docs.svg)](https://xbbg.org/python/guides/langgraph)
[![Discord](https://xbbg.org/badges/xbbg/discord.svg)](https://discord.gg/P34uMwgCjC)

**Links:** [LangGraph guide](https://xbbg.org/python/guides/langgraph) · [Python docs](https://xbbg.org/python/) · [`xbbg` on PyPI](https://pypi.org/project/xbbg/) · [GitHub](https://github.com/underloam/xbbg) · [Changelog](https://github.com/underloam/xbbg/blob/main/CHANGELOG.md)

</div>

---

# xbbg-langgraph

LangChain and LangGraph tools for Bloomberg data, backed by Python [`xbbg`](https://pypi.org/project/xbbg/) and imported as `xbbg_langgraph`. It gives agents bounded Bloomberg request tools, finite live-data snapshots, native extension helpers, and model guidance; it is not a chat app or MCP server.

> **Important:** `xbbg-langgraph` is an independent open-source project. It is not affiliated with, endorsed by, sponsored by, or approved by Bloomberg Finance L.P. or its affiliates. It does not provide Bloomberg access, credentials, entitlements, data rights, or SDK licenses; use your own under your Bloomberg agreements and policies.

## Why xbbg-langgraph?

- **Ordinary LangChain tools.** Every tool is a `StructuredTool` with `response_format="content_and_artifact"` supporting `.invoke()` and `.ainvoke()`, so it works with `create_agent`, LangGraph's `ToolNode`, and any LangChain-compatible workflow.
- **Bounded by default.** Immutable `BloombergToolsOptions` cap securities, fields, rows, bytes, and wait times, and return a short model-facing preview (`content`) alongside a separately bounded application `artifact`.
- **No open-ended streams.** Live data comes from snapshot tools that stop after a fixed number of updates or a timeout and always unsubscribe.
- **Guidance for the model.** `BLOOMBERG_TOOL_INSTRUCTIONS` (and `get_bloomberg_tool_instructions(...)`) instructs the model to ask before guessing tickers or fields, look up unknown fields first, and report empty or truncated results honestly.
- **Same tool surface as `@xbbg/langgraph`.** Tool names, defaults, and result-policy contracts match [`js-xbbg-langgraph`](../js-xbbg-langgraph/README.md), while Python arguments and factories use `snake_case`.

## Install

`xbbg-langgraph` is currently installed from a checkout of this repository (it is not yet published to PyPI):

```bash
git clone --depth 1 --branch v1.9.0 https://github.com/underloam/xbbg.git
pip install ./xbbg/py-xbbg-langgraph

# For create_agent examples
pip install langchain langchain-openai

# For custom LangGraph StateGraph / ToolNode workflows
pip install "langgraph>=1.2,<2"
```

Requires Python `3.11` or later (tested through `3.15`), `xbbg>=1.6.0,<2`, `langchain-core>=1.4.0,<2`, and `pydantic>=2.10,<3`. Live Bloomberg calls also require authorized Bloomberg access (Terminal/DAPI, B-PIPE, SAPI, or ZFP) and Bloomberg's SDK runtime library; constructing tools and inspecting their schemas does not start a session.

## Quickstart

```python
from langchain.agents import create_agent
from langchain_openai import ChatOpenAI
from xbbg_langgraph import BLOOMBERG_TOOL_INSTRUCTIONS, create_all_bloomberg_tools

tools = create_all_bloomberg_tools(
    max_securities=10,
    max_fields=25,
    max_rows=500,  # application artifact
    max_content_rows=50,  # model-facing preview
    disabled_tools={"xbbg_bql", "xbbg_bsrch"},
)

agent = create_agent(
    model=ChatOpenAI(model="gpt-4.1"),
    tools=tools,
    system_prompt=BLOOMBERG_TOOL_INSTRUCTIONS,
)

result = agent.invoke({"messages": [{"role": "user", "content": "Get PX_LAST for IBM US Equity."}]})
```

For a custom LangGraph graph, bind the tools to your model and route tool calls through `ToolNode`:

```python
from langchain_core.messages import SystemMessage
from langchain_openai import ChatOpenAI
from langgraph.graph import START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition
from xbbg_langgraph import BLOOMBERG_TOOL_INSTRUCTIONS, create_bloomberg_tools

tools = create_bloomberg_tools(max_securities=5, max_fields=5)
model = ChatOpenAI(model="gpt-4.1").bind_tools(tools)


def call_model(state: MessagesState) -> dict:
    response = model.invoke([SystemMessage(BLOOMBERG_TOOL_INSTRUCTIONS), *state["messages"]])
    return {"messages": [response]}


builder = StateGraph(MessagesState)
builder.add_node("model", call_model)
builder.add_node("tools", ToolNode(tools))
builder.add_edge(START, "model")
builder.add_conditional_edges("model", tools_condition)
builder.add_edge("tools", "model")
graph = builder.compile()
```

## Tools

`create_bloomberg_tools()` returns the 24 Bloomberg tools, `create_bloomberg_ext_tools()` the 11 helpers, and `create_all_bloomberg_tools()` all 35. Remove any with `disabled_tools`, or build a single tool with its factory such as `create_bdp_tool()` or `create_ext_chart_spec_tool()`.

| Group | Tools |
| --- | --- |
| Requests | `xbbg_bdp`, `xbbg_bdh`, `xbbg_bds`, `xbbg_bdib`, `xbbg_bdtick`, `xbbg_bql`, `xbbg_bsrch`, `xbbg_bqr`, `xbbg_bflds`, `xbbg_beqs`, `xbbg_check_entitlements`, `xbbg_delay_status` |
| Recipes | `xbbg_yas`, `xbbg_preferreds`, `xbbg_corporate_bonds`, `xbbg_index_members`, `xbbg_resolve_isins`, `xbbg_issuer_isins`, `xbbg_etf_holdings` |
| Auctions | `xbbg_resolve_venues`, `xbbg_auction_snapshot` |
| Live snapshots | `xbbg_stream_snapshot`, `xbbg_mktbar_snapshot`, `xbbg_depth_snapshot` |
| Helpers | `xbbg_ext_ticker`, `xbbg_ext_futures`, `xbbg_ext_cdx`, `xbbg_ext_currency`, `xbbg_ext_bql_builder`, `xbbg_ext_market_session`, `xbbg_ext_yas_overrides`, `xbbg_ext_constants`, `xbbg_ext_columns`, `xbbg_ext_calculate`, `xbbg_ext_chart_spec` |

The helpers compute locally and need neither Bloomberg access nor, with xbbg releases after 1.9, its runtime library, except the `cdx_info`, `cdx_pricing` and `cdx_risk` operations of `xbbg_ext_cdx`. `xbbg_ext_chart_spec` converts rows from a data tool into a Vega-Lite specification that a frontend can render.

## Engine ownership and limits

Without `engine`, tool calls use `xbbg`'s configured global or active scoped engine. Pass an `xbbg.Engine` instance to isolate connections; the adapter never configures, resets, or shuts down an application-owned engine.

```python
import xbbg
from xbbg_langgraph import BloombergToolsOptions, create_bloomberg_tools

with xbbg.Engine(host="localhost", port=8194) as engine:
    options = BloombergToolsOptions(
        engine=engine,
        max_rows=200,
        max_content_rows=20,
        request_timeout=30.0,
    )
    tools = create_bloomberg_tools(options)
```

Defaults include 25 securities and 25 fields per request, 500 artifact rows (`max_result_bytes=1_048_576`), 50 model-facing rows (`max_content_bytes=65_536`), a 60-second `request_timeout`, and 10 updates or 15,000 ms per live snapshot. See the [Python LangChain and LangGraph guide](https://xbbg.org/python/guides/langgraph) for the full option table, result envelope schema, and snapshot behavior.

## Development checks

Install with test extras and run the suite from the repository root:

```bash
pip install -e "./py-xbbg-langgraph[test]"
pytest py-xbbg-langgraph/tests -v
```

Code quality checks include `ruff`, `vulture`, and `import-linter` (configured in `py-xbbg-langgraph/pyproject.toml`). Shared tool names, limit defaults, CDX bundles, result-policy vocabulary, and chart fields are generated from `defs/bloomberg.toml`; regenerate all package-local copies with `python defs/codegen/generate.py` from the repository root.

## License

[Apache-2.0](LICENSE)
