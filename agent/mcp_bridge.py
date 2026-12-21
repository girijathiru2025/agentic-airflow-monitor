"""Connects the agent to the Airflow MCP server.

This is the only file in the agent that knows about MCP. It:
  * launches `python -m mcp_server_airflow` as a subprocess (stdio transport);
  * turns the server's MCP tool list into Claude API tool definitions;
  * executes a tool call and turns the MCP result into a string for Claude.

Note the agent never imports `mcp_server_airflow` directly: it only sees what
the server advertises over the protocol. Swap in any other MCP server that
offers the same tools and the agent works unchanged.
"""
from __future__ import annotations

import json
import os
import sys
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, AsyncIterator

from mcp import Client, StdioServerParameters

from agent.config import REPO_ROOT


@dataclass
class ToolOutcome:
    text: str
    is_error: bool


class AirflowTools:
    """A live connection to the MCP server plus helpers for the agent."""

    def __init__(self, client: Client, tools: list[Any]):
        self._client = client
        self._tools = tools

    def claude_tool_definitions(self, read_only: bool = True) -> list[dict]:
        """MCP tools -> Claude API `tools` param.

        MCP and the Claude API describe tools almost identically (name,
        description, JSON Schema for the input), so the conversion is 1:1.
        With read_only=True we use the server's own `readOnlyHint`
        annotations to hand Claude ONLY the read tools - the write tool
        (clear_and_retry_task) stays with the deterministic policy code.
        """
        defs = []
        for t in self._tools:
            is_read_only = bool(t.annotations and t.annotations.read_only_hint)
            if read_only and not is_read_only:
                continue
            defs.append({"name": t.name, "description": t.description or "", "input_schema": t.input_schema})
        return defs

    async def call(self, name: str, arguments: dict[str, Any]) -> ToolOutcome:
        """Call one MCP tool and flatten its result to text for Claude."""
        result = await self._client.call_tool(name, arguments)
        if result.structured_content is not None:
            data = result.structured_content
            # List-returning tools are wrapped as {"result": [...]} by MCPServer.
            if set(data) == {"result"}:
                data = data["result"]
            text = json.dumps(data, indent=1)
        else:
            text = "\n".join(c.text for c in result.content if getattr(c, "text", None))
        return ToolOutcome(text=text, is_error=bool(result.is_error))


@asynccontextmanager
async def connect() -> AsyncIterator[AirflowTools]:
    """Start the MCP server subprocess and yield a ready-to-use AirflowTools."""
    params = StdioServerParameters(
        command=sys.executable,  # same Python/venv as the agent
        args=["-m", "mcp_server_airflow"],
        cwd=str(REPO_ROOT),
        # The SDK starts the server with a minimal environment (PATH etc.), so
        # forward the Airflow settings explicitly - otherwise an AIRFLOW_* var
        # set in the shell would be silently ignored in favour of .env. Only
        # AIRFLOW_* is passed: the server never needs the Anthropic API key.
        env={k: v for k, v in os.environ.items() if k.startswith("AIRFLOW_")},
    )
    async with Client(params) as client:
        listing = await client.list_tools()
        yield AirflowTools(client, listing.tools)
