"""The Airflow MCP server — the *tool / data-access layer*.

Exposes five tools over the Model Context Protocol. Any MCP client (our agent
in Phase 4, Claude Desktop, the MCP Inspector, ...) can discover and call them.

    list_dag_runs         read   recent DAG runs, optionally filtered by DAG / state
    get_failed_tasks      read   which tasks failed in one DAG run
    get_task_logs         read   the log of a failed task (tail, to save tokens)
    get_dag_source        read   the DAG's Python source code
    clear_and_retry_task  WRITE  clear a failed task so Airflow re-runs it

Design notes (the "why" behind the code):

* **No reasoning here.** Tools return facts; deciding *what* is wrong and
  *whether* to retry is the agent's job. That boundary is the core idea of
  the project (see ARCHITECTURE.md).
* **The docstring IS the tool description.** MCPServer sends each function's
  docstring and type hints to the client as the tool's description and JSON
  Schema, so the LLM reads them to decide when/how to call each tool. They're
  written for the model, not just for humans.
* **Return types matter.** `dict[str, Any]` / `list[dict[str, Any]]` (not a
  bare `dict`) make MCPServer publish an output schema and return the data
  as `structured_content`, so clients get JSON, not just a text blob.
* **Tool annotations** (`readOnlyHint`, `destructiveHint`, ...) tell clients
  which tools are safe. Only `clear_and_retry_task` changes anything.
* **Errors become `ToolError`.** In MCP SDK v2, an unexpected exception is
  reported to the model only as a generic "Error executing tool X". Raising
  `ToolError` passes our readable Airflow error message through instead, so
  the agent can react (e.g. "DAG not found" -> try a different dag_id).

Run it:  python -m mcp_server_airflow     (stdio transport, the default)
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Literal

from dotenv import load_dotenv
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from mcp_server_airflow.airflow_client import AirflowAPIError, AirflowClient

# Load the repo-root .env so the server works no matter which directory the
# MCP client launches it from. Real environment variables still win.
load_dotenv(Path(__file__).resolve().parents[1] / ".env")

# httpx logs every request at INFO; keep the server's stderr readable.
logging.getLogger("httpx").setLevel(logging.WARNING)

mcp = MCPServer(
    name="airflow",
    instructions=(
        "Tools for inspecting and retrying Apache Airflow DAG runs. Typical flow: "
        "list_dag_runs(state='failed') -> get_failed_tasks -> get_task_logs -> "
        "optionally get_dag_source. Only clear_and_retry_task changes Airflow state."
    ),
)

# Read-only tools share these hints. openWorldHint=False: they only touch our Airflow.
READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=False)


def _client() -> AirflowClient:
    # Built per call so config changes in .env/env vars apply without restarts.
    return AirflowClient.from_env()


# --------------------------------------------------------------------------- #
# Read-only tools
# --------------------------------------------------------------------------- #
@mcp.tool(annotations=READ_ONLY)
async def list_dag_runs(
    dag_id: str | None = None,
    state: Literal["failed", "success", "running", "queued"] | None = None,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """List recent Airflow DAG runs, newest first.

    Args:
        dag_id: Only runs of this DAG. Omit to list runs across all DAGs.
        state: Only runs in this state, e.g. "failed" to find what needs diagnosing.
        limit: Maximum number of runs to return (1-100).
    """
    try:
        runs = await _client().list_dag_runs(dag_id, state, max(1, min(limit, 100)))
    except AirflowAPIError as exc:
        raise ToolError(str(exc)) from exc
    # Return only the fields a diagnosis needs — less noise, fewer tokens.
    return [
        {
            "dag_id": r["dag_id"],
            "dag_run_id": r["dag_run_id"],
            "state": r["state"],
            "run_type": r.get("run_type"),
            "start_date": r.get("start_date"),
            "end_date": r.get("end_date"),
        }
        for r in runs
    ]


@mcp.tool(annotations=READ_ONLY)
async def get_failed_tasks(dag_id: str, dag_run_id: str) -> dict[str, Any]:
    """Show which tasks failed in one DAG run.

    Returns the tasks that actually failed (these have logs worth reading),
    plus the tasks that never ran because something upstream failed
    ("upstream_failed") — useful for judging the blast radius.

    Args:
        dag_id: The DAG id, e.g. "regional_revenue_report".
        dag_run_id: The run id from list_dag_runs, e.g. "manual__2026-12-16T04:53:11+00:00".
    """
    try:
        tis = await _client().list_task_instances(dag_id, dag_run_id)
    except AirflowAPIError as exc:
        raise ToolError(str(exc)) from exc
    failed = [
        {
            "task_id": ti["task_id"],
            "try_number": ti.get("try_number"),
            "operator": ti.get("operator"),
            "start_date": ti.get("start_date"),
            "end_date": ti.get("end_date"),
            "duration_seconds": ti.get("duration"),
        }
        for ti in tis
        if ti["state"] == "failed"
    ]
    upstream_failed = [ti["task_id"] for ti in tis if ti["state"] == "upstream_failed"]
    return {
        "dag_id": dag_id,
        "dag_run_id": dag_run_id,
        "failed_tasks": failed,
        "upstream_failed_tasks": upstream_failed,
    }


@mcp.tool(annotations=READ_ONLY)
async def get_task_logs(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    try_number: int | None = None,
    tail_lines: int = 150,
) -> dict[str, Any]:
    """Fetch the log of one task attempt — usually where the root cause is.

    Only the last `tail_lines` lines are returned: the exception and traceback
    are at the end, and full Airflow logs are mostly boilerplate that would
    waste the model's context window. Increase tail_lines if the cause isn't visible.

    Args:
        dag_id: The DAG id.
        dag_run_id: The run id from list_dag_runs.
        task_id: The failed task, from get_failed_tasks.
        try_number: Which attempt (1 = first). Omit for the latest attempt.
        tail_lines: How many lines from the end of the log to return (10-2000).
    """
    client = _client()
    try:
        if try_number is None:
            # Look up the task's latest attempt number.
            tis = await client.list_task_instances(dag_id, dag_run_id)
            match = next((ti for ti in tis if ti["task_id"] == task_id), None)
            if match is None:
                raise ToolError(f"Task '{task_id}' not found in run '{dag_run_id}' of DAG '{dag_id}'.")
            try_number = max(1, match.get("try_number") or 1)
        log = await client.get_task_log(dag_id, dag_run_id, task_id, try_number)
    except AirflowAPIError as exc:
        raise ToolError(str(exc)) from exc

    lines = log.splitlines()
    n = max(10, min(tail_lines, 2000))
    return {
        "task_id": task_id,
        "try_number": try_number,
        "total_lines": len(lines),
        "truncated": len(lines) > n,
        "log_tail": "\n".join(lines[-n:]),
    }


@mcp.tool(annotations=READ_ONLY)
async def get_dag_source(dag_id: str) -> dict[str, Any]:
    """Return the Python source code of the file that defines a DAG.

    Use this after reading the logs, to see the exact code (SQL, file paths,
    task wiring) behind a failure and suggest a concrete fix.

    Args:
        dag_id: The DAG id.
    """
    try:
        return await _client().get_dag_source(dag_id)
    except AirflowAPIError as exc:
        raise ToolError(str(exc)) from exc


# --------------------------------------------------------------------------- #
# The one write tool
# --------------------------------------------------------------------------- #
@mcp.tool(
    annotations=ToolAnnotations(
        readOnlyHint=False,  # it changes Airflow state...
        destructiveHint=False,  # ...but deletes nothing: it only re-queues a task
        idempotentHint=True,  # clearing an already-cleared task is harmless
        openWorldHint=False,
    )
)
async def clear_and_retry_task(
    dag_id: str, dag_run_id: str, task_id: str, dry_run: bool = False
) -> dict[str, Any]:
    """Clear a failed task so Airflow re-runs it (and its upstream_failed downstream tasks).

    Only appropriate for TRANSIENT failures (network blip, timeout, a
    dependency that has since arrived). Retrying a deterministic bug — bad
    SQL, schema drift, a code error — will just fail again.
    Only failed tasks are cleared; succeeded tasks are never re-run.

    Args:
        dag_id: The DAG id.
        dag_run_id: The run id.
        task_id: The failed task to retry.
        dry_run: If true, report what WOULD be cleared without changing anything.
    """
    try:
        cleared = await _client().clear_task(dag_id, dag_run_id, task_id, dry_run=dry_run)
    except AirflowAPIError as exc:
        raise ToolError(str(exc)) from exc
    if not cleared:
        # Airflow answers 200 even when nothing matched, e.g. a wrong task_id.
        raise ToolError(f"Nothing to retry: no failed task '{task_id}' in run '{dag_run_id}' of DAG '{dag_id}'.")
    return {
        "dry_run": dry_run,
        "cleared_tasks": [ti.get("task_id") for ti in cleared],
        "message": (
            "Dry run only - nothing was changed."
            if dry_run
            else "Tasks cleared; the Airflow scheduler will re-run them shortly."
        ),
    }


def main() -> None:
    """Entry point: serve over stdio (the client launches us as a subprocess)."""
    mcp.run()  # transport="stdio" by default


if __name__ == "__main__":
    main()
