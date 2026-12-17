"""Manual end-to-end check of the Airflow MCP server (Phase 3).

Launches `python -m mcp_server_airflow` as a subprocess and talks to it over
stdio — exactly how the agent (Phase 4) or Claude Desktop would. Then it walks
the same path a human SRE would: find a failed run -> failed task -> logs ->
DAG source -> (dry-run) retry.

Requires the Airflow docker-compose stack to be running with at least one
failed DAG run.

    python scripts/try_mcp_server.py

Nothing in Airflow is changed: the retry tool is called with dry_run=True.
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

from mcp import Client, StdioServerParameters

REPO_ROOT = Path(__file__).resolve().parents[1]


def show(title: str, result) -> dict | list | None:
    """Pretty-print a tool result and return its structured data."""
    print(f"\n=== {title} ===")
    if result.is_error:
        print("TOOL ERROR:", result.content[0].text)
        return None
    # Lists come back wrapped as {"result": [...]}; dicts come back as-is.
    data = result.structured_content.get("result", result.structured_content)
    text = json.dumps(data, indent=2)
    print(text if len(text) < 3000 else text[:3000] + "\n... (truncated for display)")
    return data


async def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles default to cp1252
    server = StdioServerParameters(
        command=sys.executable,  # the same Python/venv running this script
        args=["-m", "mcp_server_airflow"],
        cwd=str(REPO_ROOT),
    )
    async with Client(server) as client:
        # 1. Discovery: what tools does the server offer?
        tools = await client.list_tools()
        print("Tools exposed by the server:")
        for t in tools.tools:
            ro = t.annotations.read_only_hint if t.annotations else None
            print(f"  - {t.name:<22} {'read-only' if ro else 'WRITES'}")

        # 2. Find failed runs.
        runs = show("list_dag_runs(state='failed', limit=5)",
                    await client.call_tool("list_dag_runs", {"state": "failed", "limit": 5}))
        if not runs:
            print("\nNo failed runs found - trigger regional_revenue_report or partner_file_ingestion in the Airflow UI first.")
            return
        run = runs[0]
        dag_id, run_id = run["dag_id"], run["dag_run_id"]

        # 3. Which task failed?
        failed = show(f"get_failed_tasks({dag_id})",
                      await client.call_tool("get_failed_tasks", {"dag_id": dag_id, "dag_run_id": run_id}))
        if not failed or not failed["failed_tasks"]:
            return
        task_id = failed["failed_tasks"][0]["task_id"]

        # 4. The log tail - the root cause should be visible here.
        logs = await client.call_tool(
            "get_task_logs",
            {"dag_id": dag_id, "dag_run_id": run_id, "task_id": task_id, "tail_lines": 15},
        )
        data = show(f"get_task_logs({task_id}, tail_lines=15) - metadata", logs)
        if data:
            print("\n--- log tail ---\n" + data["log_tail"])

        # 5. DAG source (first lines only, for display).
        src = await client.call_tool("get_dag_source", {"dag_id": dag_id})
        if not src.is_error:
            print(f"\n=== get_dag_source({dag_id}) - first 8 lines ===")
            print("\n".join(src.structured_content["source"].splitlines()[:8]))

        # 6. Retry, as a dry run only.
        show(f"clear_and_retry_task({task_id}, dry_run=True)",
             await client.call_tool("clear_and_retry_task",
                                    {"dag_id": dag_id, "dag_run_id": run_id,
                                     "task_id": task_id, "dry_run": True}))

        # 7. Error handling: a DAG that doesn't exist should give a readable error.
        show("get_dag_source('does_not_exist') - expected to fail",
             await client.call_tool("get_dag_source", {"dag_id": "does_not_exist"}))


if __name__ == "__main__":
    asyncio.run(main())
