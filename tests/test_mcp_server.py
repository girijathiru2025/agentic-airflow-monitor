"""MCP tools, called over the real protocol through an in-memory client.

Going through AirflowTools also covers agent/mcp_bridge.py.
"""
import json
from contextlib import asynccontextmanager

import httpx
import pytest
from mcp import Client

from agent.mcp_bridge import AirflowTools
from mcp_server_airflow.server import mcp

pytestmark = pytest.mark.anyio

TASKS = {"task_instances": [
    {"task_id": "extract", "state": "success", "try_number": 1},
    {"task_id": "load", "state": "failed", "try_number": 2, "duration": 1.5},
    {"task_id": "report", "state": "upstream_failed", "try_number": 0},
]}


@asynccontextmanager
async def connected():
    async with Client(mcp) as client:
        yield AirflowTools(client, (await client.list_tools()).tools)


async def call(name, **args):
    async with connected() as tools:
        return await tools.call(name, args)


def tasks_and_log(log):
    def handler(request):
        if "/logs/" in request.url.path:
            return httpx.Response(200, text=log)
        return httpx.Response(200, json=TASKS)
    return handler


async def test_claude_is_only_offered_read_only_tools():
    async with connected() as tools:
        read = {t["name"] for t in tools.claude_tool_definitions()}
        everything = {t["name"] for t in tools.claude_tool_definitions(read_only=False)}
    assert read == {"list_dag_runs", "get_failed_tasks", "get_task_logs", "get_dag_source"}
    assert everything - read == {"clear_and_retry_task"}


async def test_tool_definitions_carry_description_and_schema():
    async with connected() as tools:
        logs = next(t for t in tools.claude_tool_definitions() if t["name"] == "get_task_logs")
    assert "root cause" in logs["description"]
    assert set(logs["input_schema"]["required"]) == {"dag_id", "dag_run_id", "task_id"}


@pytest.mark.parametrize("asked, sent", [(0, "1"), (50, "50"), (999, "100")])
async def test_list_dag_runs_trims_fields_and_clamps_limit(airflow_http, asked, sent):
    run = {"dag_id": "a", "dag_run_id": "r", "state": "failed", "conf": {"noise": 1}}
    requests = airflow_http(lambda r: httpx.Response(200, json={"dag_runs": [run]}))
    outcome = await call("list_dag_runs", limit=asked)
    rows = json.loads(outcome.text)  # a plain list: the {"result": ...} wrapper is removed
    assert rows[0]["dag_run_id"] == "r"
    assert "conf" not in rows[0]
    assert requests[0].url.params["limit"] == sent


async def test_get_failed_tasks_separates_failed_from_upstream_failed(airflow_http):
    airflow_http(lambda r: httpx.Response(200, json=TASKS))
    data = json.loads((await call("get_failed_tasks", dag_id="d", dag_run_id="r")).text)
    assert [t["task_id"] for t in data["failed_tasks"]] == ["load"]
    assert data["upstream_failed_tasks"] == ["report"]


async def test_logs_default_to_latest_attempt_and_keep_the_tail(airflow_http):
    requests = airflow_http(tasks_and_log("\n".join(f"line {i}" for i in range(200))))
    data = json.loads((await call(
        "get_task_logs", dag_id="d", dag_run_id="r", task_id="load", tail_lines=20)).text)
    assert requests[-1].url.path.endswith("/load/logs/2")
    assert (data["try_number"], data["total_lines"], data["truncated"]) == (2, 200, True)
    assert data["log_tail"].splitlines() == [f"line {i}" for i in range(180, 200)]


async def test_logs_explicit_attempt_skips_the_lookup(airflow_http):
    requests = airflow_http(tasks_and_log("short"))
    data = json.loads((await call(
        "get_task_logs", dag_id="d", dag_run_id="r", task_id="load", try_number=1)).text)
    assert len(requests) == 1
    assert data["truncated"] is False


async def test_logs_for_unknown_task_is_a_readable_error(airflow_http):
    airflow_http(tasks_and_log(""))
    outcome = await call("get_task_logs", dag_id="d", dag_run_id="r", task_id="nope")
    assert outcome.is_error
    assert "Task 'nope' not found" in outcome.text


async def test_airflow_errors_reach_the_agent_as_text(airflow_http):
    airflow_http(lambda r: httpx.Response(404, json={"detail": "DAG missing"}))
    outcome = await call("get_dag_source", dag_id="x")
    assert outcome.is_error
    assert "DAG missing" in outcome.text


@pytest.mark.parametrize("dry_run, message", [(True, "nothing was changed"), (False, "re-run")])
async def test_clear_and_retry_reports_what_it_did(airflow_http, dry_run, message):
    requests = airflow_http(lambda r: httpx.Response(200, json={"task_instances": [{"task_id": "load"}]}))
    data = json.loads((await call(
        "clear_and_retry_task", dag_id="d", dag_run_id="r", task_id="load", dry_run=dry_run)).text)
    assert json.loads(requests[0].content)["dry_run"] is dry_run
    assert data["cleared_tasks"] == ["load"]
    assert message in data["message"]


async def test_retry_that_clears_nothing_is_an_error(airflow_http):
    airflow_http(lambda r: httpx.Response(200, json={"task_instances": []}))
    outcome = await call("clear_and_retry_task", dag_id="d", dag_run_id="r", task_id="typo")
    assert outcome.is_error
    assert "Nothing to retry: no failed task 'typo'" in outcome.text
