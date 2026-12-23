"""Eval cases: failed DAG runs with known answers, replayed without Airflow.

Each folder in evals/cases/ is one failure:

    case.json   the DAG run, its task states, and the expected diagnosis
    task.log    the failed task's log
    dag.py      the DAG's source

"origin" in case.json says where it came from: "recorded" cases were captured
from the local Airflow; "handwritten" ones reuse the real log format with a
made-up failure.
"""
from __future__ import annotations

import json
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import AsyncIterator

from mcp import Client

from agent.mcp_bridge import AirflowTools
from mcp_server_airflow import server
from mcp_server_airflow.airflow_client import AirflowAPIError

CASES_DIR = Path(__file__).parent / "cases"


@dataclass(frozen=True)
class Expected:
    failed_task_id: str
    categories: list[str]  # any of these is correct
    retry_safe: bool
    # Facts the root cause must state. Every group needs at least one match.
    root_cause_mentions: list[list[str]]


@dataclass(frozen=True)
class Case:
    name: str
    origin: str
    run: dict
    earlier_runs: list[dict]
    task_instances: list[dict]
    expected: Expected
    log: str
    source: str

    @property
    def dag_id(self) -> str:
        return self.run["dag_id"]

    @property
    def dag_run_id(self) -> str:
        return self.run["dag_run_id"]


def load_cases(directory: Path = CASES_DIR) -> list[Case]:
    cases = []
    for path in sorted(directory.glob("*/case.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        cases.append(Case(
            name=path.parent.name,
            origin=data["origin"],
            run=data["run"],
            earlier_runs=data["earlier_runs"],
            task_instances=data["task_instances"],
            expected=Expected(**data["expected"]),
            log=(path.parent / "task.log").read_text(encoding="utf-8"),
            source=(path.parent / "dag.py").read_text(encoding="utf-8"),
        ))
    return cases


class RecordedAirflow:
    """Answers the same calls as AirflowClient, from the case files."""

    def __init__(self, cases: list[Case]):
        self._cases = {c.dag_id: c for c in cases}

    def _case(self, dag_id: str, dag_run_id: str | None = None) -> Case:
        case = self._cases.get(dag_id)
        if case is None:
            raise AirflowAPIError(f"HTTP 404: DAG '{dag_id}' not found")
        if dag_run_id not in (None, case.dag_run_id):
            raise AirflowAPIError(f"HTTP 404: no details recorded for DAG run '{dag_run_id}'")
        return case

    async def list_dag_runs(self, dag_id=None, state=None, limit=10) -> list[dict]:
        cases = [self._case(dag_id)] if dag_id else self._cases.values()
        runs = [r for c in cases for r in (c.run, *c.earlier_runs) if state in (None, r["state"])]
        return sorted(runs, key=lambda r: r["start_date"], reverse=True)[:limit]

    async def list_task_instances(self, dag_id, dag_run_id) -> list[dict]:
        return self._case(dag_id, dag_run_id).task_instances

    async def get_task_log(self, dag_id, dag_run_id, task_id, try_number) -> str:
        case = self._case(dag_id, dag_run_id)
        if (task_id, try_number) != (case.expected.failed_task_id, 1):
            raise AirflowAPIError(f"HTTP 404: no log for task '{task_id}' try {try_number}")
        return case.log

    async def get_dag_source(self, dag_id) -> dict:
        return {"dag_id": dag_id, "fileloc": f"/opt/airflow/dags/{dag_id}.py", "source": self._case(dag_id).source}

    async def clear_task(self, *args, **kwargs):
        raise AssertionError("an eval must never retry a task")


@asynccontextmanager
async def replay(cases: list[Case]) -> AsyncIterator[AirflowTools]:
    """The real MCP server (in-memory), with recordings in place of Airflow.

    Claude therefore sees exactly the tool definitions and result formats it
    sees in production.
    """
    recorded, original = RecordedAirflow(cases), server._client
    server._client = lambda: recorded
    try:
        async with Client(server.mcp) as client:
            yield AirflowTools(client, (await client.list_tools()).tools)
    finally:
        server._client = original
