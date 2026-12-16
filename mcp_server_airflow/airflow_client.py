"""Thin async client for the Airflow 2.x stable REST API (/api/v1).

This module is deliberately *MCP-free*: it only knows how to talk HTTP to
Airflow and hand back plain Python dicts/strings. Keeping it separate from
`server.py` means:

  * the Airflow-specific details (URLs, auth, encoding quirks) live in one place;
  * it can be unit-tested with a mocked HTTP transport, no MCP involved;
  * `server.py` stays a short, readable list of tools.

Endpoints used (all documented in the Airflow 2.10 REST API reference):

  GET  /dags/{dag_id}/dagRuns                         -> list DAG runs ("~" = all DAGs)
  GET  /dags/{dag_id}/dagRuns/{run_id}/taskInstances  -> task states for one run
  GET  /dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{try}
  GET  /dags/{dag_id}  then  GET /dagSources/{file_token}  -> DAG source code
  POST /dags/{dag_id}/clearTaskInstances              -> clear (= retry) tasks
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from urllib.parse import quote

import httpx


class AirflowAPIError(Exception):
    """Airflow returned an error (or was unreachable).

    The message is written to be readable by the LLM agent, since the MCP
    server passes it straight through as the tool's error result.
    """


def _seg(value: str) -> str:
    """URL-encode one path segment.

    Airflow run IDs look like `manual__2026-12-16T04:53:11.855119+00:00` —
    the `:` and `+` must be percent-encoded or Airflow can't find the run.
    """
    return quote(value, safe="~")


@dataclass
class AirflowClient:
    base_url: str  # e.g. http://localhost:8080/api/v1
    username: str
    password: str
    timeout_seconds: float = 30.0

    @classmethod
    def from_env(cls) -> "AirflowClient":
        """Build a client from AIRFLOW_* environment variables (see .env.example)."""
        return cls(
            base_url=os.environ.get("AIRFLOW_API_URL", "http://localhost:8080/api/v1"),
            username=os.environ.get("AIRFLOW_USERNAME", "airflow"),
            password=os.environ.get("AIRFLOW_PASSWORD", "airflow"),
        )

    # ------------------------------------------------------------------ #
    # Low-level HTTP helper
    # ------------------------------------------------------------------ #
    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict | None = None,
        json: dict | None = None,
        as_text: bool = False,
    ) -> dict | str:
        """Make one HTTP call and return parsed JSON (or text).

        A fresh `httpx.AsyncClient` per call keeps things simple and stateless;
        the agent makes a handful of calls per run, so connection pooling isn't
        worth the extra lifecycle code here.
        """
        headers = {"Accept": "text/plain" if as_text else "application/json"}
        try:
            async with httpx.AsyncClient(
                base_url=self.base_url,
                auth=(self.username, self.password),
                timeout=self.timeout_seconds,
            ) as http:
                resp = await http.request(method, path, params=params, json=json, headers=headers)
        except httpx.HTTPError as exc:
            raise AirflowAPIError(
                f"Could not reach Airflow at {self.base_url} ({exc.__class__.__name__}). "
                "Is the docker-compose stack running?"
            ) from exc

        if resp.status_code >= 400:
            # Airflow error bodies are JSON like {"title": ..., "detail": ...}.
            try:
                body = resp.json()
                detail = body.get("detail") or body.get("title") or resp.text
            except ValueError:
                detail = resp.text
            raise AirflowAPIError(f"Airflow API {method} {path} -> HTTP {resp.status_code}: {detail}")

        return resp.text if as_text else resp.json()

    # ------------------------------------------------------------------ #
    # Read operations
    # ------------------------------------------------------------------ #
    async def list_dag_runs(
        self, dag_id: str | None = None, state: str | None = None, limit: int = 10
    ) -> list[dict]:
        """Most recent DAG runs, newest first. `dag_id=None` means all DAGs."""
        params: dict = {"order_by": "-start_date", "limit": limit}
        if state:
            params["state"] = state
        data = await self._request("GET", f"/dags/{_seg(dag_id or '~')}/dagRuns", params=params)
        return data["dag_runs"]

    async def list_task_instances(self, dag_id: str, dag_run_id: str) -> list[dict]:
        """All task instances (one per task) for a single DAG run."""
        data = await self._request(
            "GET", f"/dags/{_seg(dag_id)}/dagRuns/{_seg(dag_run_id)}/taskInstances"
        )
        return data["task_instances"]

    async def get_task_log(
        self, dag_id: str, dag_run_id: str, task_id: str, try_number: int
    ) -> str:
        """Full plain-text log for one attempt of one task."""
        path = (
            f"/dags/{_seg(dag_id)}/dagRuns/{_seg(dag_run_id)}"
            f"/taskInstances/{_seg(task_id)}/logs/{try_number}"
        )
        return await self._request("GET", path, params={"full_content": "true"}, as_text=True)

    async def get_dag_source(self, dag_id: str) -> dict:
        """The Python source of the file that defines `dag_id`.

        Airflow doesn't serve source by DAG id directly: the DAG's metadata
        contains a `file_token`, which is then used to fetch the file.
        """
        dag = await self._request("GET", f"/dags/{_seg(dag_id)}")
        source = await self._request("GET", f"/dagSources/{dag['file_token']}", as_text=True)
        return {"dag_id": dag_id, "fileloc": dag.get("fileloc"), "source": source}

    # ------------------------------------------------------------------ #
    # Write operation (the only one that changes Airflow state)
    # ------------------------------------------------------------------ #
    async def clear_task(
        self, dag_id: str, dag_run_id: str, task_id: str, dry_run: bool = False
    ) -> list[dict]:
        """Clear a failed task so the scheduler re-runs it (Airflow's "retry").

        Safety choices:
          * `only_failed=True`  — never re-runs tasks that already succeeded;
          * `include_downstream=True` — tasks that were skipped as
            `upstream_failed` get re-run too, otherwise the DAG run would stay
            stuck after the retried task passes;
          * `reset_dag_runs=True` — flips the DAG run from `failed` back to
            `running` so the scheduler picks it up again.
        Returns the task instances that were (or, with dry_run, would be) cleared.
        """
        body = {
            "dry_run": dry_run,
            "dag_run_id": dag_run_id,
            "task_ids": [task_id],
            "only_failed": True,
            "include_downstream": True,
            "reset_dag_runs": True,
        }
        data = await self._request("POST", f"/dags/{_seg(dag_id)}/clearTaskInstances", json=body)
        return data.get("task_instances", [])
