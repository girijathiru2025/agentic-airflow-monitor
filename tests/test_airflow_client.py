"""The Airflow REST client, against a mocked HTTP transport."""
import json

import httpx
import pytest

from mcp_server_airflow.airflow_client import AirflowAPIError, AirflowClient

pytestmark = pytest.mark.anyio


@pytest.fixture
def client():
    return AirflowClient("http://airflow.test/api/v1", "user", "pass")


async def test_list_runs_across_all_dags(client, airflow_http):
    requests = airflow_http(lambda r: httpx.Response(200, json={"dag_runs": [{"dag_id": "a"}]}))
    assert await client.list_dag_runs(state="failed", limit=5) == [{"dag_id": "a"}]
    url = requests[0].url
    assert url.path == "/api/v1/dags/~/dagRuns"
    assert dict(url.params) == {"order_by": "-start_date", "limit": "5", "state": "failed"}
    assert requests[0].headers["authorization"].startswith("Basic ")


async def test_run_id_is_percent_encoded(client, airflow_http):
    requests = airflow_http(lambda r: httpx.Response(200, json={"task_instances": []}))
    await client.list_task_instances("dag", "manual__2026-12-16T04:53:11+00:00")
    assert b"manual__2026-12-16T04%3A53%3A11%2B00%3A00" in requests[0].url.raw_path


async def test_dag_source_uses_file_token(client, airflow_http):
    def handler(request):
        if "/dagSources/" in request.url.path:
            return httpx.Response(200, text="print('hi')")
        return httpx.Response(200, json={"file_token": "TOKEN", "fileloc": "/dags/a.py"})
    requests = airflow_http(handler)
    assert await client.get_dag_source("a") == {"dag_id": "a", "fileloc": "/dags/a.py", "source": "print('hi')"}
    assert requests[1].url.path.endswith("/dagSources/TOKEN")


async def test_clear_task_sends_the_safety_flags(client, airflow_http):
    requests = airflow_http(lambda r: httpx.Response(200, json={"task_instances": []}))
    await client.clear_task("dag", "run", "load")
    assert requests[0].method == "POST"
    assert json.loads(requests[0].content) == {
        "dry_run": False, "dag_run_id": "run", "task_ids": ["load"],
        "only_failed": True, "include_downstream": True, "reset_dag_runs": True,
    }


@pytest.mark.parametrize("response, expected", [
    (httpx.Response(404, json={"title": "Not Found", "detail": "DAG missing"}), "HTTP 404: DAG missing"),
    (httpx.Response(401, json={"title": "Unauthorized"}), "HTTP 401: Unauthorized"),
    (httpx.Response(502, text="bad gateway"), "HTTP 502: bad gateway"),
])
async def test_http_errors_are_readable(client, airflow_http, response, expected):
    airflow_http(lambda r: response)
    with pytest.raises(AirflowAPIError, match=expected):
        await client.list_dag_runs()


async def test_unreachable_airflow_gives_a_hint(client, airflow_http):
    def refuse(request):
        raise httpx.ConnectError("refused")
    airflow_http(refuse)
    with pytest.raises(AirflowAPIError, match="Could not reach Airflow.*docker-compose"):
        await client.list_dag_runs()
