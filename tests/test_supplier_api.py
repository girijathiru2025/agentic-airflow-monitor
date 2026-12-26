"""The demo's supplier API: each DAG run fails once, then succeeds on retry."""
import importlib.util
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import httpx
import pytest

SERVER = Path(__file__).resolve().parents[1] / "airflow" / "supplier_api" / "server.py"


@pytest.fixture
def url():
    spec = importlib.util.spec_from_file_location("supplier_api_server", SERVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.Handler.log_message = lambda *args: None
    server = ThreadingHTTPServer(("127.0.0.1", 0), module.Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/v1/prices"
    server.shutdown()
    server.server_close()


def test_each_run_fails_once_then_succeeds(url):
    def status(run_id):
        return httpx.get(url, headers={"X-Request-Id": run_id}, trust_env=False).status_code

    assert [status("run-1"), status("run-1")] == [503, 200]
    assert [status("run-2"), status("run-2")] == [503, 200]
