"""Shared fixtures. Only the outer edges are faked: Airflow's HTTP API and Claude.

Everything in between (MCP protocol, agent loop, policy, SQLite) runs for real,
so the suite needs no Docker, no API key, and makes no network calls.
"""
from __future__ import annotations

import copy
from types import SimpleNamespace

import httpx
import pytest

from agent.config import Settings
from agent.mcp_bridge import ToolOutcome
from agent.models import Diagnosis


@pytest.fixture
def anyio_backend():
    return "asyncio"  # async tests use anyio's pytest plugin (installed with mcp)


@pytest.fixture(autouse=True)
def isolated_env(monkeypatch, tmp_path):
    """Never touch the developer's real .env values, database, or issues folder."""
    monkeypatch.setenv("AIRFLOW_API_URL", "http://airflow.test/api/v1")
    monkeypatch.setenv("AIRFLOW_USERNAME", "user")
    monkeypatch.setenv("AIRFLOW_PASSWORD", "pass")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
    monkeypatch.setenv("DIAGNOSES_DB", str(tmp_path / "test.db"))
    monkeypatch.setenv("ISSUES_DIR", str(tmp_path / "issues"))
    monkeypatch.delenv("AUTO_REMEDIATE", raising=False)


@pytest.fixture
def settings(tmp_path):
    return Settings(
        model="test-model", auto_remediate=False, issues_dir=tmp_path / "issues",
        db_path=tmp_path / "test.db", max_tool_rounds=3,
    )


@pytest.fixture
def make_diagnosis():
    def make(**overrides) -> Diagnosis:
        fields = dict(
            failed_task_id="load", category="code_bug", root_cause="It broke.",
            evidence=["ValueError: boom"], confidence="high", suggested_fix="Fix it.",
            retry_safe=False, retry_rationale="Deterministic.",
        )
        return Diagnosis(**{**fields, **overrides})
    return make


@pytest.fixture
def airflow_http(monkeypatch):
    """Route AirflowClient's HTTP calls to a handler; returns the captured requests."""
    def install(handler) -> list[httpx.Request]:
        requests: list[httpx.Request] = []

        def record(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return handler(request)

        real_client = httpx.AsyncClient
        monkeypatch.setattr(
            "mcp_server_airflow.airflow_client.httpx.AsyncClient",
            lambda **kw: real_client(transport=httpx.MockTransport(record), **kw),
        )
        return requests
    return install


class FakeTools:
    """Stands in for AirflowTools. `outcomes` maps tool name -> ToolOutcome."""

    def __init__(self, **outcomes: ToolOutcome):
        self.outcomes = outcomes
        self.calls: list[tuple[str, dict]] = []

    def claude_tool_definitions(self, read_only: bool = True) -> list[dict]:
        assert read_only, "the investigator must never ask for write tools"
        return [{"name": "get_task_logs", "description": "", "input_schema": {"type": "object"}}]

    async def call(self, name: str, arguments: dict) -> ToolOutcome:
        self.calls.append((name, arguments))
        return self.outcomes[name]


class FakeClaude:
    """Plays back scripted responses (or raises scripted exceptions), in order."""

    def __init__(self, *script):
        self.script = list(script)
        self.requests: list[dict] = []
        self.messages = SimpleNamespace(parse=self._parse)

    async def _parse(self, **kwargs):
        self.requests.append(copy.deepcopy(kwargs))  # the loop mutates `messages`
        step = self.script.pop(0)
        if isinstance(step, Exception):
            raise step
        return step


def tool_use(id: str, name: str, **args):
    return SimpleNamespace(type="tool_use", id=id, name=name, input=args)


def claude_response(*content, stop_reason="end_turn", parsed=None, cached=None):
    usage = SimpleNamespace(
        input_tokens=10, output_tokens=5,
        cache_creation_input_tokens=cached, cache_read_input_tokens=cached,
    )
    return SimpleNamespace(content=list(content), stop_reason=stop_reason, parsed_output=parsed, usage=usage)
