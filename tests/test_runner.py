"""One monitoring pass: which runs get diagnosed, and what stops the pass."""
import json
from contextlib import asynccontextmanager

import anthropic
import pytest

from agent.history import History
from agent.investigator import Investigation, InvestigationError
from agent.mcp_bridge import ToolOutcome
from agent.runner import MonitorError, run_once
from tests.conftest import FakeTools

pytestmark = pytest.mark.anyio


def run(dag, run_id, state="failed"):
    return {"dag_id": dag, "dag_run_id": run_id, "state": state}


@pytest.fixture
def history(settings):
    return History(settings.db_path)


@pytest.fixture
def world(monkeypatch, make_diagnosis):
    """Fake the MCP connection and investigate(). `errors` maps dag_id -> exception."""
    def setup(runs, errors=None, listing_error=None):
        listing = ToolOutcome(listing_error or json.dumps(runs), bool(listing_error))
        tools = FakeTools(list_dag_runs=listing)
        investigated = []

        @asynccontextmanager
        async def connect():
            yield tools

        async def investigate(claude, tools, settings, dag_id, run_id, on_tool_call=None):
            investigated.append((dag_id, run_id))
            if errors and dag_id in errors:
                raise errors[dag_id]
            return Investigation(make_diagnosis())

        monkeypatch.setattr("agent.runner.mcp_bridge.connect", connect)
        monkeypatch.setattr("agent.runner.investigate", investigate)
        return tools, investigated
    return setup


async def go(settings, history=None, **kw):
    return await run_once(settings, history, on_event=lambda _: None, **kw)


async def test_only_each_dags_latest_run_matters(settings, world):
    _, investigated = world([
        run("recovered", "2", "success"), run("broken", "2"),
        run("recovered", "1"), run("broken", "1"), run("busy", "1", "running"),
    ])
    await go(settings)
    assert investigated == [("broken", "2")]


async def test_second_pass_skips_diagnosed_runs_unless_forced(settings, history, world):
    _, investigated = world([run("a", "1")])
    reports = await go(settings, history)
    assert history.get(reports[0].history_id).dag_id == "a"
    assert await go(settings, history) == []
    assert len(await go(settings, history, force=True)) == 1
    assert len(investigated) == 2


async def test_max_runs_caps_the_number_of_diagnoses(settings, world):
    _, investigated = world([run(d, "1") for d in "abc"])
    await go(settings, max_runs=2)
    assert [d for d, _ in investigated] == ["a", "b"]


async def test_dag_filter_is_passed_to_airflow(settings, world):
    tools, _ = world([])
    assert await go(settings, dag_id="a") == []
    assert tools.calls == [("list_dag_runs", {"limit": 100, "dag_id": "a"})]


async def test_one_bad_run_does_not_stop_the_others(settings, history, world):
    world([run("a", "1"), run("b", "1")], errors={"a": InvestigationError("gave up")})
    bad, good = await go(settings, history)
    assert (bad.error, good.error) == ("gave up", None)
    assert not history.already_diagnosed("a", "1")
    assert history.already_diagnosed("b", "1")


async def test_unreachable_airflow_stops_the_pass(settings, world):
    world([], listing_error="Could not reach Airflow")
    with pytest.raises(MonitorError, match="Could not reach Airflow"):
        await go(settings)


async def test_rejected_api_key_stops_at_the_first_run(settings, world):
    # Skip the SDK constructor: it needs a real HTTP response object.
    bad_key = anthropic.AuthenticationError.__new__(anthropic.AuthenticationError)
    _, investigated = world([run("a", "1"), run("b", "1")], errors={"a": bad_key})
    with pytest.raises(MonitorError, match="ANTHROPIC_API_KEY"):
        await go(settings)
    assert len(investigated) == 1
