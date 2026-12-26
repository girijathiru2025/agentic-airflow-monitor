"""The agentic loop, driven by a scripted Claude."""
import anthropic
import httpx2
import pytest

from agent.investigator import InvestigationError, investigate
from agent.mcp_bridge import ToolOutcome
from tests.conftest import FakeClaude, FakeTools, claude_response, tool_use

pytestmark = pytest.mark.anyio


async def test_runs_tools_then_returns_the_diagnosis(settings, make_diagnosis):
    diagnosis = make_diagnosis()
    first_turn = [
        tool_use("t1", "get_failed_tasks", dag_id="d", dag_run_id="r"),
        tool_use("t2", "get_task_logs", dag_id="d", dag_run_id="r", task_id="load"),
    ]
    claude = FakeClaude(
        claude_response(*first_turn, stop_reason="tool_use", cached=100),
        claude_response(parsed=diagnosis),
    )
    tools = FakeTools(
        get_failed_tasks=ToolOutcome("load failed", False), get_task_logs=ToolOutcome("boom", False))
    progress = []

    inv = await investigate(claude, tools, settings, "d", "r", on_tool_call=progress.append)

    assert inv.diagnosis is diagnosis
    assert inv.tool_calls == progress == ["get_failed_tasks()", "get_task_logs(task_id='load')"]
    # cached input tokens count too: (10 + 100 + 100) + 10
    assert (inv.input_tokens, inv.output_tokens) == (220, 10)

    # Second request = question, Claude's full turn, then ALL results in one message.
    user, assistant, results = claude.requests[1]["messages"]
    assert "dag_id: d" in user["content"]
    assert assistant == {"role": "assistant", "content": first_turn}
    assert [(r["tool_use_id"], r["content"]) for r in results["content"]] == [
        ("t1", "load failed"), ("t2", "boom")]


async def test_tool_errors_are_passed_back_and_the_loop_continues(settings, make_diagnosis):
    claude = FakeClaude(
        claude_response(tool_use("t1", "get_task_logs", task_id="x"), stop_reason="tool_use"),
        claude_response(parsed=make_diagnosis()),
    )
    tools = FakeTools(get_task_logs=ToolOutcome("HTTP 404", True))
    await investigate(claude, tools, settings, "d", "r")
    result = claude.requests[1]["messages"][-1]["content"][0]
    assert (result["content"], result["is_error"]) == ("HTTP 404", True)


async def test_stops_at_the_tool_round_cap(settings):
    looping = claude_response(tool_use("t", "get_task_logs"), stop_reason="tool_use")
    claude = FakeClaude(*[looping] * 10)
    with pytest.raises(InvestigationError, match="after 3 tool rounds"):
        await investigate(claude, FakeTools(get_task_logs=ToolOutcome("", False)), settings, "d", "r")
    assert len(claude.requests) == settings.max_tool_rounds


@pytest.mark.parametrize("stop_reason", ["refusal", "max_tokens", "end_turn"])
async def test_ending_without_a_diagnosis_is_an_error(settings, stop_reason):
    claude = FakeClaude(claude_response(stop_reason=stop_reason))
    with pytest.raises(InvestigationError, match=stop_reason):
        await investigate(claude, FakeTools(), settings, "d", "r")


@pytest.mark.parametrize("stop_reason, text", [
    ("max_tokens", '{"failed_task_id": "lo'), ("refusal", "I can't help with that."),
])
async def test_unparsable_answer_is_an_investigation_error(settings, stop_reason, text):
    """Uses the real SDK, which raises while parsing, so FakeClaude can't show this."""
    body = {
        "id": "msg_1", "type": "message", "role": "assistant", "model": "test-model",
        "content": [{"type": "text", "text": text}], "stop_reason": stop_reason, "stop_sequence": None,
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }
    transport = httpx2.MockTransport(lambda request: httpx2.Response(200, json=body))
    async with anthropic.DefaultAsyncHttpxClient(transport=transport) as http_client:
        claude = anthropic.AsyncAnthropic(api_key="test-key", http_client=http_client)
        with pytest.raises(InvestigationError, match="not a valid diagnosis"):
            await investigate(claude, FakeTools(), settings, "d", "r")
