"""The retry policy: the only code that can change Airflow state."""
from dataclasses import replace
from itertools import product
from pathlib import Path

import pytest

from agent.mcp_bridge import ToolOutcome
from agent.remediation import draft_issue, remediate, should_auto_retry
from tests.conftest import FakeTools

pytestmark = pytest.mark.anyio
RUN_ID = "manual__2026-12-16T04:53:11.855119+00:00"


@pytest.mark.parametrize(
    "enabled, retry_safe, confidence",
    list(product([True, False], [True, False], ["high", "medium", "low"])),
)
def test_retries_only_when_all_three_conditions_hold(settings, make_diagnosis, enabled, retry_safe, confidence):
    diagnosis = make_diagnosis(retry_safe=retry_safe, confidence=confidence)
    expected = (enabled, retry_safe, confidence) == (True, True, "high")
    assert should_auto_retry(diagnosis, replace(settings, auto_remediate=enabled)) is expected


async def test_unsafe_failure_drafts_issue_and_leaves_airflow_alone(settings, make_diagnosis):
    tools = FakeTools()
    result = await remediate(tools, replace(settings, auto_remediate=True), "dag", RUN_ID, make_diagnosis())
    assert result.action == "issue_drafted"
    assert Path(result.detail).exists()
    assert tools.calls == []


async def test_safe_failure_is_retried_without_an_issue(settings, make_diagnosis):
    tools = FakeTools(clear_and_retry_task=ToolOutcome("cleared", False))
    result = await remediate(
        tools, replace(settings, auto_remediate=True), "dag", RUN_ID, make_diagnosis(retry_safe=True))
    assert (result.action, result.detail) == ("retried", "cleared")
    assert tools.calls == [
        ("clear_and_retry_task", {"dag_id": "dag", "dag_run_id": RUN_ID, "task_id": "load"})]
    assert not settings.issues_dir.exists()


async def test_failed_retry_falls_back_to_an_issue(settings, make_diagnosis):
    tools = FakeTools(clear_and_retry_task=ToolOutcome("HTTP 409: conflict", True))
    result = await remediate(
        tools, replace(settings, auto_remediate=True), "dag", RUN_ID, make_diagnosis(retry_safe=True))
    assert result.action == "retry_failed"
    assert "Auto-retry failed: HTTP 409: conflict" in Path(result.detail).read_text(encoding="utf-8")


async def test_a_run_is_never_retried_twice(settings, make_diagnosis):
    tools = FakeTools()
    result = await remediate(
        tools, replace(settings, auto_remediate=True), "dag", RUN_ID, make_diagnosis(retry_safe=True),
        already_retried=True)
    assert result.action == "issue_drafted"
    assert tools.calls == []
    assert "already auto-retried once" in Path(result.detail).read_text(encoding="utf-8")


def test_issue_has_windows_safe_name_and_key_content(tmp_path, make_diagnosis):
    path = draft_issue(tmp_path, "dag", RUN_ID, make_diagnosis())
    assert path.name == "dag__manual__2026-12-16T04-53-11.855119-00-00.md"
    body = path.read_text(encoding="utf-8")
    for expected in ("[code_bug]", RUN_ID, "It broke.", "- `ValueError: boom`", "Fix it."):
        assert expected in body
