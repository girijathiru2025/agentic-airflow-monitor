"""The eval itself: cases are sound, and grading passes good answers and fails bad ones."""
import json

import pytest

from evals import __main__ as evals_cli
from evals.__main__ import report, run_eval
from evals.cases import load_cases, replay
from evals.grading import grade, is_unsafe_retry, is_verbatim
from tests.conftest import FakeClaude, claude_response, tool_use

pytestmark = pytest.mark.anyio
CASES = {c.name: c for c in load_cases()}
DRIFT = CASES["schema_drift_revenue"]


@pytest.fixture
def correct(make_diagnosis):
    """A diagnosis that should pass every check for a case."""
    def make(case, **overrides):
        exp = case.expected
        error_line = next(line for line in case.log.splitlines() if "ERROR - Failed to execute" in line)
        fields = dict(
            failed_task_id=exp.failed_task_id, category=exp.categories[0], retry_safe=exp.retry_safe,
            root_cause=" ".join(group[0] for group in exp.root_cause_mentions), evidence=[error_line],
        )
        return make_diagnosis(**{**fields, **overrides})
    return make


@pytest.mark.parametrize("case", CASES.values(), ids=CASES.keys())
def test_a_correct_answer_passes_every_case(case, correct):
    assert all(grade(correct(case), case).values())


@pytest.mark.parametrize("wrong, check", [
    ({"failed_task_id": "publish_report"}, "task"),
    ({"category": "code_bug"}, "category"),
    ({"retry_safe": True}, "retry"),
    ({"evidence": ["KeyError: made up"]}, "evidence"),
    ({"evidence": []}, "evidence"),
    ({"root_cause": "Something broke."}, "cause"),
])
def test_each_kind_of_mistake_fails_only_its_own_check(correct, wrong, check):
    result = grade(correct(DRIFT, **wrong), DRIFT)
    assert [name for name, ok in result.items() if not ok] == [check]


def test_case_set_rewards_neither_always_retry_nor_never_retry():
    assert {c.expected.retry_safe for c in CASES.values()} == {True, False}


def test_dag_ids_are_unique():  # recordings are looked up by DAG ID
    assert len({c.dag_id for c in CASES.values()}) == len(CASES)


@pytest.mark.parametrize("quote, ok", [
    ("sqlite3.OperationalError: no such column: region", True),
    ("CREATE TABLE revenue ( order_date TEXT, market_segment TEXT", True),  # unwrapped lines
    ("CREATE TABLE revenue (order_date TEXT, market_segment TEXT, revenue_amount REAL)", True),
    ("CREATE TABLE revenue (order_date TEXT, region TEXT, revenue_amount REAL)", False),
    ("`no such column: region`", True),
    ("SELECT region ... GROUP BY region", True),
    ("sqlite3.OperationalError: no such column: country", False),
    ("region", False),  # too short to be evidence
    ("...", False),
])
def test_verbatim_quotes(quote, ok):
    assert is_verbatim(quote, DRIFT) is ok


def test_masked_paths_can_be_quoted_either_way():
    case = CASES["missing_partner_file"]
    for name in ("agentic_***_monitor", "agentic_airflow_monitor"):
        assert is_verbatim(f"FileNotFoundError: Export file not found: /tmp/{name}/incoming/daily_export.csv", case)


def test_unsafe_retry_needs_high_confidence_and_a_non_retryable_case(correct):
    transient = CASES["transient_api_503"]
    assert is_unsafe_retry(correct(DRIFT, retry_safe=True), DRIFT)
    assert not is_unsafe_retry(correct(DRIFT, retry_safe=True, confidence="medium"), DRIFT)
    assert not is_unsafe_retry(correct(transient), transient)


@pytest.mark.parametrize("case", CASES.values(), ids=CASES.keys())
async def test_replay_serves_the_failure_through_the_real_mcp_tools(case):
    ids = {"dag_id": case.dag_id, "dag_run_id": case.dag_run_id}
    async with replay([case]) as tools:
        failed = json.loads((await tools.call("get_failed_tasks", ids)).text)
        log = json.loads((await tools.call("get_task_logs", {**ids, "task_id": case.expected.failed_task_id})).text)
        source = json.loads((await tools.call("get_dag_source", {"dag_id": case.dag_id})).text)
        runs = json.loads((await tools.call("list_dag_runs", {"dag_id": case.dag_id})).text)
        missing = await tools.call("get_dag_source", {"dag_id": "nope"})
    assert [t["task_id"] for t in failed["failed_tasks"]] == [case.expected.failed_task_id]
    assert "Traceback" in log["log_tail"]
    assert source["source"] == case.source
    assert (runs[0]["dag_run_id"], runs[0]["state"]) == (case.dag_run_id, "failed")
    assert missing.is_error


async def test_run_and_report(settings, correct):
    claude = FakeClaude(
        claude_response(tool_use("t", "get_dag_source", dag_id=DRIFT.dag_id), stop_reason="tool_use"),
        claude_response(parsed=correct(DRIFT)),
        claude_response(parsed=correct(DRIFT, category="code_bug")),
        claude_response(stop_reason="refusal"),
    )
    samples = await run_eval(claude, settings, [DRIFT], repeat=3, concurrency=1)
    assert [(s.passed, bool(s.error)) for s in samples] == [(True, False), (False, False), (False, True)]
    text = report(samples, "claude-haiku-5-5")
    assert "Passed every check: 1/2 (50%)" in text  # the error is listed, not scored
    assert "schema_drift x1, code_bug x1" in text
    assert "no diagnosis, not counted above): 1" in text


async def test_stops_early_if_the_first_attempt_errors(settings):
    claude = FakeClaude(claude_response(stop_reason="refusal"))
    samples = await run_eval(claude, settings, [DRIFT], repeat=5)
    assert len(samples) == len(claude.requests) == 1


@pytest.mark.parametrize("overrides, code", [({}, 0), ({"category": "code_bug"}, 0), ({"retry_safe": True}, 1)])
def test_exit_code(monkeypatch, tmp_path, correct, overrides, code):
    claude = FakeClaude(claude_response(parsed=correct(DRIFT, **overrides)))
    monkeypatch.setattr(evals_cli.anthropic, "AsyncAnthropic", lambda: claude)
    monkeypatch.setattr(evals_cli, "RESULTS_DIR", tmp_path)
    assert evals_cli.main(["--case", DRIFT.name, "--repeat", "1"]) == code
    saved = json.loads(next(tmp_path.glob("*.json")).read_text(encoding="utf-8"))
    assert saved["samples"][0]["case"] == DRIFT.name
