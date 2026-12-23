"""SQLite history: round-trip, dedupe, and filtering."""
import pytest

from agent.history import History
from agent.investigator import Investigation
from agent.models import Diagnosis
from agent.remediation import RemediationResult
from agent.runner import RunReport


@pytest.fixture
def history(tmp_path):
    return History(tmp_path / "nested" / "h.db")


@pytest.fixture
def report(make_diagnosis):
    def make(dag_id="dag", run_id="r1"):
        inv = Investigation(make_diagnosis(), ["get_task_logs()"], input_tokens=100, output_tokens=20)
        return RunReport(dag_id, run_id, inv, RemediationResult("issue_drafted", "x.md"))
    return make


def test_round_trip(history, report, make_diagnosis):
    row = history.get(history.record(report(), "test-model"))
    assert (row.dag_id, row.dag_run_id, row.model) == ("dag", "r1", "test-model")
    assert (row.category, row.action, row.tool_calls) == ("code_bug", "issue_drafted", 1)
    assert (row.input_tokens, row.output_tokens) == (100, 20)
    assert row.retry_safe is False  # stored as 0, must come back as a bool
    assert Diagnosis.model_validate_json(row.diagnosis_json) == make_diagnosis()


def test_already_diagnosed_matches_exact_run(history, report):
    history.record(report(), "m")
    assert history.already_diagnosed("dag", "r1")
    assert not history.already_diagnosed("dag", "r2")
    assert not history.already_diagnosed("other", "r1")


def test_errors_are_logged_but_do_not_count_as_diagnosed(history):
    row_id = history.record(RunReport("dag", "r1", None, None, error="API down"), "m")
    assert history.get(row_id).error == "API down"
    assert not history.already_diagnosed("dag", "r1")  # so the next pass tries again


def test_recent_is_newest_first_with_limit_and_filter(history, report):
    for dag, run in [("a", "1"), ("b", "1"), ("a", "2")]:
        history.record(report(dag, run), "m")
    assert [(r.dag_id, r.dag_run_id) for r in history.recent()] == [("a", "2"), ("b", "1"), ("a", "1")]
    assert len(history.recent(limit=1)) == 1
    assert [r.dag_run_id for r in history.recent(dag_id="a")] == ["2", "1"]


def test_get_unknown_id_returns_none(history):
    assert history.get(999) is None


def test_data_survives_reopening(history, report):
    history.record(report(), "m")
    assert History(history.path).already_diagnosed("dag", "r1")
