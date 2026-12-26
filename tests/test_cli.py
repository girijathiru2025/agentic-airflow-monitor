"""CLI: exit codes, flag handling, and output."""
import pytest

from agent import cli
from agent.config import Settings
from agent.history import History
from agent.investigator import Investigation
from agent.remediation import RemediationResult
from agent.runner import MonitorError, RunReport


@pytest.fixture
def fake_pass(monkeypatch):
    """Replace run_once; returns the arguments the CLI called it with."""
    seen = {}

    def setup(reports=(), error=None):
        async def run_once(settings, history, **kwargs):
            seen.update(kwargs, settings=settings)
            if error:
                raise error
            return list(reports)
        monkeypatch.setattr(cli, "run_once", run_once)
        return seen
    return setup


@pytest.fixture
def good_report(make_diagnosis):
    return RunReport("dag", "r1", Investigation(make_diagnosis()), RemediationResult("issue_drafted", "x.md"))


def test_diagnose_success_exits_0(fake_pass, good_report, capsys):
    fake_pass([good_report])
    assert cli.main(["diagnose"]) == 0
    assert "It broke." in capsys.readouterr().out


def test_diagnose_exits_1_if_any_run_errored(fake_pass, good_report, capsys):
    fake_pass([good_report, RunReport("other", "r", None, None, error="gave up")])
    assert cli.main(["diagnose"]) == 1
    assert "ERROR: gave up" in capsys.readouterr().out


def test_diagnose_exits_1_if_the_pass_cannot_run(fake_pass, capsys):
    fake_pass(error=MonitorError("Airflow is down"))
    assert cli.main(["diagnose"]) == 1
    assert "Airflow is down" in capsys.readouterr().err


@pytest.mark.parametrize("argv", [
    ["nonsense"], ["diagnose", "--max-runs", "-1"], ["diagnose", "--max-runs", "0"], ["history", "--limit", "0"],
])
def test_bad_arguments_exit_2(argv):
    with pytest.raises(SystemExit) as exc:
        cli.main(argv)
    assert exc.value.code == 2


@pytest.mark.parametrize("env, flags, expected", [
    (None, [], False),  # off by default
    ("true", [], True),
    ("false", ["--auto-remediate"], True),
    ("true", ["--no-auto-remediate"], False),
])
def test_auto_remediate_flag_overrides_env(fake_pass, monkeypatch, env, flags, expected):
    if env:
        monkeypatch.setenv("AUTO_REMEDIATE", env)
    seen = fake_pass()
    cli.main(["diagnose", *flags])
    assert seen["settings"].auto_remediate is expected


def test_diagnose_options_are_forwarded(fake_pass):
    seen = fake_pass()
    cli.main(["diagnose", "--dag", "a", "--force", "--max-runs", "3"])
    assert (seen["dag_id"], seen["force"], seen["max_runs"]) == ("a", True, 3)


def test_history_and_show(good_report, capsys):
    row_id = History(Settings.from_env().db_path).record(good_report, "m")
    assert cli.main(["history"]) == 0
    assert "code_bug" in capsys.readouterr().out
    assert cli.main(["show", str(row_id)]) == 0
    assert "ValueError: boom" in capsys.readouterr().out


def test_history_when_empty(capsys):
    assert cli.main(["history"]) == 0
    assert "No diagnoses recorded yet" in capsys.readouterr().out


def test_show_unknown_id_exits_1(capsys):
    assert cli.main(["show", "999"]) == 1
    assert "no diagnosis with ID 999" in capsys.readouterr().err
