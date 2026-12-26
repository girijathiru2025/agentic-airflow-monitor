"""One monitoring pass: find failed runs -> diagnose each -> remediate -> log.

Finding the failures is done in code (one deterministic MCP call), not by
the LLM: there's no judgment involved, so there's no reason to pay for it or
risk the model skipping a run. Claude is used only where reasoning is needed.
"""
from __future__ import annotations

import json
from dataclasses import dataclass

import anthropic

from agent import mcp_bridge
from agent.config import Settings
from agent.history import History
from agent.investigator import Investigation, InvestigationError, investigate
from agent.remediation import RemediationResult, remediate


class MonitorError(Exception):
    """A problem that stops the whole pass (Airflow down, bad API key...).

    Per-run problems (one diagnosis failing) are NOT this: they're recorded on
    that run's RunReport and the pass carries on with the next run.
    """


@dataclass
class RunReport:
    dag_id: str
    dag_run_id: str
    investigation: Investigation | None
    remediation: RemediationResult | None
    error: str | None = None
    history_id: int | None = None  # row id in the SQLite log, once recorded


async def run_once(
    settings: Settings,
    history: History | None = None,
    dag_id: str | None = None,   # only look at this DAG
    force: bool = False,         # re-diagnose runs that are already in the history
    max_runs: int = 10,          # cost cap: at most this many diagnoses per pass
    on_event=print,
) -> list[RunReport]:
    try:
        claude = anthropic.AsyncAnthropic()  # reads ANTHROPIC_API_KEY from the environment
    except anthropic.AnthropicError as exc:
        raise MonitorError(f"Anthropic client could not start: {exc}") from exc
    reports: list[RunReport] = []
    fatal: MonitorError | None = None

    async with mcp_bridge.connect() as tools:
        # An exception raised in here would surface wrapped in an anyio
        # ExceptionGroup (the MCP client runs inside a task group), so a fatal
        # error is caught here and re-raised once the connection is closed.
        try:
            await _pass(claude, tools, settings, history, dag_id, force, max_runs, on_event, reports)
        except MonitorError as exc:
            fatal = exc
    if fatal:
        raise fatal
    return reports


async def _pass(claude, tools, settings, history, dag_id, force, max_runs, on_event, reports) -> None:
    args = {"limit": 100}
    if dag_id:
        args["dag_id"] = dag_id
    listing = await tools.call("list_dag_runs", args)
    if listing.is_error:
        raise MonitorError(listing.text)
    runs = json.loads(listing.text)
    if dag_id and not runs:
        on_event(f"No runs found for DAG '{dag_id}'. Check the DAG ID, or trigger it first.")
        return

    # Look at each DAG's MOST RECENT run (any state) and only diagnose the
    # ones where that run failed. If a DAG failed earlier but has since
    # succeeded, it's healthy now - nothing to do. Older failures of the
    # same DAG are skipped too: usually the same problem, and diagnosing
    # them again costs money.
    latest: dict[str, dict] = {}
    for run in runs:  # newest first
        latest.setdefault(run["dag_id"], run)
    failed = [r for r in latest.values() if r["state"] == "failed"]
    on_event(f"Found {len(failed)} DAG(s) with a failed latest run.")

    targets = []
    for run in failed:
        ids = (run["dag_id"], run["dag_run_id"])
        if history and history.awaiting_retry_result(*ids):
            on_event(f"   {run['dag_id']}: auto-retry did not fix it; diagnosing again for a human")
        elif history and not force and history.already_diagnosed(*ids):
            on_event(f"   skip {run['dag_id']}: run already diagnosed (--force to redo)")
            continue
        targets.append(run)
    if len(targets) > max_runs:
        on_event(f"   only diagnosing the first {max_runs} (--max-runs)")
        targets = targets[:max_runs]

    for run in targets:
        d_id, run_id = run["dag_id"], run["dag_run_id"]
        on_event(f"\n>> Investigating {d_id} ({run_id})")
        try:
            inv = await investigate(
                claude, tools, settings, d_id, run_id,
                on_tool_call=lambda c: on_event(f"   tool: {c}"),
            )
        except anthropic.AuthenticationError as exc:
            # A bad key fails every run the same way - stop, don't retry N times.
            raise MonitorError("Anthropic rejected the API key. Check ANTHROPIC_API_KEY in .env.") from exc
        except (InvestigationError, anthropic.APIError) as exc:
            on_event(f"   !! could not diagnose: {exc}")
            report = RunReport(d_id, run_id, None, None, error=str(exc))
        else:
            already_retried = history is not None and history.was_retried(d_id, run_id)
            result = await remediate(tools, settings, d_id, run_id, inv.diagnosis, already_retried)
            report = RunReport(d_id, run_id, inv, result)

        # Record each run as soon as it's done, so a crash later in the
        # pass doesn't lose (and re-pay for) the diagnoses already made.
        if history:
            report.history_id = history.record(report, settings.model)
        reports.append(report)
