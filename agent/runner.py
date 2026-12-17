"""One monitoring pass: find failed runs -> diagnose each -> remediate.

Finding the failures is done in code (one deterministic MCP call), not by
the LLM: there's no judgment involved, so there's no reason to pay for it or
risk the model skipping a run. Claude is used only where reasoning is needed.

Phase 5 adds a CLI and a SQLite history on top of `run_once`.
"""
from __future__ import annotations

import json
from dataclasses import dataclass

import anthropic

from agent import mcp_bridge
from agent.config import Settings
from agent.investigator import Investigation, InvestigationError, investigate
from agent.remediation import RemediationResult, remediate


@dataclass
class RunReport:
    dag_id: str
    dag_run_id: str
    investigation: Investigation | None
    remediation: RemediationResult | None
    error: str | None = None


async def run_once(settings: Settings, max_runs: int = 10, on_event=print) -> list[RunReport]:
    claude = anthropic.AsyncAnthropic()  # reads ANTHROPIC_API_KEY from the environment
    reports: list[RunReport] = []

    async with mcp_bridge.connect() as tools:
        listing = await tools.call("list_dag_runs", {"limit": 100})
        if listing.is_error:
            raise RuntimeError(f"Could not list DAG runs: {listing.text}")

        # Look at each DAG's MOST RECENT run (any state) and only diagnose the
        # ones where that run failed. If a DAG failed earlier but has since
        # succeeded, it's healthy now - nothing to do. Older failures of the
        # same DAG are skipped too: usually the same problem, and diagnosing
        # them again costs money.
        latest: dict[str, dict] = {}
        for run in json.loads(listing.text):  # newest first
            latest.setdefault(run["dag_id"], run)
        targets = [r for r in latest.values() if r["state"] == "failed"][:max_runs]
        on_event(f"Found {len(targets)} DAG(s) with a failed latest run.")

        for run in targets:
            dag_id, run_id = run["dag_id"], run["dag_run_id"]
            on_event(f"\n>> Investigating {dag_id} ({run_id})")
            try:
                inv = await investigate(
                    claude, tools, settings, dag_id, run_id,
                    on_tool_call=lambda c: on_event(f"   tool: {c}"),
                )
            except (InvestigationError, anthropic.APIError) as exc:
                on_event(f"   !! could not diagnose: {exc}")
                reports.append(RunReport(dag_id, run_id, None, None, error=str(exc)))
                continue
            result = await remediate(tools, settings, dag_id, run_id, inv.diagnosis)
            reports.append(RunReport(dag_id, run_id, inv, result))
    return reports
