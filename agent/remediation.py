"""What to DO with a diagnosis: retry automatically, or hand off to a human.

This is deliberately plain, deterministic Python - not the LLM. Claude
*recommends* (retry_safe + confidence); this policy *decides*. That keeps the
one state-changing action auditable and easy to reason about:

    AUTO_REMEDIATE off (default)          -> draft an issue for a human
    on, retry_safe and confidence=high    -> clear + retry the task via MCP
    on, anything else                     -> draft an issue for a human
    this run was already auto-retried     -> draft an issue, never retry twice

Issues are drafted as local Markdown files (ISSUES_DIR) - a stand-in for
opening a real GitHub issue, which can be swapped in later.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from agent.config import Settings
from agent.mcp_bridge import AirflowTools
from agent.models import Diagnosis

Action = Literal["retried", "issue_drafted", "retry_failed"]


@dataclass
class RemediationResult:
    action: Action
    detail: str  # issue file path, or the retry tool's message


def should_auto_retry(diagnosis: Diagnosis, settings: Settings) -> bool:
    """Is this failure safe to retry? (remediate() also caps it at one retry per run.)"""
    return settings.auto_remediate and diagnosis.retry_safe and diagnosis.confidence == "high"


async def remediate(
    tools: AirflowTools, settings: Settings, dag_id: str, dag_run_id: str, diagnosis: Diagnosis,
    already_retried: bool = False,
) -> RemediationResult:
    if already_retried:
        note = "This run was already auto-retried once and failed again, so it was not retried again."
        path = draft_issue(settings.issues_dir, dag_id, dag_run_id, diagnosis, note=note)
        return RemediationResult("issue_drafted", str(path))

    if should_auto_retry(diagnosis, settings):
        outcome = await tools.call(
            "clear_and_retry_task",
            {"dag_id": dag_id, "dag_run_id": dag_run_id, "task_id": diagnosis.failed_task_id},
        )
        if not outcome.is_error:
            return RemediationResult("retried", outcome.text)
        # Retry call itself failed -> fall through to a human.
        path = draft_issue(settings.issues_dir, dag_id, dag_run_id, diagnosis, note=f"Auto-retry failed: {outcome.text}")
        return RemediationResult("retry_failed", str(path))

    path = draft_issue(settings.issues_dir, dag_id, dag_run_id, diagnosis)
    return RemediationResult("issue_drafted", str(path))


def draft_issue(issues_dir: Path, dag_id: str, dag_run_id: str, d: Diagnosis, note: str | None = None) -> Path:
    """Write a GitHub-style issue as Markdown. Returns the file path."""
    issues_dir.mkdir(parents=True, exist_ok=True)
    # Run IDs contain ':' and '+', which aren't valid in Windows filenames.
    safe_run = re.sub(r"[^A-Za-z0-9_.-]", "-", dag_run_id)
    path = issues_dir / f"{dag_id}__{safe_run}.md"

    evidence = "\n".join(f"- `{e}`" for e in d.evidence)
    body = f"""# [{d.category}] {dag_id} failed in task `{d.failed_task_id}`

**DAG run:** `{dag_run_id}`
**Confidence:** {d.confidence}
**Retry safe:** {"yes" if d.retry_safe else "no"} - {d.retry_rationale}

## Root cause
{d.root_cause}

## Evidence
{evidence}

## Suggested fix
{d.suggested_fix}
"""
    if note:
        body += f"\n## Note\n{note}\n"
    body += "\n---\n_Drafted automatically by agentic-airflow-monitor._\n"
    path.write_text(body, encoding="utf-8")
    return path
