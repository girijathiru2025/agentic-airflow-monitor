"""`python -m agent` - run one monitoring pass and print the diagnoses.

A minimal entry point for Phase 4; Phase 5 replaces it with a proper CLI.
"""
from __future__ import annotations

import asyncio
import sys

from agent.config import Settings
from agent.runner import run_once


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles default to cp1252
    settings = Settings.from_env()
    print(f"Model: {settings.model} | auto-remediate: {settings.auto_remediate}")

    reports = asyncio.run(run_once(settings))

    for r in reports:
        print("\n" + "=" * 72)
        print(f"{r.dag_id}  ({r.dag_run_id})")
        if r.error:
            print(f"  ERROR: {r.error}")
            continue
        d = r.investigation.diagnosis
        print(f"  failed task : {d.failed_task_id}")
        print(f"  category    : {d.category}   (confidence: {d.confidence})")
        print(f"  root cause  : {d.root_cause}")
        print("  evidence    :")
        for e in d.evidence:
            print(f"    - {e}")
        print(f"  suggested fix: {d.suggested_fix}")
        print(f"  retry safe  : {d.retry_safe} - {d.retry_rationale}")
        print(f"  action      : {r.remediation.action} -> {r.remediation.detail}")
        print(f"  tools used  : {len(r.investigation.tool_calls)} | tokens in/out: "
              f"{r.investigation.input_tokens}/{r.investigation.output_tokens}")


if __name__ == "__main__":
    main()
