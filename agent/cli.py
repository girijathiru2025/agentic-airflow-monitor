"""Command-line interface: `python -m agent <command>`.

    diagnose   one monitoring pass: find failed runs, diagnose, remediate, log
    history    list past diagnoses from the SQLite log
    show ID    print one past diagnosis in full

Exit codes (so it can run from cron / CI and alert on failure):
    0  pass completed (failures found and diagnosed is still success)
    1  the pass couldn't run (Airflow down, bad API key), or a run couldn't be diagnosed
    2  bad command-line arguments (argparse's default)
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from dataclasses import replace

from agent.config import Settings
from agent.history import History, HistoryRow
from agent.models import Diagnosis
from agent.runner import MonitorError, run_once


def positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m agent",
        description="Agentic Airflow monitor: diagnose failed DAG runs with Claude via MCP.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    d = sub.add_parser("diagnose", help="find failed DAG runs, diagnose them, and remediate")
    d.add_argument("--dag", metavar="DAG_ID", help="only look at this DAG")
    d.add_argument(
        "--auto-remediate", action=argparse.BooleanOptionalAction, default=None,
        help="allow (or with --no-auto-remediate, forbid) auto-retry; overrides AUTO_REMEDIATE in .env",
    )
    d.add_argument("--force", action="store_true", help="re-diagnose runs that are already in the history")
    d.add_argument("--max-runs", type=positive_int, default=10, metavar="N", help="diagnose at most N runs (default 10)")

    h = sub.add_parser("history", help="list past diagnoses")
    h.add_argument("--dag", metavar="DAG_ID", help="only show this DAG")
    h.add_argument("--limit", type=positive_int, default=20, metavar="N", help="show the last N (default 20)")

    s = sub.add_parser("show", help="print one past diagnosis in full")
    s.add_argument("id", type=int, help="the ID from `history`")
    return parser


def main(argv: list[str] | None = None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles default to cp1252
    args = build_parser().parse_args(argv)

    settings = Settings.from_env()
    if getattr(args, "auto_remediate", None) is not None:
        settings = replace(settings, auto_remediate=args.auto_remediate)
    history = History(settings.db_path)

    commands = {"diagnose": cmd_diagnose, "history": cmd_history, "show": cmd_show}
    return commands[args.command](args, settings, history)


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #
def cmd_diagnose(args: argparse.Namespace, settings: Settings, history: History) -> int:
    print(f"Model: {settings.model} | auto-remediate: {settings.auto_remediate}")
    try:
        reports = asyncio.run(run_once(
            settings, history, dag_id=args.dag, force=args.force, max_runs=args.max_runs,
        ))
    except MonitorError as exc:
        print(f"\nerror: {exc}", file=sys.stderr)
        return 1

    for r in reports:
        print("\n" + "=" * 72)
        print(f"#{r.history_id}  {r.dag_id}  ({r.dag_run_id})")
        if r.error:
            print(f"  ERROR: {r.error}")
            continue
        inv = r.investigation
        _print_diagnosis(inv.diagnosis)
        print(f"  action      : {r.remediation.action} -> {r.remediation.detail}")
        print(f"  tools used  : {len(inv.tool_calls)} | tokens in/out: {inv.input_tokens}/{inv.output_tokens}")

    if reports:
        print(f"\nSaved to history. See all with: python -m agent history")
    return 1 if any(r.error for r in reports) else 0


def cmd_history(args: argparse.Namespace, settings: Settings, history: History) -> int:
    rows = history.recent(limit=args.limit, dag_id=args.dag)
    if not rows:
        print("No diagnoses recorded yet. Run: python -m agent diagnose")
        return 0

    table = [("ID", "WHEN (UTC)", "DAG", "CATEGORY", "CONF", "RETRY?", "ACTION")]
    for r in rows:
        table.append((
            str(r.id),
            r.diagnosed_at[:16].replace("T", " "),
            r.dag_id,
            r.category or "-",
            r.confidence or "-",
            "-" if r.retry_safe is None else ("yes" if r.retry_safe else "no"),
            "error" if r.error else (r.action or "-"),
        ))
    widths = [max(len(row[i]) for row in table) for i in range(len(table[0]))]
    for row in table:
        print("  ".join(cell.ljust(w) for cell, w in zip(row, widths)).rstrip())
    print(f"\nDetails: python -m agent show <ID>")
    return 0


def cmd_show(args: argparse.Namespace, settings: Settings, history: History) -> int:
    row = history.get(args.id)
    if row is None:
        print(f"error: no diagnosis with ID {args.id}", file=sys.stderr)
        return 1

    print(f"#{row.id}  {row.dag_id}  ({row.dag_run_id})")
    print(f"  diagnosed   : {row.diagnosed_at} with {row.model}")
    if row.error:
        print(f"  ERROR: {row.error}")
        return 0
    _print_diagnosis(Diagnosis.model_validate_json(row.diagnosis_json))
    print(f"  action      : {row.action} -> {row.action_detail}")
    print(f"  tools used  : {row.tool_calls} | tokens in/out: {row.input_tokens}/{row.output_tokens}")
    return 0


def _print_diagnosis(d: Diagnosis) -> None:
    print(f"  failed task : {d.failed_task_id}")
    print(f"  category    : {d.category}   (confidence: {d.confidence})")
    print(f"  root cause  : {d.root_cause}")
    print("  evidence    :")
    for e in d.evidence:
        print(f"    - {e}")
    print(f"  suggested fix: {d.suggested_fix}")
    print(f"  retry safe  : {d.retry_safe} - {d.retry_rationale}")
