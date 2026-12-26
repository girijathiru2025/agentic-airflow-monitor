"""SQLite log of every diagnosis the agent has made.

Two jobs:
  1. An audit trail: what did the agent conclude, what did it do, and what did
     it cost? (`python -m agent history` / `show`)
  2. Deduplication: a failed run that already has a diagnosis is skipped on the
     next pass, so running the monitor every few minutes doesn't pay Claude to
     re-diagnose the same failure over and over. The exception is a run that was
     auto-retried and failed again: it gets one more diagnosis, for a human.

It's an append-only log: re-diagnosing with --force adds a new row rather than
overwriting, so you can compare how the agent's answer changed. Failed
attempts (e.g. an API error) are logged too, but don't count as "diagnosed",
so the next pass tries them again.

Plain `sqlite3` from the standard library - one local file, no server, and the
queries are simple enough that an ORM would only add noise.
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Generator

if TYPE_CHECKING:  # avoid a circular import at runtime (runner imports history)
    from agent.runner import RunReport

SCHEMA = """
CREATE TABLE IF NOT EXISTS diagnoses (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    dag_id          TEXT    NOT NULL,
    dag_run_id      TEXT    NOT NULL,
    diagnosed_at    TEXT    NOT NULL,   -- UTC, ISO 8601
    model           TEXT    NOT NULL,
    failed_task_id  TEXT,
    category        TEXT,
    confidence      TEXT,
    retry_safe      INTEGER,            -- 0/1
    action          TEXT,               -- issue_drafted | retried | retry_failed
    action_detail   TEXT,               -- issue path or retry message
    tool_calls      INTEGER,
    input_tokens    INTEGER,
    output_tokens   INTEGER,
    diagnosis_json  TEXT,               -- the full Diagnosis, for `show`
    error           TEXT                -- set when no diagnosis could be made
);
CREATE INDEX IF NOT EXISTS ix_diagnoses_run ON diagnoses (dag_id, dag_run_id);
"""


@dataclass
class HistoryRow:
    id: int
    dag_id: str
    dag_run_id: str
    diagnosed_at: str
    model: str
    failed_task_id: str | None
    category: str | None
    confidence: str | None
    retry_safe: bool | None
    action: str | None
    action_detail: str | None
    tool_calls: int | None
    input_tokens: int | None
    output_tokens: int | None
    diagnosis_json: str | None
    error: str | None


class History:
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._db() as conn:
            conn.executescript(SCHEMA)

    @contextmanager
    def _db(self) -> Generator[sqlite3.Connection, None, None]:
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        try:
            with conn:  # commits on success, rolls back on exception
                yield conn
        finally:
            conn.close()  # `with conn` alone does NOT close the connection

    def already_diagnosed(self, dag_id: str, dag_run_id: str) -> bool:
        return bool(self._actions(dag_id, dag_run_id))

    def was_retried(self, dag_id: str, dag_run_id: str) -> bool:
        """Has this run ever been auto-retried? If so it must not be again."""
        return "retried" in self._actions(dag_id, dag_run_id)

    def awaiting_retry_result(self, dag_id: str, dag_run_id: str) -> bool:
        """Was a retry the last thing done? If the run is failed now, the retry didn't work."""
        return self._actions(dag_id, dag_run_id)[-1:] == ["retried"]

    def _actions(self, dag_id: str, dag_run_id: str) -> list[str]:
        """What was done after each successful diagnosis of this run, oldest first."""
        with self._db() as conn:
            rows = conn.execute(
                "SELECT action FROM diagnoses WHERE dag_id = ? AND dag_run_id = ? AND error IS NULL ORDER BY id",
                (dag_id, dag_run_id),
            ).fetchall()
        return [r["action"] for r in rows]

    def record(self, report: RunReport, model: str) -> int:
        """Append one run's outcome. Returns the new row id."""
        inv, rem = report.investigation, report.remediation
        d = inv.diagnosis if inv else None
        with self._db() as conn:
            cur = conn.execute(
                """INSERT INTO diagnoses (
                       dag_id, dag_run_id, diagnosed_at, model,
                       failed_task_id, category, confidence, retry_safe,
                       action, action_detail, tool_calls, input_tokens, output_tokens,
                       diagnosis_json, error)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    report.dag_id,
                    report.dag_run_id,
                    datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    model,
                    d.failed_task_id if d else None,
                    d.category if d else None,
                    d.confidence if d else None,
                    int(d.retry_safe) if d else None,
                    rem.action if rem else None,
                    rem.detail if rem else None,
                    len(inv.tool_calls) if inv else None,
                    inv.input_tokens if inv else None,
                    inv.output_tokens if inv else None,
                    d.model_dump_json() if d else None,
                    report.error,
                ),
            )
            return cur.lastrowid

    def recent(self, limit: int = 20, dag_id: str | None = None) -> list[HistoryRow]:
        sql, params = "SELECT * FROM diagnoses", []
        if dag_id:
            sql += " WHERE dag_id = ?"
            params.append(dag_id)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        with self._db() as conn:
            return [_to_row(r) for r in conn.execute(sql, params).fetchall()]

    def get(self, row_id: int) -> HistoryRow | None:
        with self._db() as conn:
            r = conn.execute("SELECT * FROM diagnoses WHERE id = ?", (row_id,)).fetchone()
        return _to_row(r) if r else None


def _to_row(r: sqlite3.Row) -> HistoryRow:
    data = dict(r)
    if data["retry_safe"] is not None:
        data["retry_safe"] = bool(data["retry_safe"])
    return HistoryRow(**data)
