"""Intentionally broken DAG: schema drift / bad SQL.

`setup_reporting_db` builds a small SQLite table using the *new* column names
an upstream team shipped last week (`order_date`, `revenue_amount`). Nobody
updated this report, so `query_regional_revenue` still selects the *old*
column name (`region`), which was dropped. This is a very common real-world
failure mode: the query fails with `sqlite3.OperationalError: no such
column: region`, not because the data is missing but because the schema
moved out from under the report.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "agentic-airflow-monitor", "retries": 0}
DB_PATH = Path("/tmp/agentic_airflow_monitor/revenue.db")


@dag(
    dag_id="broken_revenue_report",
    description="Intentionally broken: report query references a column dropped in a schema change.",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["broken", "bad-sql", "schema-drift"],
)
def broken_revenue_report():
    @task
    def setup_reporting_db() -> str:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(DB_PATH)
        conn.execute("DROP TABLE IF EXISTS revenue")
        # Current schema — "region" was renamed to "market_segment" in last
        # week's upstream migration, and this report was never updated.
        conn.execute(
            """
            CREATE TABLE revenue (
                order_date TEXT,
                market_segment TEXT,
                revenue_amount REAL
            )
            """
        )
        conn.executemany(
            "INSERT INTO revenue VALUES (?, ?, ?)",
            [
                ("2026-01-01", "enterprise", 4200.00),
                ("2026-01-01", "smb", 615.50),
            ],
        )
        conn.commit()
        conn.close()
        return str(DB_PATH)

    @task
    def query_regional_revenue(db_path: str) -> dict:
        conn = sqlite3.connect(db_path)
        # BUG: "region" no longer exists — it was renamed to "market_segment".
        cursor = conn.execute(
            "SELECT region, SUM(revenue_amount) FROM revenue GROUP BY region"
        )
        rows = cursor.fetchall()
        conn.close()
        return {"rows": rows}

    @task
    def load_report(report: dict) -> None:
        print(f"Loaded regional revenue report: {report}")

    load_report(query_regional_revenue(setup_reporting_db()))


broken_revenue_report()
