"""Regional revenue report.

Stages the latest revenue snapshot into the reporting database, aggregates
revenue by region, and publishes the report.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "analytics-eng", "retries": 0}
DB_PATH = Path("/tmp/agentic_airflow_monitor/revenue.db")


@dag(
    dag_id="regional_revenue_report",
    description="Daily revenue by region for the finance dashboard.",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["finance", "reporting"],
)
def regional_revenue_report():
    @task
    def stage_revenue_snapshot() -> str:
        """Load the latest snapshot from the upstream revenue model."""
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(DB_PATH)
        conn.execute("DROP TABLE IF EXISTS revenue")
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
        cursor = conn.execute(
            "SELECT region, SUM(revenue_amount) FROM revenue GROUP BY region"
        )
        rows = cursor.fetchall()
        conn.close()
        return {"rows": rows}

    @task
    def publish_report(report: dict) -> None:
        print(f"Published regional revenue report: {report}")

    publish_report(query_regional_revenue(stage_revenue_snapshot()))


regional_revenue_report()
