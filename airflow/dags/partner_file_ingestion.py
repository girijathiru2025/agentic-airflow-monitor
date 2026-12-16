"""Partner file ingestion.

Picks up the daily CSV export that the partner's system drops into the
incoming directory and loads it into the warehouse.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "data-ingestion", "retries": 0}
EXPORT_PATH = Path("/tmp/agentic_airflow_monitor/incoming/daily_export.csv")


@dag(
    dag_id="partner_file_ingestion",
    description="Load the partner's daily CSV export into the warehouse.",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ingestion", "partner"],
)
def partner_file_ingestion():
    @task
    def check_export_available() -> str:
        if not EXPORT_PATH.exists():
            raise FileNotFoundError(f"Export file not found: {EXPORT_PATH}")
        return str(EXPORT_PATH)

    @task
    def load_export_to_warehouse(export_path: str) -> None:
        print(f"Loaded export from {export_path}")

    load_export_to_warehouse(check_export_available())


partner_file_ingestion()
