"""Intentionally broken DAG: missing upstream file.

`wait_for_upstream_export` expects an external system (outside Airflow's
control) to have dropped a CSV export at a known path before this DAG runs.
That upstream system never ran, so the file is never there — a classic
"missing upstream dependency" failure, distinct from the schema-drift bug in
`broken_revenue_report`. The task fails fast with a clear `FileNotFoundError`
rather than hanging, so log-based diagnosis has an unambiguous signal.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "agentic-airflow-monitor", "retries": 0}
EXPORT_PATH = Path("/tmp/agentic_airflow_monitor/incoming/daily_export.csv")


@dag(
    dag_id="broken_file_ingestion",
    description="Intentionally broken: upstream export file never arrives.",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["broken", "missing-file"],
)
def broken_file_ingestion():
    @task
    def wait_for_upstream_export() -> str:
        if not EXPORT_PATH.exists():
            raise FileNotFoundError(
                f"Expected upstream export at {EXPORT_PATH}, but it does not "
                "exist. The nightly export job from the partner system "
                "(external to Airflow) appears not to have run."
            )
        return str(EXPORT_PATH)

    @task
    def load_export_to_warehouse(export_path: str) -> None:
        print(f"Loaded export from {export_path}")

    load_export_to_warehouse(wait_for_upstream_export())


broken_file_ingestion()
