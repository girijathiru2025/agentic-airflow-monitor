"""Healthy baseline DAG: a simple three-step ETL that always succeeds.

Exists as a control case — when the diagnosis agent (Phase 4) is built, it
should correctly leave this DAG alone rather than flagging it.
"""
from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "agentic-airflow-monitor", "retries": 0}


@dag(
    dag_id="daily_sales_etl",
    description="Extract, transform, and load a daily sales summary.",
    default_args=DEFAULT_ARGS,
    schedule=None,  # triggered manually / by the demo script, not on a timer
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["healthy", "sales"],
)
def daily_sales_etl():
    @task
    def extract_sales_data() -> list[dict]:
        return [
            {"order_id": 1, "amount": 129.99},
            {"order_id": 2, "amount": 54.50},
            {"order_id": 3, "amount": 899.00},
        ]

    @task
    def transform_sales_data(orders: list[dict]) -> dict:
        total = sum(order["amount"] for order in orders)
        return {"order_count": len(orders), "total_revenue": round(total, 2)}

    @task
    def load_sales_summary(summary: dict) -> None:
        print(f"Loaded daily sales summary: {summary}")

    load_sales_summary(transform_sales_data(extract_sales_data()))


daily_sales_etl()
