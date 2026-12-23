"""Total spend per customer for the loyalty dashboard."""
from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "analytics-eng", "retries": 0}


@dag(
    dag_id="customer_spend_rollup",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
)
def customer_spend_rollup():
    @task
    def load_orders() -> list[dict]:
        return [
            {"customer": "a-101", "amount": 40.0},
            {"customer": "b-202", "amount": 15.5},
        ]

    @task
    def total_spend(orders: list[dict]) -> dict:
        totals: dict[str, float] = {}
        for customer, amount in orders.items():
            totals[customer] = totals.get(customer, 0) + amount
        return totals

    @task
    def publish_totals(totals: dict) -> None:
        print(f"Published totals for {len(totals)} customers")

    publish_totals(total_spend(load_orders()))


customer_spend_rollup()
