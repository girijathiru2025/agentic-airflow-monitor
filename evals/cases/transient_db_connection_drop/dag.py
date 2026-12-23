"""Record daily row counts for the main warehouse tables."""
from __future__ import annotations

from datetime import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "data-platform", "retries": 0}


@dag(
    dag_id="warehouse_row_counts",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
)
def warehouse_row_counts():
    @task
    def count_orders() -> int:
        conn = PostgresHook(postgres_conn_id="warehouse").get_conn()
        with conn.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM orders")
            return cursor.fetchone()[0]

    @task
    def publish_counts(orders: int) -> None:
        print(f"orders: {orders}")

    publish_counts(count_orders())


warehouse_row_counts()
