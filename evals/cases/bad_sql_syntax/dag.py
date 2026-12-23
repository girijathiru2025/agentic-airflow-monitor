"""Daily on-hand inventory by SKU."""
from __future__ import annotations

from datetime import datetime

import sqlite3

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "supply-chain", "retries": 0}
DB_PATH = "/opt/data/inventory.db"


@dag(
    dag_id="inventory_snapshot",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
)
def inventory_snapshot():
    @task
    def snapshot_inventory() -> list:
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.execute("SELECT sku, SUM(quantity) AS on_hand, FROM stock GROUP BY sku")
        return cursor.fetchall()

    @task
    def publish_snapshot(rows: list) -> None:
        print(f"Published {len(rows)} SKUs")

    publish_snapshot(snapshot_inventory())


inventory_snapshot()
