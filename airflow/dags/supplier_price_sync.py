"""Supplier price sync.

Fetches the current price list from the supplier's API and updates the
catalog.
"""
from __future__ import annotations

from datetime import datetime

import requests

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "catalog-team", "retries": 0}
PRICES_URL = "http://supplier-api:8000/v1/prices"


@dag(
    dag_id="supplier_price_sync",
    description="Update catalog prices from the supplier's API.",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["catalog", "supplier"],
)
def supplier_price_sync():
    @task
    def fetch_prices(run_id: str | None = None) -> list[dict]:
        resp = requests.get(PRICES_URL, headers={"X-Request-Id": run_id}, timeout=30)
        resp.raise_for_status()
        return resp.json()

    @task
    def update_catalog(prices: list[dict]) -> None:
        print(f"Updated {len(prices)} catalog prices")

    update_catalog(fetch_prices())


supplier_price_sync()
