"""Sync daily exchange rates from the rates provider."""
from __future__ import annotations

from datetime import datetime

import requests

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "finance-data", "retries": 0}
RATES_URL = "https://rates.example.com/v1/latest"


@dag(
    dag_id="exchange_rate_sync",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
)
def exchange_rate_sync():
    @task
    def fetch_rates() -> dict:
        resp = requests.get(RATES_URL, params={"base": "USD"}, timeout=30)
        resp.raise_for_status()
        return resp.json()["rates"]

    @task
    def store_rates(rates: dict) -> None:
        print(f"Stored {len(rates)} rates")

    store_rates(fetch_rates())


exchange_rate_sync()
