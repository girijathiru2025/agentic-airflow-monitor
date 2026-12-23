"""Import yesterday's ad spend from the ads platform."""
from __future__ import annotations

from datetime import datetime

import requests
from airflow.models import Variable

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "marketing-data", "retries": 0}
ADS_URL = "https://ads.example.com/v2/spend"


@dag(
    dag_id="ad_spend_import",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
)
def ad_spend_import():
    @task
    def fetch_spend() -> list[dict]:
        token = Variable.get("ads_api_token")
        resp = requests.get(ADS_URL, headers={"Authorization": f"Bearer {token}"}, timeout=30)
        if not resp.ok:
            print(f"Ads API responded: {resp.text}")
        resp.raise_for_status()
        return resp.json()

    @task
    def load_spend(rows: list[dict]) -> None:
        print(f"Loaded {len(rows)} rows")

    load_spend(fetch_spend())


ad_spend_import()
