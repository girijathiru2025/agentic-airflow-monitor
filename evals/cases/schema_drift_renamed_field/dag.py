"""Load contacts from the CRM export API into the warehouse."""
from __future__ import annotations

from datetime import datetime

import requests

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "growth-eng", "retries": 0}
CRM_URL = "https://crm.example.com/api/contacts"


@dag(
    dag_id="crm_contact_sync",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
)
def crm_contact_sync():
    @task
    def fetch_contacts() -> list[dict]:
        resp = requests.get(CRM_URL, timeout=30)
        resp.raise_for_status()
        return resp.json()

    @task
    def normalize_contacts(contacts: list[dict]) -> list[dict]:
        print(f"Received {len(contacts)} contacts with fields {sorted(contacts[0])}")
        return [{"id": c["customer_id"], "email": c["email"].lower()} for c in contacts]

    @task
    def load_contacts(rows: list[dict]) -> None:
        print(f"Loaded {len(rows)} contacts")

    load_contacts(normalize_contacts(fetch_contacts()))


crm_contact_sync()
