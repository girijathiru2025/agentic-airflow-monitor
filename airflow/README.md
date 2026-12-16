# airflow/

Local Airflow 2.10 (LocalExecutor + Postgres, via Docker Compose) with three
sample DAGs used to exercise the diagnosis agent built in later phases.

## Why LocalExecutor, not Celery

The official Airflow docker-compose ships with CeleryExecutor + Redis +
Flower by default. This project only ever runs one DAG at a time on one
machine, so that's unnecessary complexity — LocalExecutor + Postgres is the
whole story and it's easier to explain in an interview.

## Why pinned to Airflow 2.10

The MCP server (Phase 3) talks to Airflow's REST API with HTTP basic auth.
That's the stable `/api/v1` API in the 2.x line. Airflow 3.x reworked the API
significantly, so pinning to 2.10 keeps the MCP server's contract simple and
well-documented.

## The three DAGs

| DAG | Behavior | Root cause |
|---|---|---|
| `daily_sales_etl` | Always succeeds | — (control case; the agent should leave it alone) |
| `broken_revenue_report` | Fails on the 2nd task | Schema drift: the report's SQL still selects a column (`region`) that an upstream migration renamed to `market_segment` |
| `broken_file_ingestion` | Fails on the 1st task | Missing upstream dependency: an external export file the DAG expects is never created |

Two different broken DAGs on purpose — the diagnosis agent needs more than
one root-cause pattern to actually demonstrate reasoning, not just log
pattern-matching against a single failure signature.

## Running it

```bash
cd airflow
cp .env.example .env
docker compose up airflow-init      # one-off: migrate db + create the airflow/airflow admin user
docker compose up -d                # start webserver (localhost:8080) + scheduler
```

Log in at http://localhost:8080 with `airflow` / `airflow`, then trigger each
DAG manually (they use `schedule=None`, so nothing runs until you do).

To tear down: `docker compose down` (add `-v` to also drop the Postgres
volume and start fully fresh next time).
