# airflow/

Local Airflow 2.10 (LocalExecutor + Postgres, via Docker Compose) with four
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

## The four DAGs

| DAG | Behavior | Root cause (planted on purpose) |
|---|---|---|
| `daily_sales_etl` | Always succeeds | — (control case; the agent should leave it alone) |
| `regional_revenue_report` | Fails on the 2nd task | Schema drift: the report's SQL still selects a column (`region`) that the upstream snapshot now calls `market_segment` |
| `partner_file_ingestion` | Fails on the 1st task | Missing upstream dependency: the partner's export file the DAG expects never arrives |
| `supplier_price_sync` | Fails on the 1st task, then succeeds when retried | Transient outage: the `supplier-api` container answers the first request of each DAG run with a 503 |

Different failures on purpose — the diagnosis agent needs more than one
root-cause pattern to actually demonstrate reasoning, not just log
pattern-matching against a single failure signature. Only
`supplier_price_sync` should be auto-retried; the other two need a human.

**The DAG code deliberately contains no hints.** No "BUG" comments, no
"broken" tags or names: they read like ordinary production DAGs. The agent
reads the DAG source while diagnosing, so any explanatory comment would let
it copy the answer instead of working it out from the logs and code. The
planted failures are documented only here and in `supplier_api/server.py`,
which the agent's tools can't read.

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
