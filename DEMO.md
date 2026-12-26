# Demo

A walkthrough in three parts: one failure the agent fixes, two it correctly
refuses to retry, and the evals that measure it. It makes three diagnoses,
which costs about a cent with `claude-haiku-5-5`.

Commands are for PowerShell, run from the repo root. On macOS or Linux, only
the activate command differs: `source .venv/bin/activate`.

## Before you start

Finish the [Quick start](README.md#quick-start) once, then:

```powershell
.venv\Scripts\Activate.ps1
docker compose -f airflow/docker-compose.yaml up -d
docker compose -f airflow/docker-compose.yaml ps
python -m pytest
```

`supplier-api`, the webserver and the scheduler should be up. Open
http://localhost:8080 (`airflow` / `airflow`).

## 1. Break things

Trigger all four DAGs with the ▶ button. Within a minute, `daily_sales_etl`
turns green and the other three turn red.

Trigger new runs for every demo: the agent skips runs it has already diagnosed.

> **Say:** "Three pipelines failed for three different reasons. Someone on call
> would now open each log and decide what to do."

## 2. Let the agent investigate

```powershell
python -m agent diagnose --auto-remediate
```

| DAG | Expected category | Retry safe | Action |
|---|---|---|---|
| `supplier_price_sync` | `transient_infrastructure` | True | `retried` |
| `partner_file_ingestion` | `missing_upstream_data` | False | `issue_drafted` |
| `regional_revenue_report` | `schema_drift` | False | `issue_drafted` |

While it runs, point at the `tool:` lines.

> **Say:** "Claude chooses which tools to call. It only has read-only ones, so
> it can't change anything while investigating."

## 3. Show the retry

Refresh Airflow. `supplier_price_sync` is now green, and its `fetch_prices`
task succeeded on the second attempt. The other two are still red.

> **Say:** "It retried the brief outage and left the other two alone, because
> retrying a missing file or a renamed column just fails again. Claude
> recommends, but this one line of Python decides."

Show `should_auto_retry` in `agent/remediation.py`.

## 4. Show what a human gets

```powershell
python -m agent history
python -m agent show <ID>
```

Use the ID of the `regional_revenue_report` row. Then open its newest file in
`issues/`.

> **Say:** "The issue has the cause, quotes from the log and code, and a
> suggested fix."

Run the diagnosis again to show that nothing is diagnosed twice:

```powershell
python -m agent diagnose
```

## 5. Show how you know it works

Open [What the evals found](README.md#what-the-evals-found). To run one case
live (well under a cent):

```powershell
python -m evals --case bad_sql_syntax --repeat 1
```

> **Say:** "My evals showed it mislabelling every SQL syntax error. The category
> definitions were Python comments, so they never reached the model. I fixed
> that and measured again: 0 out of 3 became 3 out of 3."

## Likely questions

**Why not just use Airflow's own retries?**
For a task you know is flaky, you should. The agent helps when nobody knows yet
whether a failure is worth retrying, and it explains the ones that aren't.

**What if Claude is wrong?**
Auto-retry is off by default and needs high confidence. A wrong retry re-runs
only failed tasks and the ones after them, never tasks that succeeded, and
happens at most once per run; after that, a human gets an issue. That is
still a risk for tasks that aren't safe to run twice. The evals count unsafe
retries separately.

**Why MCP?**
It keeps Airflow access separate from reasoning. Any MCP client can use the
server, and the agent never imports its code.

**What would you change for production?**
Start with [Known limits](ARCHITECTURE.md#known-limits).

## If something goes wrong

| Problem | Fix |
|---|---|
| `skip ...: run already diagnosed` | Trigger the DAG again, or add `--force` |
| `Could not reach Airflow` | Start the containers and wait a minute |
| A new DAG isn't listed | Airflow can take up to 5 minutes to find new files |
| `supplier_price_sync` shows `issue_drafted` | Claude's confidence wasn't high, or auto-remediate was off |
| `Anthropic rejected the API key` | Check `ANTHROPIC_API_KEY` in `.env` |
