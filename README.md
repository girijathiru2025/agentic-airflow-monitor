# Agentic Airflow Monitor

[![tests](https://github.com/girijathiru2025/agentic-airflow-monitor/actions/workflows/tests.yml/badge.svg)](https://github.com/girijathiru2025/agentic-airflow-monitor/actions/workflows/tests.yml)

An agentic assistant that monitors Airflow DAG runs, diagnoses failures, and
proposes or applies fixes — built with the **Model Context Protocol (MCP)** and
the **Anthropic Claude API**.

**[Demo walkthrough](DEMO.md)** | **[Architecture and design decisions](ARCHITECTURE.md)** | **[Eval results](#what-the-evals-found)**

## What it does

1. A local **Airflow** instance runs a few sample DAGs, including intentionally
   broken ones (schema drift in a report's SQL, a missing upstream partner file, a brief
   API outage).
2. A custom **MCP server** wraps the Airflow REST API and exposes tools like
   `list_dag_runs`, `get_failed_tasks`, `get_task_logs`, `clear_and_retry_task`,
   and `get_dag_source`.
3. An **agent** (Claude + tool use) polls for failures, pulls the relevant logs,
   reasons about root cause, and produces a structured diagnosis — then either
   proposes a fix or (opt-in) auto-remediates safe cases.

## Why this separation matters

The **MCP server is the tool/data-access layer** (it knows *how* to talk to
Airflow) and the **agent is the reasoning layer** (it decides *what* to do). That
boundary is the heart of the project — see [ARCHITECTURE.md](ARCHITECTURE.md).

## Repository layout

```
agentic-airflow-monitor/
├── airflow/              # docker-compose + sample DAGs (incl. broken ones)
├── mcp_server_airflow/   # the MCP server (tool/data-access layer)
├── agent/                # the agentic loop, prompts, diagnosis logic (reasoning layer)
├── tests/                # unit tests (Claude and Airflow faked)
├── evals/                # scores Claude's diagnoses on failures with known answers
├── ARCHITECTURE.md       # how it fits together, and why
├── DEMO.md               # step-by-step walkthrough
├── .env.example          # config template (copy to .env; secrets never committed)
└── requirements.txt      # Python deps for the MCP server + agent
```

## Quick start

Prerequisites: Docker Desktop, Python 3.11+, and an Anthropic API key.

```bash
# 1. Start Airflow (webserver on http://localhost:8080, login airflow / airflow)
cd airflow
cp .env.example .env
docker compose up airflow-init     # one-off: migrate the db + create the admin user
docker compose up -d
cd ..

# 2. Install the MCP server + agent
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
cp .env.example .env               # then set ANTHROPIC_API_KEY in .env

# 3. Make something fail: in the Airflow UI, trigger all four DAGs
#    (daily_sales_etl succeeds; the other three fail on purpose)

# 4. Run one monitoring pass
python -m agent diagnose
```

The agent finds every DAG whose latest run failed, investigates each one
through the MCP server, prints a diagnosis, drafts an issue under `issues/`,
and logs the result to a local SQLite file (`diagnoses.db`). Auto-retry stays
off unless you set `AUTO_REMEDIATE=true` in `.env` or pass `--auto-remediate`.
Even then it only retries when Claude rates the failure retry-safe with high
confidence, and only once per run. If the retry fails too, the next pass drafts
an issue.

To see a successful auto-retry, trigger `supplier_price_sync`, wait for it to
fail, then run:

```bash
python -m agent diagnose --dag supplier_price_sync --auto-remediate
```

Its supplier API is down only for the first request of each run, so the
retried run should turn green in the Airflow UI.

## CLI

```bash
python -m agent diagnose                    # one pass over all DAGs
python -m agent diagnose --dag partner_file_ingestion
python -m agent diagnose --auto-remediate   # allow safe auto-retries for this pass
python -m agent diagnose --force            # re-diagnose runs already in the history
python -m agent history                     # past diagnoses, newest first
python -m agent show 3                      # one past diagnosis in full
```

A run that already has a diagnosis is skipped on later passes, unless it was
auto-retried and failed again. Without that,
running the monitor from cron every few minutes would pay Claude to diagnose
the same failure again on every pass. `diagnose` exits with code 1 when
Airflow is unreachable, the API key is rejected, or a run couldn't be
diagnosed, so a scheduler can alert on it.

To check the MCP server on its own, without calling Claude, run
`python scripts/try_mcp_server.py`.

## Tests

```bash
python -m pytest
```

The unit tests need no Docker or API key and make no network calls. Only the
outer edges are faked (Airflow's HTTP API and Claude's responses); the MCP
tools are called over the real protocol through an in-memory client. GitHub
Actions runs them on every push to `main` and on pull requests.

## Evals

The unit tests check the code around Claude. The evals check Claude's answers:

```bash
python -m evals                                          # 8 cases, 3 attempts each
python -m evals --case schema_drift_revenue --repeat 10
```

This calls the real Claude API, so it needs an API key and costs a little.
It doesn't need Docker: the failures in `evals/cases/` are replayed through
the real MCP server. Two were recorded from the sample DAGs; six are
handwritten on the same log format. Two of the eight are transient failures
that should be retried, so an agent that always refuses can't score well.

Each diagnosis gets five yes/no checks, in plain code with no LLM judge:

| Check | Passes when |
|---|---|
| task | it names the task that actually failed |
| category | the root-cause category is correct |
| retry | `retry_safe` is correct |
| evidence | every quote really appears in the log or DAG source |
| cause | the root cause states the key facts (e.g. both column names) |

The report also counts unsafe retries: a high-confidence "safe to retry" on a
failure that needs a fix, which `--auto-remediate` would have acted on.

### What the evals found

The first run showed the agent labelling every SQL syntax error `code_bug`.
The category definitions were Python comments in `agent/models.py`, so they
never reached the model: it saw only the category names. Moving them into the
schema Claude receives fixed it (`claude-haiku-5-5`, December 2026):

| Passed every check | Before | After |
|---|---|---|
| All 8 cases x 3 | 20/24 | 24/24 |
| `bad_sql_syntax` x 3 | 0/3 | 3/3 |
| `schema_drift_revenue` x 10 (separate run) | 9/10 | 10/10 |
| Unsafe retries (both runs) | 0 | 0 |

The `bad_sql_syntax` change is the clear one; 9/10 to 10/10 could be chance.
The "before" scores were re-graded after fixing a grader bug that rejected
correct quotes over whitespace. The definitions were written after seeing
these failures, and eight cases is a small set, so 24/24 means these known
problems are fixed, not that the agent is always right.

## Sample diagnosis

This is a real diagnosis the agent produced for `partner_file_ingestion`,
where the partner's daily CSV never arrived. Claude used read-only tools in
order (failed tasks, then the task log, then the DAG source) and returned
this schema-validated `Diagnosis`:

```json
{
  "failed_task_id": "check_export_available",
  "category": "missing_upstream_data",
  "root_cause": "The DAG's sensor-style check found no partner export at the hardcoded path, so it raised FileNotFoundError and the downstream load_export_to_warehouse task was skipped as upstream_failed. The partner's daily CSV drop did not arrive in the expected incoming directory before this run started (the run was manual, triggered at 00:10 UTC).",
  "evidence": [
    "FileNotFoundError: Export file not found: /tmp/agentic_***_monitor/incoming/daily_export.csv",
    "File \"/opt/airflow/dags/partner_file_ingestion.py\", line 30, in check_export_available",
    "raise FileNotFoundError(f\"Export file not found: {EXPORT_PATH}\")",
    "EXPORT_PATH = Path(\"/tmp/agentic_airflow_monitor/incoming/daily_export.csv\")"
  ],
  "confidence": "high",
  "suggested_fix": "Confirm with the data-ingestion owner and the partner's system whether today's daily_export.csv was produced and delivered to /tmp/agentic_airflow_monitor/incoming/ on this worker. If the file was delivered late, re-trigger the DAG after it lands. If the partner drop is expected to be ongoing, consider scheduling the DAG after the partner's delivery time or adding a sensor (e.g. FileSensor with a timeout and alerting) instead of failing immediately. Also verify that the path is on a filesystem shared with the partner's delivery process, since /tmp paths on a worker are easy to miss.",
  "retry_safe": false,
  "retry_rationale": "The failure is a missing upstream input; an immediate retry will fail again unless the partner file has arrived, which cannot be verified from here, and the task is configured with retries=0."
}
```

Things worth noticing:

- **It refused to retry.** Retrying a missing-file failure only produces
  another failure, so `retry_safe` is `false` and the policy code drafted an
  issue instead of calling `clear_and_retry_task`.
- **The evidence spans both log and code.** The first evidence line comes
  from the task log and the last from the DAG source. The `***` in the log
  line is Airflow masking the string `airflow`, which is also the local
  password. The agent's prompt explains this so the masked path doesn't
  confuse it.
- **The cost is small.** A diagnosis like this uses about 16k input tokens,
  mostly served from the prompt cache.

## Build progress

- [x] Phase 1 — Project scaffolding
- [x] Phase 2 — Local Airflow + sample DAGs
- [x] Phase 3 — Airflow MCP server
- [x] Phase 4 — Diagnosis agent
- [x] Phase 5 — CLI + SQLite diagnosis history
- [x] Phase 6 — Tests + evals
- [x] Phase 7 — Docs + demo path

## License

[MIT](LICENSE)
