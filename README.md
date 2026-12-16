# Agentic Airflow Monitor

An agentic assistant that monitors Airflow DAG runs, diagnoses failures, and
proposes or applies fixes — built with the **Model Context Protocol (MCP)** and
the **Anthropic Claude API**.

> ⚠️ **Work in progress.** This project is being built in phases. This README is
> a stub and will be finalized (architecture diagram, sample diagnosis output,
> full setup + demo walkthrough) in the last phase.

## What it does

1. A local **Airflow** instance runs a few sample DAGs, including intentionally
   broken ones (bad SQL, missing upstream file, timeout).
2. A custom **MCP server** wraps the Airflow REST API and exposes tools like
   `list_dag_runs`, `get_failed_tasks`, `get_task_logs`, `clear_and_retry_task`,
   and `get_dag_source`.
3. An **agent** (Claude + tool use) polls for failures, pulls the relevant logs,
   reasons about root cause, and produces a structured diagnosis — then either
   proposes a fix or (opt-in) auto-remediates safe cases.

## Why this separation matters

The **MCP server is the tool/data-access layer** (it knows *how* to talk to
Airflow) and the **agent is the reasoning layer** (it decides *what* to do). That
boundary is the heart of the project — see `ARCHITECTURE.md` (added in Phase 7).

## Repository layout

```
agentic-airflow-monitor/
├── airflow/              # docker-compose + sample DAGs (incl. broken ones)
├── mcp_server_airflow/   # the MCP server (tool/data-access layer)
├── agent/                # the agentic loop, prompts, diagnosis logic (reasoning layer)
├── tests/                # tests for MCP tools + agent reasoning
├── .env.example          # config template (copy to .env; secrets never committed)
└── requirements.txt      # Python deps for the MCP server + agent
```

## Setup (preview)

```bash
python -m venv .venv && source .venv/bin/activate   # or .venv\Scripts\Activate.ps1 on Windows
pip install -r requirements.txt
cp .env.example .env        # then add your ANTHROPIC_API_KEY
```

Full setup and the one-command demo path land in Phase 7.

## Build progress

- [x] Phase 1 — Project scaffolding
- [x] Phase 2 — Local Airflow + sample DAGs
- [x] Phase 3 — Airflow MCP server
- [ ] Phase 4 — Diagnosis agent
- [ ] Phase 5 — CLI interface
- [ ] Phase 6 — Tests
- [ ] Phase 7 — Docs + demo path
