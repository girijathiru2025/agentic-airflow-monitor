"""Agentic Airflow Monitor — diagnosis agent package.

The *reasoning layer*. Uses Claude with tool use to poll for failed DAG runs
(via the Airflow MCP server), pull logs, reason about root cause, produce a
structured diagnosis, and either propose or apply a fix. (Built in Phase 4.)
"""
