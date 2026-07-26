"""Agentic Airflow Monitor — Airflow MCP server package.

Wraps the Airflow REST API and exposes it as Model Context Protocol (MCP) tools
that the agent can call. This is the *tool / data-access layer* — it knows how to
talk to Airflow, but does no reasoning of its own. (Built in Phase 3.)
"""
