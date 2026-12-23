"""The structured diagnosis Claude must return.

This Pydantic model does double duty:
  1. It's sent to the API as a JSON schema (structured outputs), so Claude's
     final answer is *guaranteed* to have exactly these fields and types.
  2. It validates that answer back into a typed Python object.

The field descriptions are part of the schema Claude sees, so they're
written as instructions to the model.
"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

RootCauseCategory = Literal[
    "schema_drift",
    "bad_sql",
    "missing_upstream_data",
    "timeout",
    "out_of_memory",
    "dependency_or_environment",
    "code_bug",
    "transient_infrastructure",
    "unknown",
]

# Sent to Claude in the `category` field's description. Comments next to the
# names above would NOT reach the model: only the schema does.
CATEGORY_DEFINITIONS: dict[str, str] = {
    "schema_drift": "the code expects a column, field or table that the data it reads does not have "
                    "(renamed, removed or retyped), even if it surfaces as a SQL error or a KeyError",
    "bad_sql": "the SQL text itself is wrong whatever the data looks like, e.g. invalid syntax or faulty query logic",
    "missing_upstream_data": "an input file, table or partition never arrived",
    "timeout": "the task exceeded its execution timeout",
    "out_of_memory": "the process ran out of memory or was killed by the OS or container",
    "dependency_or_environment": "missing package, bad connection or credential, or wrong configuration",
    "code_bug": "a deterministic error in the task's own non-SQL code that no more specific category covers",
    "transient_infrastructure": "network blip, flaky external service, or worker restart",
    "unknown": "the evidence does not support any other category",
}


class Diagnosis(BaseModel):
    # extra="forbid" -> "additionalProperties": false in the JSON schema,
    # which structured outputs requires.
    model_config = ConfigDict(extra="forbid")

    failed_task_id: str = Field(description="The task_id of the task that actually failed (not upstream_failed ones).")
    category: RootCauseCategory = Field(
        description="The single best-fitting root-cause category. "
        + " ".join(f"{name}: {meaning}." for name, meaning in CATEGORY_DEFINITIONS.items())
    )
    root_cause: str = Field(description="1-3 sentences: what went wrong and why, in plain language for an on-call engineer.")
    evidence: list[str] = Field(description="2-4 short verbatim quotes from the task log or DAG source that support the diagnosis.")
    confidence: Literal["high", "medium", "low"] = Field(description="high = the logs state the cause unambiguously; low = educated guess.")
    suggested_fix: str = Field(description="Concrete next step(s) to fix it, e.g. the exact code/SQL change or who/what to check upstream.")
    retry_safe: bool = Field(description="True ONLY if re-running the failed task as-is, with no code or data change, is likely to succeed (i.e. the failure looks transient).")
    retry_rationale: str = Field(description="One sentence explaining the retry_safe decision.")
