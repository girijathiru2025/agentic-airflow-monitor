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
    "schema_drift",            # code expects columns/fields that changed upstream
    "bad_sql",                 # SQL syntax/logic error not caused by a schema change
    "missing_upstream_data",   # an input file/table/partition never arrived
    "timeout",                 # task exceeded its execution timeout
    "out_of_memory",           # OOM / killed by the OS or container
    "dependency_or_environment",  # missing package, bad connection/credential, config
    "code_bug",                # other deterministic error in the task's own code
    "transient_infrastructure",  # network blip, flaky external service, worker restart
    "unknown",
]


class Diagnosis(BaseModel):
    # extra="forbid" -> "additionalProperties": false in the JSON schema,
    # which structured outputs requires.
    model_config = ConfigDict(extra="forbid")

    failed_task_id: str = Field(description="The task_id of the task that actually failed (not upstream_failed ones).")
    category: RootCauseCategory = Field(description="The single best-fitting root-cause category.")
    root_cause: str = Field(description="1-3 sentences: what went wrong and why, in plain language for an on-call engineer.")
    evidence: list[str] = Field(description="2-4 short verbatim quotes from the task log or DAG source that support the diagnosis.")
    confidence: Literal["high", "medium", "low"] = Field(description="high = the logs state the cause unambiguously; low = educated guess.")
    suggested_fix: str = Field(description="Concrete next step(s) to fix it, e.g. the exact code/SQL change or who/what to check upstream.")
    retry_safe: bool = Field(description="True ONLY if re-running the failed task as-is, with no code or data change, is likely to succeed (i.e. the failure looks transient).")
    retry_rationale: str = Field(description="One sentence explaining the retry_safe decision.")
