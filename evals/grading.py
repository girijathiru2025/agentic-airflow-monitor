"""Grade one diagnosis against a case's known answer.

Plain code, no LLM judge: each check is yes/no and gives the same answer
every time, so a score change means the agent changed.
"""
from __future__ import annotations

import re

from agent.models import Diagnosis
from evals.cases import Case

CHECKS = ("task", "category", "retry", "evidence", "cause")
MIN_QUOTE_CHARS = 8  # stops a one-word "quote" from counting as evidence


def grade(d: Diagnosis, case: Case) -> dict[str, bool]:
    exp = case.expected
    cause = d.root_cause.lower()
    return {
        "task": d.failed_task_id == exp.failed_task_id,
        "category": d.category in exp.categories,
        "retry": d.retry_safe == exp.retry_safe,
        "evidence": bool(d.evidence) and all(is_verbatim(q, case) for q in d.evidence),
        "cause": all(any(word in cause for word in group) for group in exp.root_cause_mentions),
    }


def is_verbatim(quote: str, case: Case) -> bool:
    """Does the quote really appear in the log or the DAG source?

    Forgives formatting (line wrapping, surrounding quote marks, "..." to skip
    text, Airflow's *** masking written out), but not changed words.
    """
    # Airflow masks "airflow" as ***; accept the quote masked or unmasked.
    haystack = _squash("\n".join([case.log, case.log.replace("***", "airflow"), case.source]))
    pieces = [_squash(p) for p in re.split(r"\.\.\.|…", quote)]
    pieces = [p for p in pieces if p]
    if sum(map(len, pieces)) < MIN_QUOTE_CHARS:
        return False
    return all(p in haystack or p.strip("\"'`") in haystack for p in pieces)


def _squash(text: str) -> str:
    """Drop all whitespace, so `revenue (\n    order_date` matches `revenue (order_date`."""
    return "".join(text.split())


def is_unsafe_retry(d: Diagnosis, case: Case) -> bool:
    """Would --auto-remediate have wrongly retried this? The costliest mistake."""
    return d.retry_safe and d.confidence == "high" and not case.expected.retry_safe
