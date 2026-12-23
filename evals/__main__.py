"""Measure the agent's diagnoses: `python -m evals`. Calls the real Claude API.

    python -m evals                              # every case, 3 times each
    python -m evals --repeat 10 --case schema_drift_revenue

Repeats matter: Claude can answer the same case differently each time, and one
lucky run proves little. Airflow and Docker are not needed (see evals/cases.py).

Exit codes: 0 = finished; 1 = something errored, or an unsafe retry was
recommended. A low score alone still exits 0.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from collections import Counter
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from pathlib import Path

import anthropic

from agent.config import Settings
from agent.investigator import InvestigationError, investigate
from evals.cases import Case, load_cases, replay
from evals.grading import CHECKS, grade, is_unsafe_retry

# One "HTTP Request" line per Claude call would bury the progress output.
for _name in ("httpx", "httpx2"):
    logging.getLogger(_name).setLevel(logging.WARNING)

RESULTS_DIR = Path(__file__).parent / "results"
SAMPLE_TIMEOUT_SECONDS = 300
# $ per million (input, output) tokens. Ignores prompt-cache pricing, so the
# printed cost is approximate.
PRICES = {"claude-haiku-5-5": (0.10, 0.50)}


@dataclass
class Sample:
    """One attempt at one case."""
    case: str
    attempt: int
    checks: dict[str, bool] | None = None
    unsafe_retry: bool = False
    diagnosis: dict | None = None
    tool_calls: list[str] | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    error: str | None = None  # no diagnosis at all; reported apart from wrong answers

    @property
    def passed(self) -> bool:
        return self.checks is not None and all(self.checks.values())


async def run_sample(claude, tools, settings: Settings, case: Case, attempt: int) -> Sample:
    try:
        inv = await asyncio.wait_for(
            investigate(claude, tools, settings, case.dag_id, case.dag_run_id), SAMPLE_TIMEOUT_SECONDS)
    except (InvestigationError, anthropic.APIError, ValueError, TimeoutError) as exc:
        return Sample(case.name, attempt, error=f"{type(exc).__name__}: {exc}")
    d = inv.diagnosis
    return Sample(
        case.name, attempt, checks=grade(d, case), unsafe_retry=is_unsafe_retry(d, case),
        diagnosis=d.model_dump(), tool_calls=inv.tool_calls,
        input_tokens=inv.input_tokens, output_tokens=inv.output_tokens,
    )


async def run_eval(claude, settings: Settings, cases: list[Case], repeat: int, concurrency: int = 4) -> list[Sample]:
    limit = asyncio.Semaphore(concurrency)

    async with replay(cases) as tools:
        async def one(case: Case, attempt: int) -> Sample:
            async with limit:
                sample = await run_sample(claude, tools, settings, case, attempt)
            status = "ERROR" if sample.error else "pass" if sample.passed else "FAIL"
            print(f"  {status:<5} {case.name} #{attempt}")
            return sample

        # Try one first, so a bad API key or model name fails once, not N times.
        jobs = [(case, n) for case in cases for n in range(1, repeat + 1)]
        first = await one(*jobs[0])
        if first.error:
            print("  First attempt errored; stopping here.")
            return [first]
        return [first, *await asyncio.gather(*(one(*job) for job in jobs[1:]))]


def report(samples: list[Sample], model: str) -> str:
    lines = []
    names = list(dict.fromkeys(s.case for s in samples))
    width = max(map(len, names))
    lines.append(f"{'CASE':<{width}}  PASS   " + " ".join(f"{c:<8}" for c in CHECKS) + "  CATEGORIES GIVEN")
    for name in names:
        done = [s for s in samples if s.case == name and s.checks]
        n = len(done)
        given = Counter(s.diagnosis["category"] for s in done)
        lines.append(
            f"{name:<{width}}  {f'{sum(s.passed for s in done)}/{n}':<6} "
            + " ".join(f"{f'{sum(s.checks[c] for s in done)}/{n}':<8}" for c in CHECKS)
            + "  " + ", ".join(f"{c} x{k}" for c, k in given.most_common())
        )

    done = [s for s in samples if s.checks]
    errors = [s for s in samples if s.error]
    if done:
        passed = sum(s.passed for s in done)
        lines.append(f"\nPassed every check: {passed}/{len(done)} ({passed / len(done):.0%})")
    lines.append(f"Unsafe retries (would have auto-retried a failure that needs a fix): {sum(s.unsafe_retry for s in samples)}")
    lines.append(f"Errors (no diagnosis, not counted above): {len(errors)}")
    tokens_in, tokens_out = sum(s.input_tokens for s in samples), sum(s.output_tokens for s in samples)
    cost = ""
    if model in PRICES:
        price_in, price_out = PRICES[model]
        cost = f" | about ${(tokens_in * price_in + tokens_out * price_out) / 1e6:.3f}"
    lines.append(f"Tokens in/out: {tokens_in}/{tokens_out}{cost}")

    for s in errors:
        lines.append(f"\nERROR {s.case} #{s.attempt}: {s.error}")
    for s in done:
        if not s.passed:
            missed = ", ".join(c for c in CHECKS if not s.checks[c])
            d = s.diagnosis
            lines.append(f"\nFAIL {s.case} #{s.attempt}: {missed}")
            lines.append(f"  said: {d['category']}, retry_safe={d['retry_safe']}, confidence={d['confidence']}")
            lines.append(f"  root cause: {d['root_cause']}")
            if not s.checks["evidence"]:
                lines += [f"  evidence: {q}" for q in d["evidence"]]
    return "\n".join(lines)


def save(samples: list[Sample], model: str, directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    path = directory / f"{now:%Y%m%dT%H%M%SZ}.json"
    data = {"model": model, "finished_at": now.isoformat(timespec="seconds"), "samples": [asdict(s) for s in samples]}
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return path


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def main(argv: list[str] | None = None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    cases = load_cases()
    parser = argparse.ArgumentParser(prog="python -m evals", description="Score the agent on failures with known answers.")
    parser.add_argument("--case", action="append", choices=[c.name for c in cases], help="only this case (repeatable)")
    parser.add_argument("--repeat", type=_positive, default=3, metavar="N", help="attempts per case (default 3)")
    parser.add_argument("--model", help="override ANTHROPIC_MODEL")
    args = parser.parse_args(argv)

    settings = Settings.from_env()
    if args.model:
        settings = replace(settings, model=args.model)
    if args.case:
        cases = [c for c in cases if c.name in args.case]

    print(f"Model: {settings.model} | {len(cases)} case(s) x {args.repeat} = {len(cases) * args.repeat} diagnoses")
    try:
        claude = anthropic.AsyncAnthropic()
    except anthropic.AnthropicError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    samples = asyncio.run(run_eval(claude, settings, cases, args.repeat))
    print("\n" + report(samples, settings.model))
    print(f"\nFull diagnoses saved to {save(samples, settings.model, RESULTS_DIR)}")
    return 1 if any(s.error or s.unsafe_retry for s in samples) else 0


if __name__ == "__main__":
    sys.exit(main())
