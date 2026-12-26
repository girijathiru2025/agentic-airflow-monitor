"""The agentic loop: Claude investigates ONE failed DAG run.

This is the reasoning layer. The loop is written out by hand (rather than
using the SDK's tool runner) so every step is visible and explainable:

    send request -> Claude either
        (a) asks for tools  -> we run them via MCP, send results back, repeat
        (b) finishes        -> its final text is a JSON Diagnosis (structured output)

Guardrails:
  * only read-only tools are offered, so investigation can never change Airflow;
  * a cap on tool rounds, so a confused model can't loop forever (or run up cost);
  * structured outputs, so the final answer always matches the Diagnosis schema.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import anthropic

from agent.config import Settings
from agent.mcp_bridge import AirflowTools
from agent.models import Diagnosis
from agent.prompts import SYSTEM_PROMPT, investigation_request


class InvestigationError(Exception):
    """The agent could not produce a diagnosis (loop cap, refusal, truncation...)."""


@dataclass
class Investigation:
    diagnosis: Diagnosis
    tool_calls: list[str] = field(default_factory=list)  # e.g. "get_task_logs(task_id=...)"
    input_tokens: int = 0
    output_tokens: int = 0


def _describe_call(name: str, args: dict) -> str:
    shown = ", ".join(f"{k}={v!r}" for k, v in args.items() if k not in {"dag_id", "dag_run_id"})
    return f"{name}({shown})"


async def investigate(
    claude: anthropic.AsyncAnthropic,
    tools: AirflowTools,
    settings: Settings,
    dag_id: str,
    dag_run_id: str,
    on_tool_call=None,  # optional callback(str) for live progress output
) -> Investigation:
    tool_defs = tools.claude_tool_definitions(read_only=True)
    messages: list[dict] = [{"role": "user", "content": investigation_request(dag_id, dag_run_id)}]
    record = Investigation(diagnosis=None)  # type: ignore[arg-type]  # filled in at the end

    for _ in range(settings.max_tool_rounds):
        try:
            response = await claude.messages.parse(
                model=settings.model,
                max_tokens=16000,
                system=SYSTEM_PROMPT,
                tools=tool_defs,
                messages=messages,
                output_format=Diagnosis,            # final answer must match this schema
                output_config={"effort": "medium"},  # enough depth for log diagnosis, keeps cost low
                cache_control={"type": "ephemeral"},  # re-sent prefix (system+tools+history) is cached
            )
        except ValueError as exc:
            # The SDK couldn't parse the answer as a Diagnosis: it was cut off
            # at max_tokens, or Claude replied in prose (e.g. a refusal).
            raise InvestigationError(f"Claude's answer was not a valid diagnosis ({type(exc).__name__}).") from exc
        # With prompt caching, input is split three ways; sum them for the true total.
        u = response.usage
        record.input_tokens += u.input_tokens + (u.cache_creation_input_tokens or 0) + (u.cache_read_input_tokens or 0)
        record.output_tokens += u.output_tokens

        # Always append Claude's full turn (incl. thinking/tool_use blocks) to history.
        messages.append({"role": "assistant", "content": response.content})

        if response.stop_reason == "tool_use":
            # Run every tool Claude asked for; return ALL results in ONE user message.
            results = []
            for block in response.content:
                if block.type != "tool_use":
                    continue
                desc = _describe_call(block.name, block.input)
                record.tool_calls.append(desc)
                if on_tool_call:
                    on_tool_call(desc)
                outcome = await tools.call(block.name, block.input)
                results.append({
                    "type": "tool_result",
                    "tool_use_id": block.id,
                    "content": outcome.text,
                    "is_error": outcome.is_error,  # lets Claude see and react to Airflow errors
                })
            messages.append({"role": "user", "content": results})
            continue

        if response.stop_reason == "end_turn" and response.parsed_output is not None:
            record.diagnosis = response.parsed_output
            return record

        # refusal, max_tokens, or end_turn without a parsable diagnosis
        raise InvestigationError(f"Agent stopped without a diagnosis (stop_reason={response.stop_reason}).")

    raise InvestigationError(f"No diagnosis after {settings.max_tool_rounds} tool rounds.")
