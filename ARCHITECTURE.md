# Architecture

The agent finds failed Airflow DAG runs, works out why they failed, and either
retries them or drafts an issue for a human. Three ideas shape the design:

1. **Data access is separate from reasoning.** The MCP server knows how to
   talk to Airflow. The agent knows how to investigate.
2. **Claude recommends; plain code decides.** Claude can't change anything in
   Airflow. A small Python policy makes the retry decision.
3. **Claude is used only where judgment is needed.** Finding failed runs,
   skipping known ones and applying the policy are ordinary code.

## The pieces

```mermaid
flowchart LR
    CLI["CLI<br/>agent/cli.py"] --> Runner["Runner<br/>agent/runner.py"]
    Runner --> Loop["Agent loop<br/>agent/investigator.py"]
    Runner --> Policy["Retry policy<br/>agent/remediation.py"]
    Runner --> History[("SQLite history<br/>agent/history.py")]
    Loop <--> Claude["Claude API"]
    Loop -->|"read-only tools"| Bridge["MCP bridge<br/>agent/mcp_bridge.py"]
    Policy -->|"clear_and_retry_task"| Bridge
    Policy --> Issues["Issue drafts<br/>issues/*.md"]
    Bridge <-->|"MCP over stdio"| Server["MCP server<br/>mcp_server_airflow/"]
    Server <-->|"REST API"| Airflow["Airflow<br/>in Docker"]
```

The MCP server runs as a subprocess of the agent. The agent never imports its
code; it only sees the tools the server advertises.

| Tool | Changes Airflow? | Used by |
|---|---|---|
| `list_dag_runs` | no | runner, Claude |
| `get_failed_tasks` | no | Claude |
| `get_task_logs` | no | Claude |
| `get_dag_source` | no | Claude |
| `clear_and_retry_task` | **yes** | retry policy only |

## One monitoring pass

```mermaid
sequenceDiagram
    participant R as Runner
    participant C as Claude
    participant M as MCP server
    participant P as Retry policy
    R->>M: list_dag_runs
    Note over R: Keep DAGs whose latest run failed,<br/>skip runs already diagnosed<br/>(unless an auto-retry failed)
    loop Until Claude has an answer (max 10 rounds)
        R->>C: conversation so far + read-only tools
        C-->>R: tool requests
        R->>M: run the tools
        M-->>R: task states, logs, source
    end
    C-->>R: Diagnosis (fixed schema)
    R->>P: diagnosis
    alt auto-remediate on, retry-safe, high confidence
        P->>M: clear_and_retry_task
    else anything else
        P->>P: draft an issue for a human
    end
    R->>R: save to history
```

## Key decisions

### An MCP server instead of plain Python functions

Functions inside the agent would have been less code. MCP gives a clean
boundary: any MCP client can use the same server, and the agent would work
with another server offering the same tools. The cost is an extra process and
a protocol to understand.

### The agent loop is written by hand

The Anthropic SDK can run a tool loop automatically. Writing it out keeps each
step visible and puts the limits in one place: read-only tools, a cap on tool
rounds, and an error if Claude stops without a diagnosis.

### Claude never gets the retry tool

The MCP server marks each tool as read-only or not, and the bridge gives Claude
only the read-only ones. Text in a log or DAG file therefore can't talk Claude
into calling the retry tool. It could still mislead the diagnosis, which is one
reason auto-retry is off by default.

A retry needs all three: `AUTO_REMEDIATE` is on, Claude says the failure is
retry-safe, and its confidence is high. Each run is retried at most once. If the retry call itself fails, the
agent drafts an issue instead.

### The diagnosis has a fixed schema

`agent/models.py` defines the diagnosis as a Pydantic model. The API constrains
Claude's answer to that schema, so the policy reads real fields such as
`retry_safe` instead of parsing prose. The field descriptions are also
instructions to Claude. Python comments are not sent, which caused a real bug
(see [What the evals found](README.md#what-the-evals-found)).

### Diagnosed runs are remembered

SQLite records every diagnosis. A run that already has one is skipped, so
scheduled passes don't pay to diagnose the same failure twice.

The history also limits each run to one auto-retry. If a retried run fails
again, the next pass diagnoses it once more, because the cause may have changed,
and drafts an issue for a human. Runs that errored without a diagnosis are tried again on the next pass.

## How errors are handled

| Problem | What happens |
|---|---|
| An Airflow call fails during an investigation | Claude gets the error message and can try something else |
| Claude's answer is cut off, refused or malformed | That run is logged as an error, as below |
| A retry clears no tasks | It counts as a failed retry, so a human gets an issue |
| One run can't be diagnosed | It is logged, and the pass continues with the next run |
| Airflow is unreachable or the API key is rejected | The pass stops with exit code 1 |

## How it's tested

- **Unit tests** (`tests/`) check the code around Claude. Airflow's HTTP API and
  Claude's responses are faked; the MCP protocol between them is real.
- **Evals** (`evals/`) check Claude's answers. Saved failures with known answers
  are replayed through the real MCP server and graded by plain code.

## Known limits

- **One failure per run.** A diagnosis covers a single failed task, so if two
  tasks in a run fail for separate reasons, one can be missed.
- **It runs once per command.** Regular monitoring needs a scheduler such as cron.
- **Only the latest 100 runs are checked.** A busy Airflow would need paging.
- **Issues are local Markdown files,** not real GitHub issues.
- **The eval set is small:** eight cases, six of them handwritten.
- **Logs and DAG source are sent to the Claude API.** Airflow masks secrets it
  knows about in logs, but real use would need a review of what they contain.
- **The setup is for local use:** default passwords and basic auth.
