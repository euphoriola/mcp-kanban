# mcp-kanban

A lightweight, single-process MCP Kanban orchestrator and live Web dashboard for coordinating multi-model CLI coding agents (`claude`, `codex`, `opencode`).

## Overview

`mcp-kanban` gives an MCP Coordinator client a structured task board backed by SQLite, strict lane-level concurrency control, mandatory verification gates, and real-time observability:

- **Single MCP Entry Point (`/mcp`)**: Only the Coordinator connects via Streamable HTTP; Workers and Verifiers run as headless CLI subprocesses (`claude -p`, `codex exec`, `opencode run`).
- **Process-Bound State**: The single Python server holds subprocess handles directly (`process == state`) and cleans up orphaned runs on restart.
- **SQLite Lane Mutual Exclusion**: Conditional unique indexes in SQLite (`WAL` mode + `BEGIN IMMEDIATE` transactions) allow `code` and `doc` lanes to run in parallel while strictly preventing concurrent runs on the same write lane (including while a task is in `REVIEW`). `readonly` tasks run unconstrained alongside any lane.
- **Mandatory `REVIEW` Gate**: Workers on `code`/`doc` tasks move `IN_PROGRESS -> REVIEW` on exit `0` while keeping the lane lock; only an independent Verifier returning `[VERDICT: PASS]` transitions `REVIEW -> DONE` (releasing the lock). `[VERDICT: FAIL]` or missing `PASS` saves `review_feedback` and returns the task to `TODO`.
- **Credential Isolation**: API keys remain in `.env` (never in `agents.yaml`, never exposed via `list_agents` or HTTP APIs, and redacted from logs/events/summaries).
- **Zero-Build Web Dashboard (`/`)**: Single-page vanilla HTML/JS/CSS dashboard powered by Server-Sent Events (`/api/stream`) with `Last-Event-ID` replay.

## Quickstart

### Prerequisites

- Python `>= 3.12`
- [`uv`](https://docs.astral.sh/uv/)
- One or more installed agent CLIs (`claude`, `codex`, `opencode`) configured with API keys or local subscriptions

### 1. Install dependencies

```bash
uv sync
```

### 2. Configure agents and secrets

Copy the example files (both `agents.yaml` and `.env` are ignored by `.gitignore`):

```bash
cp examples/agents.example.yaml agents.yaml
cp .env.example .env
```

Edit `agents.yaml` to adjust your agent profiles (setting `repo` is optional — the Coordinator can dynamically select/switch the target Git repository at runtime via `set_repo`), then fill in your API keys in `.env`.

### 3. Start the server

```bash
uv run mcp-kanban --config agents.yaml --env .env --host 127.0.0.1 --port 8765
```

CLI options:

- `--config`: Path to `agents.yaml` (default: `agents.yaml`)
- `--env`: Path to `.env` (auto-discovered near `--config` or cwd if omitted)
- `--repo`: Optional initial target Git repository path (can also be set/switched at runtime via `set_repo`)
- `--host`: Bind host (default: `127.0.0.1`)
- `--port`: Bind port (default: `8765`)
- `--log-level`: Uvicorn log level (default: `info`)

Open `http://127.0.0.1:8765/` in a browser for the Kanban dashboard, and connect your Coordinator to `http://127.0.0.1:8765/mcp`.

## MCP Client Configuration (`/mcp`)

Point any Streamable HTTP MCP client at:

```text
http://127.0.0.1:8765/mcp
```

Example JSON configuration:

```json
{
  "mcpServers": {
    "mcp-kanban": {
      "type": "streamable-http",
      "url": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

### Exposed MCP Tools

| Tool | Description |
| :--- | :--- |
| `set_repo(repo_path, keep_existing=False)` | Selects or switches the active target Git repository (refused while runs are active). On first entry or repo switch, clears unfinished leftover tasks (`TODO`/`IN_PROGRESS`/`REVIEW`/`FAILED`) while keeping `DONE` history unless `keep_existing=True`; repeated calls on the same active repo never clear tasks. |
| `list_agents()` | Returns the active repository and public agent metadata (`name`, `adapter`, `role`, `allowed_lanes`, `model`, `description`). Never exposes secrets. |
| `create_task(title, description, acceptance_criteria="", lane="code")` | Creates a task in `TODO` (`lane`: `code`, `doc`, or `readonly`). |
| `delete_task(task_id)` | Deletes a single non-running task (and its run records), releasing any `REVIEW` lane lock. |
| `clear_board(include_done=False)` | Clears unfinished tasks by default (`TODO`/`IN_PROGRESS`/`REVIEW`/`FAILED`), or all tasks and event history when `include_done=True`. Refused while runs are active. |
| `dispatch_worker(task_id, agent_name, extra_instruction="")` | Acquires the lane lock in SQLite and starts a Worker subprocess asynchronously (injecting any prior `review_feedback`). |
| `dispatch_verifier(task_id, agent_name, extra_instruction="")` | Starts an independent Verifier subprocess for a `REVIEW` task while holding its lane lock. |
| `wait_runs(run_ids=None, timeout_seconds=30.0)` | Short-poll wait returning on the first finished run or timeout, along with any unread `HUMAN_NOTE` messages. |
| `cancel_run(run_id, reason="")` | Terminates a running subprocess tree and restores task status (`TODO` for workers, `REVIEW` for verifiers). |
| `read_board(recent_events_limit=20)` | Returns active repo, tasks, active runs, recent events, and unread `HUMAN_NOTE` messages. |

## CLI Adapters & Secret Isolation

Each adapter translates an agent profile into a headless subprocess invocation:

- **`claude`** (`claude -p "<prompt>"`): Clears `ANTHROPIC_API_KEY` to avoid auth header conflicts; sets `ANTHROPIC_BASE_URL`, `ANTHROPIC_MODEL`, and `ANTHROPIC_AUTH_TOKEN` when using `api_key` auth mode (or uses local subscription login when `auth_mode: subscription`).
- **`codex`** (`codex exec ... "<prompt>"`): Passes `-m`, optional `-c model_reasoning_effort=...`, and `OPENAI_BASE_URL` / `OPENAI_API_KEY` (or reuses local `~/.codex` login with `auth_mode: subscription`).
- **`opencode`** (`opencode run ... "<prompt>"`): Writes an ephemeral config inside `.board/runtime/<run_id>/opencode.json` referencing `{env:OPENAI_API_KEY}` (never plaintext secrets) when `base_url` is set, and cleans it up on completion.

Workers and Verifiers emit `[PROGRESS] ...` lines on `stdout` for live dashboard updates, and Verifiers conclude with `[VERDICT: PASS]` or `[VERDICT: FAIL] <feedback>`. Full raw logs are written to `.board/logs/<run_id>.log` with secret redaction applied.

## Web Dashboard

The Web UI at `http://127.0.0.1:8765/` provides:

- **4 Kanban Columns**: `TODO`, `IN_PROGRESS`, `REVIEW`, `DONE` (plus a banner for any `FAILED` tasks), showing lane badges, attempt counts, active agent names, live elapsed timers, and inline Cancel buttons.
- **Live Event Stream**: Connects via `EventSource('/api/stream')` with automatic `Last-Event-ID` replay on reconnect, displaying `[PROGRESS]`, lifecycle events, and `HUMAN_NOTE` entries alongside a bottom Human Note input form (`POST /api/human-note`) that delivers operator guidance directly to the Coordinator.
- **Task Detail Drawer**: Click any card to view task metadata, `review_feedback`, live read-only `git diff` (`GET /api/diff`), and collapsible raw run logs (`GET /api/runs/{run_id}/log`).

## Development & Testing

Run the automated test suite with:

```bash
uv run pytest -v
```

Runtime state (`kanban.db`, `logs/`, `runtime/`, `meta.json`) is stored per repository under `.board/repos/<repo-slug>/` (ignored by git) rather than polluting target repositories' working trees.
