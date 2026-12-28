#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# --- Ensure uv is available on PATH ---
if ! command -v uv >/dev/null 2>&1; then
    for candidate in "$HOME/.local/bin" "$HOME/.cargo/bin"; do
        if [[ -x "$candidate/uv" ]]; then
            export PATH="$candidate:$PATH"
            break
        fi
    done
fi

if ! command -v uv >/dev/null 2>&1; then
    echo "[mcp-kanban] ERROR: 'uv' not found on PATH." >&2
    echo "[mcp-kanban] Install uv on Ubuntu/Linux:" >&2
    echo "  curl -LsSf https://astral.sh/uv/install.sh | sh" >&2
    exit 1
fi

if ! command -v git >/dev/null 2>&1; then
    echo "[mcp-kanban] ERROR: 'git' not found on PATH." >&2
    echo "[mcp-kanban] Install git on Ubuntu:" >&2
    echo "  sudo apt update && sudo apt install -y git" >&2
    exit 1
fi

# --- Defaults (can be overridden by env vars or CLI flags) ---
HOST="${MCP_KANBAN_HOST:-0.0.0.0}"
PORT="${MCP_KANBAN_PORT:-8765}"
CONFIG_PATH="${MCP_KANBAN_CONFIG:-agents.yaml}"
ENV_PATH="${MCP_KANBAN_ENV:-.env}"
LOG_LEVEL="${MCP_KANBAN_LOG_LEVEL:-info}"
REPO_OVERRIDE="${MCP_KANBAN_REPO:-}"

HAS_HELP=0
HAS_CUSTOM_CONFIG=0
DISPLAY_HOST="$HOST"
DISPLAY_PORT="$PORT"

args_copy=("$@")
i=0
while [[ $i -lt ${#args_copy[@]} ]]; do
    arg="${args_copy[$i]}"
    case "$arg" in
        -h|--help)
            HAS_HELP=1
            ;;
        --config)
            HAS_CUSTOM_CONFIG=1
            i=$((i + 1))
            ;;
        --config=*)
            HAS_CUSTOM_CONFIG=1
            ;;
        --host)
            if [[ $((i + 1)) -lt ${#args_copy[@]} ]]; then
                DISPLAY_HOST="${args_copy[$((i + 1))]}"
                i=$((i + 1))
            fi
            ;;
        --host=*)
            DISPLAY_HOST="${arg#--host=}"
            ;;
        --port)
            if [[ $((i + 1)) -lt ${#args_copy[@]} ]]; then
                DISPLAY_PORT="${args_copy[$((i + 1))]}"
                i=$((i + 1))
            fi
            ;;
        --port=*)
            DISPLAY_PORT="${arg#--port=}"
            ;;
    esac
    i=$((i + 1))
done

if [[ "$HAS_HELP" -eq 1 ]]; then
    exec uv run mcp-kanban "$@"
fi

# --- First-time config bootstrap ---
if [[ "$HAS_CUSTOM_CONFIG" -eq 0 && ! -f "$CONFIG_PATH" ]]; then
    echo "[mcp-kanban] '$CONFIG_PATH' not found."
    if [[ -f "examples/agents.example.yaml" ]]; then
        cp "examples/agents.example.yaml" "$CONFIG_PATH"
        echo "[mcp-kanban] Created '$CONFIG_PATH' from examples/agents.example.yaml."
    fi
    if [[ ! -f "$ENV_PATH" && -f ".env.example" ]]; then
        cp ".env.example" "$ENV_PATH"
        echo "[mcp-kanban] Created '$ENV_PATH' from .env.example."
    fi
    echo
    echo "[mcp-kanban] Please edit '$CONFIG_PATH' (configure your agent profiles; repo is optional)"
    echo "             and '$ENV_PATH' (set API keys if not using auth_mode: subscription),"
    echo "             then run ./start.sh again."
    exit 2
fi

# --- Ensure virtual environment is synced ---
if [[ ! -d ".venv" ]]; then
    echo "[mcp-kanban] First run detected: syncing Python environment with uv sync..."
    uv sync
fi

BASE_ARGS=(
    --config "$CONFIG_PATH"
    --host "$HOST"
    --port "$PORT"
    --log-level "$LOG_LEVEL"
)

if [[ -f "$ENV_PATH" ]]; then
    BASE_ARGS+=(--env "$ENV_PATH")
fi

if [[ -n "$REPO_OVERRIDE" ]]; then
    BASE_ARGS+=(--repo "$REPO_OVERRIDE")
fi

echo "============================================================"
echo "  mcp-kanban Server (bind: ${DISPLAY_HOST}:${DISPLAY_PORT})"
if [[ "$DISPLAY_HOST" == "0.0.0.0" || "$DISPLAY_HOST" == "::" ]]; then
    LAN_IP="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
    echo "  Web Dashboard : http://127.0.0.1:${DISPLAY_PORT}/"
    echo "  MCP Endpoint  : http://127.0.0.1:${DISPLAY_PORT}/mcp"
    if [[ -n "$LAN_IP" ]]; then
        echo "  LAN Dashboard : http://${LAN_IP}:${DISPLAY_PORT}/"
        echo "  LAN MCP       : http://${LAN_IP}:${DISPLAY_PORT}/mcp"
    fi
else
    echo "  Web Dashboard : http://${DISPLAY_HOST}:${DISPLAY_PORT}/"
    echo "  MCP Endpoint  : http://${DISPLAY_HOST}:${DISPLAY_PORT}/mcp"
fi
echo "  Press Ctrl+C to stop"
echo "============================================================"

exec uv run mcp-kanban "${BASE_ARGS[@]}" "$@"
