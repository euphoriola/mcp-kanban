"""CLI subprocess adapters for claude, codex, and opencode."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import sys
from dataclasses import dataclass, field
from pathlib import Path

from mcp_kanban.config import AgentConfig


@dataclass(slots=True)
class CLIInvocation:
    """Resolved command arguments, isolated environment, and ephemeral cleanup paths."""

    argv: list[str]
    env: dict[str, str]
    cleanup_paths: list[Path] = field(default_factory=list)


def _resolve_base_command(agent: AgentConfig) -> list[str]:
    if agent.command is None:
        base_cmd = [agent.adapter]
    elif isinstance(agent.command, str):
        is_windows = sys.platform == "win32"
        tokens = shlex.split(agent.command, posix=not is_windows)
        if is_windows:
            cleaned: list[str] = []
            for tok in tokens:
                if len(tok) >= 2 and tok[0] == tok[-1] and tok[0] in ('"', "'"):
                    cleaned.append(tok[1:-1])
                else:
                    cleaned.append(tok)
            base_cmd = cleaned
        else:
            base_cmd = tokens
    else:
        base_cmd = list(agent.command)

    if not base_cmd:
        base_cmd = [agent.adapter]

    resolved_exe = shutil.which(base_cmd[0]) or base_cmd[0]
    base_cmd[0] = resolved_exe
    return base_cmd


def _build_opencode_config(agent: AgentConfig) -> dict[str, object]:
    if agent.model and "/" in agent.model:
        provider_id, model_id = agent.model.split("/", 1)
    else:
        provider_id = "openai"
        model_id = agent.model or "default"

    return {
        "$schema": "https://opencode.ai/config.json",
        "provider": {
            provider_id: {
                "npm": "@ai-sdk/openai-compatible",
                "options": {
                    "baseURL": agent.base_url,
                    "apiKey": "{env:OPENAI_API_KEY}",
                },
                "models": {
                    model_id: {"name": model_id},
                },
            }
        },
    }


def build_invocation(
    agent: AgentConfig,
    prompt: str,
    secret_value: str | None,
    runtime_dir: Path,
) -> CLIInvocation:
    """Build argv, isolated environment, and ephemeral config paths for a CLI agent."""
    env = os.environ.copy()
    base_cmd = _resolve_base_command(agent)
    cleanup_paths: list[Path] = []

    if agent.adapter == "claude":
        # Always clear ANTHROPIC_API_KEY to prevent Anthropic auth header conflicts.
        env.pop("ANTHROPIC_API_KEY", None)
        if agent.base_url:
            env["ANTHROPIC_BASE_URL"] = agent.base_url
        if agent.model:
            env["ANTHROPIC_MODEL"] = agent.model
        if agent.auth_mode != "subscription" and secret_value is not None:
            env["ANTHROPIC_AUTH_TOKEN"] = secret_value
        argv = [*base_cmd, "-p", prompt]
        return CLIInvocation(argv=argv, env=env, cleanup_paths=cleanup_paths)

    if agent.adapter == "codex":
        argv = [*base_cmd, "exec"]
        if agent.model:
            argv.extend(["-m", agent.model])
        if agent.reasoning_effort:
            argv.extend(["-c", f'model_reasoning_effort="{agent.reasoning_effort}"'])
        if agent.base_url:
            env["OPENAI_BASE_URL"] = agent.base_url
            argv.extend(["-c", f'openai_base_url="{agent.base_url}"'])
        if agent.auth_mode != "subscription" and secret_value is not None:
            env["OPENAI_API_KEY"] = secret_value
            if agent.api_key_env:
                env[agent.api_key_env] = secret_value
        argv.append(prompt)
        return CLIInvocation(argv=argv, env=env, cleanup_paths=cleanup_paths)

    if agent.adapter == "opencode":
        # --standalone: run an isolated private server so per-run OPENCODE_CONFIG
        #   and OPENAI_API_KEY are honored instead of a shared background daemon.
        # --auto: auto-approve non-denied permissions in headless execution.
        argv = [*base_cmd, "run", "--standalone", "--auto"]
        if agent.model:
            argv.extend(["-m", agent.model])
        if agent.base_url:
            env["OPENAI_BASE_URL"] = agent.base_url
            runtime_dir.mkdir(parents=True, exist_ok=True)
            config_path = runtime_dir / "opencode.json"
            config_payload = _build_opencode_config(agent)
            config_path.write_text(
                json.dumps(config_payload, indent=2),
                encoding="utf-8",
            )
            env["OPENCODE_CONFIG"] = str(config_path)
            cleanup_paths.append(config_path)
        if agent.auth_mode != "subscription" and secret_value is not None:
            env["OPENAI_API_KEY"] = secret_value
            if agent.api_key_env:
                env[agent.api_key_env] = secret_value
        argv.append(prompt)
        return CLIInvocation(argv=argv, env=env, cleanup_paths=cleanup_paths)

    raise ValueError(f"Unsupported adapter: {agent.adapter}")
