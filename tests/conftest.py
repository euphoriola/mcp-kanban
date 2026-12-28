"""Shared pytest fixtures for mcp-kanban tests."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

from mcp_kanban.config import AppConfig, load_config
from mcp_kanban.db import Database


def _run_git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


@pytest.fixture
def tmp_git_repo(tmp_path: Path) -> Path:
    """Create an initialized temporary Git repository with an initial commit."""
    repo = tmp_path / "repo"
    repo.mkdir(parents=True, exist_ok=True)
    _run_git(repo, "init")
    _run_git(repo, "config", "user.name", "Test User")
    _run_git(repo, "config", "user.email", "test@example.com")
    readme = repo / "README.md"
    readme.write_text("# Test Repo\n", encoding="utf-8")
    _run_git(repo, "add", "README.md")
    _run_git(repo, "commit", "-m", "initial commit")
    return repo


@pytest.fixture
def db(tmp_path: Path) -> Database:
    """Create an initialized SQLite Database instance in a temporary directory."""
    database = Database(tmp_path / ".board" / "kanban.db")
    try:
        yield database
    finally:
        database.close()


@pytest.fixture
def make_config(tmp_path: Path, tmp_git_repo: Path) -> Callable[..., AppConfig]:
    """Factory fixture producing validated AppConfig objects from YAML + optional .env."""
    counter = 0

    def _factory(
        *,
        agents: dict[str, dict[str, Any]] | None = None,
        env_vars: dict[str, str] | None = None,
        repo: Path | str | None = None,
        omit_repo: bool = False,
        board_dir: Path | str | None = None,
        default_timeout_minutes: int = 15,
        repo_override: Path | str | None = None,
        verify_repo: bool = True,
        pass_env_path: bool = True,
    ) -> AppConfig:
        nonlocal counter
        counter += 1
        cfg_dir = tmp_path / f"cfg_{counter}"
        cfg_dir.mkdir(parents=True, exist_ok=True)

        if agents is None:
            agents = {
                "worker-code": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "model": "test-coder",
                    "base_url": "https://anthropic.example.test",
                    "api_key_env": "TEST_ANTHROPIC_KEY",
                    "description": "Code worker",
                },
                "worker-doc": {
                    "adapter": "opencode",
                    "role": "worker",
                    "allowed_lanes": ["doc", "readonly"],
                    "model": "test-doc",
                    "base_url": "https://openai.example.test/v1",
                    "api_key_env": "TEST_OPENAI_KEY",
                    "description": "Doc and readonly worker",
                },
                "verifier-main": {
                    "adapter": "codex",
                    "role": "verifier",
                    "allowed_lanes": ["code", "doc"],
                    "model": "test-verifier",
                    "reasoning_effort": "high",
                    "auth_mode": "subscription",
                    "description": "Verifier",
                },
            }

        payload: dict[str, Any] = {
            "default_timeout_minutes": default_timeout_minutes,
            "agents": agents,
        }
        if not omit_repo:
            payload["repo"] = str(repo if repo is not None else tmp_git_repo)
        if board_dir is not None:
            payload["board_dir"] = str(board_dir)

        cfg_path = cfg_dir / "agents.yaml"
        cfg_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

        env_path: Path | None = None
        if env_vars is not None:
            env_path = cfg_dir / ".env"
            lines = [f"{k}={v}" for k, v in env_vars.items()]
            env_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

        return load_config(
            cfg_path,
            env_path=env_path if pass_env_path else None,
            repo_override=repo_override,
            verify_repo=verify_repo,
        )

    return _factory


@pytest.fixture
def mock_cli_script(tmp_path: Path) -> Callable[..., list[str]]:
    """Create a cross-platform mock CLI script and return its command argv list.

    On Windows, can optionally emit a `.cmd` shim wrapper (`as_cmd_shim=True`)
    to test `.cmd` shim resolution; otherwise returns `[sys.executable, str(py_path)]`.
    """
    counter = 0

    def _create(
        body: str,
        *,
        name: str | None = None,
        as_cmd_shim: bool = False,
    ) -> list[str]:
        nonlocal counter
        counter += 1
        scripts_dir = tmp_path / "mock_clis"
        scripts_dir.mkdir(parents=True, exist_ok=True)
        stem = name or f"mock_cli_{counter}"
        py_path = scripts_dir / f"{stem}.py"
        py_path.write_text(textwrap.dedent(body).lstrip(), encoding="utf-8")

        if as_cmd_shim and sys.platform == "win32":
            cmd_path = scripts_dir / f"{stem}.cmd"
            cmd_path.write_text(
                f'@echo off\r\n"{sys.executable}" "{py_path}" %*\r\n',
                encoding="utf-8",
            )
            return [str(cmd_path)]

        return [sys.executable, str(py_path)]

    return _create
