"""Configuration loader, secret isolation, and secret redaction."""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Literal

import yaml
from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field, ValidationError as PydanticValidationError, field_validator, model_validator

from mcp_kanban.models import AgentPublicInfo, ConfigError, Lane, NotFoundError, RunRole

MIN_SECRET_REDACT_LEN = 8
REDACTED_PLACEHOLDER = "***REDACTED***"
_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9._-]+")


def repo_storage_slug(repo_path: Path) -> str:
    """Return a deterministic, filesystem-safe `<name>-<hash10>` folder name for a repo."""
    resolved = Path(repo_path).resolve()
    raw_name = resolved.name or "repo"
    safe_name = _SAFE_SLUG_RE.sub("-", raw_name).strip(".-")[:40] or "repo"
    digest = hashlib.sha256(str(resolved).encode("utf-8")).hexdigest()[:10]
    return f"{safe_name}-{digest}"


class SecretRedactor:
    """Replaces known secret values (length >= 8) with a redaction marker."""

    def __init__(self, secrets: Iterable[str] = ()) -> None:
        unique = {
            s for s in secrets
            if isinstance(s, str) and len(s) >= MIN_SECRET_REDACT_LEN
        }
        self._secrets: tuple[str, ...] = tuple(sorted(unique, key=len, reverse=True))

    def redact(self, text: str) -> str:
        if not text or not self._secrets:
            return text
        result = text
        for secret in self._secrets:
            if secret in result:
                result = result.replace(secret, REDACTED_PLACEHOLDER)
        return result


class AgentConfig(BaseModel):
    """Single agent profile declared under `agents` in agents.yaml."""

    name: str = ""
    adapter: Literal["claude", "codex", "opencode"]
    role: RunRole
    allowed_lanes: list[Lane]
    model: str = ""
    base_url: str | None = None
    api_key_env: str | None = None
    auth_mode: Literal["api_key", "subscription"] = "subscription"
    reasoning_effort: str | None = None
    timeout_minutes: int | None = None
    command: list[str] | str | None = None
    description: str = ""

    @model_validator(mode="before")
    @classmethod
    def _resolve_auth_mode(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        payload = dict(data)
        api_key_env = payload.get("api_key_env")
        if isinstance(api_key_env, str):
            api_key_env = api_key_env.strip() or None
            payload["api_key_env"] = api_key_env

        raw_auth = payload.get("auth_mode")
        if raw_auth is None:
            payload["auth_mode"] = "api_key" if api_key_env else "subscription"
        elif raw_auth == "api_key" and not api_key_env:
            raise ValueError("auth_mode='api_key' requires a non-empty api_key_env")
        return payload

    @field_validator("allowed_lanes")
    @classmethod
    def _validate_allowed_lanes(cls, lanes: list[Lane]) -> list[Lane]:
        if not lanes:
            raise ValueError("allowed_lanes must be non-empty")
        deduped: list[Lane] = []
        for lane in lanes:
            if lane not in deduped:
                deduped.append(lane)
        return deduped

    @field_validator("timeout_minutes")
    @classmethod
    def _validate_timeout(cls, value: int | None) -> int | None:
        if value is not None and value < 1:
            raise ValueError("timeout_minutes must be >= 1")
        return value

    @field_validator("command")
    @classmethod
    def _validate_command(cls, value: list[str] | str | None) -> list[str] | str | None:
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                raise ValueError("command string must not be empty")
            return stripped
        if isinstance(value, list) and not value:
            raise ValueError("command list must not be empty")
        return value

    def to_public_info(self) -> AgentPublicInfo:
        return AgentPublicInfo(
            name=self.name,
            adapter=self.adapter,
            role=self.role,
            allowed_lanes=list(self.allowed_lanes),
            model=self.model,
            description=self.description,
        )


class AppConfig(BaseModel):
    """Validated application configuration with isolated secret storage."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    repo: Path | None = None
    default_timeout_minutes: int = 15
    board_dir: Path | None = None
    agents: dict[str, AgentConfig]
    secrets: dict[str, str] = Field(default_factory=dict, exclude=True, repr=False)
    redactor: SecretRedactor = Field(default_factory=SecretRedactor, exclude=True, repr=False)

    @field_validator("default_timeout_minutes")
    @classmethod
    def _validate_default_timeout(cls, value: int) -> int:
        if value < 1:
            raise ValueError("default_timeout_minutes must be >= 1")
        return value

    @field_validator("agents")
    @classmethod
    def _validate_agents(cls, agents: dict[str, AgentConfig]) -> dict[str, AgentConfig]:
        if not agents:
            raise ValueError("At least one agent must be configured")
        normalized: dict[str, AgentConfig] = {}
        for name, agent in agents.items():
            if not name.strip():
                raise ValueError("Agent name must not be empty")
            if agent.name != name:
                agent = agent.model_copy(update={"name": name})
            normalized[name] = agent
        return normalized

    @model_validator(mode="after")
    def _finalize_defaults(self) -> AppConfig:
        if self.repo is not None:
            self.repo = Path(self.repo).resolve()
        if self.board_dir is None:
            base = self.repo if self.repo is not None else Path.cwd()
            self.board_dir = (base / ".board").resolve()
        else:
            self.board_dir = Path(self.board_dir).resolve()
        if not self.redactor._secrets and self.secrets:
            self.redactor = SecretRedactor(self.secrets.values())
        return self

    def repo_board_dir(self, repo_path: Path) -> Path:
        """Return isolated `.board/repos/<name>-<hash10>` directory for a target repo."""
        assert self.board_dir is not None
        return (self.board_dir / "repos" / repo_storage_slug(repo_path)).resolve()

    @property
    def db_path(self) -> Path:
        assert self.board_dir is not None
        return self.board_dir / "kanban.db"

    @property
    def logs_dir(self) -> Path:
        assert self.board_dir is not None
        return self.board_dir / "logs"

    @property
    def runtime_dir(self) -> Path:
        assert self.board_dir is not None
        return self.board_dir / "runtime"

    def public_agents(self) -> list[AgentPublicInfo]:
        return [agent.to_public_info() for agent in self.agents.values()]

    def get_agent(self, agent_name: str) -> AgentConfig:
        agent = self.agents.get(agent_name)
        if agent is None:
            raise NotFoundError(f"Unknown agent: {agent_name}")
        return agent

    def resolve_agent_secret(self, agent: AgentConfig) -> str | None:
        if agent.auth_mode == "subscription":
            return None
        if not agent.api_key_env:
            raise ConfigError(
                f"Agent '{agent.name}' uses api_key auth_mode without api_key_env"
            )
        value = self.secrets.get(agent.api_key_env, "")
        if not value:
            raise ConfigError(
                f"Missing required API key environment variable '{agent.api_key_env}' "
                f"for agent '{agent.name}'"
            )
        return value


def _resolve_path(raw_path: str | Path, base_dir: Path) -> Path:
    path = Path(raw_path)
    if not path.is_absolute():
        path = base_dir / path
    return path.resolve()


def _collect_secrets(
    env_file: Path | None,
    agents: dict[str, AgentConfig],
) -> tuple[dict[str, str], SecretRedactor]:
    dotenv_map: dict[str, str] = {}
    if env_file is not None and env_file.is_file():
        raw_values = dotenv_values(env_file)
        dotenv_map = {
            str(k): str(v)
            for k, v in raw_values.items()
            if k and v is not None
        }

    secrets: dict[str, str] = {}
    for key, val in dotenv_map.items():
        # Explicit process environment overrides .env without mutating os.environ.
        secrets[key] = os.environ[key] if key in os.environ else val

    for agent in agents.values():
        if agent.api_key_env:
            env_key = agent.api_key_env
            if env_key in os.environ and os.environ[env_key]:
                secrets[env_key] = os.environ[env_key]
            elif env_key in dotenv_map and dotenv_map[env_key]:
                secrets[env_key] = dotenv_map[env_key]

    redaction_values = [*dotenv_map.values(), *secrets.values()]
    return secrets, SecretRedactor(redaction_values)


def load_config(
    config_path: str | Path,
    env_path: str | Path | None = None,
    repo_override: str | Path | None = None,
    verify_repo: bool = True,
) -> AppConfig:
    """Load and validate agents.yaml and isolated .env secrets."""
    cfg_path = Path(config_path).resolve()
    if not cfg_path.is_file():
        raise ConfigError(f"Configuration file not found: {cfg_path}")

    try:
        raw_data = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigError(f"Failed to parse YAML configuration '{cfg_path}': {exc}") from exc

    if not isinstance(raw_data, dict):
        raise ConfigError(f"Configuration '{cfg_path}' must be a YAML mapping")

    config_dir = cfg_path.parent

    repo_path: Path | None = None
    if repo_override is not None:
        raw_override = str(repo_override).strip()
        if raw_override:
            raw_repo_path = Path(raw_override).expanduser()
            repo_path = (
                raw_repo_path.resolve()
                if raw_repo_path.is_absolute()
                else (Path.cwd() / raw_repo_path).resolve()
            )
    else:
        raw_repo = raw_data.get("repo")
        if raw_repo is not None:
            if not isinstance(raw_repo, str):
                raise ConfigError("Configuration 'repo' must be a string path when provided")
            stripped_repo = raw_repo.strip()
            if stripped_repo:
                repo_path = _resolve_path(Path(stripped_repo).expanduser(), config_dir)

    if verify_repo and repo_path is not None and (not repo_path.exists() or not repo_path.is_dir()):
        raise ConfigError(f"Configured repo directory does not exist: {repo_path}")

    raw_board_dir = raw_data.get("board_dir")
    if raw_board_dir is not None:
        if not isinstance(raw_board_dir, str) or not raw_board_dir.strip():
            raise ConfigError("'board_dir' must be a non-empty string when provided")
        board_dir = _resolve_path(raw_board_dir.strip(), config_dir)
    else:
        board_dir = (config_dir / ".board").resolve()

    raw_agents = raw_data.get("agents")
    if not isinstance(raw_agents, dict) or not raw_agents:
        raise ConfigError("Configuration must define a non-empty 'agents' mapping")

    parsed_agents: dict[str, AgentConfig] = {}
    for agent_name, agent_raw in raw_agents.items():
        if not isinstance(agent_name, str) or not agent_name.strip():
            raise ConfigError("Agent names must be non-empty strings")
        if not isinstance(agent_raw, dict):
            raise ConfigError(f"Agent '{agent_name}' configuration must be a mapping")
        try:
            parsed_agents[agent_name] = AgentConfig.model_validate(
                {**agent_raw, "name": agent_name}
            )
        except PydanticValidationError as exc:
            raise ConfigError(f"Invalid configuration for agent '{agent_name}': {exc}") from exc

    resolved_env_path: Path | None = None
    if env_path is not None:
        resolved_env_path = Path(env_path).resolve()
    else:
        candidate_near_cfg = config_dir / ".env"
        candidate_cwd = Path.cwd() / ".env"
        if candidate_near_cfg.is_file():
            resolved_env_path = candidate_near_cfg
        elif candidate_cwd.is_file():
            resolved_env_path = candidate_cwd

    secrets, redactor = _collect_secrets(resolved_env_path, parsed_agents)

    default_timeout = raw_data.get("default_timeout_minutes", 15)
    try:
        return AppConfig(
            repo=repo_path,
            default_timeout_minutes=default_timeout,
            board_dir=board_dir,
            agents=parsed_agents,
            secrets=secrets,
            redactor=redactor,
        )
    except PydanticValidationError as exc:
        raise ConfigError(f"Invalid application configuration: {exc}") from exc
