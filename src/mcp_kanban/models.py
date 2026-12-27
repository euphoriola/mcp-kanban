"""Domain models, enums, and exceptions for mcp-kanban."""

from __future__ import annotations

from enum import Enum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class Lane(str, Enum):
    CODE = "code"
    DOC = "doc"
    READONLY = "readonly"


class TaskStatus(str, Enum):
    TODO = "TODO"
    IN_PROGRESS = "IN_PROGRESS"
    REVIEW = "REVIEW"
    DONE = "DONE"
    FAILED = "FAILED"


class RunRole(str, Enum):
    WORKER = "worker"
    VERIFIER = "verifier"


class RunStatus(str, Enum):
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELED = "CANCELED"


class KanbanError(Exception):
    """Base domain error for mcp-kanban."""


class ConfigError(KanbanError):
    """Invalid configuration or missing required credentials."""


class NotFoundError(KanbanError):
    """Requested resource (task, run, agent) does not exist."""


class ConflictError(KanbanError):
    """Concurrency or lane-lock conflict."""


class InvalidTransitionError(KanbanError):
    """Requested state transition is not permitted."""


class ValidationError(KanbanError):
    """Invalid input parameter or constraint violation."""


class Task(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    title: str
    description: str
    acceptance_criteria: str = ""
    lane: Lane = Lane.CODE
    status: TaskStatus = TaskStatus.TODO
    review_feedback: str = ""
    attempt_count: int = 0
    created_at: str = ""
    updated_at: str = ""


class Run(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    task_id: str
    role: RunRole
    lane: Lane
    agent_name: str
    status: RunStatus = RunStatus.RUNNING
    exit_code: int | None = None
    summary: str = ""
    changed_files: list[str] = Field(default_factory=list)
    log_path: str = ""
    started_at: str = ""
    finished_at: str | None = None


class Event(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    task_id: str | None = None
    run_id: str | None = None
    source: str
    event_type: str
    summary: str
    created_at: str = ""


class AgentPublicInfo(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    adapter: Literal["claude", "codex", "opencode"]
    role: RunRole
    allowed_lanes: list[Lane]
    model: str = ""
    description: str = ""


class BoardSnapshot(BaseModel):
    tasks: list[Task] = Field(default_factory=list)
    active_runs: list[Run] = Field(default_factory=list)
    recent_runs: list[Run] = Field(default_factory=list)
    recent_events: list[Event] = Field(default_factory=list)
