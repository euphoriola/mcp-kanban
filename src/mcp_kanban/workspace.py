"""Active Git repository workspace manager with per-repo isolated board state."""

from __future__ import annotations

import asyncio
import json
import subprocess
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mcp_kanban.config import AppConfig
from mcp_kanban.db import Database
from mcp_kanban.events import EventBroadcaster
from mcp_kanban.models import (
    ConfigError,
    ConflictError,
    Event,
    RunStatus,
    ValidationError,
)
from mcp_kanban.runner import RunManager

REPO_META_FILENAME = "meta.json"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def resolve_git_repo(raw_path: str | Path, *, require_git: bool = True) -> Path:
    """Validate an existing directory and normalize it to its Git repository root."""
    raw_text = str(raw_path).strip()
    if not raw_text:
        raise ValidationError("repo_path must not be empty")

    candidate = Path(raw_text).expanduser().resolve()
    if not candidate.exists() or not candidate.is_dir():
        raise ValidationError(f"Repository directory does not exist: {candidate}")

    proc = subprocess.run(
        ["git", "-C", str(candidate), "rev-parse", "--show-toplevel"],
        capture_output=True,
        check=False,
    )
    if proc.returncode == 0:
        toplevel = proc.stdout.decode("utf-8", errors="replace").strip()
        if toplevel:
            return Path(toplevel).resolve()

    if require_git:
        raise ValidationError(f"Directory is not a Git repository: {candidate}")
    return candidate


def _cleanup_log_files(logs_dir: Path, raw_log_paths: list[str]) -> None:
    """Best-effort deletion of log files belonging to deleted runs inside logs_dir."""
    resolved_logs = logs_dir.resolve()
    for raw in raw_log_paths:
        if not raw:
            continue
        raw_path = Path(raw)
        if raw_path.is_absolute():
            candidate = raw_path.resolve()
        elif len(raw_path.parts) >= 2 and raw_path.parts[0] == ".board" and raw_path.parts[1] == "logs":
            candidate = (resolved_logs / Path(*raw_path.parts[2:])).resolve()
        else:
            candidate = (resolved_logs / raw_path).resolve()
        if not candidate.is_relative_to(resolved_logs):
            continue
        try:
            if candidate.is_file() or candidate.is_symlink():
                candidate.unlink(missing_ok=True)
        except OSError:
            pass


def _write_repo_meta(board_dir: Path, repo_path: Path) -> None:
    board_dir.mkdir(parents=True, exist_ok=True)
    meta_path = board_dir / REPO_META_FILENAME
    payload = {
        "repo": str(repo_path),
        "name": repo_path.name or str(repo_path),
        "last_used_at": _utc_now_iso(),
    }
    try:
        meta_path.write_text(
            json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
    except OSError:
        pass


@dataclass(slots=True)
class ActiveWorkspace:
    """Active repository binding with its isolated SQLite database and RunManager."""

    repo: Path
    board_dir: Path
    db: Database
    runner: RunManager
    managed_storage: bool = True

    @property
    def db_path(self) -> Path:
        return self.board_dir / "kanban.db"

    @property
    def logs_dir(self) -> Path:
        return self.board_dir / "logs"

    @property
    def runtime_dir(self) -> Path:
        return self.board_dir / "runtime"


class WorkspaceManager:
    """Manages the single active target Git repository and per-repo isolated `.board/repos/`."""

    def __init__(
        self,
        config: AppConfig,
        broadcaster: EventBroadcaster,
        *,
        db: Database | None = None,
        runner: RunManager | None = None,
        shutdown_event: asyncio.Event | None = None,
    ) -> None:
        self.config = config
        self.broadcaster = broadcaster
        self.shutdown_event = shutdown_event
        self._lock = threading.RLock()
        self._active: ActiveWorkspace | None = None

        if db is not None or runner is not None:
            if config.repo is None:
                raise ConfigError(
                    "Cannot initialize WorkspaceManager with fixed db/runner when config.repo is unset"
                )
            resolved_repo = config.repo.resolve()
            resolved_db = db if db is not None else Database(config.db_path)
            resolved_board_dir = Path(resolved_db.db_path).parent.resolve()
            if runner is not None:
                resolved_runner = runner
                if resolved_runner.shutdown_event is None and shutdown_event is not None:
                    resolved_runner.shutdown_event = shutdown_event
            else:
                resolved_runner = RunManager(
                    config=config,
                    db=resolved_db,
                    broadcaster=broadcaster,
                    repo=resolved_repo,
                    board_dir=resolved_board_dir,
                    shutdown_event=shutdown_event,
                )
            self._active = ActiveWorkspace(
                repo=resolved_repo,
                board_dir=resolved_board_dir,
                db=resolved_db,
                runner=resolved_runner,
                managed_storage=False,
            )
        elif config.repo is not None:
            resolved_repo = resolve_git_repo(config.repo, require_git=False)
            repo_board_dir = config.repo_board_dir(resolved_repo)
            initial_db = Database(repo_board_dir / "kanban.db")
            initial_runner = RunManager(
                config=config,
                db=initial_db,
                broadcaster=broadcaster,
                repo=resolved_repo,
                board_dir=repo_board_dir,
                shutdown_event=shutdown_event,
            )
            _write_repo_meta(repo_board_dir, resolved_repo)
            self._active = ActiveWorkspace(
                repo=resolved_repo,
                board_dir=repo_board_dir,
                db=initial_db,
                runner=initial_runner,
                managed_storage=True,
            )

    @property
    def active(self) -> ActiveWorkspace | None:
        with self._lock:
            return self._active

    @property
    def active_repo(self) -> Path | None:
        with self._lock:
            return self._active.repo if self._active is not None else None

    def require_active(self) -> ActiveWorkspace:
        with self._lock:
            if self._active is None:
                raise ConflictError(
                    "No active repository selected. Call set_repo(repo_path) first."
                )
            return self._active

    def recover_active_orphans(self) -> list[Event]:
        """Initialize schema and recover orphaned runs for the initially active workspace."""
        with self._lock:
            active = self._active
        if active is None:
            return []
        active.db.init_schema()
        orphaned = active.db.recover_orphaned_runs()
        if orphaned:
            self.broadcaster.publish_many(orphaned)
        return orphaned

    def set_repo(
        self,
        repo_path: str | Path,
        *,
        keep_existing: bool = False,
    ) -> dict[str, Any]:
        """Switch the active target Git repository, isolating board state under `.board/repos/`.

        By default (`keep_existing=False`), entering or switching to a repository clears
        unfinished leftover tasks (TODO / IN_PROGRESS / REVIEW / FAILED) while preserving
        DONE history. Repeated calls for the already-active repository never clear tasks.
        """
        resolved = resolve_git_repo(repo_path, require_git=True)
        orphaned: list[Event] = []
        clear_event: Event | None = None
        cleared_count = 0
        deleted_logs: list[str] = []

        with self._lock:
            previous = self._active
            previous_repo = previous.repo if previous is not None else None

            if previous is not None and previous.repo == resolved:
                if previous.managed_storage:
                    _write_repo_meta(previous.board_dir, resolved)
                tasks = previous.db.list_tasks()
                active_runs = previous.db.list_runs(status=RunStatus.RUNNING)
                return {
                    "active_repo": str(resolved),
                    "previous_repo": str(previous_repo),
                    "changed": False,
                    "board_dir": str(previous.board_dir),
                    "task_count": len(tasks),
                    "cleared_task_count": 0,
                    "active_run_count": len(active_runs),
                }

            if previous is not None:
                if previous.runner.has_active_runs() or previous.db.list_runs(
                    status=RunStatus.RUNNING
                ):
                    raise ConflictError(
                        "Cannot switch repository while runs are active. "
                        "Wait for or cancel active runs first."
                    )
                previous.db.close()

            repo_board_dir = self.config.repo_board_dir(resolved)
            new_db = Database(repo_board_dir / "kanban.db")
            orphaned = new_db.recover_orphaned_runs()
            if not keep_existing:
                cleared_count, deleted_logs, clear_event = new_db.clear_tasks_tx(
                    include_done=False,
                    source="coordinator",
                    reason="new workflow entry",
                )
            new_runner = RunManager(
                config=self.config,
                db=new_db,
                broadcaster=self.broadcaster,
                repo=resolved,
                board_dir=repo_board_dir,
                shutdown_event=self.shutdown_event,
            )
            _write_repo_meta(repo_board_dir, resolved)
            self._active = ActiveWorkspace(
                repo=resolved,
                board_dir=repo_board_dir,
                db=new_db,
                runner=new_runner,
                managed_storage=True,
            )
            tasks = new_db.list_tasks()
            active_runs = new_db.list_runs(status=RunStatus.RUNNING)

        if deleted_logs:
            _cleanup_log_files(repo_board_dir / "logs", deleted_logs)

        switch_event = Event(
            id=0,
            task_id=None,
            run_id=None,
            source="coordinator",
            event_type="REPO_SWITCHED",
            summary=str(resolved),
            created_at=_utc_now_iso(),
        )
        self.broadcaster.publish(switch_event)
        if orphaned:
            self.broadcaster.publish_many(orphaned)
        if clear_event is not None:
            self.broadcaster.publish(clear_event)

        return {
            "active_repo": str(resolved),
            "previous_repo": str(previous_repo) if previous_repo is not None else None,
            "changed": True,
            "board_dir": str(repo_board_dir),
            "task_count": len(tasks),
            "cleared_task_count": cleared_count,
            "active_run_count": len(active_runs),
        }

    def delete_task(
        self,
        task_id: str,
        *,
        source: str = "coordinator",
    ) -> dict[str, Any]:
        """Delete a single non-running task in the active repository."""
        active = self.require_active()
        task, deleted_logs, event = active.db.delete_task_tx(task_id, source=source)
        if deleted_logs:
            _cleanup_log_files(active.logs_dir, deleted_logs)
        self.broadcaster.publish(event)
        return {
            "task_id": task.id,
            "title": task.title,
            "previous_status": task.status.value,
            "deleted": True,
        }

    def clear_board(
        self,
        *,
        include_done: bool = False,
        source: str = "coordinator",
        reason: str = "",
    ) -> dict[str, Any]:
        """Clear unfinished tasks (or all tasks and history if include_done=True) in active repo."""
        active = self.require_active()
        if active.runner.has_active_runs():
            raise ConflictError(
                "Cannot clear board while runs are active. "
                "Wait for or cancel active runs first."
            )
        deleted_count, deleted_logs, event = active.db.clear_tasks_tx(
            include_done=include_done,
            source=source,
            reason=reason,
        )
        if deleted_logs:
            _cleanup_log_files(active.logs_dir, deleted_logs)
        if event is not None:
            self.broadcaster.publish(event)
        return {
            "active_repo": str(active.repo),
            "deleted_count": deleted_count,
            "include_done": include_done,
            "remaining_task_count": len(active.db.list_tasks()),
        }

    def list_known_repos(self) -> list[dict[str, Any]]:
        """Return known repositories stored under `.board/repos/` plus the active repo."""
        active = self.active
        active_str = str(active.repo) if active is not None else None
        entries_by_repo: dict[str, dict[str, Any]] = {}

        assert self.config.board_dir is not None
        repos_root = self.config.board_dir / "repos"
        if repos_root.is_dir():
            for child in repos_root.iterdir():
                if not child.is_dir():
                    continue
                meta_path = child / REPO_META_FILENAME
                if not meta_path.is_file():
                    continue
                try:
                    raw = json.loads(meta_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    continue
                repo_str = str(raw.get("repo") or "").strip()
                if not repo_str:
                    continue
                repo_path = Path(repo_str)
                entries_by_repo[repo_str] = {
                    "repo": repo_str,
                    "name": str(raw.get("name") or repo_path.name or repo_str),
                    "last_used_at": str(raw.get("last_used_at") or ""),
                    "active": repo_str == active_str,
                    "exists": repo_path.is_dir(),
                }

        if active is not None and active_str is not None and active_str not in entries_by_repo:
            entries_by_repo[active_str] = {
                "repo": active_str,
                "name": active.repo.name or active_str,
                "last_used_at": _utc_now_iso(),
                "active": True,
                "exists": active.repo.is_dir(),
            }

        items = list(entries_by_repo.values())
        items.sort(key=lambda item: (not item["active"], item["last_used_at"]), reverse=False)
        # Put active first, then most recently used first
        active_items = [item for item in items if item["active"]]
        other_items = sorted(
            (item for item in items if not item["active"]),
            key=lambda item: item["last_used_at"],
            reverse=True,
        )
        return [*active_items, *other_items]

    async def shutdown(self) -> None:
        """Terminate active subprocesses and close the active workspace cleanly."""
        with self._lock:
            active = self._active
        if active is not None:
            await active.runner.shutdown()
            active.db.close()
