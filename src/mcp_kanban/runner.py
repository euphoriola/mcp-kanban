"""Asynchronous subprocess lifecycle manager, stream parser, and cancellation."""

from __future__ import annotations

import asyncio
import os
import re
import signal
import subprocess
import sys
from pathlib import Path
from typing import Literal

from mcp_kanban.adapters import build_invocation
from mcp_kanban.config import AgentConfig, AppConfig
from mcp_kanban.db import Database
from mcp_kanban.events import EventBroadcaster
from mcp_kanban.git_ops import WorktreeSnapshot, async_detect_changed_files, async_snapshot_worktree
from mcp_kanban.models import (
    ConflictError,
    InvalidTransitionError,
    Run,
    RunRole,
    RunStatus,
    Task,
    ValidationError,
)
from mcp_kanban.prompts import build_verifier_prompt, build_worker_prompt

STREAM_READ_LIMIT = 1024 * 1024
MAX_WAIT_TIMEOUT_SECONDS = 300.0
MAX_FINISHED_RUN_CACHE = 500
VERDICT_LINE_RE = re.compile(r"^\[VERDICT:\s*(PASS|FAIL)\](?:\s*(.*))?$")


async def _terminate_process_tree(proc: asyncio.subprocess.Process) -> None:
    """Terminate a subprocess and its entire process tree asynchronously."""
    if proc.returncode is not None:
        return

    if sys.platform == "win32":
        try:
            killer = await asyncio.create_subprocess_exec(
                "taskkill",
                "/F",
                "/T",
                "/PID",
                str(proc.pid),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await killer.wait()
        except OSError:
            pass

        if proc.returncode is None:
            try:
                proc.terminate()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                if proc.returncode is None:
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                    try:
                        await proc.wait()
                    except Exception:
                        pass
        return

    # POSIX: process was started in its own session / process group.
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    except OSError:
        try:
            proc.terminate()
        except ProcessLookupError:
            pass

    try:
        await asyncio.wait_for(proc.wait(), timeout=1.0)
        return
    except asyncio.TimeoutError:
        pass

    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError:
        try:
            proc.kill()
        except ProcessLookupError:
            pass

    try:
        await proc.wait()
    except Exception:
        pass


async def _read_line_safe(stream: asyncio.StreamReader) -> bytes:
    """Read one newline-terminated line, draining chunks if over STREAM_READ_LIMIT."""
    parts: list[bytes] = []
    while True:
        try:
            part = await stream.readuntil(b"\n")
            parts.append(part)
            return b"".join(parts)
        except asyncio.LimitOverrunError as exc:
            consumed = exc.consumed if exc.consumed > 0 else STREAM_READ_LIMIT
            chunk = await stream.readexactly(consumed)
            parts.append(chunk)
        except asyncio.IncompleteReadError as exc:
            if exc.partial:
                parts.append(exc.partial)
            return b"".join(parts)


class RunManager:
    """Coordinates headless Worker and Verifier subprocess runs and stream parsing."""

    def __init__(
        self,
        config: AppConfig,
        db: Database,
        broadcaster: EventBroadcaster,
        *,
        repo: Path | None = None,
        board_dir: Path | None = None,
        shutdown_event: asyncio.Event | None = None,
    ) -> None:
        resolved_repo = repo if repo is not None else config.repo
        if resolved_repo is None:
            raise ValidationError("RunManager requires a target repository path")
        resolved_board_dir = (
            Path(board_dir).resolve() if board_dir is not None else config.board_dir
        )
        assert resolved_board_dir is not None

        self.config = config
        self.db = db
        self.broadcaster = broadcaster
        self.repo = Path(resolved_repo).resolve()
        self.board_dir = resolved_board_dir
        self.logs_dir = self.board_dir / "logs"
        self.runtime_dir = self.board_dir / "runtime"
        self.shutdown_event = shutdown_event
        self.active_tasks: dict[str, asyncio.Task[None]] = {}
        self.active_procs: dict[str, asyncio.subprocess.Process] = {}
        self.run_done_events: dict[str, asyncio.Event] = {}
        self.cancel_reasons: dict[str, str] = {}
        self.latest_progress: dict[str, str] = {}

    def has_active_runs(self) -> bool:
        """Return True if any worker or verifier subprocess task is currently active."""
        return bool(self.active_tasks or self.active_procs)

    async def start_worker(
        self,
        task_id: str,
        agent_name: str,
        extra_instruction: str = "",
    ) -> Run:
        """Validate agent/lane/secrets, acquire DB slot, publish RUN_STARTED, and spawn worker."""
        agent = self.config.get_agent(agent_name)
        if agent.role != RunRole.WORKER:
            raise ValidationError(
                f"Agent '{agent_name}' has role '{agent.role.value}', expected 'worker'"
            )
        task_preview = self.db.get_task(task_id)
        if task_preview.lane not in agent.allowed_lanes:
            raise ValidationError(
                f"Agent '{agent_name}' does not support lane '{task_preview.lane.value}'"
            )
        secret_value = self.config.resolve_agent_secret(agent)

        task, run, start_event = self.db.dispatch_worker_tx(
            task_id=task_id,
            agent_name=agent.name,
            allowed_lanes=agent.allowed_lanes,
        )
        self.broadcaster.publish(start_event)

        prompt = build_worker_prompt(task, extra_instruction=extra_instruction)
        done_event = asyncio.Event()
        self.run_done_events[run.id] = done_event
        bg_task = asyncio.create_task(
            self._execute_run(run=run, agent=agent, prompt=prompt, secret_value=secret_value),
            name=f"run-{run.id}",
        )
        self.active_tasks[run.id] = bg_task
        return run

    async def start_verifier(
        self,
        task_id: str,
        agent_name: str,
        extra_instruction: str = "",
    ) -> Run:
        """Validate verifier/lane/secrets, acquire DB slot, publish RUN_STARTED, and spawn verifier."""
        agent = self.config.get_agent(agent_name)
        if agent.role != RunRole.VERIFIER:
            raise ValidationError(
                f"Agent '{agent_name}' has role '{agent.role.value}', expected 'verifier'"
            )
        task_preview = self.db.get_task(task_id)
        if task_preview.lane not in agent.allowed_lanes:
            raise ValidationError(
                f"Agent '{agent_name}' does not support lane '{task_preview.lane.value}'"
            )
        secret_value = self.config.resolve_agent_secret(agent)

        changed_files: list[str] = []
        for prev_run in reversed(self.db.list_runs(task_id=task_id)):
            if prev_run.role == RunRole.WORKER and prev_run.changed_files:
                changed_files = list(prev_run.changed_files)
                break

        task, run, start_event = self.db.dispatch_verifier_tx(
            task_id=task_id,
            agent_name=agent.name,
            allowed_lanes=agent.allowed_lanes,
        )
        self.broadcaster.publish(start_event)

        prompt = build_verifier_prompt(
            task,
            changed_files=changed_files,
            extra_instruction=extra_instruction,
        )
        done_event = asyncio.Event()
        self.run_done_events[run.id] = done_event
        bg_task = asyncio.create_task(
            self._execute_run(run=run, agent=agent, prompt=prompt, secret_value=secret_value),
            name=f"run-{run.id}",
        )
        self.active_tasks[run.id] = bg_task
        return run

    async def _execute_run(
        self,
        run: Run,
        agent: AgentConfig,
        prompt: str,
        secret_value: str | None,
    ) -> None:
        before_snapshot: WorktreeSnapshot = {}
        cleanup_paths: list[Path] = []
        runtime_dir: Path | None = None
        proc: asyncio.subprocess.Process | None = None
        log_fp = None
        timed_out = False
        verdict: Literal["PASS", "FAIL"] | None = None
        verdict_feedback_lines: list[str] = []
        capturing_fail_feedback = False
        launch_error = ""

        try:
            if run.id in self.cancel_reasons:
                return

            before_snapshot = await async_snapshot_worktree(self.repo)
            if run.id in self.cancel_reasons:
                return

            runtime_dir = self.runtime_dir / run.id
            invocation = build_invocation(
                agent=agent,
                prompt=prompt,
                secret_value=secret_value,
                runtime_dir=runtime_dir,
            )
            cleanup_paths = list(invocation.cleanup_paths)

            self.logs_dir.mkdir(parents=True, exist_ok=True)
            log_file_path = self.logs_dir / f"{run.id}.log"
            log_fp = log_file_path.open("a", encoding="utf-8")

            if run.id in self.cancel_reasons:
                return

            creationflags = (
                subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
            )
            proc = await asyncio.create_subprocess_exec(
                *invocation.argv,
                cwd=str(self.repo),
                env=invocation.env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                limit=STREAM_READ_LIMIT,
                creationflags=creationflags,
                start_new_session=(sys.platform != "win32"),
            )
            self.active_procs[run.id] = proc

            if run.id in self.cancel_reasons:
                await _terminate_process_tree(proc)
                return

            async def _stream_and_wait() -> None:
                nonlocal verdict, verdict_feedback_lines, capturing_fail_feedback
                assert proc is not None
                if proc.stdout is not None:
                    while True:
                        raw_line = await _read_line_safe(proc.stdout)
                        if not raw_line:
                            break
                        text_line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                        redacted_line = self.config.redactor.redact(text_line)
                        if log_fp is not None:
                            log_fp.write(redacted_line + "\n")
                            log_fp.flush()

                        stripped = redacted_line.strip()
                        if stripped.startswith("[PROGRESS]"):
                            capturing_fail_feedback = False
                            progress_text = stripped[len("[PROGRESS]"):].strip()
                            if progress_text:
                                self.latest_progress[run.id] = progress_text
                                ev = self.db.add_progress_event_tx(
                                    task_id=run.task_id,
                                    run_id=run.id,
                                    source=run.agent_name,
                                    summary=progress_text,
                                )
                                self.broadcaster.publish(ev)
                            continue

                        if run.role == RunRole.VERIFIER:
                            match = VERDICT_LINE_RE.match(stripped)
                            if match:
                                verdict = "PASS" if match.group(1) == "PASS" else "FAIL"
                                remainder = (match.group(2) or "").strip()
                                verdict_feedback_lines = [remainder] if remainder else []
                                capturing_fail_feedback = verdict == "FAIL"
                            elif capturing_fail_feedback:
                                if stripped:
                                    verdict_feedback_lines.append(stripped)
                                elif verdict_feedback_lines:
                                    capturing_fail_feedback = False

                await proc.wait()

            timeout_minutes = (
                agent.timeout_minutes
                if agent.timeout_minutes is not None
                else self.config.default_timeout_minutes
            )
            timeout_seconds = timeout_minutes * 60
            try:
                await asyncio.wait_for(_stream_and_wait(), timeout=timeout_seconds)
            except asyncio.TimeoutError:
                timed_out = True
                await _terminate_process_tree(proc)

        except Exception as exc:
            launch_error = self.config.redactor.redact(f"Subprocess error: {exc}")
            if log_fp is not None:
                try:
                    log_fp.write(launch_error + "\n")
                    log_fp.flush()
                except OSError:
                    pass
            if proc is not None and proc.returncode is None:
                await _terminate_process_tree(proc)
        finally:
            self.active_procs.pop(run.id, None)
            if log_fp is not None:
                try:
                    log_fp.close()
                except OSError:
                    pass

            if run.id in self.cancel_reasons:
                try:
                    _task, _run, cancel_event = self.db.finalize_canceled_tx(
                        run.id,
                        self.cancel_reasons[run.id],
                    )
                    if cancel_event is not None:
                        self.broadcaster.publish(cancel_event)
                except ConflictError:
                    pass
            else:
                try:
                    changed_files = await async_detect_changed_files(
                        self.repo,
                        before_snapshot,
                    )
                except Exception:
                    changed_files = []

                exit_code = (
                    proc.returncode
                    if proc is not None and proc.returncode is not None
                    else -1
                )
                if timed_out:
                    summary = f"Run timed out after {(agent.timeout_minutes or self.config.default_timeout_minutes)} minutes"
                elif launch_error:
                    summary = launch_error
                else:
                    summary = self.latest_progress.get(run.id, "")

                try:
                    if run.role == RunRole.WORKER:
                        _task, _run, events = self.db.complete_worker_tx(
                            run.id,
                            exit_code=exit_code,
                            summary=summary,
                            changed_files=changed_files,
                            timed_out=timed_out,
                        )
                    else:
                        feedback = self.config.redactor.redact(
                            "\n".join(verdict_feedback_lines).strip()
                        )
                        _task, _run, events = self.db.complete_verifier_tx(
                            run.id,
                            exit_code=exit_code,
                            verdict=verdict,
                            feedback=feedback,
                            summary=summary,
                            changed_files=changed_files,
                            timed_out=timed_out,
                        )
                    self.broadcaster.publish_many(events)
                except InvalidTransitionError:
                    pass

            for path in cleanup_paths:
                try:
                    if path.is_file() or path.is_symlink():
                        path.unlink(missing_ok=True)
                except OSError:
                    pass
            if runtime_dir is not None:
                try:
                    if runtime_dir.exists() and not any(runtime_dir.iterdir()):
                        runtime_dir.rmdir()
                except OSError:
                    pass

            self.active_tasks.pop(run.id, None)
            done_event = self.run_done_events.get(run.id)
            if done_event is not None:
                done_event.set()
            self._prune_finished_caches()

    def _prune_finished_caches(self) -> None:
        """Bound in-memory caches for finished runs while retaining all active runs."""
        finished_done = [
            rid for rid in self.run_done_events
            if rid not in self.active_tasks and rid not in self.active_procs
        ]
        excess = len(finished_done) - MAX_FINISHED_RUN_CACHE
        if excess > 0:
            for rid in finished_done[:excess]:
                self.run_done_events.pop(rid, None)
                self.cancel_reasons.pop(rid, None)
                self.latest_progress.pop(rid, None)

    async def wait_runs(
        self,
        run_ids: list[str] | None = None,
        timeout_seconds: float = 30.0,
    ) -> dict[str, object]:
        """Wait for first target run completion or timeout, returning runs + unread HUMAN_NOTEs."""
        if timeout_seconds < 0:
            raise ValidationError("timeout_seconds must be >= 0")
        clamped_timeout = min(float(timeout_seconds), MAX_WAIT_TIMEOUT_SECONDS)

        if run_ids:
            target_ids = list(dict.fromkeys(run_ids))
            runs_initial = [self.db.get_run(rid) for rid in target_ids]
        else:
            runs_initial = self.db.list_runs(status=RunStatus.RUNNING)
            target_ids = [r.id for r in runs_initial]

        if not target_ids:
            unread_notes = self.db.consume_unread_human_notes()
            return {
                "completed": False,
                "runs": [],
                "unread_human_notes": [
                    {
                        "id": note.id,
                        "task_id": note.task_id,
                        "summary": note.summary,
                        "created_at": note.created_at,
                    }
                    for note in unread_notes
                ],
            }

        already_done = any(r.status != RunStatus.RUNNING for r in runs_initial)
        shutting_down = self.shutdown_event is not None and self.shutdown_event.is_set()
        if not already_done and not shutting_down and clamped_timeout > 0:
            wait_tasks: list[asyncio.Task[bool]] = []
            for rid in target_ids:
                ev = self.run_done_events.get(rid)
                if ev is not None:
                    wait_tasks.append(asyncio.create_task(ev.wait()))
            if wait_tasks:
                if self.shutdown_event is not None:
                    wait_tasks.append(asyncio.create_task(self.shutdown_event.wait()))
                try:
                    await asyncio.wait(
                        wait_tasks,
                        timeout=clamped_timeout,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for wt in wait_tasks:
                        if not wt.done():
                            wt.cancel()
                    await asyncio.gather(*wait_tasks, return_exceptions=True)

        latest_runs = [self.db.get_run(rid) for rid in target_ids]
        completed = any(r.status != RunStatus.RUNNING for r in latest_runs)
        unread_notes = self.db.consume_unread_human_notes()

        task_cache: dict[str, Task] = {}
        run_payloads: list[dict[str, object]] = []
        for r in latest_runs:
            task = task_cache.get(r.task_id)
            if task is None:
                task = self.db.get_task(r.task_id)
                task_cache[r.task_id] = task
            run_payloads.append({
                "run_id": r.id,
                "task_id": r.task_id,
                "role": r.role.value,
                "lane": r.lane.value,
                "agent_name": r.agent_name,
                "status": r.status.value,
                "exit_code": r.exit_code,
                "summary": r.summary,
                "changed_files": list(r.changed_files),
                "task_status": task.status.value,
                "review_feedback": task.review_feedback,
                "latest_progress": self.latest_progress.get(r.id, r.summary),
            })

        return {
            "completed": completed,
            "runs": run_payloads,
            "unread_human_notes": [
                {
                    "id": note.id,
                    "task_id": note.task_id,
                    "summary": note.summary,
                    "created_at": note.created_at,
                }
                for note in unread_notes
            ],
        }

    async def cancel_run(self, run_id: str, reason: str = "") -> tuple[Task, Run]:
        """Cancel a RUNNING subprocess, terminate its process tree, and finalize DB state."""
        run = self.db.get_run(run_id)
        if run.status != RunStatus.RUNNING:
            raise ConflictError(
                f"Run '{run_id}' is not RUNNING (status='{run.status.value}')"
            )

        clean_reason = self.config.redactor.redact(reason.strip() or "Canceled")
        self.cancel_reasons[run_id] = clean_reason

        proc = self.active_procs.get(run_id)
        if proc is not None:
            await _terminate_process_tree(proc)

        task, updated_run, event = self.db.finalize_canceled_tx(run_id, clean_reason)
        if event is not None:
            self.broadcaster.publish(event)

        bg_task = self.active_tasks.get(run_id)
        if bg_task is not None and not bg_task.done():
            try:
                await asyncio.wait_for(asyncio.shield(bg_task), timeout=2.0)
            except (asyncio.TimeoutError, Exception):
                pass

        return task, updated_run

    async def shutdown(self) -> None:
        """Terminate and finalize all active runs cleanly on server shutdown."""
        active_ids = list(
            dict.fromkeys([*self.active_tasks.keys(), *self.active_procs.keys()])
        )
        for run_id in active_ids:
            self.cancel_reasons.setdefault(run_id, "Server shutdown")
            proc = self.active_procs.get(run_id)
            if proc is not None:
                await _terminate_process_tree(proc)
            try:
                _task, _run, event = self.db.finalize_canceled_tx(
                    run_id,
                    self.cancel_reasons[run_id],
                )
                if event is not None:
                    self.broadcaster.publish(event)
            except Exception:
                pass

        pending = [t for t in self.active_tasks.values() if not t.done()]
        if pending:
            done, still_pending = await asyncio.wait(pending, timeout=5.0)
            for t in still_pending:
                t.cancel()
            if still_pending:
                await asyncio.gather(*still_pending, return_exceptions=True)
            _ = done
