"""SQLite storage kernel, concurrency control, and task/run state machine."""

from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Literal

from mcp_kanban.models import (
    BoardSnapshot,
    ConflictError,
    Event,
    InvalidTransitionError,
    Lane,
    NotFoundError,
    Run,
    RunRole,
    RunStatus,
    Task,
    TaskStatus,
    ValidationError,
)

SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS tasks (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        description TEXT NOT NULL,
        acceptance_criteria TEXT NOT NULL DEFAULT '',
        lane TEXT NOT NULL DEFAULT 'code'
            CHECK (lane IN ('code', 'doc', 'readonly')),
        status TEXT NOT NULL DEFAULT 'TODO'
            CHECK (status IN ('TODO', 'IN_PROGRESS', 'REVIEW', 'DONE', 'FAILED')),
        review_feedback TEXT NOT NULL DEFAULT '',
        attempt_count INTEGER NOT NULL DEFAULT 0,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_single_active_lane
    ON tasks(lane)
    WHERE status IN ('IN_PROGRESS', 'REVIEW') AND lane IN ('code', 'doc')
    """,
    """
    CREATE TABLE IF NOT EXISTS runs (
        id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        role TEXT NOT NULL CHECK (role IN ('worker', 'verifier')),
        lane TEXT NOT NULL CHECK (lane IN ('code', 'doc', 'readonly')),
        agent_name TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'RUNNING'
            CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELED')),
        exit_code INTEGER,
        summary TEXT NOT NULL DEFAULT '',
        changed_files TEXT NOT NULL DEFAULT '[]',
        log_path TEXT NOT NULL DEFAULT '',
        started_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        finished_at DATETIME,
        FOREIGN KEY (task_id) REFERENCES tasks(id)
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_runs_single_active_lane
    ON runs(lane)
    WHERE status = 'RUNNING' AND lane IN ('code', 'doc')
    """,
    """
    CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id TEXT,
        run_id TEXT,
        source TEXT NOT NULL,
        event_type TEXT NOT NULL,
        summary TEXT NOT NULL,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )
    """,
)


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA busy_timeout = 5000;")
    conn.execute("PRAGMA foreign_keys = ON;")


def _coerce_lane(lane: Lane | str) -> Lane:
    try:
        return lane if isinstance(lane, Lane) else Lane(lane)
    except ValueError as exc:
        raise ValidationError(f"Invalid lane: {lane!r}") from exc


def _coerce_task_status(status: TaskStatus | str) -> TaskStatus:
    try:
        return status if isinstance(status, TaskStatus) else TaskStatus(status)
    except ValueError as exc:
        raise ValidationError(f"Invalid task status: {status!r}") from exc


def _coerce_run_status(status: RunStatus | str) -> RunStatus:
    try:
        return status if isinstance(status, RunStatus) else RunStatus(status)
    except ValueError as exc:
        raise ValidationError(f"Invalid run status: {status!r}") from exc


class Database:
    """Thread-safe SQLite kernel with BEGIN IMMEDIATE transactions and state machine."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._write_lock = threading.RLock()
        self.init_schema()

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured with all required pragmas."""
        conn = sqlite3.connect(
            str(self.db_path),
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        _apply_pragmas(conn)
        return conn

    def init_schema(self) -> None:
        with self.write_tx() as conn:
            for stmt in SCHEMA_STATEMENTS:
                conn.execute(stmt)

    def close(self) -> None:
        """No-op hook for lifecycle symmetry; connections are closed per operation."""

    @contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        """Execute a serialized BEGIN IMMEDIATE transaction with automatic commit/rollback."""
        with self._write_lock:
            conn = self.connect()
            in_tx = False
            try:
                conn.execute("BEGIN IMMEDIATE")
                in_tx = True
                yield conn
                conn.execute("COMMIT")
                in_tx = False
            except BaseException:
                if in_tx:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
            finally:
                conn.close()

    @contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            yield conn
        finally:
            conn.close()

    @staticmethod
    def _row_to_task(row: sqlite3.Row) -> Task:
        return Task(
            id=row["id"],
            title=row["title"],
            description=row["description"],
            acceptance_criteria=row["acceptance_criteria"],
            lane=Lane(row["lane"]),
            status=TaskStatus(row["status"]),
            review_feedback=row["review_feedback"],
            attempt_count=int(row["attempt_count"]),
            created_at=str(row["created_at"] or ""),
            updated_at=str(row["updated_at"] or ""),
        )

    @staticmethod
    def _row_to_run(row: sqlite3.Row) -> Run:
        raw_files = row["changed_files"] or "[]"
        try:
            parsed_files = json.loads(raw_files)
            if not isinstance(parsed_files, list):
                parsed_files = []
        except json.JSONDecodeError:
            parsed_files = []
        return Run(
            id=row["id"],
            task_id=row["task_id"],
            role=RunRole(row["role"]),
            lane=Lane(row["lane"]),
            agent_name=row["agent_name"],
            status=RunStatus(row["status"]),
            exit_code=row["exit_code"],
            summary=row["summary"],
            changed_files=[str(item) for item in parsed_files],
            log_path=row["log_path"],
            started_at=str(row["started_at"] or ""),
            finished_at=str(row["finished_at"]) if row["finished_at"] is not None else None,
        )

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> Event:
        return Event(
            id=int(row["id"]),
            task_id=row["task_id"],
            run_id=row["run_id"],
            source=row["source"],
            event_type=row["event_type"],
            summary=row["summary"],
            created_at=str(row["created_at"] or ""),
        )

    def _insert_event(
        self,
        conn: sqlite3.Connection,
        *,
        task_id: str | None,
        run_id: str | None,
        source: str,
        event_type: str,
        summary: str,
    ) -> Event:
        cursor = conn.execute(
            """
            INSERT INTO events (task_id, run_id, source, event_type, summary)
            VALUES (?, ?, ?, ?, ?)
            """,
            (task_id, run_id, source, event_type, summary),
        )
        row = conn.execute(
            "SELECT * FROM events WHERE id = ?",
            (cursor.lastrowid,),
        ).fetchone()
        assert row is not None
        return self._row_to_event(row)

    def _get_task_in_conn(self, conn: sqlite3.Connection, task_id: str) -> Task:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Task not found: {task_id}")
        return self._row_to_task(row)

    def _get_run_in_conn(self, conn: sqlite3.Connection, run_id: str) -> Run:
        row = conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Run not found: {run_id}")
        return self._row_to_run(row)

    # ------------------------------------------------------------------
    # Read operations
    # ------------------------------------------------------------------

    def get_task(self, task_id: str) -> Task:
        with self._read_conn() as conn:
            return self._get_task_in_conn(conn, task_id)

    def list_tasks(
        self,
        status: TaskStatus | str | None = None,
        lane: Lane | str | None = None,
    ) -> list[Task]:
        clauses: list[str] = []
        params: list[str] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(_coerce_task_status(status).value)
        if lane is not None:
            clauses.append("lane = ?")
            params.append(_coerce_lane(lane).value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"SELECT * FROM tasks {where} ORDER BY rowid ASC"
        with self._read_conn() as conn:
            rows = conn.execute(query, params).fetchall()
            return [self._row_to_task(row) for row in rows]

    def get_run(self, run_id: str) -> Run:
        with self._read_conn() as conn:
            return self._get_run_in_conn(conn, run_id)

    def list_runs(
        self,
        status: RunStatus | str | None = None,
        task_id: str | None = None,
        limit: int | None = None,
    ) -> list[Run]:
        clauses: list[str] = []
        params: list[object] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(_coerce_run_status(status).value)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        if limit is not None:
            if limit < 0:
                raise ValidationError("limit must be >= 0")
            query = (
                "SELECT id, task_id, role, lane, agent_name, status, exit_code, "
                "summary, changed_files, log_path, started_at, finished_at "
                f"FROM (SELECT *, rowid AS _rid FROM runs {where} ORDER BY rowid DESC LIMIT ?) "
                "ORDER BY _rid ASC"
            )
            params.append(limit)
        else:
            query = f"SELECT * FROM runs {where} ORDER BY rowid ASC"
        with self._read_conn() as conn:
            rows = conn.execute(query, params).fetchall()
            return [self._row_to_run(row) for row in rows]

    def list_events(self, limit: int = 50) -> list[Event]:
        if limit < 0:
            raise ValidationError("limit must be >= 0")
        with self._read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM (
                    SELECT * FROM events ORDER BY id DESC LIMIT ?
                ) ORDER BY id ASC
                """,
                (limit,),
            ).fetchall()
            return [self._row_to_event(row) for row in rows]

    def list_events_after(self, last_event_id: int) -> list[Event]:
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM events WHERE id > ? ORDER BY id ASC",
                (last_event_id,),
            ).fetchall()
            return [self._row_to_event(row) for row in rows]

    def get_board_snapshot(
        self,
        recent_events_limit: int = 50,
        recent_runs_limit: int = 50,
    ) -> BoardSnapshot:
        """Read-only board snapshot. Never advances PRAGMA user_version."""
        if recent_events_limit < 0 or recent_runs_limit < 0:
            raise ValidationError("limits must be >= 0")
        with self._read_conn() as conn:
            task_rows = conn.execute("SELECT * FROM tasks ORDER BY rowid ASC").fetchall()
            active_run_rows = conn.execute(
                "SELECT * FROM runs WHERE status = 'RUNNING' ORDER BY rowid ASC"
            ).fetchall()
            recent_run_rows = conn.execute(
                """
                SELECT id, task_id, role, lane, agent_name, status, exit_code,
                       summary, changed_files, log_path, started_at, finished_at
                FROM (
                    SELECT *, rowid AS _rid FROM runs ORDER BY rowid DESC LIMIT ?
                ) ORDER BY _rid ASC
                """,
                (recent_runs_limit,),
            ).fetchall()
            event_rows = conn.execute(
                """
                SELECT * FROM (
                    SELECT * FROM events ORDER BY id DESC LIMIT ?
                ) ORDER BY id ASC
                """,
                (recent_events_limit,),
            ).fetchall()
            return BoardSnapshot(
                tasks=[self._row_to_task(r) for r in task_rows],
                active_runs=[self._row_to_run(r) for r in active_run_rows],
                recent_runs=[self._row_to_run(r) for r in recent_run_rows],
                recent_events=[self._row_to_event(r) for r in event_rows],
            )

    # ------------------------------------------------------------------
    # State machine & write transactions
    # ------------------------------------------------------------------

    def create_task(
        self,
        title: str,
        description: str,
        acceptance_criteria: str = "",
        lane: Lane | str = Lane.CODE,
    ) -> tuple[Task, Event]:
        clean_title = title.strip()
        clean_desc = description.strip()
        if not clean_title:
            raise ValidationError("Task title must not be empty")
        if not clean_desc:
            raise ValidationError("Task description must not be empty")
        resolved_lane = _coerce_lane(lane)
        task_id = f"task_{uuid.uuid4().hex[:12]}"

        with self.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO tasks (id, title, description, acceptance_criteria, lane, status)
                VALUES (?, ?, ?, ?, ?, 'TODO')
                """,
                (task_id, clean_title, clean_desc, acceptance_criteria.strip(), resolved_lane.value),
            )
            task = self._get_task_in_conn(conn, task_id)
            event = self._insert_event(
                conn,
                task_id=task_id,
                run_id=None,
                source="coordinator",
                event_type="TASK_CREATED",
                summary=f"Created {resolved_lane.value} task: {clean_title}",
            )
            return task, event

    def dispatch_worker_tx(
        self,
        task_id: str,
        agent_name: str,
        allowed_lanes: Sequence[Lane | str],
        log_path: str = "",
    ) -> tuple[Task, Run, Event]:
        allowed = {_coerce_lane(lane) for lane in allowed_lanes}
        run_id = f"run_{uuid.uuid4().hex[:12]}"
        resolved_log_path = log_path or f".board/logs/{run_id}.log"

        with self.write_tx() as conn:
            task = self._get_task_in_conn(conn, task_id)
            if task.status != TaskStatus.TODO:
                raise InvalidTransitionError(
                    f"Cannot dispatch worker for task '{task_id}' in status '{task.status.value}'"
                )
            if task.lane not in allowed:
                raise ValidationError(
                    f"Agent '{agent_name}' does not support lane '{task.lane.value}'"
                )

            try:
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'IN_PROGRESS',
                        attempt_count = attempt_count + 1,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (task_id,),
                )
                conn.execute(
                    """
                    INSERT INTO runs (id, task_id, role, lane, agent_name, status, log_path)
                    VALUES (?, ?, 'worker', ?, ?, 'RUNNING', ?)
                    """,
                    (run_id, task_id, task.lane.value, agent_name, resolved_log_path),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"Lane '{task.lane.value}' is currently busy"
                ) from exc

            updated_task = self._get_task_in_conn(conn, task_id)
            run = self._get_run_in_conn(conn, run_id)
            event = self._insert_event(
                conn,
                task_id=task_id,
                run_id=run_id,
                source=agent_name,
                event_type="RUN_STARTED",
                summary=f"Started worker '{agent_name}' on {task.lane.value} task '{task.title}'",
            )
            return updated_task, run, event

    def complete_worker_tx(
        self,
        run_id: str,
        exit_code: int,
        summary: str = "",
        changed_files: list[str] | None = None,
        timed_out: bool = False,
    ) -> tuple[Task, Run, list[Event]]:
        files = list(changed_files or [])
        files_json = json.dumps(files)

        with self.write_tx() as conn:
            run = self._get_run_in_conn(conn, run_id)
            task = self._get_task_in_conn(conn, run.task_id)

            if run.role != RunRole.WORKER:
                raise InvalidTransitionError(
                    f"Run '{run_id}' has role '{run.role.value}', expected 'worker'"
                )
            if run.status != RunStatus.RUNNING:
                raise InvalidTransitionError(
                    f"Run '{run_id}' is not RUNNING (status='{run.status.value}')"
                )
            if task.status != TaskStatus.IN_PROGRESS:
                raise InvalidTransitionError(
                    f"Task '{task.id}' is in status '{task.status.value}', expected 'IN_PROGRESS'"
                )

            events: list[Event] = []
            if exit_code == 0 and not timed_out:
                run_status = RunStatus.SUCCEEDED
                new_task_status = (
                    TaskStatus.DONE if task.lane == Lane.READONLY else TaskStatus.REVIEW
                )
                clean_summary = summary.strip() or (
                    f"Worker completed ({len(files)} changed files)"
                )
                conn.execute(
                    """
                    UPDATE runs
                    SET status = ?, exit_code = ?, summary = ?, changed_files = ?,
                        finished_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (run_status.value, exit_code, clean_summary, files_json, run_id),
                )
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = ?, updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (new_task_status.value, task.id),
                )
                events.append(
                    self._insert_event(
                        conn,
                        task_id=task.id,
                        run_id=run_id,
                        source=run.agent_name,
                        event_type="RUN_SUCCEEDED",
                        summary=clean_summary,
                    )
                )
                if new_task_status == TaskStatus.REVIEW:
                    events.append(
                        self._insert_event(
                            conn,
                            task_id=task.id,
                            run_id=run_id,
                            source="system",
                            event_type="TASK_REVIEW",
                            summary=(
                                f"Task '{task.title}' moved to REVIEW "
                                f"({len(files)} changed files)"
                            ),
                        )
                    )
                else:
                    events.append(
                        self._insert_event(
                            conn,
                            task_id=task.id,
                            run_id=run_id,
                            source="system",
                            event_type="TASK_DONE",
                            summary=f"Readonly task '{task.title}' completed",
                        )
                    )
            else:
                run_status = RunStatus.FAILED
                clean_summary = summary.strip() or (
                    "Worker timed out" if timed_out else f"Worker failed (exit code {exit_code})"
                )
                conn.execute(
                    """
                    UPDATE runs
                    SET status = ?, exit_code = ?, summary = ?, changed_files = ?,
                        finished_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (run_status.value, exit_code, clean_summary, files_json, run_id),
                )
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'TODO', updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (task.id,),
                )
                events.append(
                    self._insert_event(
                        conn,
                        task_id=task.id,
                        run_id=run_id,
                        source=run.agent_name,
                        event_type="RUN_FAILED",
                        summary=clean_summary,
                    )
                )

            return (
                self._get_task_in_conn(conn, task.id),
                self._get_run_in_conn(conn, run_id),
                events,
            )

    def dispatch_verifier_tx(
        self,
        task_id: str,
        agent_name: str,
        allowed_lanes: Sequence[Lane | str],
        log_path: str = "",
    ) -> tuple[Task, Run, Event]:
        allowed = {_coerce_lane(lane) for lane in allowed_lanes}
        run_id = f"run_{uuid.uuid4().hex[:12]}"
        resolved_log_path = log_path or f".board/logs/{run_id}.log"

        with self.write_tx() as conn:
            task = self._get_task_in_conn(conn, task_id)
            if task.status != TaskStatus.REVIEW:
                raise InvalidTransitionError(
                    f"Cannot dispatch verifier for task '{task_id}' in status '{task.status.value}'"
                )
            if task.lane not in allowed:
                raise ValidationError(
                    f"Agent '{agent_name}' does not support lane '{task.lane.value}'"
                )

            try:
                conn.execute(
                    """
                    INSERT INTO runs (id, task_id, role, lane, agent_name, status, log_path)
                    VALUES (?, ?, 'verifier', ?, ?, 'RUNNING', ?)
                    """,
                    (run_id, task_id, task.lane.value, agent_name, resolved_log_path),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"Lane '{task.lane.value}' already has a running subprocess"
                ) from exc

            run = self._get_run_in_conn(conn, run_id)
            event = self._insert_event(
                conn,
                task_id=task_id,
                run_id=run_id,
                source=agent_name,
                event_type="RUN_STARTED",
                summary=f"Started verifier '{agent_name}' for {task.lane.value} task '{task.title}'",
            )
            return task, run, event

    def complete_verifier_tx(
        self,
        run_id: str,
        exit_code: int,
        verdict: Literal["PASS", "FAIL"] | None = None,
        feedback: str = "",
        summary: str = "",
        changed_files: list[str] | None = None,
        timed_out: bool = False,
    ) -> tuple[Task, Run, list[Event]]:
        files_json = json.dumps(list(changed_files or []))

        with self.write_tx() as conn:
            run = self._get_run_in_conn(conn, run_id)
            task = self._get_task_in_conn(conn, run.task_id)

            if run.role != RunRole.VERIFIER:
                raise InvalidTransitionError(
                    f"Run '{run_id}' has role '{run.role.value}', expected 'verifier'"
                )
            if run.status != RunStatus.RUNNING:
                raise InvalidTransitionError(
                    f"Run '{run_id}' is not RUNNING (status='{run.status.value}')"
                )
            if task.status != TaskStatus.REVIEW:
                raise InvalidTransitionError(
                    f"Task '{task.id}' is in status '{task.status.value}', expected 'REVIEW'"
                )

            events: list[Event] = []
            if exit_code == 0 and not timed_out and verdict == "PASS":
                clean_summary = summary.strip() or "Verifier passed"
                conn.execute(
                    """
                    UPDATE runs
                    SET status = 'SUCCEEDED', exit_code = ?, summary = ?, changed_files = ?,
                        finished_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (exit_code, clean_summary, files_json, run_id),
                )
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'DONE', updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (task.id,),
                )
                events.append(
                    self._insert_event(
                        conn,
                        task_id=task.id,
                        run_id=run_id,
                        source=run.agent_name,
                        event_type="VERIFIER_PASS",
                        summary=clean_summary,
                    )
                )
                events.append(
                    self._insert_event(
                        conn,
                        task_id=task.id,
                        run_id=run_id,
                        source="system",
                        event_type="TASK_DONE",
                        summary=f"Task '{task.title}' passed verification and is DONE",
                    )
                )
            elif verdict == "FAIL" or (exit_code == 0 and not timed_out):
                if feedback.strip():
                    resolved_feedback = feedback.strip()
                elif verdict == "FAIL":
                    resolved_feedback = "Verifier returned [VERDICT: FAIL] without details."
                else:
                    resolved_feedback = (
                        "Verifier exited 0 without an explicit [VERDICT: PASS] line."
                    )
                run_status = (
                    RunStatus.SUCCEEDED if (exit_code == 0 and not timed_out) else RunStatus.FAILED
                )
                clean_summary = summary.strip() or resolved_feedback
                conn.execute(
                    """
                    UPDATE runs
                    SET status = ?, exit_code = ?, summary = ?, changed_files = ?,
                        finished_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (run_status.value, exit_code, clean_summary, files_json, run_id),
                )
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'TODO', review_feedback = ?, updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (resolved_feedback, task.id),
                )
                events.append(
                    self._insert_event(
                        conn,
                        task_id=task.id,
                        run_id=run_id,
                        source=run.agent_name,
                        event_type="VERIFIER_FAIL",
                        summary=resolved_feedback,
                    )
                )
            else:
                clean_summary = summary.strip() or (
                    "Verifier timed out"
                    if timed_out
                    else f"Verifier failed (exit code {exit_code})"
                )
                conn.execute(
                    """
                    UPDATE runs
                    SET status = 'FAILED', exit_code = ?, summary = ?, changed_files = ?,
                        finished_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (exit_code, clean_summary, files_json, run_id),
                )
                events.append(
                    self._insert_event(
                        conn,
                        task_id=task.id,
                        run_id=run_id,
                        source=run.agent_name,
                        event_type="RUN_FAILED",
                        summary=clean_summary,
                    )
                )

            return (
                self._get_task_in_conn(conn, task.id),
                self._get_run_in_conn(conn, run_id),
                events,
            )

    def finalize_canceled_tx(
        self,
        run_id: str,
        reason: str = "Canceled",
    ) -> tuple[Task, Run, Event | None]:
        clean_reason = reason.strip() or "Canceled"

        with self.write_tx() as conn:
            run = self._get_run_in_conn(conn, run_id)
            task = self._get_task_in_conn(conn, run.task_id)

            if run.status == RunStatus.CANCELED:
                return task, run, None
            if run.status != RunStatus.RUNNING:
                raise ConflictError(
                    f"Run '{run_id}' already finished with status '{run.status.value}'"
                )

            conn.execute(
                """
                UPDATE runs
                SET status = 'CANCELED', summary = ?, finished_at = CURRENT_TIMESTAMP
                WHERE id = ?
                """,
                (clean_reason, run_id),
            )
            if run.role == RunRole.WORKER and task.status == TaskStatus.IN_PROGRESS:
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'TODO', updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (task.id,),
                )
            elif run.role == RunRole.VERIFIER:
                conn.execute(
                    """
                    UPDATE tasks
                    SET updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (task.id,),
                )

            event = self._insert_event(
                conn,
                task_id=task.id,
                run_id=run_id,
                source=run.agent_name,
                event_type="RUN_CANCELED",
                summary=clean_reason,
            )
            return (
                self._get_task_in_conn(conn, task.id),
                self._get_run_in_conn(conn, run_id),
                event,
            )

    def add_progress_event_tx(
        self,
        task_id: str,
        run_id: str,
        source: str,
        summary: str,
        *,
        update_run_summary: bool = True,
    ) -> Event:
        clean_summary = summary.strip()
        with self.write_tx() as conn:
            if update_run_summary:
                conn.execute(
                    """
                    UPDATE runs
                    SET summary = ?
                    WHERE id = ? AND status = 'RUNNING'
                    """,
                    (clean_summary, run_id),
                )
            return self._insert_event(
                conn,
                task_id=task_id,
                run_id=run_id,
                source=source,
                event_type="PROGRESS",
                summary=clean_summary,
            )

    def add_human_note_tx(
        self,
        message: str,
        task_id: str | None = None,
    ) -> Event:
        clean_msg = message.strip()
        if not clean_msg:
            raise ValidationError("Human note message must not be empty")
        with self.write_tx() as conn:
            if task_id is not None:
                self._get_task_in_conn(conn, task_id)
            return self._insert_event(
                conn,
                task_id=task_id,
                run_id=None,
                source="human",
                event_type="HUMAN_NOTE",
                summary=clean_msg,
            )

    def recover_orphaned_runs(self) -> list[Event]:
        """Mark any RUNNING runs from a previous process as FAILED on startup."""
        events: list[Event] = []
        with self.write_tx() as conn:
            rows = conn.execute(
                "SELECT * FROM runs WHERE status = 'RUNNING' ORDER BY rowid ASC"
            ).fetchall()
            for row in rows:
                run = self._row_to_run(row)
                conn.execute(
                    """
                    UPDATE runs
                    SET status = 'FAILED',
                        summary = 'orphaned on restart',
                        finished_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (run.id,),
                )
                if run.role == RunRole.WORKER:
                    conn.execute(
                        """
                        UPDATE tasks
                        SET status = 'TODO', updated_at = CURRENT_TIMESTAMP
                        WHERE id = ? AND status = 'IN_PROGRESS'
                        """,
                        (run.task_id,),
                    )
                events.append(
                    self._insert_event(
                        conn,
                        task_id=run.task_id,
                        run_id=run.id,
                        source=run.agent_name,
                        event_type="RUN_FAILED",
                        summary="Run orphaned on restart",
                    )
                )
        return events

    def delete_task_tx(
        self,
        task_id: str,
        *,
        source: str = "system",
    ) -> tuple[Task, list[str], Event]:
        """Delete a single non-running task and its historical runs in one transaction."""
        with self.write_tx() as conn:
            task = self._get_task_in_conn(conn, task_id)
            running = conn.execute(
                "SELECT id FROM runs WHERE task_id = ? AND status = 'RUNNING' LIMIT 1",
                (task_id,),
            ).fetchone()
            if running is not None:
                raise ConflictError(
                    f"Cannot delete task '{task_id}' while run '{running['id']}' is RUNNING. "
                    "Cancel the active run first."
                )

            run_rows = conn.execute(
                "SELECT id, log_path FROM runs WHERE task_id = ?",
                (task_id,),
            ).fetchall()
            log_paths = [
                str(r["log_path"] or f".board/logs/{r['id']}.log")
                for r in run_rows
            ]

            conn.execute("DELETE FROM runs WHERE task_id = ?", (task_id,))
            conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))

            event = self._insert_event(
                conn,
                task_id=task.id,
                run_id=None,
                source=source,
                event_type="TASK_DELETED",
                summary=f"Deleted {task.status.value} task '{task.title}'",
            )
            return task, log_paths, event

    def clear_tasks_tx(
        self,
        *,
        include_done: bool = False,
        source: str = "system",
        reason: str = "",
    ) -> tuple[int, list[str], Event | None]:
        """Clear unfinished tasks (default) or all tasks & event history when include_done=True."""
        with self.write_tx() as conn:
            running = conn.execute(
                "SELECT id FROM runs WHERE status = 'RUNNING' LIMIT 1"
            ).fetchone()
            if running is not None:
                raise ConflictError(
                    f"Cannot clear board while run '{running['id']}' is RUNNING. "
                    "Wait for or cancel active runs first."
                )

            if include_done:
                task_rows = conn.execute("SELECT id FROM tasks").fetchall()
            else:
                task_rows = conn.execute(
                    "SELECT id FROM tasks WHERE status != 'DONE'"
                ).fetchall()

            target_ids = [str(r["id"]) for r in task_rows]
            log_paths: list[str] = []

            if target_ids:
                placeholders = ",".join("?" for _ in target_ids)
                run_rows = conn.execute(
                    f"SELECT id, log_path FROM runs WHERE task_id IN ({placeholders})",
                    target_ids,
                ).fetchall()
                log_paths = [
                    str(r["log_path"] or f".board/logs/{r['id']}.log")
                    for r in run_rows
                ]
                conn.execute(
                    f"DELETE FROM runs WHERE task_id IN ({placeholders})",
                    target_ids,
                )
                conn.execute(
                    f"DELETE FROM tasks WHERE id IN ({placeholders})",
                    target_ids,
                )

            deleted_events = 0
            if include_done:
                cursor = conn.execute("DELETE FROM events")
                deleted_events = max(0, cursor.rowcount)

            deleted_count = len(target_ids)
            if deleted_count == 0 and deleted_events == 0:
                return 0, log_paths, None

            scope_label = "all tasks and history" if include_done else "unfinished task(s)"
            base_summary = (
                f"Cleared {deleted_count} {scope_label}"
                if deleted_count > 0 or not include_done
                else "Cleared board history"
            )
            clean_reason = reason.strip()
            summary = f"{base_summary}: {clean_reason}" if clean_reason else base_summary

            event = self._insert_event(
                conn,
                task_id=None,
                run_id=None,
                source=source,
                event_type="BOARD_CLEARED",
                summary=summary,
            )
            return deleted_count, log_paths, event

    def consume_unread_human_notes(self) -> list[Event]:
        """Atomically fetch unread HUMAN_NOTE rows and advance PRAGMA user_version."""
        with self.write_tx() as conn:
            last_id = int(conn.execute("PRAGMA user_version").fetchone()[0])
            rows = conn.execute(
                """
                SELECT * FROM events
                WHERE source = 'human' AND event_type = 'HUMAN_NOTE' AND id > ?
                ORDER BY id ASC
                """,
                (last_id,),
            ).fetchall()
            if rows:
                max_id = int(rows[-1]["id"])
                conn.execute(f"PRAGMA user_version = {max_id}")
            return [self._row_to_event(row) for row in rows]
