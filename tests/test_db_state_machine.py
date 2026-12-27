"""Black-box acceptance tests for SQLite kernel, concurrency matrix, state machine, and EventBroadcaster."""

from __future__ import annotations

import asyncio
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from mcp_kanban.db import Database
from mcp_kanban.events import EventBroadcaster
from mcp_kanban.models import (
    ConflictError,
    Event,
    InvalidTransitionError,
    Lane,
    RunRole,
    RunStatus,
    TaskStatus,
    ValidationError,
)


class TestSchemaPragmasAndAtomicity:
    def test_schema_has_strictly_3_user_tables_and_both_unique_indexes(
        self, db: Database
    ) -> None:
        conn = db.connect()
        try:
            tables = {
                row["name"]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            }
            assert tables == {"tasks", "runs", "events"}

            indexes = {
                row["name"]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'index'"
                ).fetchall()
            }
            assert "idx_tasks_single_active_lane" in indexes
            assert "idx_runs_single_active_lane" in indexes
        finally:
            conn.close()

    def test_every_new_connection_sets_all_4_required_pragmas(
        self, db: Database
    ) -> None:
        for _ in range(3):
            conn = db.connect()
            try:
                journal_mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
                synchronous = conn.execute("PRAGMA synchronous").fetchone()[0]
                busy_timeout = conn.execute("PRAGMA busy_timeout").fetchone()[0]
                foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]

                assert str(journal_mode).lower() == "wal"
                assert int(synchronous) == 1  # NORMAL
                assert int(busy_timeout) == 5000
                assert int(foreign_keys) == 1
            finally:
                conn.close()

    def test_begin_immediate_rolls_back_task_event_and_user_version_atomically(
        self, db: Database
    ) -> None:
        task, _ = db.create_task("Initial", "Initial description", lane="code")
        baseline_events = len(db.list_events(limit=50))

        with pytest.raises(RuntimeError, match="boom"):
            with db.write_tx() as conn:
                conn.execute(
                    "UPDATE tasks SET status = 'IN_PROGRESS', attempt_count = 99 WHERE id = ?",
                    (task.id,),
                )
                conn.execute(
                    """
                    INSERT INTO events (task_id, run_id, source, event_type, summary)
                    VALUES (?, NULL, 'human', 'HUMAN_NOTE', 'uncommitted note')
                    """,
                    (task.id,),
                )
                conn.execute("PRAGMA user_version = 42")
                raise RuntimeError("boom")

        persisted = db.get_task(task.id)
        assert persisted.status == TaskStatus.TODO
        assert persisted.attempt_count == 0
        assert len(db.list_events(limit=50)) == baseline_events

        conn = db.connect()
        try:
            assert int(conn.execute("PRAGMA user_version").fetchone()[0]) == 0
        finally:
            conn.close()

    def test_concurrent_write_tx_across_threads_is_serialized_without_busy_errors(
        self, db: Database
    ) -> None:
        def _create(idx: int) -> str:
            task, _ = db.create_task(f"Task {idx}", f"Desc {idx}", lane="readonly")
            return task.id

        with ThreadPoolExecutor(max_workers=8) as pool:
            ids = list(pool.map(_create, range(24)))

        assert len(set(ids)) == 24
        assert len(db.list_tasks()) == 24


class TestLaneConcurrencyMatrix:
    def test_code_and_doc_workers_run_concurrently(self, db: Database) -> None:
        t_code, _ = db.create_task("Code task", "Implement feature", lane="code")
        t_doc, _ = db.create_task("Doc task", "Write docs", lane="doc")

        task1, run1, _ = db.dispatch_worker_tx(t_code.id, "worker-code", ["code"])
        task2, run2, _ = db.dispatch_worker_tx(t_doc.id, "worker-doc", ["doc", "readonly"])

        assert task1.status == TaskStatus.IN_PROGRESS
        assert task2.status == TaskStatus.IN_PROGRESS
        assert run1.status == RunStatus.RUNNING
        assert run2.status == RunStatus.RUNNING

    @pytest.mark.parametrize("lane", ["code", "doc"])
    def test_same_lane_concurrent_workers_rejected_without_side_effects(
        self, db: Database, lane: str
    ) -> None:
        t1, _ = db.create_task("First", "First task", lane=lane)
        t2, _ = db.create_task("Second", "Second task", lane=lane)

        db.dispatch_worker_tx(t1.id, "worker-1", [lane])
        events_before = len(db.list_events(limit=100))

        with pytest.raises(ConflictError):
            db.dispatch_worker_tx(t2.id, "worker-2", [lane])

        # Second task must remain untouched in TODO and no RUN_STARTED emitted
        t2_after = db.get_task(t2.id)
        assert t2_after.status == TaskStatus.TODO
        assert t2_after.attempt_count == 0
        assert len(db.list_events(limit=100)) == events_before

    def test_code_worker_rejected_while_code_task_in_review_and_verifier_allowed(
        self, db: Database
    ) -> None:
        t1, _ = db.create_task("Code 1", "Feature 1", lane="code")
        t2, _ = db.create_task("Code 2", "Feature 2", lane="code")

        _, r1, _ = db.dispatch_worker_tx(t1.id, "worker-code", ["code"])
        t1_review, _, _ = db.complete_worker_tx(r1.id, exit_code=0, changed_files=["a.py"])
        assert t1_review.status == TaskStatus.REVIEW

        # Another code worker is blocked while t1 is in REVIEW
        with pytest.raises(ConflictError):
            db.dispatch_worker_tx(t2.id, "worker-code", ["code"])
        assert db.get_task(t2.id).status == TaskStatus.TODO

        # Verifier IS allowed on t1 while in REVIEW, and second verifier on same lane is blocked
        _, rv1, _ = db.dispatch_verifier_tx(t1.id, "verifier-codex", ["code", "doc"])
        assert rv1.lane == Lane.CODE
        assert rv1.role == RunRole.VERIFIER
        assert rv1.status == RunStatus.RUNNING

        with pytest.raises(ConflictError):
            db.dispatch_verifier_tx(t1.id, "verifier-codex", ["code", "doc"])

    def test_cross_lane_worker_and_verifier_allowed(self, db: Database) -> None:
        t_code, _ = db.create_task("Code", "Code work", lane="code")
        t_doc, _ = db.create_task("Doc", "Doc work", lane="doc")

        _, r_code, _ = db.dispatch_worker_tx(t_code.id, "worker-code", ["code"])
        db.complete_worker_tx(r_code.id, exit_code=0)

        # code Verifier + doc Worker
        _, rv_code, _ = db.dispatch_verifier_tx(t_code.id, "verifier", ["code", "doc"])
        _, r_doc, _ = db.dispatch_worker_tx(t_doc.id, "worker-doc", ["doc"])
        assert rv_code.status == RunStatus.RUNNING
        assert r_doc.status == RunStatus.RUNNING

        # Finish both, then reverse: code Worker + doc Verifier
        db.complete_verifier_tx(rv_code.id, exit_code=0, verdict="PASS")
        db.complete_worker_tx(r_doc.id, exit_code=0)

        t_code_2, _ = db.create_task("Code 2", "More code", lane="code")
        _, r_code_2, _ = db.dispatch_worker_tx(t_code_2.id, "worker-code", ["code"])
        _, rv_doc, _ = db.dispatch_verifier_tx(t_doc.id, "verifier", ["code", "doc"])
        assert r_code_2.status == RunStatus.RUNNING
        assert rv_doc.status == RunStatus.RUNNING

    def test_readonly_runs_concurrently_with_active_code_and_doc_tasks(
        self, db: Database
    ) -> None:
        t_code, _ = db.create_task("Code", "Code", lane="code")
        t_doc, _ = db.create_task("Doc", "Doc", lane="doc")
        t_ro1, _ = db.create_task("RO 1", "Research 1", lane="readonly")
        t_ro2, _ = db.create_task("RO 2", "Research 2", lane="readonly")

        db.dispatch_worker_tx(t_code.id, "w-code", ["code"])
        db.dispatch_worker_tx(t_doc.id, "w-doc", ["doc"])
        _, r_ro1, _ = db.dispatch_worker_tx(t_ro1.id, "w-ro", ["readonly"])
        _, r_ro2, _ = db.dispatch_worker_tx(t_ro2.id, "w-ro", ["readonly"])

        assert r_ro1.status == RunStatus.RUNNING
        assert r_ro2.status == RunStatus.RUNNING
        assert len(db.list_runs(status="RUNNING")) == 4

    def test_raw_sqlite_unique_indexes_enforce_lane_uniqueness(
        self, db: Database
    ) -> None:
        t1, _ = db.create_task("T1", "D1", lane="code")
        t2, _ = db.create_task("T2", "D2", lane="code")

        with db.write_tx() as conn:
            conn.execute("UPDATE tasks SET status = 'REVIEW' WHERE id = ?", (t1.id,))
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute("UPDATE tasks SET status = 'IN_PROGRESS' WHERE id = ?", (t2.id,))

            conn.execute(
                "INSERT INTO runs (id, task_id, role, lane, agent_name, status) "
                "VALUES ('run_raw_1', ?, 'verifier', 'code', 'v1', 'RUNNING')",
                (t1.id,),
            )
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO runs (id, task_id, role, lane, agent_name, status) "
                    "VALUES ('run_raw_2', ?, 'worker', 'code', 'w1', 'RUNNING')",
                    (t2.id,),
                )


class TestStateMachineTransitions:
    @pytest.mark.parametrize("lane", ["code", "doc"])
    def test_code_and_doc_worker_exit_0_moves_to_review_holding_lock(
        self, db: Database, lane: str
    ) -> None:
        t1, _ = db.create_task("Write task", "Details", lane=lane)
        t2, _ = db.create_task("Queued task", "Details 2", lane=lane)

        t1_prog, r1, _ = db.dispatch_worker_tx(t1.id, "worker", [lane])
        assert t1_prog.status == TaskStatus.IN_PROGRESS
        assert t1_prog.attempt_count == 1

        t1_rev, r1_done, events = db.complete_worker_tx(
            r1.id, exit_code=0, summary="Implemented", changed_files=["src/app.py"]
        )
        assert t1_rev.status == TaskStatus.REVIEW
        assert r1_done.status == RunStatus.SUCCEEDED
        assert r1_done.exit_code == 0
        assert r1_done.changed_files == ["src/app.py"]
        assert [e.event_type for e in events] == ["RUN_SUCCEEDED", "TASK_REVIEW"]

        # Lane lock is still held while in REVIEW
        with pytest.raises(ConflictError):
            db.dispatch_worker_tx(t2.id, "worker", [lane])

    def test_readonly_worker_exit_0_moves_directly_to_done(self, db: Database) -> None:
        t, _ = db.create_task("Inspect repo", "Find bottlenecks", lane="readonly")
        _, r, _ = db.dispatch_worker_tx(t.id, "researcher", ["readonly"])
        t_done, r_done, events = db.complete_worker_tx(r.id, exit_code=0, summary="Found 2 items")

        assert t_done.status == TaskStatus.DONE
        assert r_done.status == RunStatus.SUCCEEDED
        assert [e.event_type for e in events] == ["RUN_SUCCEEDED", "TASK_DONE"]

    def test_verifier_pass_moves_review_to_done_and_releases_lane_lock(
        self, db: Database
    ) -> None:
        t1, _ = db.create_task("Feature 1", "Implement", lane="code")
        t2, _ = db.create_task("Feature 2", "Implement next", lane="code")

        _, r_w, _ = db.dispatch_worker_tx(t1.id, "worker-code", ["code"])
        db.complete_worker_tx(r_w.id, exit_code=0)

        _, r_v, _ = db.dispatch_verifier_tx(t1.id, "verifier", ["code"])
        t1_done, r_v_done, events = db.complete_verifier_tx(
            r_v.id, exit_code=0, verdict="PASS", summary="All tests pass"
        )
        assert t1_done.status == TaskStatus.DONE
        assert r_v_done.status == RunStatus.SUCCEEDED
        assert [e.event_type for e in events] == ["VERIFIER_PASS", "TASK_DONE"]

        # Next code task can now acquire the released lane
        t2_prog, _, _ = db.dispatch_worker_tx(t2.id, "worker-code", ["code"])
        assert t2_prog.status == TaskStatus.IN_PROGRESS

    @pytest.mark.parametrize(
        ("verdict", "feedback", "expected_run_status", "expected_feedback_substr"),
        [
            ("FAIL", "Missing unit tests for edge case", RunStatus.SUCCEEDED, "Missing unit tests"),
            (None, "", RunStatus.SUCCEEDED, "without an explicit [VERDICT: PASS]"),
        ],
    )
    def test_verifier_fail_or_missing_pass_records_feedback_returns_todo_and_releases_lock(
        self,
        db: Database,
        verdict,
        feedback: str,
        expected_run_status: RunStatus,
        expected_feedback_substr: str,
    ) -> None:
        t1, _ = db.create_task("Feature 1", "Implement", lane="code")
        t2, _ = db.create_task("Feature 2", "Another task", lane="code")

        _, r_w, _ = db.dispatch_worker_tx(t1.id, "worker-code", ["code"])
        db.complete_worker_tx(r_w.id, exit_code=0)

        _, r_v, _ = db.dispatch_verifier_tx(t1.id, "verifier", ["code"])
        t1_todo, r_v_done, events = db.complete_verifier_tx(
            r_v.id, exit_code=0, verdict=verdict, feedback=feedback
        )

        assert t1_todo.status == TaskStatus.TODO
        assert expected_feedback_substr in t1_todo.review_feedback
        assert r_v_done.status == expected_run_status
        assert [e.event_type for e in events] == ["VERIFIER_FAIL"]

        # Lane lock released: t2 can be dispatched immediately
        t2_prog, _, _ = db.dispatch_worker_tx(t2.id, "worker-code", ["code"])
        assert t2_prog.status == TaskStatus.IN_PROGRESS

    @pytest.mark.parametrize(
        ("mode",),
        [("nonzero_exit",), ("timeout",), ("cancel",)],
    )
    def test_worker_failure_timeout_cancel_restores_todo_and_releases_lane(
        self, db: Database, mode: str
    ) -> None:
        t1, _ = db.create_task("Feature 1", "Implement", lane="code")
        t2, _ = db.create_task("Feature 2", "Implement 2", lane="code")

        _, r1, _ = db.dispatch_worker_tx(t1.id, "worker-code", ["code"])

        if mode == "nonzero_exit":
            t1_after, r1_after, _ = db.complete_worker_tx(r1.id, exit_code=1)
            assert r1_after.status == RunStatus.FAILED
        elif mode == "timeout":
            t1_after, r1_after, _ = db.complete_worker_tx(r1.id, exit_code=-1, timed_out=True)
            assert r1_after.status == RunStatus.FAILED
            assert "timed out" in r1_after.summary.lower()
        else:
            t1_after, r1_after, ev = db.finalize_canceled_tx(r1.id, reason="User canceled")
            assert r1_after.status == RunStatus.CANCELED
            assert ev is not None and ev.event_type == "RUN_CANCELED"

        assert t1_after.status == TaskStatus.TODO
        # Lane is released
        t2_prog, _, _ = db.dispatch_worker_tx(t2.id, "worker-code", ["code"])
        assert t2_prog.status == TaskStatus.IN_PROGRESS

    @pytest.mark.parametrize(
        ("mode",),
        [("crash",), ("timeout",), ("cancel",)],
    )
    def test_verifier_crash_timeout_cancel_preserves_review_and_lane_lock(
        self, db: Database, mode: str
    ) -> None:
        t1, _ = db.create_task("Feature 1", "Implement", lane="code")
        t2, _ = db.create_task("Feature 2", "Implement 2", lane="code")

        _, r_w, _ = db.dispatch_worker_tx(t1.id, "worker-code", ["code"])
        db.complete_worker_tx(r_w.id, exit_code=0)
        _, r_v, _ = db.dispatch_verifier_tx(t1.id, "verifier", ["code"])

        if mode == "crash":
            t1_after, r_v_after, events = db.complete_verifier_tx(r_v.id, exit_code=2, verdict=None)
            assert r_v_after.status == RunStatus.FAILED
            assert [e.event_type for e in events] == ["RUN_FAILED"]
        elif mode == "timeout":
            t1_after, r_v_after, events = db.complete_verifier_tx(
                r_v.id, exit_code=-1, verdict=None, timed_out=True
            )
            assert r_v_after.status == RunStatus.FAILED
            assert [e.event_type for e in events] == ["RUN_FAILED"]
        else:
            t1_after, r_v_after, ev = db.finalize_canceled_tx(r_v.id, reason="Aborted verifier")
            assert r_v_after.status == RunStatus.CANCELED
            assert ev is not None and ev.event_type == "RUN_CANCELED"

        assert t1_after.status == TaskStatus.REVIEW
        # Lane lock preserved: t2 still cannot start
        with pytest.raises(ConflictError):
            db.dispatch_worker_tx(t2.id, "worker-code", ["code"])

        # Same task CAN be re-verified after verifier crash/cancel
        _, r_v2, _ = db.dispatch_verifier_tx(t1.id, "verifier", ["code"])
        assert r_v2.status == RunStatus.RUNNING

    def test_cancel_idempotency_and_finished_run_conflict(self, db: Database) -> None:
        t, _ = db.create_task("T", "D", lane="readonly")
        _, r1, _ = db.dispatch_worker_tx(t.id, "w", ["readonly"])
        _, _, first_ev = db.finalize_canceled_tx(r1.id, "stop")
        assert first_ev is not None

        # Second cancel on already CANCELED run is idempotent
        _, r1_again, second_ev = db.finalize_canceled_tx(r1.id, "stop again")
        assert r1_again.status == RunStatus.CANCELED
        assert second_ev is None

        # Canceling an already SUCCEEDED run raises ConflictError
        _, r2, _ = db.dispatch_worker_tx(t.id, "w", ["readonly"])
        db.complete_worker_tx(r2.id, exit_code=0)
        with pytest.raises(ConflictError):
            db.finalize_canceled_tx(r2.id, "too late")

    def test_invalid_dispatch_transitions_and_lane_validation(self, db: Database) -> None:
        t, _ = db.create_task("Code task", "Details", lane="code")

        # Cannot dispatch verifier before REVIEW
        with pytest.raises(InvalidTransitionError):
            db.dispatch_verifier_tx(t.id, "verifier", ["code"])

        # Cannot dispatch worker whose allowed_lanes excludes task.lane
        with pytest.raises(ValidationError):
            db.dispatch_worker_tx(t.id, "doc-only", ["doc"])

        # Move to REVIEW -> cannot dispatch worker
        _, r, _ = db.dispatch_worker_tx(t.id, "worker", ["code"])
        db.complete_worker_tx(r.id, exit_code=0)
        with pytest.raises(InvalidTransitionError):
            db.dispatch_worker_tx(t.id, "worker", ["code"])

    def test_recover_orphaned_runs_restores_in_progress_and_keeps_review(
        self, db: Database
    ) -> None:
        t_code, _ = db.create_task("Orphan worker", "Work", lane="code")
        t_doc, _ = db.create_task("Orphan verifier", "Verify", lane="doc")

        _, r_worker, _ = db.dispatch_worker_tx(t_code.id, "w-code", ["code"])
        _, r_doc_w, _ = db.dispatch_worker_tx(t_doc.id, "w-doc", ["doc"])
        db.complete_worker_tx(r_doc_w.id, exit_code=0)
        _, r_verifier, _ = db.dispatch_verifier_tx(t_doc.id, "v-doc", ["doc"])

        events = db.recover_orphaned_runs()
        assert len(events) == 2
        assert all(e.event_type == "RUN_FAILED" for e in events)

        assert db.get_run(r_worker.id).status == RunStatus.FAILED
        assert db.get_run(r_verifier.id).status == RunStatus.FAILED
        assert db.get_task(t_code.id).status == TaskStatus.TODO
        assert db.get_task(t_doc.id).status == TaskStatus.REVIEW

        # Code lane was released so t_code can be re-dispatched
        t_code_retry, _, _ = db.dispatch_worker_tx(t_code.id, "w-code", ["code"])
        assert t_code_retry.status == TaskStatus.IN_PROGRESS


class TestUnreadHumanNotesCursor:
    def test_consume_unread_human_notes_exactly_once_and_snapshot_does_not_advance(
        self, db: Database
    ) -> None:
        t, _ = db.create_task("Task A", "Desc A", lane="code")

        # Empty initially
        assert db.consume_unread_human_notes() == []

        n1 = db.add_human_note_tx("First note", task_id=t.id)
        n2 = db.add_human_note_tx("Second note")

        # get_board_snapshot must NOT advance the cursor
        snap = db.get_board_snapshot(recent_events_limit=50)
        assert any(e.id == n1.id for e in snap.recent_events)
        assert any(e.id == n2.id for e in snap.recent_events)

        unread_first = db.consume_unread_human_notes()
        assert [e.id for e in unread_first] == [n1.id, n2.id]
        assert [e.summary for e in unread_first] == ["First note", "Second note"]

        # Subsequent call returns empty
        assert db.consume_unread_human_notes() == []

        # New note arrives later -> only new note returned
        n3 = db.add_human_note_tx("Third note", task_id=t.id)
        unread_second = db.consume_unread_human_notes()
        assert [e.id for e in unread_second] == [n3.id]
        assert db.consume_unread_human_notes() == []


class TestEventBroadcaster:
    async def test_multi_subscriber_independent_delivery(self) -> None:
        broadcaster = EventBroadcaster(max_queue_size=16)
        received_a: list[int] = []
        received_b: list[int] = []

        async with broadcaster.subscription() as q_a, broadcaster.subscription() as q_b:
            assert broadcaster.subscriber_count == 2
            e1 = Event(id=1, source="system", event_type="TASK_CREATED", summary="one")
            e2 = Event(id=2, source="worker", event_type="PROGRESS", summary="two")
            broadcaster.publish_many([e1, e2])

            received_a.extend([q_a.get_nowait().id, q_a.get_nowait().id])
            received_b.extend([q_b.get_nowait().id, q_b.get_nowait().id])

        assert received_a == [1, 2]
        assert received_b == [1, 2]
        assert broadcaster.subscriber_count == 0

    async def test_bounded_queue_drops_oldest_without_blocking_publisher(self) -> None:
        broadcaster = EventBroadcaster(max_queue_size=3)

        async with broadcaster.subscription() as slow_q, broadcaster.subscription() as fast_q:
            fast_ids: list[int] = []
            for idx in range(1, 7):
                broadcaster.publish(
                    Event(id=idx, source="worker", event_type="PROGRESS", summary=f"msg {idx}")
                )
                fast_ids.append(fast_q.get_nowait().id)

            await asyncio.sleep(0)
            slow_ids: list[int] = []
            while not slow_q.empty():
                slow_ids.append(slow_q.get_nowait().id)

            assert fast_ids == [1, 2, 3, 4, 5, 6]
            assert slow_ids == [4, 5, 6]
