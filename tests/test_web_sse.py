"""Integration tests for FastAPI HTTP/SSE endpoints, single-page dashboard, and repo hygiene."""

from __future__ import annotations

import asyncio
import json
import re
import signal
import socket
import subprocess
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client

from mcp_kanban.config import REDACTED_PLACEHOLDER
from mcp_kanban.db import Database
from mcp_kanban.events import EventBroadcaster
from mcp_kanban.runner import RunManager
from mcp_kanban.web import create_app, create_uvicorn_server


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@asynccontextmanager
async def _running_server(app: Any) -> AsyncIterator[str]:
    port = _find_free_port()
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="warning",
        lifespan="on",
    )
    server = uvicorn.Server(config)
    server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
    serve_task = asyncio.create_task(server.serve())
    try:
        deadline = time.monotonic() + 10.0
        while not server.started:
            if serve_task.done():
                exc = serve_task.exception()
                raise RuntimeError(f"uvicorn failed to start: {exc}")
            if time.monotonic() > deadline:
                raise TimeoutError("Timed out waiting for uvicorn startup")
            await asyncio.sleep(0.02)
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        try:
            await asyncio.wait_for(serve_task, timeout=10.0)
        except asyncio.TimeoutError:
            serve_task.cancel()
            await asyncio.gather(serve_task, return_exceptions=True)


async def _iter_sse_events(
    client: httpx.AsyncClient,
    headers: dict[str, str] | None = None,
) -> AsyncIterator[dict[str, Any]]:
    async with client.stream("GET", "/api/stream", headers=headers or {}) as resp:
        assert resp.status_code == 200
        assert "text/event-stream" in resp.headers.get("content-type", "")
        event_id: str | None = None
        event_name: str | None = None
        data_lines: list[str] = []

        async for raw_line in resp.aiter_lines():
            line = raw_line.rstrip("\r\n")
            if not line:
                if data_lines:
                    payload = json.loads("\n".join(data_lines))
                    yield {
                        "id": int(event_id) if event_id is not None else payload.get("id"),
                        "event": event_name,
                        "data": payload,
                    }
                event_id = None
                event_name = None
                data_lines = []
                continue
            if line.startswith(":"):
                continue
            if line.startswith("id:"):
                event_id = line[3:].strip()
            elif line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].strip())


async def _collect_n_events(
    stream_gen: AsyncIterator[dict[str, Any]],
    count: int,
    timeout: float = 10.0,
) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []

    async def _pull() -> None:
        async for item in stream_gen:
            collected.append(item)
            if len(collected) >= count:
                break

    await asyncio.wait_for(_pull(), timeout=timeout)
    return collected


async def _wait_for_file(path: Path, timeout: float = 5.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file():
            text = path.read_text(encoding="utf-8").strip()
            if text:
                return text
        await asyncio.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for file {path}")


class TestWebDashboardAndBoard:
    async def test_get_root_serves_self_contained_zero_build_kanban_html(
        self, make_config
    ) -> None:
        cfg = make_config()
        app = create_app(cfg)

        async with _running_server(app) as base_url:
            async with httpx.AsyncClient(base_url=base_url) as client:
                resp = await client.get("/")
                assert resp.status_code == 200
                assert "text/html" in resp.headers.get("content-type", "")
                assert resp.headers.get("cache-control") == "no-store"

                html = resp.text
                # Zero external CDN scripts or stylesheets
                assert re.search(r'<script[^>]+src=["\']https?://', html, re.I) is None
                assert re.search(r'<link[^>]+href=["\']https?://', html, re.I) is None

                # 4 Kanban columns, SSE stream, human note form, and task detail drawer
                for col in ("TODO", "IN_PROGRESS", "REVIEW", "DONE"):
                    assert col in html
                assert "EventSource" in html
                assert "/api/stream" in html
                assert "/api/human-note" in html
                assert "/api/diff" in html
                assert "/api/board/clear" in html
                assert "/api/tasks/" in html
                assert "review_feedback" in html
                assert "<details" in html
                assert "/log" in html

    async def test_get_api_board_does_not_consume_unread_human_note_cursor(
        self, make_config
    ) -> None:
        cfg = make_config()
        db = Database(cfg.db_path)
        app = create_app(cfg, db=db)

        async with _running_server(app) as base_url:
            async with httpx.AsyncClient(base_url=base_url) as client:
                note_resp = await client.post(
                    "/api/human-note",
                    json={"message": "Do not steal me"},
                )
                assert note_resp.status_code == 201

                board_resp = await client.get("/api/board")
                assert board_resp.status_code == 200
                board = board_resp.json()
                assert set(board.keys()) == {
                    "tasks",
                    "active_runs",
                    "recent_runs",
                    "recent_events",
                }
                assert any(
                    ev["event_type"] == "HUMAN_NOTE" and ev["summary"] == "Do not steal me"
                    for ev in board["recent_events"]
                )

                # Cursor must still be at 0 for Coordinator
                unread = db.consume_unread_human_notes()
                assert [n.summary for n in unread] == ["Do not steal me"]


class TestSSEStreamingAndReplay:
    async def test_multi_subscriber_independent_broadcast(
        self, make_config, mock_cli_script
    ) -> None:
        worker_cmd = mock_cli_script(
            """
            print("[PROGRESS] sse step one", flush=True)
            """,
            name="sse_progress_worker",
        )
        cfg = make_config(
            agents={
                "w-code": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": worker_cmd,
                }
            }
        )
        db = Database(cfg.db_path)
        broadcaster = EventBroadcaster()
        runner = RunManager(cfg, db, broadcaster)
        app = create_app(cfg, db=db, broadcaster=broadcaster, runner=runner)

        async with _running_server(app) as base_url:
            async with (
                httpx.AsyncClient(base_url=base_url) as client_a,
                httpx.AsyncClient(base_url=base_url) as client_b,
                httpx.AsyncClient(base_url=base_url) as api_client,
            ):
                async def _collect_until_human_note(
                    stream_gen: AsyncIterator[dict[str, Any]],
                ) -> list[dict[str, Any]]:
                    items: list[dict[str, Any]] = []

                    async def _pull() -> None:
                        async for item in stream_gen:
                            items.append(item)
                            if item["event"] == "HUMAN_NOTE":
                                break

                    await asyncio.wait_for(_pull(), timeout=10.0)
                    return items

                gen_a = _iter_sse_events(client_a)
                gen_b = _iter_sse_events(client_b)
                task_a = asyncio.create_task(_collect_until_human_note(gen_a))
                task_b = asyncio.create_task(_collect_until_human_note(gen_b))

                # Wait until both SSE subscribers are registered
                deadline = time.monotonic() + 5.0
                while broadcaster.subscriber_count < 2:
                    if time.monotonic() > deadline:
                        raise TimeoutError("SSE subscribers did not connect")
                    await asyncio.sleep(0.02)

                task, ev = db.create_task("SSE task", "Trigger progress", lane="code")
                broadcaster.publish(ev)
                run = await runner.start_worker(task.id, "w-code")
                await runner.wait_runs([run.id], timeout_seconds=10.0)
                note_resp = await api_client.post(
                    "/api/human-note",
                    json={"message": "Live operator note", "task_id": task.id},
                )
                assert note_resp.status_code == 201

                events_a = await task_a
                events_b = await task_b
                await gen_a.aclose()
                await gen_b.aclose()

                for subscriber_events in (events_a, events_b):
                    types = [e["event"] for e in subscriber_events]
                    assert "TASK_CREATED" in types
                    assert "PROGRESS" in types
                    assert "HUMAN_NOTE" in types
                    assert any(
                        e["event"] == "PROGRESS" and e["data"]["summary"] == "sse step one"
                        for e in subscriber_events
                    )
                    assert any(
                        e["event"] == "HUMAN_NOTE" and e["data"]["summary"] == "Live operator note"
                        for e in subscriber_events
                    )

    async def test_last_event_id_replays_missed_events_without_duplicates(
        self, make_config
    ) -> None:
        cfg = make_config()
        db = Database(cfg.db_path)
        broadcaster = EventBroadcaster()
        app = create_app(cfg, db=db, broadcaster=broadcaster)

        async with _running_server(app) as base_url:
            async with httpx.AsyncClient(base_url=base_url) as client:
                # 1. Connect and observe initial event #1
                gen1 = _iter_sse_events(client)
                t1 = asyncio.create_task(_collect_n_events(gen1, 1))
                while broadcaster.subscriber_count < 1:
                    await asyncio.sleep(0.02)

                r1 = await client.post("/api/human-note", json={"message": "Event 1"})
                assert r1.status_code == 201
                first_batch = await t1
                await gen1.aclose()
                last_id = first_batch[0]["id"]

                # 2. While disconnected, post 2 missed events
                r2 = await client.post("/api/human-note", json={"message": "Missed 2"})
                r3 = await client.post("/api/human-note", json={"message": "Missed 3"})
                assert r2.status_code == 201 and r3.status_code == 201

                # 3. Reconnect with Last-Event-ID -> receives Missed 2, Missed 3, plus live Event 4
                gen2 = _iter_sse_events(client, headers={"Last-Event-ID": str(last_id)})
                t2 = asyncio.create_task(_collect_n_events(gen2, 3))
                # Wait briefly for replay subscription to open before sending live Event 4
                while broadcaster.subscriber_count < 1:
                    await asyncio.sleep(0.02)
                await asyncio.sleep(0.05)

                r4 = await client.post("/api/human-note", json={"message": "Live 4"})
                assert r4.status_code == 201

                replayed_and_live = await t2
                await gen2.aclose()

                summaries = [item["data"]["summary"] for item in replayed_and_live]
                ids = [item["id"] for item in replayed_and_live]
                assert summaries == ["Missed 2", "Missed 3", "Live 4"]
                assert ids == sorted(ids)
                assert len(set(ids)) == 3

    async def test_stale_high_last_event_id_does_not_drop_live_events(
        self, make_config
    ) -> None:
        cfg = make_config()
        db = Database(cfg.db_path)
        broadcaster = EventBroadcaster()
        app = create_app(cfg, db=db, broadcaster=broadcaster)

        async with _running_server(app) as base_url:
            async with httpx.AsyncClient(base_url=base_url) as client:
                gen = _iter_sse_events(client, headers={"Last-Event-ID": "999999"})
                pull_task = asyncio.create_task(_collect_n_events(gen, 1))
                deadline = time.monotonic() + 5.0
                while broadcaster.subscriber_count < 1:
                    if time.monotonic() > deadline:
                        raise TimeoutError("SSE subscriber did not connect")
                    await asyncio.sleep(0.02)

                post_resp = await client.post(
                    "/api/human-note",
                    json={"message": "Live note after stale Last-Event-ID"},
                )
                assert post_resp.status_code == 201

                events = await pull_task
                await gen.aclose()

                assert len(events) == 1
                assert events[0]["event"] == "HUMAN_NOTE"
                assert events[0]["data"]["summary"] == "Live note after stale Last-Event-ID"

    async def test_sse_graceful_shutdown_exits_promptly_with_active_subscriber(
        self, make_config
    ) -> None:
        cfg = make_config()
        db = Database(cfg.db_path)
        broadcaster = EventBroadcaster()
        app = create_app(cfg, db=db, broadcaster=broadcaster)

        port = _find_free_port()
        uv_cfg = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=port,
            log_level="warning",
            lifespan="on",
        )
        server = uvicorn.Server(uv_cfg)
        server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
        serve_task = asyncio.create_task(server.serve())

        try:
            deadline = time.monotonic() + 10.0
            while not server.started:
                if serve_task.done():
                    raise RuntimeError(f"uvicorn failed to start: {serve_task.exception()}")
                if time.monotonic() > deadline:
                    raise TimeoutError("Timed out waiting for uvicorn startup")
                await asyncio.sleep(0.02)

            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
                async with client.stream("GET", "/api/stream") as resp:
                    assert resp.status_code == 200
                    sub_deadline = time.monotonic() + 5.0
                    while broadcaster.subscriber_count < 1:
                        if time.monotonic() > sub_deadline:
                            raise TimeoutError("SSE subscriber did not register")
                        await asyncio.sleep(0.02)

                    start_shutdown = time.monotonic()
                    app.state.shutdown_event.set()
                    server.should_exit = True
                    await asyncio.wait_for(serve_task, timeout=3.0)
                    elapsed = time.monotonic() - start_shutdown
                    assert elapsed < 3.0

                    # Drain stream completion
                    async for _ in resp.aiter_lines():
                        pass

                assert broadcaster.subscriber_count == 0
        finally:
            if not serve_task.done():
                server.should_exit = True
                serve_task.cancel()
                await asyncio.gather(serve_task, return_exceptions=True)

    async def test_single_sigint_closes_active_sse_and_mcp_connections_promptly(
        self, make_config
    ) -> None:
        """Real Ctrl+C (SIGINT) without manually setting shutdown_event must exit promptly."""
        cfg = make_config()
        db = Database(cfg.db_path)
        broadcaster = EventBroadcaster()
        app = create_app(cfg, db=db, broadcaster=broadcaster)

        port = _find_free_port()
        server = create_uvicorn_server(
            app,
            host="127.0.0.1",
            port=port,
            log_level="warning",
            timeout_graceful_shutdown=3,
        )
        serve_task = asyncio.create_task(server._serve())

        try:
            deadline = time.monotonic() + 10.0
            while not server.started:
                if serve_task.done():
                    raise RuntimeError(f"uvicorn failed to start: {serve_task.exception()}")
                if time.monotonic() > deadline:
                    raise TimeoutError("Timed out waiting for uvicorn startup")
                await asyncio.sleep(0.02)

            base_url = f"http://127.0.0.1:{port}"
            async with (
                httpx.AsyncClient(base_url=base_url) as sse_client,
                streamable_http_client(f"{base_url}/mcp") as (read_stream, write_stream),
            ):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    await session.call_tool("list_agents", {})

                    async with sse_client.stream("GET", "/api/stream") as resp:
                        assert resp.status_code == 200
                        sub_deadline = time.monotonic() + 5.0
                        while broadcaster.subscriber_count < 1:
                            if time.monotonic() > sub_deadline:
                                raise TimeoutError("SSE subscriber did not register")
                            await asyncio.sleep(0.02)

                        # Simulate single Ctrl+C (SIGINT) directly — do NOT set shutdown_event manually
                        start_shutdown = time.monotonic()
                        server.handle_exit(signal.SIGINT, None)
                        await asyncio.wait_for(serve_task, timeout=4.0)
                        elapsed = time.monotonic() - start_shutdown
                        assert elapsed < 3.5

                        async for _ in resp.aiter_lines():
                            pass
        finally:
            if not serve_task.done():
                server.force_exit = True
                server.should_exit = True
                serve_task.cancel()
                await asyncio.gather(serve_task, return_exceptions=True)

    async def test_second_sigint_aborts_lingering_tcp_connection_without_hanging(
        self, make_config
    ) -> None:
        """2nd Ctrl+C (force_exit) must abort lingering client sockets so wait_closed() never hangs."""
        cfg = make_config()
        app = create_app(cfg)

        port = _find_free_port()
        server = create_uvicorn_server(
            app,
            host="127.0.0.1",
            port=port,
            log_level="warning",
            timeout_graceful_shutdown=30,
        )
        serve_task = asyncio.create_task(server._serve())
        lingering_sock: socket.socket | None = None

        try:
            deadline = time.monotonic() + 10.0
            while not server.started:
                if serve_task.done():
                    raise RuntimeError(f"uvicorn failed to start: {serve_task.exception()}")
                if time.monotonic() > deadline:
                    raise TimeoutError("Timed out waiting for uvicorn startup")
                await asyncio.sleep(0.02)

            # Open a raw TCP client sending an incomplete HTTP request that never closes
            lingering_sock = socket.create_connection(("127.0.0.1", port), timeout=5.0)
            lingering_sock.sendall(b"POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 9999\r\n\r\n")
            conn_deadline = time.monotonic() + 5.0
            while not server.server_state.connections:
                if time.monotonic() > conn_deadline:
                    raise TimeoutError("Raw TCP connection did not register")
                await asyncio.sleep(0.02)

            start_shutdown = time.monotonic()
            server.handle_exit(signal.SIGINT, None)
            await asyncio.sleep(0.15)
            server.handle_exit(signal.SIGINT, None)
            await asyncio.wait_for(serve_task, timeout=2.0)
            elapsed = time.monotonic() - start_shutdown
            assert elapsed < 2.0
        finally:
            if lingering_sock is not None:
                try:
                    lingering_sock.close()
                except OSError:
                    pass
            if not serve_task.done():
                server.force_exit = True
                server.should_exit = True
                serve_task.cancel()
                await asyncio.gather(serve_task, return_exceptions=True)


class TestDiffLogCancelAndHumanNoteAPIs:
    async def test_api_diff_returns_live_diff_and_enforces_truncation(
        self, make_config, tmp_git_repo: Path
    ) -> None:
        cfg = make_config()
        app = create_app(cfg)

        (tmp_git_repo / "README.md").write_text("# Modified Title\n", encoding="utf-8")
        (tmp_git_repo / "new_untracked.txt").write_text("hello\n", encoding="utf-8")

        async with _running_server(app) as base_url:
            async with httpx.AsyncClient(base_url=base_url) as client:
                resp = await client.get("/api/diff")
                assert resp.status_code == 200
                data = resp.json()
                assert data["truncated"] is False
                assert data["total_bytes"] > 0
                assert "Modified Title" in data["diff"]
                assert "new_untracked.txt" in data["diff"]

                # Large change exceeding MAX_DIFF_BYTES (200_000) -> truncated=True
                (tmp_git_repo / "README.md").write_text("A" * 260_000 + "\n", encoding="utf-8")
                large_resp = await client.get("/api/diff")
                assert large_resp.status_code == 200
                large_data = large_resp.json()
                assert large_data["truncated"] is True
                assert large_data["total_bytes"] > 200_000
                assert len(large_data["diff"].encode("utf-8")) <= 200_000

    async def test_api_diff_redacts_configured_secrets(
        self, make_config, tmp_git_repo: Path
    ) -> None:
        secret = "sk-diff-secret-token-999999"
        cfg = make_config(env_vars={"TEST_ANTHROPIC_KEY": secret})
        app = create_app(cfg)

        (tmp_git_repo / "README.md").write_text(f"# Leak test\nKEY={secret}\n", encoding="utf-8")

        async with _running_server(app) as base_url:
            async with httpx.AsyncClient(base_url=base_url) as client:
                resp = await client.get("/api/diff")
                assert resp.status_code == 200
                diff_text = resp.json()["diff"]
                assert secret not in diff_text
                assert REDACTED_PLACEHOLDER in diff_text

    async def test_api_run_log_redaction_empty_running_and_404(
        self, make_config, mock_cli_script
    ) -> None:
        secret = "sk-web-log-secret-token-777"
        cmd = mock_cli_script(
            f"""
            import os
            print("[PROGRESS] running with secret=" + os.environ.get("ANTHROPIC_AUTH_TOKEN", ""), flush=True)
            """,
            name="web_log_worker",
        )
        cfg = make_config(
            agents={
                "w-code": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "api_key_env": "TEST_ANTHROPIC_KEY",
                    "command": cmd,
                }
            },
            env_vars={"TEST_ANTHROPIC_KEY": secret},
        )
        db = Database(cfg.db_path)
        broadcaster = EventBroadcaster()
        runner = RunManager(cfg, db, broadcaster)
        app = create_app(cfg, db=db, broadcaster=broadcaster, runner=runner)

        async with _running_server(app) as base_url:
            # Insert an active RUNNING record without a log file yet to verify empty 200 response
            t_running, _ = db.create_task("Running no log", "Desc", lane="doc")
            _, r_running, _ = db.dispatch_worker_tx(t_running.id, "w-doc", ["doc"])

            async with httpx.AsyncClient(base_url=base_url) as client:
                empty_log = await client.get(f"/api/runs/{r_running.id}/log")
                assert empty_log.status_code == 200
                assert empty_log.json() == {
                    "run_id": r_running.id,
                    "content": "",
                    "truncated": False,
                }

                # Complete a real run and verify redacted log JSON
                t_real, _ = db.create_task("Real log", "Desc", lane="code")
                r_real = await runner.start_worker(t_real.id, "w-code")
                await runner.wait_runs([r_real.id], timeout_seconds=10.0)

                real_log = await client.get(f"/api/runs/{r_real.id}/log")
                assert real_log.status_code == 200
                payload = real_log.json()
                assert payload["run_id"] == r_real.id
                assert payload["truncated"] is False
                assert secret not in payload["content"]
                assert REDACTED_PLACEHOLDER in payload["content"]

                # Unknown run -> 404
                missing_log = await client.get("/api/runs/run_unknown_xyz/log")
                assert missing_log.status_code == 404

    async def test_api_cancel_run_and_human_note_validation(
        self, make_config, mock_cli_script, tmp_path: Path
    ) -> None:
        ready_file = tmp_path / "web_cancel_ready.txt"
        slow_cmd = mock_cli_script(
            f"""
            import pathlib, time
            pathlib.Path({str(ready_file)!r}).write_text("ready", encoding="utf-8")
            print("[PROGRESS] waiting", flush=True)
            time.sleep(60)
            """,
            name="web_slow_worker",
        )
        cfg = make_config(
            agents={
                "w-slow": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": slow_cmd,
                }
            }
        )
        db = Database(cfg.db_path)
        broadcaster = EventBroadcaster()
        runner = RunManager(cfg, db, broadcaster)
        app = create_app(cfg, db=db, broadcaster=broadcaster, runner=runner)

        async with _running_server(app) as base_url:
            async with httpx.AsyncClient(base_url=base_url) as client:
                # Blank human note -> 422
                bad_note = await client.post("/api/human-note", json={"message": "   "})
                assert bad_note.status_code == 422

                # Unknown run cancel -> 404
                missing_cancel = await client.post("/api/runs/run_missing/cancel")
                assert missing_cancel.status_code == 404

                # Start slow run, cancel via POST -> 200, second cancel -> 409
                task, _ = db.create_task("Web cancel", "Desc", lane="code")
                run = await runner.start_worker(task.id, "w-slow")
                await _wait_for_file(ready_file, timeout=5.0)

                cancel_ok = await client.post(
                    f"/api/runs/{run.id}/cancel",
                    json={"reason": "Operator stopped"},
                )
                assert cancel_ok.status_code == 200
                assert cancel_ok.json() == {
                    "run_id": run.id,
                    "task_id": task.id,
                    "run_status": "CANCELED",
                    "task_status": "TODO",
                }

                cancel_again = await client.post(f"/api/runs/{run.id}/cancel")
                assert cancel_again.status_code == 409

    async def test_api_repo_switching_and_sse_event_id_reset(
        self, make_config, tmp_path: Path
    ) -> None:
        def _init_repo(path: Path) -> Path:
            path.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "-C", str(path), "init"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(path), "config", "user.email", "t@example.com"], check=True, capture_output=True)
            (path / "README.md").write_text(f"# {path.name}\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(path), "commit", "-m", "init"], check=True, capture_output=True)
            return path

        repo_a = _init_repo(tmp_path / "web_repo_a")
        repo_b = _init_repo(tmp_path / "web_repo_b")

        cfg = make_config(omit_repo=True)
        broadcaster = EventBroadcaster()
        app = create_app(cfg, broadcaster=broadcaster)

        async with _running_server(app) as base_url:
            async with (
                httpx.AsyncClient(base_url=base_url) as sse_client,
                httpx.AsyncClient(base_url=base_url) as api_client,
            ):
                # Before selecting a repo
                repo_resp = await api_client.get("/api/repo")
                assert repo_resp.status_code == 200
                assert repo_resp.json()["active_repo"] is None

                board_resp = await api_client.get("/api/board")
                assert board_resp.status_code == 200
                assert board_resp.json()["tasks"] == []

                assert (await api_client.get("/api/diff")).status_code == 409
                assert (
                    await api_client.post("/api/human-note", json={"message": "No repo"})
                ).status_code == 409

                # Open SSE stream before switching repos
                gen = _iter_sse_events(sse_client)
                collect_task = asyncio.create_task(_collect_n_events(gen, 5))
                deadline = time.monotonic() + 5.0
                while broadcaster.subscriber_count < 1:
                    if time.monotonic() > deadline:
                        raise TimeoutError("SSE subscriber did not connect")
                    await asyncio.sleep(0.02)

                # Switch to repo_a and emit 2 events (ids 1 and 2)
                sw_a = await api_client.post("/api/repo", json={"repo_path": str(repo_a)})
                assert sw_a.status_code == 200
                assert (await api_client.post("/api/human-note", json={"message": "A1"})).status_code == 201
                assert (await api_client.post("/api/human-note", json={"message": "A2"})).status_code == 201

                # Switch to repo_b and emit 1 event (id 1 in repo_b's fresh SQLite DB!)
                sw_b = await api_client.post("/api/repo", json={"repo_path": str(repo_b)})
                assert sw_b.status_code == 200
                assert (await api_client.post("/api/human-note", json={"message": "B1"})).status_code == 201

                events = await collect_task
                await gen.aclose()

                assert [e["event"] for e in events] == [
                    "REPO_SWITCHED",
                    "HUMAN_NOTE",
                    "HUMAN_NOTE",
                    "REPO_SWITCHED",
                    "HUMAN_NOTE",
                ]
                assert events[4]["id"] == 1
                assert events[4]["data"]["summary"] == "B1"

                # Both repos appear in GET /api/repo known_repos
                repo_after = (await api_client.get("/api/repo")).json()
                assert repo_after["active_repo"] == str(repo_b.resolve())
                known_paths = {item["repo"] for item in repo_after["known_repos"]}
                assert known_paths == {str(repo_a.resolve()), str(repo_b.resolve())}

    async def test_api_delete_task_and_clear_board_endpoints(
        self, make_config, mock_cli_script
    ) -> None:
        fast_cmd = mock_cli_script(
            "print('[PROGRESS] done', flush=True)\n",
            name="web_clear_fast",
        )
        cfg = make_config(
            agents={
                "w-ro": {
                    "adapter": "opencode",
                    "role": "worker",
                    "allowed_lanes": ["readonly"],
                    "auth_mode": "subscription",
                    "command": fast_cmd,
                }
            }
        )
        db = Database(cfg.db_path)
        broadcaster = EventBroadcaster()
        runner = RunManager(cfg, db, broadcaster)
        app = create_app(cfg, db=db, broadcaster=broadcaster, runner=runner)

        t_todo_1, _ = db.create_task("Stale 1", "Desc", lane="code")
        t_todo_2, _ = db.create_task("Stale 2", "Desc", lane="doc")
        t_done, _ = db.create_task("Done task", "Desc", lane="readonly")
        run_done = await runner.start_worker(t_done.id, "w-ro")
        await runner.wait_runs([run_done.id], timeout_seconds=10.0)

        async with _running_server(app) as base_url:
            async with httpx.AsyncClient(base_url=base_url) as client:
                # Delete single task
                del_resp = await client.delete(f"/api/tasks/{t_todo_1.id}")
                assert del_resp.status_code == 200
                assert del_resp.json()["deleted"] is True

                # Deleting unknown task -> 404
                assert (await client.delete("/api/tasks/task_missing")).status_code == 404

                # Clear unfinished (default include_done=False) -> removes Stale 2, preserves Done task
                clear_unfinished = await client.post(
                    "/api/board/clear",
                    json={"include_done": False},
                )
                assert clear_unfinished.status_code == 200
                assert clear_unfinished.json()["deleted_count"] == 1
                assert clear_unfinished.json()["remaining_task_count"] == 1

                board_mid = (await client.get("/api/board")).json()
                assert [t["id"] for t in board_mid["tasks"]] == [t_done.id]

                # Clear all (include_done=True) -> removes Done task and clears old events
                clear_all = await client.post(
                    "/api/board/clear",
                    json={"include_done": True},
                )
                assert clear_all.status_code == 200
                assert clear_all.json()["deleted_count"] == 1
                assert clear_all.json()["remaining_task_count"] == 0

                board_end = (await client.get("/api/board")).json()
                assert board_end["tasks"] == []
                assert len(board_end["recent_events"]) == 1
                assert board_end["recent_events"][0]["event_type"] == "BOARD_CLEARED"


class TestPackagingAndRepoHygiene:
    def test_required_packaging_files_and_gitignore_rules(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        for filename in ("README.md", "pyproject.toml", ".env.example", ".gitignore"):
            path = repo_root / filename
            assert path.is_file(), f"Missing required repository file: {filename}"

        for ignored_target in (
            ".env",
            "agents.yaml",
            ".board/kanban.db",
            ".board/logs/run_test.log",
            "__pycache__/foo.pyc",
        ):
            res = subprocess.run(
                ["git", "-C", str(repo_root), "check-ignore", "-q", ignored_target],
                capture_output=True,
                check=False,
            )
            assert res.returncode == 0, f"Expected .gitignore to ignore {ignored_target}"
