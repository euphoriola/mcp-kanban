"""FastAPI web server, SSE event stream, and mounted /mcp Streamable HTTP endpoint."""

from __future__ import annotations

import asyncio
import json
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import FrameType

import uvicorn
from fastapi import Body, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import BaseModel

from mcp_kanban.config import AppConfig
from mcp_kanban.db import Database
from mcp_kanban.events import EventBroadcaster
from mcp_kanban.git_ops import async_get_diff
from mcp_kanban.mcp_server import build_mcp_server
from mcp_kanban.models import (
    BoardSnapshot,
    ConflictError,
    Event,
    InvalidTransitionError,
    NotFoundError,
    RunStatus,
    ValidationError,
)
from mcp_kanban.runner import RunManager
from mcp_kanban.workspace import ActiveWorkspace, WorkspaceManager

STATIC_INDEX_PATH = Path(__file__).resolve().parent / "static" / "index.html"
MAX_DIFF_BYTES = 200_000
MAX_LOG_BYTES = 512 * 1024
SSE_KEEPALIVE_SECONDS = 15.0
DEFAULT_GRACEFUL_SHUTDOWN_TIMEOUT = 3


async def _close_mcp_sessions(app: FastAPI) -> None:
    """Terminate active stateful MCP Streamable HTTP sessions so SSE streams close promptly."""
    mcp_obj = getattr(app.state, "mcp", None)
    session_manager = getattr(mcp_obj, "_session_manager", None) if mcp_obj is not None else None
    if session_manager is None:
        return
    transports = list(getattr(session_manager, "_server_instances", {}).values())
    for transport in transports:
        if not getattr(transport, "is_terminated", False):
            try:
                await transport.terminate()
            except Exception:
                pass


class KanbanUvicornServer(uvicorn.Server):
    """Uvicorn Server that cleanly tears down SSE & MCP streams on Ctrl+C / SIGTERM.

    Fixes two shutdown hangs with long-lived HTTP/SSE streams on Python 3.12+:
    1. Signals `app.state.shutdown_event` and terminates MCP Streamable HTTP sessions
       immediately on exit (before uvicorn waits for active connections to drain, which
       otherwise deadlocks because FastAPI's lifespan `finally` runs *after* draining).
    2. Aborts lingering client transports on force-exit (2nd Ctrl+C) or graceful-shutdown
       timeout so Python 3.12+ `asyncio.Server.wait_closed()` never blocks indefinitely.
    """

    def __init__(self, config: uvicorn.Config, app: FastAPI) -> None:
        super().__init__(config)
        self._kanban_app = app
        self._loop: asyncio.AbstractEventLoop | None = None

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        self._loop = asyncio.get_running_loop()
        await super().startup(sockets=sockets)

    def _abort_server_clients(self) -> None:
        for server in self.servers:
            abort_clients = getattr(server, "abort_clients", None)
            if callable(abort_clients):
                try:
                    abort_clients()
                except Exception:
                    pass

    def _on_exit_signal(self, force: bool) -> None:
        shutdown_event: asyncio.Event | None = getattr(
            self._kanban_app.state, "shutdown_event", None
        )
        if shutdown_event is not None:
            shutdown_event.set()
        if force:
            self._abort_server_clients()

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        super().handle_exit(sig, frame)
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(self._on_exit_signal, self.force_exit)
            except RuntimeError:
                pass
        else:
            self._on_exit_signal(self.force_exit)

    async def _wait_tasks_to_complete(self) -> None:
        try:
            if self.server_state.connections and not self.force_exit:
                while self.server_state.connections and not self.force_exit:
                    await asyncio.sleep(0.05)

            if self.server_state.tasks and not self.force_exit:
                while self.server_state.tasks and not self.force_exit:
                    await asyncio.sleep(0.05)

            if self.force_exit:
                self._abort_server_clients()

            for server in self.servers:
                await server.wait_closed()
        except asyncio.CancelledError:
            self._abort_server_clients()
            raise

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        self._on_exit_signal(force=self.force_exit)
        await _close_mcp_sessions(self._kanban_app)
        try:
            await super().shutdown(sockets=sockets)
        finally:
            self._abort_server_clients()
            if self.force_exit:
                workspace = getattr(self._kanban_app.state, "workspace", None)
                if workspace is not None:
                    await workspace.shutdown()


def create_uvicorn_server(
    app: FastAPI,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    log_level: str = "info",
    timeout_graceful_shutdown: int = DEFAULT_GRACEFUL_SHUTDOWN_TIMEOUT,
) -> KanbanUvicornServer:
    """Build a KanbanUvicornServer configured with bounded graceful shutdown."""
    uv_config = uvicorn.Config(
        app,
        host=host,
        port=port,
        log_level=log_level,
        lifespan="on",
        timeout_graceful_shutdown=timeout_graceful_shutdown,
    )
    return KanbanUvicornServer(uv_config, app=app)


class CancelRunRequest(BaseModel):
    reason: str = ""


class HumanNoteRequest(BaseModel):
    message: str | None = None
    note: str | None = None
    summary: str | None = None
    task_id: str | None = None


class SetRepoRequest(BaseModel):
    repo_path: str
    keep_existing: bool = False


class ClearBoardRequest(BaseModel):
    include_done: bool = False
    reason: str = ""


def _build_transport_security(host: str) -> TransportSecuritySettings:
    clean_host = host.strip()
    if clean_host in ("0.0.0.0", "::"):
        return TransportSecuritySettings(enable_dns_rebinding_protection=False)

    allowed_hosts = [
        "127.0.0.1",
        "127.0.0.1:*",
        "localhost",
        "localhost:*",
        "[::1]",
        "[::1]:*",
        "testserver",
        "testserver:*",
    ]
    allowed_origins = [
        "http://127.0.0.1",
        "http://127.0.0.1:*",
        "http://localhost",
        "http://localhost:*",
        "http://[::1]",
        "http://[::1]:*",
        "http://testserver",
        "http://testserver:*",
    ]

    if clean_host and clean_host not in ("127.0.0.1", "localhost", "::1", "[::1]"):
        formatted = (
            f"[{clean_host}]"
            if ":" in clean_host and not clean_host.startswith("[")
            else clean_host
        )
        allowed_hosts.extend([formatted, f"{formatted}:*"])
        allowed_origins.extend([
            f"http://{formatted}",
            f"http://{formatted}:*",
            f"https://{formatted}",
            f"https://{formatted}:*",
        ])

    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed_hosts,
        allowed_origins=allowed_origins,
    )


def _format_sse_event(event: Event) -> str:
    payload = json.dumps(event.model_dump(mode="json"), ensure_ascii=False)
    return f"id: {event.id}\nevent: {event.event_type}\ndata: {payload}\n\n"


def _resolve_run_log_path(logs_dir: Path, run_id: str, raw_log_path: str) -> Path:
    logs_dir = logs_dir.resolve()
    if not raw_log_path:
        candidate = (logs_dir / f"{run_id}.log").resolve()
    else:
        raw_path = Path(raw_log_path)
        if raw_path.is_absolute():
            candidate = raw_path.resolve()
        elif len(raw_path.parts) >= 2 and raw_path.parts[0] == ".board" and raw_path.parts[1] == "logs":
            rel_part = Path(*raw_path.parts[2:]) if len(raw_path.parts) > 2 else Path(f"{run_id}.log")
            candidate = (logs_dir / rel_part).resolve()
        else:
            candidate = (logs_dir / raw_path).resolve()

    if not candidate.is_relative_to(logs_dir):
        raise HTTPException(status_code=403, detail="Log path escapes logs directory")
    return candidate


def create_app(
    config: AppConfig,
    db: Database | None = None,
    broadcaster: EventBroadcaster | None = None,
    runner: RunManager | None = None,
    host: str = "127.0.0.1",
) -> FastAPI:
    """Create the FastAPI application with Web/SSE routes and mounted /mcp server."""
    shutdown_event = asyncio.Event()
    resolved_broadcaster = broadcaster if broadcaster is not None else EventBroadcaster()
    workspace = WorkspaceManager(
        config=config,
        broadcaster=resolved_broadcaster,
        db=db,
        runner=runner,
        shutdown_event=shutdown_event,
    )

    mcp = build_mcp_server(
        config=config,
        workspace=workspace,
        broadcaster=resolved_broadcaster,
    )
    transport_security = _build_transport_security(host)
    mcp_subapp = mcp.streamable_http_app(
        streamable_http_path="/mcp",
        json_response=True,
        host=host,
        transport_security=transport_security,
    )

    def _require_active_http() -> ActiveWorkspace:
        try:
            return workspace.require_active()
        except ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        workspace.recover_active_orphans()
        async with mcp.session_manager.run():
            try:
                yield
            finally:
                shutdown_event.set()
                await workspace.shutdown()

    app = FastAPI(title="mcp-kanban", version="0.1.0", lifespan=lifespan)
    app.state.config = config
    app.state.workspace = workspace
    app.state.broadcaster = resolved_broadcaster
    app.state.mcp = mcp
    app.state.shutdown_event = shutdown_event
    initial_active = workspace.active
    app.state.db = initial_active.db if initial_active is not None else None
    app.state.runner = initial_active.runner if initial_active is not None else None

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        if not STATIC_INDEX_PATH.is_file():
            raise HTTPException(status_code=404, detail="Dashboard HTML not found")
        html = STATIC_INDEX_PATH.read_text(encoding="utf-8")
        return HTMLResponse(
            content=html,
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/repo")
    async def api_get_repo() -> dict[str, object]:
        active_repo = workspace.active_repo
        return {
            "active_repo": str(active_repo) if active_repo is not None else None,
            "known_repos": workspace.list_known_repos(),
        }

    @app.post("/api/repo")
    async def api_set_repo(payload: SetRepoRequest) -> dict[str, object]:
        try:
            result = workspace.set_repo(
                payload.repo_path,
                keep_existing=payload.keep_existing,
            )
        except ValidationError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

        active = workspace.active
        app.state.db = active.db if active is not None else None
        app.state.runner = active.runner if active is not None else None
        return result

    @app.delete("/api/tasks/{task_id}")
    async def api_delete_task(task_id: str) -> dict[str, object]:
        _require_active_http()
        try:
            return workspace.delete_task(task_id, source="human")
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/api/board/clear")
    async def api_clear_board(
        payload: ClearBoardRequest | None = Body(default=None),
    ) -> dict[str, object]:
        _require_active_http()
        include_done = payload.include_done if payload is not None else False
        reason = payload.reason if payload is not None else ""
        try:
            return workspace.clear_board(
                include_done=include_done,
                source="human",
                reason=reason,
            )
        except ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.get("/api/board")
    async def api_board(
        recent_events_limit: int = Query(default=50, ge=0, le=500),
    ) -> dict[str, object]:
        active = workspace.active
        if active is None:
            return BoardSnapshot().model_dump(mode="json")
        snapshot = active.db.get_board_snapshot(
            recent_events_limit=recent_events_limit,
        )
        return snapshot.model_dump(mode="json")

    @app.get("/api/stream")
    async def api_stream(request: Request) -> StreamingResponse:
        raw_last_id = (
            request.headers.get("last-event-id")
            or request.query_params.get("last_event_id")
        )
        replay_after_id: int | None = None
        if raw_last_id is not None and raw_last_id.strip():
            try:
                parsed = int(raw_last_id.strip())
                if parsed >= 0:
                    replay_after_id = parsed
            except ValueError:
                replay_after_id = None

        def _replay_snapshot(after_id: int) -> tuple[list[Event], int]:
            active = workspace.active
            if active is None:
                return [], 0
            latest = active.db.list_events(limit=1)
            max_db_id = latest[-1].id if latest else 0
            events = active.db.list_events_after(after_id)
            if events and events[-1].id > max_db_id:
                max_db_id = events[-1].id
            return events, max_db_id

        async def event_generator() -> AsyncIterator[str]:
            # Subscribe BEFORE replaying SQLite history to guarantee no missed events.
            async with resolved_broadcaster.subscription() as queue:
                replayed_max_id = 0
                if replay_after_id is not None:
                    replayed, max_db_id = await asyncio.to_thread(
                        _replay_snapshot,
                        replay_after_id,
                    )
                    replayed_max_id = min(replay_after_id, max_db_id)
                    for ev in replayed:
                        if ev.id > replayed_max_id:
                            replayed_max_id = ev.id
                        yield _format_sse_event(ev)

                queue_task: asyncio.Task[Event] | None = None
                shutdown_task = asyncio.create_task(shutdown_event.wait())
                try:
                    last_activity = asyncio.get_running_loop().time()
                    while not shutdown_event.is_set():
                        if await request.is_disconnected():
                            break
                        if queue_task is None:
                            queue_task = asyncio.create_task(queue.get())
                        done, _ = await asyncio.wait(
                            {queue_task, shutdown_task},
                            timeout=0.5,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        if shutdown_task in done or shutdown_event.is_set():
                            break
                        if queue_task in done:
                            ev = queue_task.result()
                            queue_task = None
                            last_activity = asyncio.get_running_loop().time()
                            if ev.event_type == "REPO_SWITCHED":
                                replayed_max_id = 0
                                yield _format_sse_event(ev)
                                continue
                            if ev.id <= replayed_max_id:
                                continue
                            replayed_max_id = max(replayed_max_id, ev.id)
                            yield _format_sse_event(ev)
                        else:
                            now = asyncio.get_running_loop().time()
                            if now - last_activity >= SSE_KEEPALIVE_SECONDS:
                                last_activity = now
                                yield ": keepalive\n\n"
                finally:
                    for task in (queue_task, shutdown_task):
                        if task is not None and not task.done():
                            task.cancel()
                    pending = [t for t in (queue_task, shutdown_task) if t is not None]
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @app.get("/api/diff")
    async def api_diff() -> dict[str, object]:
        active = _require_active_http()
        result = await async_get_diff(active.repo, max_bytes=MAX_DIFF_BYTES)
        return {
            **result,
            "diff": config.redactor.redact(str(result.get("diff", ""))),
        }

    @app.get("/api/runs/{run_id}/log")
    async def api_run_log(run_id: str) -> dict[str, object]:
        active = _require_active_http()
        try:
            run = active.db.get_run(run_id)
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        log_path = _resolve_run_log_path(active.logs_dir, run.id, run.log_path)
        if not log_path.is_file():
            if run.status == RunStatus.RUNNING:
                return {"run_id": run.id, "content": "", "truncated": False}
            raise HTTPException(
                status_code=404,
                detail=f"Log file not found for run '{run.id}'",
            )

        raw_bytes = await asyncio.to_thread(log_path.read_bytes)
        truncated = len(raw_bytes) > MAX_LOG_BYTES
        if truncated:
            raw_bytes = raw_bytes[:MAX_LOG_BYTES]
        text = raw_bytes.decode("utf-8", errors="replace")
        content = config.redactor.redact(text)
        return {
            "run_id": run.id,
            "content": content,
            "truncated": truncated,
        }

    @app.post("/api/runs/{run_id}/cancel")
    async def api_cancel_run(
        run_id: str,
        payload: CancelRunRequest | None = Body(default=None),
    ) -> dict[str, object]:
        active = _require_active_http()
        reason = payload.reason if payload is not None else ""
        try:
            task, run = await active.runner.cancel_run(run_id, reason=reason)
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ConflictError, InvalidTransitionError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

        return {
            "run_id": run.id,
            "task_id": task.id,
            "run_status": run.status.value,
            "task_status": task.status.value,
        }

    @app.post("/api/human-note", status_code=201)
    async def api_human_note(payload: HumanNoteRequest) -> JSONResponse:
        active = _require_active_http()
        raw_message = (
            payload.message
            if payload.message is not None
            else (payload.note if payload.note is not None else payload.summary)
        )
        clean_message = (raw_message or "").strip()
        if not clean_message:
            raise HTTPException(
                status_code=422,
                detail="Human note message must not be empty",
            )

        clean_task_id = (
            payload.task_id.strip() or None
            if payload.task_id is not None
            else None
        )
        try:
            event = active.db.add_human_note_tx(
                message=clean_message,
                task_id=clean_task_id,
            )
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValidationError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        resolved_broadcaster.publish(event)
        return JSONResponse(status_code=201, content=event.model_dump(mode="json"))

    # Mount /mcp sub-app last so explicit web/API routes always take precedence.
    app.mount("/", mcp_subapp)
    return app
