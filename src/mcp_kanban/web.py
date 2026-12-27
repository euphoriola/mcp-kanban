"""FastAPI web server, SSE event stream, and mounted /mcp Streamable HTTP endpoint."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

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
    ConflictError,
    Event,
    InvalidTransitionError,
    NotFoundError,
    RunStatus,
    ValidationError,
)
from mcp_kanban.runner import RunManager

STATIC_INDEX_PATH = Path(__file__).resolve().parent / "static" / "index.html"
MAX_DIFF_BYTES = 200_000
MAX_LOG_BYTES = 512 * 1024
SSE_KEEPALIVE_SECONDS = 15.0


class CancelRunRequest(BaseModel):
    reason: str = ""


class HumanNoteRequest(BaseModel):
    message: str | None = None
    note: str | None = None
    summary: str | None = None
    task_id: str | None = None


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


def _resolve_run_log_path(config: AppConfig, run_id: str, raw_log_path: str) -> Path:
    logs_dir = config.logs_dir.resolve()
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
    resolved_db = db if db is not None else Database(config.db_path)
    resolved_broadcaster = broadcaster if broadcaster is not None else EventBroadcaster()
    resolved_runner = (
        runner
        if runner is not None
        else RunManager(config=config, db=resolved_db, broadcaster=resolved_broadcaster)
    )

    mcp = build_mcp_server(
        config=config,
        db=resolved_db,
        broadcaster=resolved_broadcaster,
        runner=resolved_runner,
    )
    transport_security = _build_transport_security(host)
    mcp_subapp = mcp.streamable_http_app(
        streamable_http_path="/mcp",
        json_response=True,
        host=host,
        transport_security=transport_security,
    )

    shutdown_event = asyncio.Event()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        resolved_db.init_schema()
        orphaned_events = resolved_db.recover_orphaned_runs()
        if orphaned_events:
            resolved_broadcaster.publish_many(orphaned_events)
        async with mcp.session_manager.run():
            try:
                yield
            finally:
                shutdown_event.set()
                await resolved_runner.shutdown()
                resolved_db.close()

    app = FastAPI(title="mcp-kanban", version="0.1.0", lifespan=lifespan)
    app.state.config = config
    app.state.db = resolved_db
    app.state.broadcaster = resolved_broadcaster
    app.state.runner = resolved_runner
    app.state.mcp = mcp
    app.state.shutdown_event = shutdown_event

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        if not STATIC_INDEX_PATH.is_file():
            raise HTTPException(status_code=404, detail="Dashboard HTML not found")
        html = STATIC_INDEX_PATH.read_text(encoding="utf-8")
        return HTMLResponse(
            content=html,
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/board")
    async def api_board(
        recent_events_limit: int = Query(default=50, ge=0, le=500),
    ) -> dict[str, object]:
        snapshot = resolved_db.get_board_snapshot(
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
            latest = resolved_db.list_events(limit=1)
            max_db_id = latest[-1].id if latest else 0
            events = resolved_db.list_events_after(after_id)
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
        result = await async_get_diff(config.repo, max_bytes=MAX_DIFF_BYTES)
        return {
            **result,
            "diff": config.redactor.redact(str(result.get("diff", ""))),
        }

    @app.get("/api/runs/{run_id}/log")
    async def api_run_log(run_id: str) -> dict[str, object]:
        try:
            run = resolved_db.get_run(run_id)
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        log_path = _resolve_run_log_path(config, run.id, run.log_path)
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
        reason = payload.reason if payload is not None else ""
        try:
            task, run = await resolved_runner.cancel_run(run_id, reason=reason)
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
            event = resolved_db.add_human_note_tx(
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
