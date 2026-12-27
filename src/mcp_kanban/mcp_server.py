"""MCP server exposing the 7 coordinator tools over Streamable HTTP."""

from __future__ import annotations

from typing import Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from mcp_kanban.config import AppConfig
from mcp_kanban.db import Database
from mcp_kanban.events import EventBroadcaster
from mcp_kanban.models import KanbanError
from mcp_kanban.runner import RunManager


class KanbanToolError(ToolError, ValueError):
    """Domain error surfaced cleanly as an MCP tool error and ValueError."""


def build_mcp_server(
    config: AppConfig,
    db: Database,
    broadcaster: EventBroadcaster,
    runner: RunManager,
) -> MCPServer:
    """Create and configure the MCPServer instance with all 7 Kanban tools."""
    mcp = MCPServer("mcp-kanban")

    @mcp.tool()
    def list_agents() -> dict[str, Any]:
        """List configured agents with public metadata only (no secrets)."""
        return {
            "agents": [info.model_dump(mode="json") for info in config.public_agents()],
        }

    @mcp.tool()
    def create_task(
        title: str,
        description: str,
        acceptance_criteria: str = "",
        lane: Literal["code", "doc", "readonly"] = "code",
    ) -> dict[str, Any]:
        """Create a new Kanban task in TODO status and emit TASK_CREATED."""
        try:
            task, event = db.create_task(
                title=title,
                description=description,
                acceptance_criteria=acceptance_criteria,
                lane=lane,
            )
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

        broadcaster.publish(event)
        return {
            "task_id": task.id,
            "status": task.status.value,
            "lane": task.lane.value,
            "title": task.title,
        }

    @mcp.tool()
    async def dispatch_worker(
        task_id: str,
        agent_name: str,
        extra_instruction: str = "",
    ) -> dict[str, Any]:
        """Acquire the task's lane lock and asynchronously start a Worker CLI subprocess."""
        try:
            run = await runner.start_worker(
                task_id=task_id,
                agent_name=agent_name,
                extra_instruction=extra_instruction,
            )
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

        return {
            "run_id": run.id,
            "task_id": run.task_id,
            "lane": run.lane.value,
            "agent_name": run.agent_name,
            "status": run.status.value,
        }

    @mcp.tool()
    async def dispatch_verifier(
        task_id: str,
        agent_name: str,
        extra_instruction: str = "",
    ) -> dict[str, Any]:
        """Start an independent Verifier CLI subprocess for a task in REVIEW status."""
        try:
            run = await runner.start_verifier(
                task_id=task_id,
                agent_name=agent_name,
                extra_instruction=extra_instruction,
            )
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

        return {
            "run_id": run.id,
            "task_id": run.task_id,
            "lane": run.lane.value,
            "agent_name": run.agent_name,
            "status": run.status.value,
        }

    @mcp.tool()
    async def wait_runs(
        run_ids: list[str] | None = None,
        timeout_seconds: float = 30.0,
    ) -> dict[str, Any]:
        """Wait up to timeout_seconds for a run to finish; also consumes unread HUMAN_NOTEs."""
        try:
            return await runner.wait_runs(
                run_ids=run_ids,
                timeout_seconds=timeout_seconds,
            )
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

    @mcp.tool()
    async def cancel_run(
        run_id: str,
        reason: str = "",
    ) -> dict[str, Any]:
        """Cancel a running Worker or Verifier subprocess and restore task status."""
        try:
            task, run = await runner.cancel_run(run_id=run_id, reason=reason)
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

        return {
            "run_id": run.id,
            "task_id": task.id,
            "run_status": run.status.value,
            "task_status": task.status.value,
        }

    @mcp.tool()
    def read_board(recent_events_limit: int = 20) -> dict[str, Any]:
        """Return tasks, active runs, recent events, and unread HUMAN_NOTEs."""
        try:
            snapshot = db.get_board_snapshot(recent_events_limit=recent_events_limit)
            unread_notes = db.consume_unread_human_notes()
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

        return {
            "tasks": [t.model_dump(mode="json") for t in snapshot.tasks],
            "active_runs": [r.model_dump(mode="json") for r in snapshot.active_runs],
            "recent_events": [e.model_dump(mode="json") for e in snapshot.recent_events],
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

    return mcp
