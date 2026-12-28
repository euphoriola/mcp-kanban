"""MCP server exposing the Kanban coordinator tools over Streamable HTTP."""

from __future__ import annotations

from typing import Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from mcp_kanban.config import AppConfig
from mcp_kanban.events import EventBroadcaster
from mcp_kanban.models import KanbanError
from mcp_kanban.workspace import WorkspaceManager

MCP_INSTRUCTIONS = (
    "Single-process MCP Kanban orchestrator for multi-model CLI agents. "
    "Call set_repo(repo_path) with the absolute path of the target Git repository "
    "before creating or dispatching tasks, and whenever switching to a different project. "
    "By default, entering or switching to a repository clears unfinished leftover tasks "
    "(TODO/IN_PROGRESS/REVIEW/FAILED) while preserving DONE history; pass keep_existing=True "
    "only when resuming interrupted tasks (for example after a server restart). "
    "Use delete_task or clear_board to remove stale tasks manually; switching or clearing "
    "is refused while any run is RUNNING."
)


class KanbanToolError(ToolError, ValueError):
    """Domain error surfaced cleanly as an MCP tool error and ValueError."""


def build_mcp_server(
    config: AppConfig,
    workspace: WorkspaceManager,
    broadcaster: EventBroadcaster,
) -> MCPServer:
    """Create and configure the MCPServer instance with all Kanban coordinator tools."""
    mcp = MCPServer("mcp-kanban", instructions=MCP_INSTRUCTIONS)

    @mcp.tool()
    def set_repo(repo_path: str, keep_existing: bool = False) -> dict[str, Any]:
        """Select or switch the active target Git repository for Kanban operations.

        By default (keep_existing=False), entering or switching to a repository clears
        unfinished leftover tasks (TODO, IN_PROGRESS, REVIEW, FAILED) while preserving
        DONE history so a new workflow starts clean. Pass keep_existing=True when resuming
        interrupted work. Repeated calls for the already-active repository never clear tasks.
        Refuses to switch while any Worker or Verifier run is active.
        """
        try:
            return workspace.set_repo(repo_path, keep_existing=keep_existing)
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

    @mcp.tool()
    def delete_task(task_id: str) -> dict[str, Any]:
        """Delete a single non-running task (and its run records) in the active repository."""
        try:
            return workspace.delete_task(task_id, source="coordinator")
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

    @mcp.tool()
    def clear_board(include_done: bool = False) -> dict[str, Any]:
        """Clear unfinished tasks (TODO/IN_PROGRESS/REVIEW/FAILED) in the active repository.

        Set include_done=True to also clear DONE tasks and event history.
        Refuses while any run is RUNNING.
        """
        try:
            return workspace.clear_board(include_done=include_done, source="coordinator")
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

    @mcp.tool()
    def list_agents() -> dict[str, Any]:
        """List configured agents with public metadata only (no secrets) and active repo."""
        active_repo = workspace.active_repo
        return {
            "active_repo": str(active_repo) if active_repo is not None else None,
            "agents": [info.model_dump(mode="json") for info in config.public_agents()],
        }

    @mcp.tool()
    def create_task(
        title: str,
        description: str,
        acceptance_criteria: str = "",
        lane: Literal["code", "doc", "readonly"] = "code",
    ) -> dict[str, Any]:
        """Create a new Kanban task in TODO status in the active repository."""
        try:
            active = workspace.require_active()
            task, event = active.db.create_task(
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
            active = workspace.require_active()
            run = await active.runner.start_worker(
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
            active = workspace.require_active()
            run = await active.runner.start_verifier(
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
            active = workspace.require_active()
            return await active.runner.wait_runs(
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
            active = workspace.require_active()
            task, run = await active.runner.cancel_run(run_id=run_id, reason=reason)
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
        """Return active repo, tasks, active runs, recent events, and unread HUMAN_NOTEs."""
        active = workspace.active
        if active is None:
            return {
                "active_repo": None,
                "tasks": [],
                "active_runs": [],
                "recent_events": [],
                "unread_human_notes": [],
                "message": "No active repository selected. Call set_repo(repo_path) first.",
            }

        try:
            snapshot = active.db.get_board_snapshot(recent_events_limit=recent_events_limit)
            unread_notes = active.db.consume_unread_human_notes()
        except KanbanError as exc:
            raise KanbanToolError(str(exc)) from exc

        return {
            "active_repo": str(active.repo),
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
