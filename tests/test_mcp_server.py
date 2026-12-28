"""End-to-end Streamable HTTP integration tests for the /mcp server and its 7 tools."""

from __future__ import annotations

import asyncio
import json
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

from mcp_kanban.web import create_app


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
                raise TimeoutError("Timed out waiting for uvicorn server startup")
            await asyncio.sleep(0.02)
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        try:
            await asyncio.wait_for(serve_task, timeout=10.0)
        except asyncio.TimeoutError:
            serve_task.cancel()
            await asyncio.gather(serve_task, return_exceptions=True)


def _extract_tool_payload(result: Any) -> dict[str, Any]:
    if result.structured_content is not None:
        return dict(result.structured_content)
    assert result.content, "Expected non-empty CallToolResult content"
    return json.loads(result.content[0].text)


async def _wait_for_file(path: Path, timeout: float = 5.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file():
            text = path.read_text(encoding="utf-8").strip()
            if text:
                return text
        await asyncio.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for file {path}")


class TestMCPServerIntegration:
    async def test_list_agents_and_create_task_validation(
        self, make_config, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        secret = "sk-mcp-super-secret-value-999"
        monkeypatch.setenv("TEST_ANTHROPIC_KEY", secret)
        cfg = make_config(
            env_vars={
                "TEST_ANTHROPIC_KEY": secret,
                "TEST_OPENAI_KEY": "sk-openai-mcp-secret-888",
            }
        )
        app = create_app(cfg)

        async with _running_server(app) as base_url:
            async with streamable_http_client(f"{base_url}/mcp") as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()

                    tools_resp = await session.list_tools()
                    tool_names = {t.name for t in tools_resp.tools}
                    assert tool_names == {
                        "set_repo",
                        "delete_task",
                        "clear_board",
                        "list_agents",
                        "create_task",
                        "dispatch_worker",
                        "dispatch_verifier",
                        "wait_runs",
                        "cancel_run",
                        "read_board",
                    }

                    agents_res = await session.call_tool("list_agents", {})
                    assert not agents_res.is_error
                    agents_data = _extract_tool_payload(agents_res)
                    assert len(agents_data["agents"]) == 3
                    for agent_info in agents_data["agents"]:
                        assert set(agent_info.keys()) == {
                            "name",
                            "adapter",
                            "role",
                            "allowed_lanes",
                            "model",
                            "description",
                        }

                    raw_agents_text = json.dumps(agents_data)
                    for hidden in (
                        secret,
                        "sk-openai-mcp-secret-888",
                        "TEST_ANTHROPIC_KEY",
                        "TEST_OPENAI_KEY",
                        "https://anthropic.example.test",
                    ):
                        assert hidden not in raw_agents_text

                    # Valid create_task
                    created = await session.call_tool(
                        "create_task",
                        {
                            "title": "Build API",
                            "description": "Implement endpoint",
                            "acceptance_criteria": "Tests pass",
                            "lane": "code",
                        },
                    )
                    assert not created.is_error
                    created_data = _extract_tool_payload(created)
                    assert created_data["status"] == "TODO"
                    assert created_data["lane"] == "code"
                    assert created_data["task_id"].startswith("task_")

                    # Blank title -> is_error=True
                    bad_title = await session.call_tool(
                        "create_task",
                        {"title": "   ", "description": "Valid desc", "lane": "code"},
                    )
                    assert bad_title.is_error

                    # Invalid lane -> is_error=True
                    bad_lane = await session.call_tool(
                        "create_task",
                        {"title": "Valid", "description": "Valid desc", "lane": "invalid_lane"},
                    )
                    assert bad_lane.is_error

    async def test_full_review_fail_retry_pass_and_lane_concurrency_via_mcp(
        self, make_config, mock_cli_script, tmp_path: Path
    ) -> None:
        prompt_dump = tmp_path / "worker_retry_prompt.txt"
        verdict_flag = tmp_path / "verifier_mode.txt"
        verdict_flag.write_text("FAIL", encoding="utf-8")

        code_worker_cmd = mock_cli_script(
            f"""
            import pathlib, sys
            pathlib.Path({str(prompt_dump)!r}).write_text(sys.argv[-1], encoding="utf-8")
            pathlib.Path("impl.py").write_text("VALUE = 42\\n", encoding="utf-8")
            print("[PROGRESS] updated impl.py", flush=True)
            """,
            name="mcp_code_worker",
        )
        doc_worker_cmd = mock_cli_script(
            """
            import pathlib
            pathlib.Path("DOCS.md").write_text("# Docs\\n", encoding="utf-8")
            print("[PROGRESS] updated DOCS.md", flush=True)
            """,
            name="mcp_doc_worker",
        )
        verifier_cmd = mock_cli_script(
            f"""
            import pathlib
            mode = pathlib.Path({str(verdict_flag)!r}).read_text(encoding="utf-8").strip()
            print("[PROGRESS] reviewing diff", flush=True)
            if mode == "FAIL":
                print("[VERDICT: FAIL] Missing error handling in impl.py", flush=True)
            else:
                print("[VERDICT: PASS]", flush=True)
            """,
            name="mcp_verifier",
        )

        cfg = make_config(
            agents={
                "w-code": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": code_worker_cmd,
                },
                "w-doc": {
                    "adapter": "opencode",
                    "role": "worker",
                    "allowed_lanes": ["doc", "readonly"],
                    "auth_mode": "subscription",
                    "command": doc_worker_cmd,
                },
                "v-main": {
                    "adapter": "codex",
                    "role": "verifier",
                    "allowed_lanes": ["code", "doc"],
                    "auth_mode": "subscription",
                    "command": verifier_cmd,
                },
            }
        )
        app = create_app(cfg)

        async with _running_server(app) as base_url:
            async with streamable_http_client(f"{base_url}/mcp") as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()

                    t_code_1 = _extract_tool_payload(
                        await session.call_tool(
                            "create_task",
                            {"title": "Code 1", "description": "Implement impl.py", "lane": "code"},
                        )
                    )["task_id"]
                    t_code_2 = _extract_tool_payload(
                        await session.call_tool(
                            "create_task",
                            {"title": "Code 2", "description": "Queued code task", "lane": "code"},
                        )
                    )["task_id"]
                    t_doc = _extract_tool_payload(
                        await session.call_tool(
                            "create_task",
                            {"title": "Doc 1", "description": "Write DOCS.md", "lane": "doc"},
                        )
                    )["task_id"]

                    # 1. Dispatch worker -> TODO -> IN_PROGRESS -> wait_runs -> REVIEW
                    r1 = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_worker",
                            {"task_id": t_code_1, "agent_name": "w-code"},
                        )
                    )
                    assert r1["status"] == "RUNNING"

                    w1 = _extract_tool_payload(
                        await session.call_tool(
                            "wait_runs",
                            {"run_ids": [r1["run_id"]], "timeout_seconds": 10.0},
                        )
                    )
                    assert w1["completed"] is True
                    assert w1["runs"][0]["status"] == "SUCCEEDED"
                    assert w1["runs"][0]["task_status"] == "REVIEW"
                    assert w1["runs"][0]["changed_files"] == ["impl.py"]

                    # 2. While t_code_1 is in REVIEW, another code task MUST be rejected,
                    #    while doc lane works concurrently.
                    conflict_code = await session.call_tool(
                        "dispatch_worker",
                        {"task_id": t_code_2, "agent_name": "w-code"},
                    )
                    assert conflict_code.is_error

                    doc_dispatch = await session.call_tool(
                        "dispatch_worker",
                        {"task_id": t_doc, "agent_name": "w-doc"},
                    )
                    assert not doc_dispatch.is_error
                    doc_run_id = _extract_tool_payload(doc_dispatch)["run_id"]
                    doc_wait = _extract_tool_payload(
                        await session.call_tool(
                            "wait_runs",
                            {"run_ids": [doc_run_id], "timeout_seconds": 10.0},
                        )
                    )
                    assert doc_wait["runs"][0]["task_status"] == "REVIEW"

                    # 3. Verifier returns FAIL -> REVIEW -> TODO with review_feedback
                    rv1 = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_verifier",
                            {"task_id": t_code_1, "agent_name": "v-main"},
                        )
                    )
                    wv1 = _extract_tool_payload(
                        await session.call_tool(
                            "wait_runs",
                            {"run_ids": [rv1["run_id"]], "timeout_seconds": 10.0},
                        )
                    )
                    assert wv1["completed"] is True
                    assert wv1["runs"][0]["task_status"] == "TODO"
                    assert "Missing error handling in impl.py" in wv1["runs"][0]["review_feedback"]

                    # 4. Retry worker receives review_feedback in prompt -> REVIEW
                    r2 = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_worker",
                            {
                                "task_id": t_code_1,
                                "agent_name": "w-code",
                                "extra_instruction": "Fix everything",
                            },
                        )
                    )
                    w2 = _extract_tool_payload(
                        await session.call_tool(
                            "wait_runs",
                            {"run_ids": [r2["run_id"]], "timeout_seconds": 10.0},
                        )
                    )
                    assert w2["runs"][0]["task_status"] == "REVIEW"
                    retry_prompt = prompt_dump.read_text(encoding="utf-8")
                    assert "[PREVIOUS REVIEW FEEDBACK]" in retry_prompt
                    assert "Missing error handling in impl.py" in retry_prompt
                    assert "Fix everything" in retry_prompt

                    # 5. Verifier returns PASS -> DONE and releases code lane lock
                    verdict_flag.write_text("PASS", encoding="utf-8")
                    rv2 = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_verifier",
                            {"task_id": t_code_1, "agent_name": "v-main"},
                        )
                    )
                    wv2 = _extract_tool_payload(
                        await session.call_tool(
                            "wait_runs",
                            {"run_ids": [rv2["run_id"]], "timeout_seconds": 10.0},
                        )
                    )
                    assert wv2["runs"][0]["status"] == "SUCCEEDED"
                    assert wv2["runs"][0]["task_status"] == "DONE"

                    # Code lane lock is now released for t_code_2
                    r_next = await session.call_tool(
                        "dispatch_worker",
                        {"task_id": t_code_2, "agent_name": "w-code"},
                    )
                    assert not r_next.is_error
                    r_next_id = _extract_tool_payload(r_next)["run_id"]
                    await session.call_tool(
                        "wait_runs",
                        {"run_ids": [r_next_id], "timeout_seconds": 10.0},
                    )

    async def test_cancel_run_and_human_notes_via_mcp_and_http(
        self, make_config, mock_cli_script, tmp_path: Path
    ) -> None:
        ready_file = tmp_path / "slow_ready.txt"
        slow_cmd = mock_cli_script(
            f"""
            import pathlib, time
            pathlib.Path({str(ready_file)!r}).write_text("ready", encoding="utf-8")
            print("[PROGRESS] started slow work", flush=True)
            time.sleep(60)
            """,
            name="mcp_slow_cli",
        )
        fast_worker_cmd = mock_cli_script(
            "print('[PROGRESS] done fast', flush=True)\n",
            name="mcp_fast_worker",
        )
        cfg = make_config(
            agents={
                "w-fast": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": fast_worker_cmd,
                },
                "w-slow": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": slow_cmd,
                },
                "v-slow": {
                    "adapter": "codex",
                    "role": "verifier",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": slow_cmd,
                },
            }
        )
        app = create_app(cfg)

        async with _running_server(app) as base_url:
            async with (
                httpx.AsyncClient(base_url=base_url) as http_client,
                streamable_http_client(f"{base_url}/mcp") as (read_stream, write_stream),
            ):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()

                    t_id = _extract_tool_payload(
                        await session.call_tool(
                            "create_task",
                            {"title": "Cancel & Notes", "description": "Test", "lane": "code"},
                        )
                    )["task_id"]

                    # Cancel running worker -> restores TODO
                    rw = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_worker",
                            {"task_id": t_id, "agent_name": "w-slow"},
                        )
                    )
                    await _wait_for_file(ready_file, timeout=5.0)
                    ready_file.unlink()

                    cancel_w = await session.call_tool(
                        "cancel_run",
                        {"run_id": rw["run_id"], "reason": "Stop worker"},
                    )
                    assert not cancel_w.is_error
                    cancel_w_data = _extract_tool_payload(cancel_w)
                    assert cancel_w_data["run_status"] == "CANCELED"
                    assert cancel_w_data["task_status"] == "TODO"

                    # Canceling already-canceled or unknown run returns is_error=True
                    assert (
                        await session.call_tool("cancel_run", {"run_id": rw["run_id"]})
                    ).is_error
                    assert (
                        await session.call_tool("cancel_run", {"run_id": "run_does_not_exist"})
                    ).is_error

                    # Complete worker fast -> REVIEW -> cancel running verifier -> stays REVIEW
                    rw2 = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_worker",
                            {"task_id": t_id, "agent_name": "w-fast"},
                        )
                    )
                    await session.call_tool(
                        "wait_runs",
                        {"run_ids": [rw2["run_id"]], "timeout_seconds": 10.0},
                    )
                    rv = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_verifier",
                            {"task_id": t_id, "agent_name": "v-slow"},
                        )
                    )
                    await _wait_for_file(ready_file, timeout=5.0)
                    cancel_v = _extract_tool_payload(
                        await session.call_tool(
                            "cancel_run",
                            {"run_id": rv["run_id"], "reason": "Stop verifier"},
                        )
                    )
                    assert cancel_v["run_status"] == "CANCELED"
                    assert cancel_v["task_status"] == "REVIEW"

                    # HUMAN_NOTE delivery: GET /api/board must NOT consume; read_board & wait_runs consume once
                    post_1 = await http_client.post(
                        "/api/human-note",
                        json={"message": "Check edge case 1", "task_id": t_id},
                    )
                    assert post_1.status_code == 201

                    # Browser snapshot must not consume unread HUMAN_NOTE
                    board_http = await http_client.get("/api/board")
                    assert board_http.status_code == 200
                    assert any(
                        e["event_type"] == "HUMAN_NOTE" and e["summary"] == "Check edge case 1"
                        for e in board_http.json()["recent_events"]
                    )

                    board_mcp_1 = _extract_tool_payload(
                        await session.call_tool("read_board", {"recent_events_limit": 20})
                    )
                    assert [n["summary"] for n in board_mcp_1["unread_human_notes"]] == [
                        "Check edge case 1"
                    ]

                    board_mcp_2 = _extract_tool_payload(
                        await session.call_tool("read_board", {"recent_events_limit": 20})
                    )
                    assert board_mcp_2["unread_human_notes"] == []

                    # Post second note -> delivered by wait_runs once
                    post_2 = await http_client.post(
                        "/api/human-note",
                        json={"message": "Check edge case 2"},
                    )
                    assert post_2.status_code == 201

                    wait_res_1 = _extract_tool_payload(
                        await session.call_tool("wait_runs", {"timeout_seconds": 0.1})
                    )
                    assert [n["summary"] for n in wait_res_1["unread_human_notes"]] == [
                        "Check edge case 2"
                    ]
                    wait_res_2 = _extract_tool_payload(
                        await session.call_tool("wait_runs", {"timeout_seconds": 0.1})
                    )
                    assert wait_res_2["unread_human_notes"] == []

    async def test_dynamic_repo_switching_isolation_and_active_run_guard(
        self, make_config, mock_cli_script, tmp_path: Path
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

        repo_a = _init_repo(tmp_path / "repo_alpha")
        repo_a_sub = repo_a / "subdir"
        repo_a_sub.mkdir()
        repo_b = _init_repo(tmp_path / "repo_beta")
        not_a_repo = tmp_path / "plain_dir"
        not_a_repo.mkdir()

        ready_file = tmp_path / "slow_b_ready.txt"
        fast_cmd = mock_cli_script(
            """
            import pathlib
            cwd_name = pathlib.Path.cwd().name
            pathlib.Path(f"created_in_{cwd_name}.txt").write_text("ok\\n", encoding="utf-8")
            print(f"[PROGRESS] wrote file in {cwd_name}", flush=True)
            """,
            name="dyn_fast_worker",
        )
        slow_cmd = mock_cli_script(
            f"""
            import pathlib, time
            pathlib.Path({str(ready_file)!r}).write_text("ready", encoding="utf-8")
            print("[PROGRESS] sleeping in repo_b", flush=True)
            time.sleep(60)
            """,
            name="dyn_slow_worker",
        )

        cfg = make_config(
            omit_repo=True,
            agents={
                "w-fast": {
                    "adapter": "opencode",
                    "role": "worker",
                    "allowed_lanes": ["code", "readonly"],
                    "auth_mode": "subscription",
                    "command": fast_cmd,
                },
                "w-slow": {
                    "adapter": "opencode",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": slow_cmd,
                },
            },
        )
        app = create_app(cfg)

        async with _running_server(app) as base_url:
            async with streamable_http_client(f"{base_url}/mcp") as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()

                    # 1. Server starts with no active repo
                    agents_res = _extract_tool_payload(await session.call_tool("list_agents", {}))
                    assert agents_res["active_repo"] is None
                    assert len(agents_res["agents"]) == 2

                    board_empty = _extract_tool_payload(await session.call_tool("read_board", {}))
                    assert board_empty["active_repo"] is None
                    assert board_empty["tasks"] == []

                    # Task creation before set_repo fails cleanly
                    err_create = await session.call_tool(
                        "create_task",
                        {"title": "Too early", "description": "No repo yet", "lane": "code"},
                    )
                    assert err_create.is_error

                    # Invalid repo paths fail validation
                    assert (
                        await session.call_tool("set_repo", {"repo_path": str(tmp_path / "missing")})
                    ).is_error
                    assert (
                        await session.call_tool("set_repo", {"repo_path": str(not_a_repo)})
                    ).is_error

                    # 2. set_repo on subdirectory normalizes to Git root of repo_a
                    set_a = _extract_tool_payload(
                        await session.call_tool("set_repo", {"repo_path": str(repo_a_sub)})
                    )
                    assert set_a["active_repo"] == str(repo_a.resolve())
                    assert set_a["previous_repo"] is None
                    assert set_a["changed"] is True

                    task_a_id = _extract_tool_payload(
                        await session.call_tool(
                            "create_task",
                            {"title": "Alpha task", "description": "Work in alpha", "lane": "code"},
                        )
                    )["task_id"]
                    run_a = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_worker",
                            {"task_id": task_a_id, "agent_name": "w-fast"},
                        )
                    )
                    wait_a = _extract_tool_payload(
                        await session.call_tool(
                            "wait_runs",
                            {"run_ids": [run_a["run_id"]], "timeout_seconds": 10.0},
                        )
                    )
                    assert wait_a["runs"][0]["task_status"] == "REVIEW"
                    assert (repo_a / "created_in_repo_alpha.txt").is_file()
                    assert not (repo_b / "created_in_repo_alpha.txt").exists()

                    # Also create a DONE (readonly) task in repo_a to verify DONE preservation
                    task_a_done_id = _extract_tool_payload(
                        await session.call_tool(
                            "create_task",
                            {"title": "Alpha research", "description": "Readonly", "lane": "readonly"},
                        )
                    )["task_id"]
                    run_a_done = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_worker",
                            {"task_id": task_a_done_id, "agent_name": "w-fast"},
                        )
                    )
                    wait_a_done = _extract_tool_payload(
                        await session.call_tool(
                            "wait_runs",
                            {"run_ids": [run_a_done["run_id"]], "timeout_seconds": 10.0},
                        )
                    )
                    assert wait_a_done["runs"][0]["task_status"] == "DONE"

                    # Repeated set_repo on the ALREADY-ACTIVE repo MUST NOT clear tasks
                    repeat_a = _extract_tool_payload(
                        await session.call_tool("set_repo", {"repo_path": str(repo_a)})
                    )
                    assert repeat_a["changed"] is False
                    assert repeat_a["cleared_task_count"] == 0
                    assert repeat_a["task_count"] == 2

                    # 3. Switch to repo_b while repo_a task is in REVIEW (no active run) -> allowed
                    set_b = _extract_tool_payload(
                        await session.call_tool("set_repo", {"repo_path": str(repo_b)})
                    )
                    assert set_b["active_repo"] == str(repo_b.resolve())
                    assert set_b["previous_repo"] == str(repo_a.resolve())
                    assert set_b["changed"] is True
                    assert set_b["task_count"] == 0
                    assert set_b["board_dir"] != set_a["board_dir"]

                    board_b = _extract_tool_payload(await session.call_tool("read_board", {}))
                    assert board_b["active_repo"] == str(repo_b.resolve())
                    assert board_b["tasks"] == []

                    # 4. Active run in repo_b blocks switching, deleting, and clearing
                    task_b_id = _extract_tool_payload(
                        await session.call_tool(
                            "create_task",
                            {"title": "Beta slow", "description": "Hold lock", "lane": "code"},
                        )
                    )["task_id"]
                    run_b = _extract_tool_payload(
                        await session.call_tool(
                            "dispatch_worker",
                            {"task_id": task_b_id, "agent_name": "w-slow"},
                        )
                    )
                    await _wait_for_file(ready_file, timeout=5.0)

                    assert (
                        await session.call_tool("set_repo", {"repo_path": str(repo_a)})
                    ).is_error
                    assert (
                        await session.call_tool("delete_task", {"task_id": task_b_id})
                    ).is_error
                    assert (
                        await session.call_tool("clear_board", {"include_done": False})
                    ).is_error

                    # Cancel active run in repo_b, then switch back to repo_a with keep_existing=True
                    await session.call_tool(
                        "cancel_run",
                        {"run_id": run_b["run_id"], "reason": "Switching repo"},
                    )
                    back_a_keep = _extract_tool_payload(
                        await session.call_tool(
                            "set_repo",
                            {"repo_path": str(repo_a), "keep_existing": True},
                        )
                    )
                    assert back_a_keep["active_repo"] == str(repo_a.resolve())
                    assert back_a_keep["cleared_task_count"] == 0
                    assert back_a_keep["task_count"] == 2

                    board_a_kept = _extract_tool_payload(await session.call_tool("read_board", {}))
                    assert {t["id"] for t in board_a_kept["tasks"]} == {task_a_id, task_a_done_id}

                    # 5. Switch to repo_b (clears Beta slow TODO) then back to repo_a with default
                    #    keep_existing=False -> clears REVIEW leftover, keeps DONE history!
                    back_b_clean = _extract_tool_payload(
                        await session.call_tool("set_repo", {"repo_path": str(repo_b)})
                    )
                    assert back_b_clean["cleared_task_count"] == 1
                    assert back_b_clean["task_count"] == 0

                    back_a_clean = _extract_tool_payload(
                        await session.call_tool("set_repo", {"repo_path": str(repo_a)})
                    )
                    assert back_a_clean["cleared_task_count"] == 1
                    assert back_a_clean["task_count"] == 1

                    board_a_clean = _extract_tool_payload(await session.call_tool("read_board", {}))
                    assert len(board_a_clean["tasks"]) == 1
                    assert board_a_clean["tasks"][0]["id"] == task_a_done_id
                    assert board_a_clean["tasks"][0]["status"] == "DONE"

                    # Code lane lock was released when REVIEW leftover was cleared -> new code task succeeds
                    fresh_code_id = _extract_tool_payload(
                        await session.call_tool(
                            "create_task",
                            {"title": "Fresh code", "description": "Should acquire code lane", "lane": "code"},
                        )
                    )["task_id"]
                    del_res = _extract_tool_payload(
                        await session.call_tool("delete_task", {"task_id": fresh_code_id})
                    )
                    assert del_res["deleted"] is True
                    assert del_res["task_id"] == fresh_code_id

                    # clear_board(include_done=True) removes remaining DONE task too
                    clear_all = _extract_tool_payload(
                        await session.call_tool("clear_board", {"include_done": True})
                    )
                    assert clear_all["deleted_count"] == 1
                    assert clear_all["remaining_task_count"] == 0
