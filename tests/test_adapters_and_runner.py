"""Black-box acceptance tests for git_ops, prompts, CLI adapters, and RunManager."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from mcp_kanban.adapters import build_invocation
from mcp_kanban.config import REDACTED_PLACEHOLDER
from mcp_kanban.db import Database
from mcp_kanban.events import EventBroadcaster
from mcp_kanban.models import RunRole, RunStatus, TaskStatus
from mcp_kanban.prompts import build_verifier_prompt, build_worker_prompt
from mcp_kanban.runner import VERDICT_LINE_RE, RunManager


def _pid_is_alive(pid: int) -> bool:
    """Check cross-platform whether an OS process PID is still running."""
    if sys.platform == "win32":
        res = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
            capture_output=True,
            text=True,
            check=False,
        )
        return str(pid) in res.stdout
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


async def _wait_for_file(path: Path, timeout: float = 5.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file():
            content = path.read_text(encoding="utf-8").strip()
            if content:
                return content
        await asyncio.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for file {path}")


class TestAdapters:
    def test_claude_adapter_clears_anthropic_api_key_and_sets_token_and_p_flag(
        self, make_config, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ANTHROPIC_API_KEY", "stale-global-anthropic-key")
        cfg = make_config(
            env_vars={"TEST_ANTHROPIC_KEY": "sk-ant-custom-secret-123456"}
        )
        agent = cfg.get_agent("worker-code")
        secret = cfg.resolve_agent_secret(agent)

        inv = build_invocation(agent, "hello prompt", secret, tmp_path / "rt")
        assert "ANTHROPIC_API_KEY" not in inv.env
        assert inv.env["ANTHROPIC_BASE_URL"] == "https://anthropic.example.test"
        assert inv.env["ANTHROPIC_MODEL"] == "test-coder"
        assert inv.env["ANTHROPIC_AUTH_TOKEN"] == "sk-ant-custom-secret-123456"
        assert inv.argv[-2:] == ["-p", "hello prompt"]

        # Subscription claude also clears ANTHROPIC_API_KEY and sets no auth token
        sub_cfg = make_config(
            agents={
                "claude-sub": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                }
            }
        )
        sub_inv = build_invocation(
            sub_cfg.get_agent("claude-sub"), "sub prompt", None, tmp_path / "rt2"
        )
        assert "ANTHROPIC_API_KEY" not in sub_inv.env
        assert "ANTHROPIC_AUTH_TOKEN" not in sub_inv.env
        assert sub_inv.argv[-2:] == ["-p", "sub prompt"]

    def test_codex_adapter_api_key_vs_subscription_mode(
        self, make_config, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        monkeypatch.setenv("CODEX_HOME", str(tmp_path / "my_codex_home"))

        cfg = make_config(
            agents={
                "codex-key": {
                    "adapter": "codex",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "model": "gpt-5.3-codex",
                    "base_url": "https://codex.example.test/v1",
                    "api_key_env": "MY_CODEX_KEY",
                    "reasoning_effort": "high",
                },
                "codex-sub": {
                    "adapter": "codex",
                    "role": "verifier",
                    "allowed_lanes": ["code"],
                    "model": "gpt-5.3-codex",
                    "reasoning_effort": "medium",
                    "auth_mode": "subscription",
                },
            },
            env_vars={"MY_CODEX_KEY": "sk-codex-secret-987654"},
        )

        api_agent = cfg.get_agent("codex-key")
        api_inv = build_invocation(
            api_agent,
            "verify code",
            cfg.resolve_agent_secret(api_agent),
            tmp_path / "rt1",
        )
        assert api_inv.argv[:2] == ["codex", "exec"] or api_inv.argv[1] == "exec"
        assert "-m" in api_inv.argv and "gpt-5.3-codex" in api_inv.argv
        assert 'model_reasoning_effort="high"' in api_inv.argv
        assert 'openai_base_url="https://codex.example.test/v1"' in api_inv.argv
        assert api_inv.argv[-1] == "verify code"
        assert api_inv.env["OPENAI_API_KEY"] == "sk-codex-secret-987654"
        assert api_inv.env["MY_CODEX_KEY"] == "sk-codex-secret-987654"
        assert api_inv.env["OPENAI_BASE_URL"] == "https://codex.example.test/v1"

        sub_agent = cfg.get_agent("codex-sub")
        sub_inv = build_invocation(sub_agent, "review", None, tmp_path / "rt2")
        assert sub_inv.env["CODEX_HOME"] == str(tmp_path / "my_codex_home")
        assert "OPENAI_API_KEY" not in sub_inv.env

    def test_opencode_adapter_writes_ephemeral_config_without_plaintext_secret(
        self, make_config, tmp_path: Path
    ) -> None:
        secret = "sk-opencode-plaintext-secret-999"
        cfg = make_config(env_vars={"TEST_OPENAI_KEY": secret})
        agent = cfg.get_agent("worker-doc")
        runtime_dir = tmp_path / "runtime_opencode"

        inv = build_invocation(agent, "write docs", secret, runtime_dir)
        assert inv.argv[1:6] == ["run", "--standalone", "--auto", "-m", "test-doc"]
        assert inv.argv[-1] == "write docs"
        assert inv.env["OPENAI_API_KEY"] == secret
        assert inv.env["OPENAI_BASE_URL"] == "https://openai.example.test/v1"

        cfg_path = Path(inv.env["OPENCODE_CONFIG"])
        assert cfg_path.is_file()
        assert cfg_path in inv.cleanup_paths

        raw_json = cfg_path.read_text(encoding="utf-8")
        assert secret not in raw_json
        parsed = json.loads(raw_json)
        provider = parsed["provider"]["my-provider" if "my-provider" in parsed["provider"] else "openai"]
        assert provider["options"]["baseURL"] == "https://openai.example.test/v1"
        assert provider["options"]["apiKey"] == "{env:OPENAI_API_KEY}"

    def test_string_command_with_windows_backslashes_and_cmd_shim_resolves(
        self, make_config, mock_cli_script, tmp_path: Path
    ) -> None:
        cmd_argv = mock_cli_script(
            "import sys\nprint('[PROGRESS] shim ok')\n",
            name="win_shim_cli",
            as_cmd_shim=True,
        )
        # Quote path with Windows backslashes as a single string command
        cmd_str = f'"{cmd_argv[0]}" --extra-flag'
        cfg = make_config(
            agents={
                "shim-worker": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "command": cmd_str,
                    "auth_mode": "subscription",
                }
            }
        )
        inv = build_invocation(cfg.get_agent("shim-worker"), "do work", None, tmp_path / "rt")
        assert inv.argv[0].lower().endswith((".cmd", ".py", ".exe")) or Path(inv.argv[0]).exists()
        assert inv.argv[1:] == ["--extra-flag", "-p", "do work"]


class TestPrompts:
    def test_worker_prompt_includes_review_feedback_and_lane_rules(
        self, db: Database
    ) -> None:
        t_code, _ = db.create_task(
            "Fix parser",
            "Handle empty input",
            acceptance_criteria="Unit tests pass",
            lane="code",
        )
        with db.write_tx() as conn:
            conn.execute(
                "UPDATE tasks SET review_feedback = ? WHERE id = ?",
                ("Fix boundary check on line 42", t_code.id),
            )
        t_code = db.get_task(t_code.id)

        prompt_code = build_worker_prompt(t_code, extra_instruction="Check edge cases")
        assert "[PREVIOUS REVIEW FEEDBACK]" in prompt_code
        assert "Fix boundary check on line 42" in prompt_code
        assert "Check edge cases" in prompt_code
        assert "[PROGRESS]" in prompt_code

        t_doc, _ = db.create_task("Update README", "Document flags", lane="doc")
        assert "documentation paths" in build_worker_prompt(t_doc).lower()

        t_ro, _ = db.create_task("Audit deps", "List outdated packages", lane="readonly")
        assert "do not modify" in build_worker_prompt(t_ro).lower()

    def test_verifier_prompt_examples_do_not_falsely_trigger_verdict_regex(
        self, db: Database
    ) -> None:
        t, _ = db.create_task("Implement X", "Details", lane="code")
        prompt = build_verifier_prompt(t, changed_files=["src/x.py", "tests/test_x.py"])
        assert "src/x.py" in prompt
        assert "tests/test_x.py" in prompt

        for line in prompt.splitlines():
            assert VERDICT_LINE_RE.match(line.strip()) is None


class TestRunManagerEndToEnd:
    async def test_worker_progress_redaction_and_overlong_stdout_line(
        self, db: Database, make_config, mock_cli_script, tmp_git_repo: Path
    ) -> None:
        secret = "sk-ant-super-secret-value-987654"
        cmd = mock_cli_script(
            f"""
            import os, pathlib, sys
            print("[PROGRESS] starting with token=" + os.environ.get("ANTHROPIC_AUTH_TOKEN", ""), flush=True)
            sys.stderr.write("stderr token=" + os.environ.get("ANTHROPIC_AUTH_TOKEN", "") + "\\n")
            sys.stderr.flush()
            # Emit > 1.2 MiB single line to exercise STREAM_READ_LIMIT draining
            print("BIG:" + ("x" * (1200 * 1024)), flush=True)
            pathlib.Path("feature.py").write_text("VALUE = 1\\n", encoding="utf-8")
            print("[PROGRESS] finished feature.py", flush=True)
            """,
            name="worker_progress_big",
            as_cmd_shim=True,
        )
        cfg = make_config(
            agents={
                "worker-code": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "api_key_env": "TEST_ANTHROPIC_KEY",
                    "command": cmd,
                }
            },
            env_vars={"TEST_ANTHROPIC_KEY": secret},
        )
        broadcaster = EventBroadcaster()
        manager = RunManager(cfg, db, broadcaster)

        task, _ = db.create_task("Add feature", "Create feature.py", lane="code")
        seen_events: list[tuple[str, str]] = []

        async with broadcaster.subscription() as queue:
            run = await manager.start_worker(task.id, "worker-code")
            res = await manager.wait_runs([run.id], timeout_seconds=10.0)
            while not queue.empty():
                ev = queue.get_nowait()
                seen_events.append((ev.event_type, ev.summary))

        assert res["completed"] is True
        run_info = res["runs"][0]
        assert run_info["status"] == "SUCCEEDED"
        assert run_info["task_status"] == "REVIEW"
        assert run_info["changed_files"] == ["feature.py"]
        assert run_info["latest_progress"] == "finished feature.py"

        # Log exists with secrets redacted and overlong line intact
        log_file = cfg.logs_dir / f"{run.id}.log"
        assert log_file.is_file()
        log_text = log_file.read_text(encoding="utf-8")
        assert secret not in log_text
        assert REDACTED_PLACEHOLDER in log_text
        assert "stderr token=" in log_text
        assert ("x" * 1024) in log_text

        # Events table and broadcaster never contain plaintext secret
        db_events = db.list_events(limit=50)
        assert any(e.event_type == "PROGRESS" and e.summary == "finished feature.py" for e in db_events)
        assert all(secret not in e.summary for e in db_events)
        assert any(etype == "PROGRESS" and "finished feature.py" in summ for etype, summ in seen_events)
        assert all(secret not in summ for _, summ in seen_events)

    async def test_opencode_ephemeral_config_cleaned_up_after_run(
        self, db: Database, make_config, mock_cli_script
    ) -> None:
        cmd = mock_cli_script(
            """
            import os, pathlib, sys
            cfg_path = pathlib.Path(os.environ["OPENCODE_CONFIG"])
            assert cfg_path.is_file()
            assert "sk-opencode-secret-555555" not in cfg_path.read_text(encoding="utf-8")
            pathlib.Path("README.md").write_text("# Updated\\n", encoding="utf-8")
            print("[PROGRESS] updated README", flush=True)
            """,
            name="opencode_mock",
        )
        cfg = make_config(
            agents={
                "worker-doc": {
                    "adapter": "opencode",
                    "role": "worker",
                    "allowed_lanes": ["doc", "readonly"],
                    "model": "my-provider/deepseek-v3",
                    "base_url": "https://chat.example.test/v1",
                    "api_key_env": "TEST_OPENAI_KEY",
                    "command": cmd,
                }
            },
            env_vars={"TEST_OPENAI_KEY": "sk-opencode-secret-555555"},
        )
        manager = RunManager(cfg, db, EventBroadcaster())
        task, _ = db.create_task("Update docs", "Edit README", lane="doc")
        run = await manager.start_worker(task.id, "worker-doc")
        res = await manager.wait_runs([run.id], timeout_seconds=10.0)

        assert res["runs"][0]["status"] == "SUCCEEDED"
        assert res["runs"][0]["task_status"] == "REVIEW"
        assert not (cfg.runtime_dir / run.id / "opencode.json").exists()
        assert not (cfg.runtime_dir / run.id).exists()

    async def test_changed_files_ignores_preexisting_dirty_files_across_lanes(
        self, db: Database, make_config, mock_cli_script, tmp_git_repo: Path
    ) -> None:
        # Pre-existing dirty untracked file in repo before any run starts
        (tmp_git_repo / "preexisting_dirty.txt").write_text("dirty\n", encoding="utf-8")

        code_cmd = mock_cli_script(
            """
            import pathlib
            pathlib.Path("app.py").write_text("print('hi')\\n", encoding="utf-8")
            print("[PROGRESS] wrote app.py", flush=True)
            """,
            name="code_dirty_test",
        )
        doc_cmd = mock_cli_script(
            """
            import pathlib
            pathlib.Path("GUIDE.md").write_text("# Guide\\n", encoding="utf-8")
            print("[PROGRESS] wrote GUIDE.md", flush=True)
            """,
            name="doc_dirty_test",
        )
        cfg = make_config(
            agents={
                "w-code": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": code_cmd,
                },
                "w-doc": {
                    "adapter": "opencode",
                    "role": "worker",
                    "allowed_lanes": ["doc"],
                    "auth_mode": "subscription",
                    "command": doc_cmd,
                },
            }
        )
        manager = RunManager(cfg, db, EventBroadcaster())

        t_code, _ = db.create_task("Code", "Write app.py", lane="code")
        r_code = await manager.start_worker(t_code.id, "w-code")
        res_code = await manager.wait_runs([r_code.id], timeout_seconds=10.0)
        assert res_code["runs"][0]["changed_files"] == ["app.py"]

        # Code task is now in REVIEW with app.py dirty in worktree; doc worker must only report GUIDE.md
        t_doc, _ = db.create_task("Doc", "Write GUIDE.md", lane="doc")
        r_doc = await manager.start_worker(t_doc.id, "w-doc")
        res_doc = await manager.wait_runs([r_doc.id], timeout_seconds=10.0)
        assert res_doc["runs"][0]["changed_files"] == ["GUIDE.md"]

    async def test_readonly_worker_transitions_directly_to_done(
        self, db: Database, make_config, mock_cli_script
    ) -> None:
        cmd = mock_cli_script(
            "print('[PROGRESS] analysis complete', flush=True)\n",
            name="readonly_worker",
        )
        cfg = make_config(
            agents={
                "w-ro": {
                    "adapter": "opencode",
                    "role": "worker",
                    "allowed_lanes": ["readonly"],
                    "auth_mode": "subscription",
                    "command": cmd,
                }
            }
        )
        manager = RunManager(cfg, db, EventBroadcaster())
        t, _ = db.create_task("Readonly task", "Inspect", lane="readonly")
        run = await manager.start_worker(t.id, "w-ro")
        res = await manager.wait_runs([run.id], timeout_seconds=10.0)
        assert res["runs"][0]["status"] == "SUCCEEDED"
        assert res["runs"][0]["task_status"] == "DONE"

    async def test_verifier_fail_feedback_retry_pass_and_missing_pass_fallback(
        self, db: Database, make_config, mock_cli_script
    ) -> None:
        # Worker records its prompt into a file so we can verify review_feedback injection on retry
        prompt_dump = Path(db.db_path).parent / "last_worker_prompt.txt"
        worker_cmd = mock_cli_script(
            f"""
            import pathlib, sys
            pathlib.Path({str(prompt_dump)!r}).write_text(sys.argv[-1], encoding="utf-8")
            pathlib.Path("impl.py").write_text("x = 1\\n", encoding="utf-8")
            print("[PROGRESS] worker done", flush=True)
            """,
            name="retry_worker",
        )
        fail_verifier_cmd = mock_cli_script(
            """
            print("[PROGRESS] checking diff", flush=True)
            print("[VERDICT: FAIL] Missing docstring", flush=True)
            print("Add type annotations", flush=True)
            """,
            name="fail_verifier",
        )
        missing_verdict_cmd = mock_cli_script(
            """
            print("Looks okay maybe", flush=True)
            """,
            name="missing_verdict_verifier",
        )
        pass_verifier_cmd = mock_cli_script(
            """
            # Echo indented example line that must NOT trigger PASS prematurely, then emit real PASS
            print("  - [VERDICT: FAIL] example only", flush=True)
            print("[PROGRESS] all checks green", flush=True)
            print("[VERDICT: PASS]", flush=True)
            """,
            name="pass_verifier",
        )

        cfg = make_config(
            agents={
                "w-code": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": worker_cmd,
                },
                "v-fail": {
                    "adapter": "codex",
                    "role": "verifier",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": fail_verifier_cmd,
                },
                "v-missing": {
                    "adapter": "codex",
                    "role": "verifier",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": missing_verdict_cmd,
                },
                "v-pass": {
                    "adapter": "codex",
                    "role": "verifier",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": pass_verifier_cmd,
                },
            }
        )
        manager = RunManager(cfg, db, EventBroadcaster())
        task, _ = db.create_task("Build module", "Create impl.py", lane="code")

        # Attempt 1: worker -> REVIEW -> v-fail -> TODO with multi-line review_feedback
        r1 = await manager.start_worker(task.id, "w-code")
        await manager.wait_runs([r1.id], timeout_seconds=10.0)
        rv1 = await manager.start_verifier(task.id, "v-fail")
        res_v1 = await manager.wait_runs([rv1.id], timeout_seconds=10.0)
        assert res_v1["runs"][0]["task_status"] == "TODO"
        assert "Missing docstring" in res_v1["runs"][0]["review_feedback"]
        assert "Add type annotations" in res_v1["runs"][0]["review_feedback"]

        # Attempt 2: worker prompt receives PREVIOUS REVIEW FEEDBACK -> v-missing -> fallback feedback
        r2 = await manager.start_worker(task.id, "w-code")
        await manager.wait_runs([r2.id], timeout_seconds=10.0)
        worker_retry_prompt = prompt_dump.read_text(encoding="utf-8")
        assert "[PREVIOUS REVIEW FEEDBACK]" in worker_retry_prompt
        assert "Missing docstring" in worker_retry_prompt

        rv2 = await manager.start_verifier(task.id, "v-missing")
        res_v2 = await manager.wait_runs([rv2.id], timeout_seconds=10.0)
        assert res_v2["runs"][0]["task_status"] == "TODO"
        assert "without an explicit [VERDICT: PASS]" in res_v2["runs"][0]["review_feedback"]

        # Attempt 3: worker -> v-pass -> DONE
        r3 = await manager.start_worker(task.id, "w-code")
        await manager.wait_runs([r3.id], timeout_seconds=10.0)
        rv3 = await manager.start_verifier(task.id, "v-pass")
        res_v3 = await manager.wait_runs([rv3.id], timeout_seconds=10.0)
        assert res_v3["runs"][0]["status"] == "SUCCEEDED"
        assert res_v3["runs"][0]["task_status"] == "DONE"

    async def test_timeout_kills_process_tree_and_restores_status(
        self, db: Database, make_config, mock_cli_script, tmp_path: Path
    ) -> None:
        child_pid_file = tmp_path / "timeout_child.pid"
        cmd = mock_cli_script(
            f"""
            import pathlib, subprocess, sys, time
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
            pathlib.Path({str(child_pid_file)!r}).write_text(str(child.pid), encoding="utf-8")
            print("[PROGRESS] spawned child", flush=True)
            time.sleep(60)
            """,
            name="hang_with_child",
        )
        cfg = make_config(
            agents={
                "w-timeout": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "auth_mode": "subscription",
                    "command": cmd,
                }
            }
        )
        # Override timeout_minutes on the in-memory AgentConfig to ~0.4s without mutating src/
        cfg.agents["w-timeout"].timeout_minutes = 0.007  # type: ignore[assignment]
        manager = RunManager(cfg, db, EventBroadcaster())

        task, _ = db.create_task("Slow task", "Will timeout", lane="code")
        run = await manager.start_worker(task.id, "w-timeout")
        child_pid = int(await _wait_for_file(child_pid_file, timeout=5.0))

        res = await manager.wait_runs([run.id], timeout_seconds=10.0)
        assert res["completed"] is True
        assert res["runs"][0]["status"] == "FAILED"
        assert res["runs"][0]["task_status"] == "TODO"
        assert "timed out" in res["runs"][0]["summary"].lower()

        # Verify child process spawned by the CLI is also dead
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and _pid_is_alive(child_pid):
            await asyncio.sleep(0.05)
        assert not _pid_is_alive(child_pid)

    async def test_cancel_run_kills_process_tree_for_worker_and_verifier(
        self, db: Database, make_config, mock_cli_script, tmp_path: Path
    ) -> None:
        child_pid_file = tmp_path / "cancel_child.pid"
        slow_cmd = mock_cli_script(
            f"""
            import pathlib, subprocess, sys, time
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
            pathlib.Path({str(child_pid_file)!r}).write_text(str(child.pid), encoding="utf-8")
            print("[PROGRESS] running", flush=True)
            time.sleep(60)
            """,
            name="cancel_with_child",
        )
        fast_worker_cmd = mock_cli_script(
            "print('[PROGRESS] worker finished', flush=True)\n",
            name="fast_worker",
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
        broadcaster = EventBroadcaster()
        manager = RunManager(cfg, db, broadcaster)

        # 1. Cancel running Worker -> restores TODO and kills child process
        t_w, _ = db.create_task("Cancel worker", "Details", lane="code")
        rw = await manager.start_worker(t_w.id, "w-slow")
        child_pid_w = int(await _wait_for_file(child_pid_file, timeout=5.0))
        child_pid_file.unlink()

        task_after, run_after = await manager.cancel_run(rw.id, reason="Abort worker")
        assert run_after.status == RunStatus.CANCELED
        assert task_after.status == TaskStatus.TODO
        assert not _pid_is_alive(child_pid_w)

        # 2. Cancel running Verifier -> preserves REVIEW and kills child process
        rw_fast = await manager.start_worker(t_w.id, "w-fast")
        await manager.wait_runs([rw_fast.id], timeout_seconds=10.0)
        assert db.get_task(t_w.id).status == TaskStatus.REVIEW

        rv = await manager.start_verifier(t_w.id, "v-slow")
        child_pid_v = int(await _wait_for_file(child_pid_file, timeout=5.0))

        v_task_after, v_run_after = await manager.cancel_run(rv.id, reason="Abort verifier")
        assert v_run_after.status == RunStatus.CANCELED
        assert v_task_after.status == TaskStatus.REVIEW
        assert not _pid_is_alive(child_pid_v)

        # 3. Cancel immediately after start_worker (mid-startup race)
        t_race, _ = db.create_task("Race cancel", "Details", lane="doc")
        cfg.agents["w-doc-slow"] = cfg.agents["w-slow"].model_copy(
            update={"name": "w-doc-slow", "allowed_lanes": ["doc"]}
        )
        r_race = await manager.start_worker(t_race.id, "w-doc-slow")
        race_task, race_run = await manager.cancel_run(r_race.id, reason="Immediate abort")
        assert race_run.status == RunStatus.CANCELED
        assert race_task.status == TaskStatus.TODO
