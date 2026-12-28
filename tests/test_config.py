"""Black-box acceptance tests for configuration loading, secret isolation, and redaction."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
import yaml

from mcp_kanban.config import REDACTED_PLACEHOLDER, SecretRedactor, load_config
from mcp_kanban.models import ConfigError, Lane, RunRole


class TestConfigLoadingAndAuthDefaults:
    def test_load_example_style_config_and_resolve_relative_paths(
        self, tmp_path: Path, tmp_git_repo: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("CN_ANTHROPIC_KEY", raising=False)
        monkeypatch.delenv("CN_OPENAI_KEY", raising=False)

        cfg_dir = tmp_path / "workspace"
        cfg_dir.mkdir()
        rel_repo = os.path.relpath(tmp_git_repo, cfg_dir)

        cfg_file = cfg_dir / "agents.yaml"
        cfg_file.write_text(
            yaml.safe_dump(
                {
                    "repo": rel_repo,
                    "default_timeout_minutes": 20,
                    "agents": {
                        "worker-code-claude": {
                            "adapter": "claude",
                            "role": "worker",
                            "allowed_lanes": ["code"],
                            "model": "qwen3-coder-plus",
                            "base_url": "https://anthropic.example.test",
                            "api_key_env": "CN_ANTHROPIC_KEY",
                            "description": "Primary code worker",
                        },
                        "worker-doc-opencode": {
                            "adapter": "opencode",
                            "role": "worker",
                            "allowed_lanes": ["doc", "readonly"],
                            "model": "my-provider/deepseek-v3",
                            "base_url": "https://openai.example.test/v1",
                            "api_key_env": "CN_OPENAI_KEY",
                            "description": "Doc and research worker",
                        },
                        "verifier-codex": {
                            "adapter": "codex",
                            "role": "verifier",
                            "allowed_lanes": ["code", "doc"],
                            "model": "gpt-5.3-codex",
                            "reasoning_effort": "high",
                            "description": "Independent verifier",
                        },
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        env_file = cfg_dir / ".env"
        env_file.write_text(
            "CN_ANTHROPIC_KEY=sk-ant-secret-123456\nCN_OPENAI_KEY=sk-openai-secret-987654\n",
            encoding="utf-8",
        )

        cfg = load_config(cfg_file)
        assert cfg.repo == tmp_git_repo.resolve()
        assert cfg.board_dir == (cfg_dir / ".board").resolve()
        assert cfg.db_path == (cfg_dir / ".board" / "kanban.db").resolve()
        assert cfg.logs_dir == (cfg_dir / ".board" / "logs").resolve()
        assert cfg.default_timeout_minutes == 20

        # auth_mode defaults: api_key when api_key_env present, subscription otherwise
        assert cfg.get_agent("worker-code-claude").auth_mode == "api_key"
        assert cfg.get_agent("worker-doc-opencode").auth_mode == "api_key"
        assert cfg.get_agent("verifier-codex").auth_mode == "subscription"

        assert cfg.resolve_agent_secret(cfg.get_agent("worker-code-claude")) == "sk-ant-secret-123456"
        assert cfg.resolve_agent_secret(cfg.get_agent("worker-doc-opencode")) == "sk-openai-secret-987654"
        assert cfg.resolve_agent_secret(cfg.get_agent("verifier-codex")) is None

    def test_auth_mode_api_key_without_api_key_env_raises_config_error(
        self, make_config
    ) -> None:
        with pytest.raises(ConfigError, match="api_key_env"):
            make_config(
                agents={
                    "bad-agent": {
                        "adapter": "claude",
                        "role": "worker",
                        "allowed_lanes": ["code"],
                        "auth_mode": "api_key",
                    }
                }
            )

    def test_repo_override_takes_precedence_over_yaml_repo(
        self, tmp_path: Path, tmp_git_repo: Path, make_config
    ) -> None:
        other_repo = tmp_path / "other_repo"
        other_repo.mkdir()
        cfg = make_config(
            repo=tmp_path / "nonexistent-yaml-repo",
            repo_override=other_repo,
            verify_repo=True,
        )
        assert cfg.repo == other_repo.resolve()

    @pytest.mark.parametrize(
        "bad_agents",
        [
            {},
            {
                "empty-lanes": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": [],
                }
            },
            {
                "bad-timeout": {
                    "adapter": "claude",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                    "timeout_minutes": 0,
                }
            },
            {
                "bad-adapter": {
                    "adapter": "unknown-cli",
                    "role": "worker",
                    "allowed_lanes": ["code"],
                }
            },
        ],
    )
    def test_invalid_agent_definitions_raise_config_error(
        self, make_config, bad_agents: dict
    ) -> None:
        with pytest.raises(ConfigError):
            make_config(agents=bad_agents)

    def test_missing_repo_raises_config_error_when_verified(
        self, tmp_path: Path, make_config
    ) -> None:
        with pytest.raises(ConfigError, match="does not exist"):
            make_config(repo=tmp_path / "does-not-exist", verify_repo=True)

    def test_omitted_repo_is_allowed_for_dynamic_runtime_selection(
        self, tmp_path: Path, make_config
    ) -> None:
        cfg = make_config(omit_repo=True, verify_repo=True)
        assert cfg.repo is None
        assert cfg.board_dir is not None

        repo_a = tmp_path / "alpha"
        repo_b = tmp_path / "beta"
        repo_a.mkdir()
        repo_b.mkdir()
        dir_a = cfg.repo_board_dir(repo_a)
        dir_b = cfg.repo_board_dir(repo_b)
        assert dir_a != dir_b
        assert dir_a.parent == (cfg.board_dir / "repos").resolve()
        assert dir_a.name.startswith("alpha-")
        assert dir_b.name.startswith("beta-")


class TestEnvIsolationAndPublicInfo:
    def test_dotenv_does_not_leak_into_os_environ_and_os_environ_overrides_dotenv(
        self, make_config, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("TEST_ANTHROPIC_KEY", raising=False)
        monkeypatch.setenv("TEST_OPENAI_KEY", "from-process-env-override-999")

        cfg = make_config(
            env_vars={
                "TEST_ANTHROPIC_KEY": "from-dotenv-secret-111111",
                "TEST_OPENAI_KEY": "from-dotenv-shadowed-222222",
                "EXTRA_DOTENV_TOKEN": "extra-secret-value-333333",
            }
        )

        # .env MUST NOT mutate os.environ
        assert "TEST_ANTHROPIC_KEY" not in os.environ
        assert "EXTRA_DOTENV_TOKEN" not in os.environ
        assert os.environ["TEST_OPENAI_KEY"] == "from-process-env-override-999"

        # Process env overrides .env for the same variable
        assert (
            cfg.resolve_agent_secret(cfg.get_agent("worker-code"))
            == "from-dotenv-secret-111111"
        )
        assert (
            cfg.resolve_agent_secret(cfg.get_agent("worker-doc"))
            == "from-process-env-override-999"
        )

    def test_missing_required_secret_raises_config_error_with_var_name_only(
        self, make_config, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("TEST_ANTHROPIC_KEY", raising=False)
        monkeypatch.delenv("TEST_OPENAI_KEY", raising=False)

        cfg = make_config(env_vars={})
        with pytest.raises(ConfigError) as exc_info:
            cfg.resolve_agent_secret(cfg.get_agent("worker-code"))
        assert "TEST_ANTHROPIC_KEY" in str(exc_info.value)

    def test_public_agents_and_to_public_info_never_expose_secrets_or_env_names(
        self, make_config, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TEST_ANTHROPIC_KEY", "super-secret-anthropic-token-value")
        monkeypatch.setenv("TEST_OPENAI_KEY", "super-secret-openai-token-value")

        cfg = make_config(
            env_vars={
                "TEST_ANTHROPIC_KEY": "super-secret-anthropic-token-value",
                "TEST_OPENAI_KEY": "super-secret-openai-token-value",
            }
        )

        public_list = cfg.public_agents()
        assert len(public_list) == 3

        serialized = [info.model_dump(mode="json") for info in public_list]
        for item in serialized:
            assert set(item.keys()) == {
                "name",
                "adapter",
                "role",
                "allowed_lanes",
                "model",
                "description",
            }

        public_text = repr(serialized)
        for sensitive in (
            "super-secret-anthropic-token-value",
            "super-secret-openai-token-value",
            "TEST_ANTHROPIC_KEY",
            "TEST_OPENAI_KEY",
            "https://anthropic.example.test",
            "https://openai.example.test/v1",
        ):
            assert sensitive not in public_text

        cfg_dump_text = repr(cfg.model_dump(mode="json")) + repr(cfg)
        for secret_val in (
            "super-secret-anthropic-token-value",
            "super-secret-openai-token-value",
        ):
            assert secret_val not in cfg_dump_text

        first = cfg.get_agent("worker-code").to_public_info()
        assert first.role == RunRole.WORKER
        assert first.allowed_lanes == [Lane.CODE]


class TestSecretRedactor:
    def test_redacts_secrets_gte_8_chars_and_preserves_short_words(self) -> None:
        redactor = SecretRedactor(
            [
                "short",       # < 8 chars: ignored
                "1234567",     # 7 chars: ignored
                "sk-secret-abcd",
                "sk-secret-abcd-longer-token",
            ]
        )

        text = (
            "status short ok 1234567 token1=sk-secret-abcd-longer-token "
            "token2=sk-secret-abcd done"
        )
        redacted = redactor.redact(text)

        assert "sk-secret-abcd-longer-token" not in redacted
        assert "sk-secret-abcd" not in redacted
        assert "short" in redacted
        assert "1234567" in redacted
        assert redacted.count(REDACTED_PLACEHOLDER) == 2
        assert "-longer-token" not in redacted

    def test_config_redactor_covers_both_dotenv_and_process_env_secrets(
        self, make_config, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TEST_OPENAI_KEY", "env-override-secret-888888")
        cfg = make_config(
            env_vars={
                "TEST_ANTHROPIC_KEY": "dotenv-only-secret-777777",
                "TEST_OPENAI_KEY": "dotenv-shadowed-secret-666666",
            }
        )

        sample = (
            "leaked A=dotenv-only-secret-777777 "
            "B=dotenv-shadowed-secret-666666 "
            "C=env-override-secret-888888 normal=workspace"
        )
        cleaned = cfg.redactor.redact(sample)
        assert "dotenv-only-secret-777777" not in cleaned
        assert "dotenv-shadowed-secret-666666" not in cleaned
        assert "env-override-secret-888888" not in cleaned
        assert "normal=workspace" in cleaned
        assert cleaned.count(REDACTED_PLACEHOLDER) == 3
