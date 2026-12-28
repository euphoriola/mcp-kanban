"""CLI entrypoint for running the mcp-kanban server."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from mcp_kanban.config import load_config
from mcp_kanban.models import ConfigError
from mcp_kanban.web import create_app, create_uvicorn_server


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mcp-kanban",
        description="Single-process MCP Kanban orchestrator and Web dashboard.",
    )
    parser.add_argument(
        "--config",
        default="agents.yaml",
        help="Path to agents.yaml configuration file (default: agents.yaml).",
    )
    parser.add_argument(
        "--env",
        default=None,
        help="Path to .env file containing API key environment variables.",
    )
    parser.add_argument(
        "--repo",
        default=None,
        help="Optional initial target Git repository path (can also be set/switched at runtime via set_repo).",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Bind host address (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8765,
        help="Bind TCP port (default: 8765).",
    )
    parser.add_argument(
        "--log-level",
        default="info",
        choices=["critical", "error", "warning", "info", "debug", "trace"],
        help="Uvicorn log level (default: info).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        config = load_config(
            config_path=args.config,
            env_path=args.env,
            repo_override=args.repo,
        )
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    app = create_app(config=config, host=args.host)
    server = create_uvicorn_server(
        app,
        host=args.host,
        port=args.port,
        log_level=args.log_level,
    )
    try:
        server.run()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
