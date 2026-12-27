"""Read-only Git worktree snapshot, change detection, and diff helpers."""

from __future__ import annotations

import asyncio
import codecs
import subprocess
from pathlib import Path

WorktreeSnapshot = dict[str, tuple[str, int | None, int | None]]


def _run_git(repo_path: Path, args: list[str]) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        ["git", "-C", str(repo_path), *args],
        capture_output=True,
        check=False,
    )


def _decode_utf8(data: bytes) -> str:
    return data.decode("utf-8", errors="replace")


def _unquote_git_path(raw: str) -> str:
    """Unescape C-style quoted Git paths if Git quoted special characters."""
    if len(raw) >= 2 and raw.startswith('"') and raw.endswith('"'):
        inner = raw[1:-1]
        try:
            unescaped_bytes = codecs.escape_decode(inner.encode("latin-1"))[0]
            return unescaped_bytes.decode("utf-8", errors="replace")
        except Exception:
            return inner
    return raw


def _stat_entry(
    repo_path: Path,
    rel_path: str,
    status_code: str,
) -> tuple[str, int | None, int | None]:
    target = repo_path / rel_path
    try:
        st = target.lstat()
    except OSError:
        return (status_code, None, None)
    return (status_code, st.st_mtime_ns, st.st_size)


def _parse_porcelain_entries(output: str) -> list[tuple[str, list[str]]]:
    """Parse `git status --porcelain -uall` output into (status_code, paths)."""
    entries: list[tuple[str, list[str]]] = []
    for line in output.splitlines():
        if len(line) < 4:
            continue
        status_code = line[:2]
        path_part = line[3:]
        if ("R" in status_code or "C" in status_code) and " -> " in path_part:
            old_raw, new_raw = path_part.split(" -> ", 1)
            old_path = _unquote_git_path(old_raw).replace("\\", "/")
            new_path = _unquote_git_path(new_raw).replace("\\", "/")
            entries.append((status_code, [new_path, old_path]))
        else:
            rel_path = _unquote_git_path(path_part).replace("\\", "/")
            entries.append((status_code, [rel_path]))
    return entries


def snapshot_worktree(repo_path: Path) -> WorktreeSnapshot:
    """Capture current dirty/untracked/renamed paths with (status, mtime_ns, size)."""
    proc = _run_git(
        repo_path,
        ["-c", "core.quotePath=false", "status", "--porcelain", "-uall"],
    )
    if proc.returncode != 0:
        err = _decode_utf8(proc.stderr).strip()
        raise RuntimeError(f"git status failed in {repo_path}: {err}")

    output = _decode_utf8(proc.stdout)
    snapshot: WorktreeSnapshot = {}
    for status_code, paths in _parse_porcelain_entries(output):
        for rel_path in paths:
            snapshot[rel_path] = _stat_entry(repo_path, rel_path, status_code)
    return snapshot


def detect_changed_files(
    repo_path: Path,
    before_snapshot: WorktreeSnapshot,
) -> list[str]:
    """Return sorted relative paths created, deleted, or modified since before_snapshot."""
    after_snapshot = snapshot_worktree(repo_path)
    changed: set[str] = set()

    for rel_path, after_meta in after_snapshot.items():
        if rel_path not in before_snapshot or before_snapshot[rel_path] != after_meta:
            changed.add(rel_path)

    for rel_path in before_snapshot:
        if rel_path not in after_snapshot:
            changed.add(rel_path)

    return sorted(changed)


def get_diff(repo_path: Path, max_bytes: int = 200_000) -> dict[str, object]:
    """Return read-only git diff (plus untracked summary), safely truncated to max_bytes."""
    if max_bytes < 0:
        raise ValueError("max_bytes must be >= 0")

    head_check = _run_git(repo_path, ["rev-parse", "--verify", "HEAD"])
    parts: list[str] = []

    if head_check.returncode == 0:
        diff_proc = _run_git(repo_path, ["diff", "HEAD"])
        if diff_proc.returncode == 0:
            diff_text = _decode_utf8(diff_proc.stdout)
            if diff_text:
                parts.append(diff_text.rstrip("\n"))
    else:
        cached_proc = _run_git(repo_path, ["diff", "--cached"])
        if cached_proc.returncode == 0:
            cached_text = _decode_utf8(cached_proc.stdout)
            if cached_text:
                parts.append(cached_text.rstrip("\n"))
        unstaged_proc = _run_git(repo_path, ["diff"])
        if unstaged_proc.returncode == 0:
            unstaged_text = _decode_utf8(unstaged_proc.stdout)
            if unstaged_text:
                parts.append(unstaged_text.rstrip("\n"))

    status_proc = _run_git(
        repo_path,
        ["-c", "core.quotePath=false", "status", "--porcelain", "-uall"],
    )
    if status_proc.returncode == 0:
        untracked_lines: list[str] = []
        for status_code, paths in _parse_porcelain_entries(_decode_utf8(status_proc.stdout)):
            if status_code == "??" and paths:
                untracked_lines.append(f"  {paths[0]}")
        if untracked_lines:
            parts.append("Untracked files:\n" + "\n".join(untracked_lines))

    full_text = "\n\n".join(part for part in parts if part)
    if full_text:
        full_text += "\n"

    raw_bytes = full_text.encode("utf-8")
    total_bytes = len(raw_bytes)
    if total_bytes > max_bytes:
        truncated = True
        diff_out = raw_bytes[:max_bytes].decode("utf-8", errors="ignore")
    else:
        truncated = False
        diff_out = full_text

    return {
        "diff": diff_out,
        "truncated": truncated,
        "total_bytes": total_bytes,
    }


async def async_snapshot_worktree(repo_path: Path) -> WorktreeSnapshot:
    """Async wrapper for snapshot_worktree."""
    return await asyncio.to_thread(snapshot_worktree, repo_path)


async def async_detect_changed_files(
    repo_path: Path,
    before_snapshot: WorktreeSnapshot,
) -> list[str]:
    """Async wrapper for detect_changed_files."""
    return await asyncio.to_thread(detect_changed_files, repo_path, before_snapshot)


async def async_get_diff(repo_path: Path, max_bytes: int = 200_000) -> dict[str, object]:
    """Async wrapper for get_diff."""
    return await asyncio.to_thread(get_diff, repo_path, max_bytes)
