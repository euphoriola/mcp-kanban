"""Prompt builders for Worker and Verifier CLI subprocesses."""

from __future__ import annotations

from mcp_kanban.models import Lane, Task


def build_worker_prompt(task: Task, extra_instruction: str = "") -> str:
    """Build the headless Worker prompt including feedback, lane rules, and [PROGRESS] protocol."""
    sections: list[str] = [
        "You are executing a Kanban Worker task in the target Git repository.",
        "",
        f"Task ID: {task.id}",
        f"Title: {task.title}",
        f"Lane: {task.lane.value}",
        "",
        "Description:",
        task.description.strip(),
    ]

    if task.acceptance_criteria.strip():
        sections.extend([
            "",
            "Acceptance Criteria:",
            task.acceptance_criteria.strip(),
        ])

    if task.review_feedback.strip():
        sections.extend([
            "",
            "[PREVIOUS REVIEW FEEDBACK]",
            "Your previous attempt did not pass verification. You MUST address every item below:",
            task.review_feedback.strip(),
        ])

    if task.lane == Lane.DOC:
        sections.extend([
            "",
            "Lane Constraint (doc):",
            "- Only create or modify documentation paths (e.g. docs/, README, markdown files). Do NOT modify application source code.",
        ])
    elif task.lane == Lane.READONLY:
        sections.extend([
            "",
            "Lane Constraint (readonly):",
            "- This is a read-only research/analysis task. Do NOT modify, create, or delete any repository files.",
        ])

    if extra_instruction.strip():
        sections.extend([
            "",
            "Additional Instruction:",
            extra_instruction.strip(),
        ])

    sections.extend([
        "",
        "Output Protocol:",
        "- Whenever you reach a key milestone or encounter a blocker, emit a concise single-line progress update on stdout starting at column 0 with `[PROGRESS]`, for example:",
        "  - [PROGRESS] Implemented input validation and started running unit tests",
    ])

    return "\n".join(sections)


def build_verifier_prompt(
    task: Task,
    changed_files: list[str],
    extra_instruction: str = "",
) -> str:
    """Build the headless Verifier prompt with changed files, inspection rules, and verdict protocol."""
    sections: list[str] = [
        "You are an independent Kanban Verifier reviewing completed work in the target Git repository.",
        "",
        f"Task ID: {task.id}",
        f"Title: {task.title}",
        f"Lane: {task.lane.value}",
        "",
        "Description:",
        task.description.strip(),
    ]

    if task.acceptance_criteria.strip():
        sections.extend([
            "",
            "Acceptance Criteria:",
            task.acceptance_criteria.strip(),
        ])

    sections.append("")
    if changed_files:
        sections.append("Reported Changed Files:")
        sections.extend(f"- {path}" for path in changed_files)
    else:
        sections.append("Reported Changed Files: (none recorded)")

    if extra_instruction.strip():
        sections.extend([
            "",
            "Additional Instruction:",
            extra_instruction.strip(),
        ])

    sections.extend([
        "",
        "Verification Instructions:",
        "- Inspect `git status` and `git diff` as well as the changed files against the task description and acceptance criteria.",
        "- Run relevant tests and verification checks to confirm correctness.",
        "- Do not skip checking edge cases or error handling.",
        "",
        "Output Protocol:",
        "- Emit concise single-line progress updates on stdout starting at column 0 with `[PROGRESS]`, for example:",
        "  - [PROGRESS] Reviewed git diff and running pytest suite",
        "- At the end of your output, emit a final verdict line on stdout starting at column 0 with one of these exact forms:",
        "  - [VERDICT: PASS]",
        "  - [VERDICT: FAIL] <concise list of defects>",
    ])

    return "\n".join(sections)
