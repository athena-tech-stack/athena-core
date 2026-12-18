"""Provider-neutral instructions and live permission context."""

from __future__ import annotations

from functools import lru_cache
from importlib.resources import files

from .context_projection import session_profile_prompt as _session_profile_prompt


@lru_cache(maxsize=1)
def _base_instructions() -> str:
    return (
        files("athena_runtime_worker")
        .joinpath("base_instructions.md")
        .read_text(encoding="utf-8")
        .strip()
    )


def permission_context(
    approval_mode: str,
    *,
    authority: str | None = None,
    memory_namespaces: list[str] | None = None,
) -> str:
    mode = approval_mode.strip().lower()
    if mode == "ask":
        policy = (
            "Valid read-only tool calls execute automatically. "
            "Mutating and destructive calls require human confirmation."
        )
    elif mode == "edits":
        policy = (
            "Valid read-only and ordinary mutating tool calls execute automatically. "
            "Destructive calls require human confirmation."
        )
    elif mode == "skip":
        policy = (
            "Every valid tool call, including destructive calls, executes without confirmation."
        )
    else:
        policy = "The approval mode is invalid, so tool execution must fail closed."
    lines = [
        "<permissions>",
        f"Approval mode: {mode or 'invalid'}.",
        policy,
    ]
    if authority is not None and authority.strip():
        lines.append(f"Lab role (authority): {authority.strip()}.")
    if memory_namespaces is not None:
        if memory_namespaces:
            joined = ", ".join(str(ns) for ns in memory_namespaces)
            lines.append(f"Memory namespaces: {joined}.")
        else:
            lines.append("Memory namespaces: none (memory access disabled).")
    lines.append(
        "The durable server decision is authoritative. Invalid input, unavailable tools, "
        "stale routes, and missing daemon hosts are denied rather than worked around."
    )
    lines.append("</permissions>")
    return "\n".join(lines)


def session_profile_prompt(
    *,
    model: str,
    model_label: str | None = None,
    skill_context: str = "",
) -> str:
    """Compile the same base behavior for every provider and model."""
    del model, model_label
    return _session_profile_prompt(
        base_instructions=_base_instructions(),
        skill_context=skill_context,
    )
