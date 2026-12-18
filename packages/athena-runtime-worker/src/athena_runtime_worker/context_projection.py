"""Pure provider-context projection shared by generation and runtime use."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any

BYTES_PER_ESTIMATED_TOKEN = 4

_LIVE_CONTEXT_INSTRUCTIONS = (
    "The session context records your initial permissions and environment. "
    "Apply later context updates in order. Each updated entry replaces that entry, "
    "and a removal clears it. Server-side authorization remains authoritative."
)
_ENVIRONMENT_INSTRUCTIONS = (
    "<environment>\n"
    "Attachment identities, worktrees, branches, and host state are supplied in the current "
    "session context. A workdir is a stateless per-call path relative to the selected "
    "attachment worktree; there is no durable current working directory.\n"
    "</environment>"
)


def environment_instructions() -> str:
    return _ENVIRONMENT_INSTRUCTIONS


def _field(record: Mapping[str, Any] | object, name: str) -> Any:
    if isinstance(record, Mapping):
        return record[name]
    return getattr(record, name)


def injected_skill_bundle(skills: Iterable[Mapping[str, Any] | object]) -> str:
    return "\n\n".join(
        str(_field(skill, "content"))
        for skill in skills
        if _field(skill, "visibility") == "injected"
    )


def compact_skill_catalog(skills: Iterable[Mapping[str, Any] | object]) -> str:
    lines = ["## Discoverable Skills"]
    for skill in skills:
        if _field(skill, "visibility") != "discoverable":
            continue
        lines.append(f"- `{_field(skill, 'skill_id')}` — {_field(skill, 'when_to_use')}")
    lines.append(
        "Load a full current body with "
        '`athena_skill(action="load", skill_id=...)` when needed. '
        "Loaded bodies are ordinary transcript context and may need to be loaded again "
        "after compaction."
    )
    return "\n".join(lines)


def model_tool_description(record: Mapping[str, Any]) -> str:
    output_schema = json.dumps(
        record["output_schema"],
        sort_keys=True,
        separators=(",", ":"),
    )
    return f"{record['description']}\n\nReturns a value matching this JSON Schema:\n{output_schema}"


def provider_tools(
    records: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Format the supplied exact selection without changing its membership."""
    return [
        {
            "name": record["name"],
            "description": model_tool_description(record),
            "input_schema": record["input_schema"],
        }
        for record in records
    ]


def deferred_tool_guidance(records: Iterable[Mapping[str, Any]]) -> str:
    deferred = [
        record
        for record in records
        if "session_agent" in record["surfaces"] and record["exposure"] == "deferred"
    ]
    lines = [
        "<deferred_tools>",
        (
            "These capabilities are deferred by default. If a needed capability is absent from "
            "the current request's tool schemas, use tool_search to activate its matching exact "
            "revision for the next model sample. Tools already present in the current request "
            "remain callable, including as sibling calls in this response."
        ),
    ]
    lines.extend(f"- {record['name']}: {record['description']}" for record in deferred)
    lines.append("</deferred_tools>")
    return "\n".join(lines)


def session_profile_prompt(*, base_instructions: str, skill_context: str = "") -> str:
    sections = [
        base_instructions.strip(),
        _LIVE_CONTEXT_INSTRUCTIONS,
        _ENVIRONMENT_INSTRUCTIONS,
    ]
    if skill_context.strip():
        sections.append(skill_context.strip())
    return "\n\n".join(sections)


def static_system_prompt(
    *,
    base_instructions: str,
    skills: Iterable[Mapping[str, Any] | object],
    tools: Iterable[Mapping[str, Any]],
) -> str:
    skill_records = tuple(skills)
    tool_records = tuple(tools)
    skill_context = "\n\n".join(
        (
            injected_skill_bundle(skill_records),
            compact_skill_catalog(skill_records),
            deferred_tool_guidance(tool_records),
        )
    )
    return session_profile_prompt(
        base_instructions=base_instructions,
        skill_context=skill_context,
    )


def canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def context_pressure_projection(
    *,
    base_instructions: str,
    skills: Iterable[Mapping[str, Any] | object],
    tools: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    skill_records = tuple(skills)
    tool_records = tuple(tools)
    system_prompt = static_system_prompt(
        base_instructions=base_instructions,
        skills=skill_records,
        tools=tool_records,
    )
    stable_records = [
        record
        for record in tool_records
        if "session_agent" in record["surfaces"] and record["exposure"] == "stable"
    ]
    stable_tools = provider_tools(stable_records)
    stable_tool_bytes = len(canonical_json_bytes(stable_tools))
    deferred_tools = []
    for record in tool_records:
        if "session_agent" not in record["surfaces"] or record["exposure"] != "deferred":
            continue
        active_bytes = len(canonical_json_bytes(provider_tools([*stable_records, record])))
        deferred_tools.append(
            {
                "name": record["name"],
                "revision": record["revision"],
                "context_bytes": active_bytes - stable_tool_bytes,
            }
        )
    return {
        "bytes_per_estimated_token": BYTES_PER_ESTIMATED_TOKEN,
        "static_context_bytes": len(system_prompt.encode("utf-8")) + stable_tool_bytes,
        "deferred_tools": deferred_tools,
    }
