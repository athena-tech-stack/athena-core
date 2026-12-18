"""Worker-owned session context compilation."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from ._pb import pb
from .attachments import format_attachments_context
from .json_objects import decode_json_object
from .prompts import permission_context
from .runtime_text import format_runtime_update_text


@dataclass
class CompiledContext:
    """The provider-ready prompt, messages, and canonical tool schemas."""

    system_prompt: str
    messages: list[dict[str, Any]] = field(default_factory=list)
    tools: list[dict[str, Any]] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class ProjectedTranscriptMessage:
    """One provider message plus its canonical compaction boundaries."""

    message: dict[str, Any]
    starts_conversation_turn: bool = False
    completes_model_round: bool = False


def _payload(item: pb.TurnContextTranscriptItem) -> dict[str, Any] | None:
    return decode_json_object(item.payload) if item.HasField("payload") else None


def _item_role(item: pb.TurnContextTranscriptItem) -> str:
    role = item.role.strip().lower()
    if role in {"user", "assistant"}:
        return role
    if item.kind in {"user_message", "manual_response", "tool_result", "system_notice"}:
        return "user"
    if item.kind in {"assistant_text", "tool_call", "model_provider_replay"}:
        return "assistant"
    return ""


def _content_with_attachments(payload: dict[str, Any]) -> str | list[dict[str, Any]] | None:
    content = payload.get("content")
    attachments_text = format_attachments_context(payload.get("attachments"))
    if attachments_text:
        base = content if isinstance(content, str) else ""
        return (
            f"{base}\n\n--- Context ---\n{attachments_text}"
            if base
            else f"--- Context ---\n{attachments_text}"
        )
    if isinstance(content, str):
        return content if content else None
    if isinstance(content, list):
        return content or None
    if isinstance(content, dict):
        return [content]
    return None


def _run_label(payload: dict[str, Any]) -> str | None:
    run_number = payload.get("run_number")
    if isinstance(run_number, int):
        return f"Run #{run_number}"
    run_name = payload.get("run_name")
    if isinstance(run_name, str) and run_name.strip():
        return run_name.strip()
    run_id = payload.get("run_id")
    if isinstance(run_id, str) and run_id.strip():
        return f"Run {run_id.strip()}"
    events = payload.get("events")
    if isinstance(events, list):
        for event in events:
            if not isinstance(event, dict) or event.get("kind") != "run_wake":
                continue
            event_payload = event.get("payload")
            if isinstance(event_payload, dict) and (label := _run_label(event_payload)):
                return label
    return None


def _format_context_facts(
    facts: dict[str, Any],
    *,
    initial: bool,
    removed: list[str] | tuple[str, ...] = (),
) -> str:
    remaining = dict(facts)
    permissions = remaining.pop("permissions", None)
    authority = remaining.pop("authority", None) if permissions is not None else None
    memory_namespaces = (
        remaining.pop("memory_namespaces", None) if permissions is not None else None
    )
    tag = "session_context" if initial else "session_context_update"
    lines = [f"<{tag}>"]
    if permissions is not None:
        lines.append(
            permission_context(
                permissions,
                authority=authority if isinstance(authority, str) else None,
                memory_namespaces=(
                    memory_namespaces if isinstance(memory_namespaces, list) else None
                ),
            )
        )
    for key, value in sorted(remaining.items()):
        lines.append(f"{key}: {json.dumps(value, ensure_ascii=False, sort_keys=True)}")
    if not initial:
        lines.extend(f"Removed: {key}" for key in removed)
    lines.append(f"</{tag}>")
    return "\n".join(lines)


def _context_message(change: pb.SessionContextChange) -> str:
    if change.HasField("initial"):
        return _format_context_facts(decode_json_object(change.initial), initial=True)
    updated = decode_json_object(change.updated) if change.HasField("updated") else {}
    return _format_context_facts(updated, initial=False, removed=list(change.removed))


def _user_content(
    item: pb.TurnContextTranscriptItem,
    payload: dict[str, Any] | None,
) -> str | list[dict[str, Any]] | None:
    if item.kind == "session_context":
        if item.HasField("session_context_change"):
            return _context_message(item.session_context_change)
        return None
    if payload is None:
        return None
    if item.kind in {"user_message", "manual_response"}:
        sender = payload.get("sender")
        if item.kind == "user_message" and isinstance(sender, dict):
            label = f"Message from Agent {sender['agent_id']} in Session {sender['session_id']}"
            raw_content = payload.get("content")
            if isinstance(raw_content, str):
                labeled_content: Any = f"{label}\n{raw_content}" if raw_content else label
            elif isinstance(raw_content, list):
                labeled_content = [{"type": "text", "text": label}, *raw_content]
            elif isinstance(raw_content, dict):
                labeled_content = [{"type": "text", "text": label}, raw_content]
            else:
                labeled_content = label
            payload = {**payload, "content": labeled_content}
        return _content_with_attachments(payload)
    runtime_text = format_runtime_update_text(item.kind, payload)
    if runtime_text:
        label = _run_label(payload)
        return f"{runtime_text} ({label})" if label else runtime_text
    if item.kind == "system_event":
        return None
    return _content_with_attachments(payload)


def _assistant_blocks(
    kind: str,
    payload: dict[str, Any],
) -> list[dict[str, Any]]:
    if kind == "assistant_text":
        return [{"type": "text", "text": str(payload.get("text") or "")}]
    if kind == "tool_call":
        tool_use_id = payload.get("tool_use_id")
        name = payload.get("name")
        if tool_use_id is None or not isinstance(name, str) or not name.strip():
            return []
        tool_input = payload.get("input")
        block = {
            "type": "tool_use",
            "id": tool_use_id,
            "name": name,
            "input": tool_input if isinstance(tool_input, dict) else {},
        }
        model_tool_format = str(payload.get("model_tool_format") or "function")
        if model_tool_format != "function":
            block["model_tool_format"] = model_tool_format
        return [block]
    if kind == "model_provider_replay":
        adapter = str(payload.get("adapter") or "").strip()
        provider_payload = payload.get("provider_payload")
        if not adapter or not isinstance(provider_payload, dict):
            return []
        return [
            {
                "type": "provider_replay",
                "adapter": adapter,
                "provider_payload": provider_payload,
            }
        ]
    content = payload.get("content")
    if isinstance(content, list):
        return [block for block in content if isinstance(block, dict)]
    if isinstance(content, str):
        return [{"type": "text", "text": content}]
    text = payload.get("text")
    return [{"type": "text", "text": text}] if isinstance(text, str) else []


DecodedTranscriptItem = tuple[pb.TurnContextTranscriptItem, dict[str, Any] | None]


def decode_transcript_items(
    items: list[pb.TurnContextTranscriptItem] | Any,
) -> list[DecodedTranscriptItem]:
    """Decode transcript item JSON payloads once for reuse across compaction scans."""
    return [(item, _payload(item)) for item in items]


def project_transcript_entries(
    items: list[pb.TurnContextTranscriptItem] | Any,
) -> list[ProjectedTranscriptMessage]:
    """Reconstruct provider messages while retaining canonical turn boundaries."""
    return project_decoded_entries(decode_transcript_items(items))


def project_decoded_entries(
    decoded: list[DecodedTranscriptItem],
) -> list[ProjectedTranscriptMessage]:
    """Reconstruct provider messages from pre-decoded transcript items."""
    completed_tool_use_ids = {
        str(payload.get("tool_use_id"))
        for item, payload in decoded
        if payload is not None
        and item.kind == "tool_result"
        and payload.get("tool_use_id") is not None
    }
    messages: list[ProjectedTranscriptMessage] = []
    assistant_blocks: list[dict[str, Any]] = []
    assistant_turn_id = ""
    assistant_declared_tool_call = False
    expected_tool_use_ids: list[str] = []
    tool_result_blocks: list[dict[str, Any]] = []
    seen_tool_use_ids: set[str] = set()
    deferred_user_messages: list[ProjectedTranscriptMessage] = []

    def flush_deferred_users() -> None:
        nonlocal deferred_user_messages
        messages.extend(deferred_user_messages)
        deferred_user_messages = []

    def flush_assistant() -> None:
        nonlocal assistant_blocks, assistant_turn_id, assistant_declared_tool_call
        nonlocal expected_tool_use_ids
        if not assistant_blocks:
            assistant_declared_tool_call = False
            return
        expected_tool_use_ids = [
            str(block["id"])
            for block in assistant_blocks
            if block.get("type") == "tool_use" and block.get("id") is not None
        ]
        # Call-specific replay has the same lifetime as its call. Incomplete
        # calls are omitted above; their signatures must not become orphans.
        assistant_blocks = [
            block
            for block in assistant_blocks
            if not (
                block.get("type") == "provider_replay"
                and block.get("adapter") == "openai_chat_completions"
                and block.get("provider_payload", {}).get("type") == "tool_call_extra_content"
                and block["provider_payload"].get("tool_call_id") not in expected_tool_use_ids
            )
        ]
        if assistant_blocks:
            messages.append(
                ProjectedTranscriptMessage(
                    message={"role": "assistant", "content": assistant_blocks},
                    completes_model_round=not assistant_declared_tool_call,
                )
            )
        assistant_blocks = []
        assistant_turn_id = ""
        assistant_declared_tool_call = False

    def flush_tool_results(*, force: bool = False) -> None:
        nonlocal expected_tool_use_ids, seen_tool_use_ids, tool_result_blocks
        if not tool_result_blocks:
            return
        if (
            not force
            and expected_tool_use_ids
            and any(tool_use_id not in seen_tool_use_ids for tool_use_id in expected_tool_use_ids)
        ):
            return
        complete = bool(expected_tool_use_ids) and all(
            tool_use_id in seen_tool_use_ids for tool_use_id in expected_tool_use_ids
        )
        messages.append(
            ProjectedTranscriptMessage(
                message={"role": "user", "content": tool_result_blocks},
                completes_model_round=complete,
            )
        )
        expected_tool_use_ids = []
        seen_tool_use_ids = set()
        tool_result_blocks = []
        flush_deferred_users()

    for item, payload in decoded:
        if item.kind == "compaction_summary":
            continue
        if item.kind == "tool_result":
            if payload is None:
                continue
            flush_assistant()
            tool_use_id = payload.get("tool_use_id")
            block = {
                "type": "tool_result",
                "tool_use_id": tool_use_id,
                "name": payload.get("name"),
                "content": payload.get("content", ""),
                "is_error": bool(payload.get("is_error")),
            }
            model_tool_format = str(payload.get("model_tool_format") or "function")
            if model_tool_format != "function":
                block["model_tool_format"] = model_tool_format
            if expected_tool_use_ids:
                tool_result_blocks.append(block)
                if tool_use_id is not None:
                    seen_tool_use_ids.add(str(tool_use_id))
                flush_tool_results()
            else:
                messages.append(
                    ProjectedTranscriptMessage(message={"role": "user", "content": [block]})
                )
            continue

        role = _item_role(item)
        if role == "assistant":
            if payload is None:
                continue
            if tool_result_blocks:
                flush_tool_results(force=True)
            turn_id = item.turn_id.strip()
            if assistant_blocks and turn_id and assistant_turn_id and turn_id != assistant_turn_id:
                flush_assistant()
                flush_tool_results(force=True)
            if not assistant_turn_id and turn_id:
                assistant_turn_id = turn_id
            if item.kind == "tool_call":
                assistant_declared_tool_call = True
            blocks = _assistant_blocks(item.kind, payload)
            if item.kind == "tool_call":
                blocks = [
                    block for block in blocks if str(block.get("id")) in completed_tool_use_ids
                ]
            assistant_blocks.extend(blocks)
            continue

        if role == "user":
            flush_assistant()
            content = _user_content(item, payload)
            if content is None:
                continue
            message = ProjectedTranscriptMessage(
                message={"role": "user", "content": content},
                starts_conversation_turn=item.kind == "user_message",
            )
            if expected_tool_use_ids:
                deferred_user_messages.append(message)
            else:
                messages.append(message)

    flush_assistant()
    flush_tool_results(force=True)
    flush_deferred_users()
    return messages


def project_transcript_messages(
    items: list[pb.TurnContextTranscriptItem] | Any,
) -> list[dict[str, Any]]:
    """Reconstruct provider messages from durable row role/kind metadata."""
    return [entry.message for entry in project_transcript_entries(items)]


def _compaction_summary_text(payload: dict[str, Any]) -> str:
    summary = str(payload.get("summary") or "").strip()
    text = f"Session compaction summary:\n{summary}" if summary else ""
    baseline = payload.get("session_context")
    if isinstance(baseline, dict):
        text += "\n\n" + _format_context_facts(baseline, initial=True)
    return text


def compile_minimal_context(
    inputs: pb.TurnContextInputs,
    *,
    model: str,
) -> CompiledContext:
    """Compile the durable transcript and current session surface."""
    messages: list[dict[str, Any]] = []
    if inputs.HasField("latest_summary"):
        summary_text = _compaction_summary_text(decode_json_object(inputs.latest_summary))
        if summary_text:
            messages.append(
                {
                    "role": "user",
                    "content": summary_text,
                }
            )
    messages.extend(project_transcript_messages(inputs.transcript_items))
    from .prompts import session_profile_prompt
    from .provider_tool_catalog import (
        deferred_tool_guidance,
        provider_tools,
    )
    from .session_skills import compact_skill_catalog, injected_skill_bundle

    skill_context = "\n\n".join(
        (injected_skill_bundle(), compact_skill_catalog(), deferred_tool_guidance())
    )
    system_prompt = session_profile_prompt(
        model=model,
        skill_context=skill_context,
    )
    return CompiledContext(
        system_prompt=system_prompt,
        messages=messages,
        tools=provider_tools(inputs.selected_tools),
    )
