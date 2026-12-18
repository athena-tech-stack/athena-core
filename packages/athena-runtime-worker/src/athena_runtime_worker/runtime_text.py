"""Canonical provider-facing text for durable session runtime updates."""

from __future__ import annotations

import json
from typing import Any


def _first_text(payload: dict[str, Any], *keys: str) -> str | None:
    for key in keys:
        raw_value = payload.get(key)
        if raw_value is None:
            continue
        value = str(raw_value).strip()
        if value:
            return value
    return None


def format_runtime_update_text(kind: str, payload: dict[str, Any]) -> str | None:
    """Render durable runtime events in the model's conversation history."""
    if kind == "interrupt_requested":
        return (
            "The previous turn was interrupted. Do not resume interrupted work unless "
            "explicitly requested. Earlier actions may already have taken effect."
        )
    if kind == "agent_completion":
        return "Delegated task outcome " + json.dumps(
            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
    if kind == "run_wake":
        instruction = _first_text(payload, "summary", "context", "content")
        trigger_event = payload.get("trigger_event")
        if not isinstance(trigger_event, dict):
            return instruction
        event_text = "Trigger event: " + json.dumps(
            trigger_event, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        return f"{event_text}\n{instruction}" if instruction else event_text
    if kind != "system_event":
        return None
    events = payload.get("events")
    if not isinstance(events, list):
        return None
    summaries = [
        summary
        for event in events
        if isinstance(event, dict)
        and isinstance(event.get("payload"), dict)
        and (summary := format_runtime_update_text(str(event.get("kind") or ""), event["payload"]))
    ]
    if not summaries:
        return None
    return summaries[0] if len(summaries) == 1 else f"{summaries[0]} (+{len(summaries) - 1} more)"
