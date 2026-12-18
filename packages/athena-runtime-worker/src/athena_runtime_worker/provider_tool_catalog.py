"""Provider-facing projection of Rust's canonical session-tool catalog.

The runtime worker needs tool schemas to compile model requests, but it does
not execute tools. Rust owns authorization, dispatch, execution, and durable
tool results.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from ._generated_tool_catalog import TOOL_CATALOG_SHA256, TOOL_RECORDS
from ._generated_tool_catalog import TOOL_NAMES as TOOL_NAMES
from ._pb import pb
from .context_projection import deferred_tool_guidance as _deferred_tool_guidance
from .context_projection import provider_tools as _provider_tools


def provider_tools(selected_tools: Iterable[pb.SelectedTool]) -> list[dict[str, Any]]:
    """Validate Rust's exact sample and format its generated catalog schemas."""
    by_id = {record["tool_id"]: record for record in TOOL_RECORDS}
    selected = []
    seen: set[str] = set()
    for identity in selected_tools:
        record = by_id.get(identity.tool_id)
        if (
            record is None
            or "session_agent" not in record["surfaces"]
            or identity.revision != record["revision"]
            or identity.tool_id in seen
        ):
            raise ValueError(f"Invalid sampled tool identity: {identity.tool_id!r}")
        seen.add(identity.tool_id)
        selected.append(record)
    return _provider_tools(selected)


def tool_records() -> list[dict[str, Any]]:
    """Return a copy of the release metadata used for visibility checks."""
    return [dict(record) for record in TOOL_RECORDS if "session_agent" in record["surfaces"]]


def deferred_tool_guidance() -> str:
    return _deferred_tool_guidance(TOOL_RECORDS)


def tool_catalog_hash() -> str:
    """Return the canonical catalog identity advertised during worker hello."""
    return TOOL_CATALOG_SHA256
