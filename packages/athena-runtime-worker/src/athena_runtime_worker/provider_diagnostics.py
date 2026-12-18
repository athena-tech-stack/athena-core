"""Content-free observations of projected provider requests and cache accounting."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from typing import Any

import httpx

from .provider_errors import provider_request_id, safe_diagnostic_field


def component_sha256(value: Any) -> str:
    """Hash provider-projected JSON while retaining schema and array ordering."""
    encoded = json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(slots=True)
class ModelTurnDiagnostics:
    request_model_key: str
    request_started_at_unix_ms: int
    system_prefix_sha256: str
    tool_schema_sha256: str
    tool_count: int
    usage_reported: bool = False
    cache_read_tokens_reported: bool = False
    cache_write_tokens_reported: bool = False
    provider_request_id: str = ""
    provider_response_id: str = ""
    response_model_key: str = ""

    @classmethod
    def start(cls, payload: dict[str, Any], *, system_prefix: Any) -> ModelTurnDiagnostics:
        tools = payload.get("tools", [])
        return cls(
            request_model_key=str(payload["model"]),
            request_started_at_unix_ms=time.time_ns() // 1_000_000,
            system_prefix_sha256=component_sha256(system_prefix),
            tool_schema_sha256=component_sha256(tools),
            tool_count=len(tools),
        )

    def observe_response(self, response: httpx.Response, body: Any = None) -> None:
        info = body if isinstance(body, dict) else {}
        self.provider_request_id = (
            provider_request_id(response, info, None) or self.provider_request_id
        )
        self.provider_response_id = (
            safe_diagnostic_field(info.get("id")) or self.provider_response_id
        )
        self.response_model_key = (
            safe_diagnostic_field(info.get("model")) or self.response_model_key
        )

    def observe_usage(self, raw_usage: Any, *, details: str | None, read: str, write: str) -> None:
        # Observe presence before normalization replaces an omitted field with 0.
        self.usage_reported = isinstance(raw_usage, dict)
        fields = raw_usage.get(details) if self.usage_reported and details else raw_usage
        self.cache_read_tokens_reported = isinstance(fields, dict) and read in fields
        self.cache_write_tokens_reported = isinstance(fields, dict) and write in fields
