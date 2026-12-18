"""Validation and protocol helpers shared by session resource coordinators."""

from __future__ import annotations

from uuid import UUID

from athena._session_resource_types import (
    AthenaProtocolError,
    AthenaTransportError,
    _canonical_text,
    _uuid,
)
from athena._session_transport_types import _AgentSnapshot

_DEADLINE_EXCEEDED_STATUS = "deadline_exceeded"


def _model_selection(
    model_key: str | None,
    connection: str | None,
    model_route_id: UUID | str | None,
    thinking: str | int | None,
    *,
    allow_thinking_only: bool = False,
) -> dict[str, str | int | UUID | None]:
    fields: dict[str, str | int | UUID | None] = {}
    if isinstance(thinking, str):
        fields["thinking"] = _canonical_text("thinking", thinking)
    elif thinking is not None:
        if type(thinking) is not int or not 0 < thinking <= 0xFFFFFFFF:
            raise ValueError("thinking must be an effort name or a positive uint32 token budget")
        fields["thinking"] = thinking
    if model_route_id is not None:
        if model_key is not None or connection is not None:
            raise ValueError("model_route_id cannot be combined with model_key or connection")
        return {**fields, "model_route_id": _uuid(model_route_id, field_name="model_route_id")}
    if model_key is None:
        if connection is not None:
            raise ValueError("connection requires model_key")
        if allow_thinking_only and thinking is None:
            raise ValueError("supply model_key, model_route_id, or thinking")
        return fields
    return {
        **fields,
        "model_key": _canonical_text("model_key", model_key),
        "connection_name": None
        if connection is None
        else _canonical_text("connection", connection),
    }


def _validate_agent_identity(
    snapshot: _AgentSnapshot,
    *,
    expected_session_id: UUID,
    expected_agent_id: UUID | None = None,
) -> None:
    if expected_agent_id is not None and snapshot.id != expected_agent_id:
        raise AthenaProtocolError(
            f"Agent service returned '{snapshot.id}' while reading '{expected_agent_id}'"
        )
    if snapshot.session_id != expected_session_id:
        raise AthenaProtocolError(
            f"Agent '{snapshot.id}' belongs to Session '{snapshot.session_id}', "
            f"not '{expected_session_id}'"
        )


def _wait_deadline_exceeded() -> AthenaTransportError:
    return AthenaTransportError(
        "Agent turn wait deadline exceeded",
        retryable=False,
        transport_status=_DEADLINE_EXCEEDED_STATUS,
    )
