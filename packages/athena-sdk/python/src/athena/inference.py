"""Lab-scoped inference connections for executing blocks."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from athena._proto.session.v1 import session_service_pb2 as pb
from athena._replay_identity import mutation_command

if TYPE_CHECKING:
    from athena._session_transport_types import SessionTransport


@dataclass(frozen=True, slots=True)
class InferenceConnection:
    """Stable identities returned after registering an experimental endpoint."""

    connection_id: UUID
    model_route_id: UUID
    thinking_options: tuple[str | int, ...]


class InferenceConnections:
    """Register experimental endpoints for Agents in this block's lab."""

    def __init__(self, transport: SessionTransport, lab_id: UUID | None) -> None:
        self._transport = transport
        self._lab_id = lab_id

    async def register(
        self,
        *,
        name: str,
        endpoint_url: str,
        model_key: str,
        adapter: Literal["openai_chat_completions", "openai_responses", "anthropic_messages"],
        auth_mode: Literal["none", "bearer", "api_key_header"],
        credential: str | None = None,
        auth_header_name: str | None = None,
        thinking_options: Sequence[str | int] = (),
        context_window_tokens: int | None = None,
        auto_compact_input_tokens: int | None = None,
    ) -> InferenceConnection:
        """Register the full request URL. Supply context limits when introducing a new model."""
        options = []
        for option in thinking_options:
            if isinstance(option, str):
                options.append({"effort": option})
            elif type(option) is int:
                options.append({"budget_tokens": option})
            else:
                raise TypeError("thinking options must be effort names or token budgets")
        request = mutation_command(
            "inference.register",
            pb.RegisterConnectionRequest,
            lab_id=str(self._lab_id) if self._lab_id is not None else None,
            name=name,
            endpoint_url=endpoint_url,
            model_key=model_key,
            adapter=adapter,
            auth_mode=auth_mode,
            credential=credential,
            auth_header_name=auth_header_name,
            thinking_options=options,
            context_window_tokens=context_window_tokens,
            auto_compact_input_tokens=auto_compact_input_tokens,
        )
        return await self._transport.register_inference_connection(request)

    async def disable(self, connection_id: UUID | str) -> None:
        """Disable future use of the lab connection and retain its route history."""
        await self._transport.disable_inference_connection(
            pb.DisableConnectionRequest(
                lab_id=str(self._lab_id) if self._lab_id is not None else None,
                connection_id=str(UUID(str(connection_id))),
            )
        )
