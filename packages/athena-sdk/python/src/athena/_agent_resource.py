"""Agent handles backed by the shared Session API coordinator."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from athena._session_resource_types import (
    AgentActivity,
    AgentApprovalMode,
    AgentAuthority,
    AgentStatus,
    BuiltInLabRole,
)
from athena._session_transport_types import (
    _AgentContextSnapshot,
    _AgentSnapshot,
    _RelativeSnapshot,
)
from athena.agent_items import (
    AgentItem,
    AgentRequestResponse,
)
from athena.message_attachments import MessageAttachment

if TYPE_CHECKING:
    from athena.session_resources import (
        AgentMessageReceipt,
        AgentRequestResponseReceipt,
        AgentStopReceipt,
        _SessionCoordinator,
    )


class Agent:
    """Stable authorized Agent snapshot or lightweight exact handle."""

    __slots__ = (
        "_approval_mode",
        "_effective_approval_mode",
        "_parent_agent_id",
        "_status",
        "_activity",
        "_active_tools",
        "_display_name",
        "_pending_count",
        "_authority",
        "_memory_namespaces",
        "_model_route_id",
        "_thinking",
        "_coordinator",
        "_created_at",
        "_closed_at",
        "_id",
        "_session_id",
    )

    def __init__(
        self,
        coordinator: _SessionCoordinator,
        *,
        agent_id: UUID,
        session_id: UUID,
        approval_mode: AgentApprovalMode | None = None,
        effective_approval_mode: AgentApprovalMode | None = None,
        parent_agent_id: UUID | None = None,
        status: AgentStatus | None = None,
        activity: AgentActivity | None = None,
        active_tools: tuple[str, ...] = (),
        display_name: str | None = None,
        pending_count: int | None = None,
        authority: AgentAuthority | None = None,
        model_route_id: UUID | None = None,
        thinking: str | int | None = None,
        created_at: datetime | None = None,
        closed_at: datetime | None = None,
        memory_namespaces: tuple[str, ...] | None = None,
    ) -> None:
        self._coordinator = coordinator
        self._id = agent_id
        self._parent_agent_id = parent_agent_id
        self._status = status
        self._activity = activity
        self._active_tools = active_tools
        self._display_name = display_name
        self._pending_count = pending_count
        self._session_id = session_id
        self._model_route_id = model_route_id
        self._thinking = thinking
        self._approval_mode = approval_mode
        self._effective_approval_mode = effective_approval_mode
        self._authority = authority
        self._created_at = created_at
        self._closed_at = closed_at
        self._memory_namespaces = memory_namespaces

    @property
    def parent_agent_id(self) -> UUID | None:
        """The immutable parent identity, or None for a root."""
        return self._parent_agent_id

    @property
    def status(self) -> AgentStatus | None:
        """Activity observed when this handle was loaded."""
        return self._status

    @property
    def activity(self) -> AgentActivity | None:
        """Observed model, tool or compaction work, if any, when this handle was loaded."""
        return self._activity

    @property
    def active_tools(self) -> tuple[str, ...]:
        """Names of running calls in execution order, including parallel calls."""
        return self._active_tools

    @property
    def display_name(self) -> str | None:
        """Name shown in the family roster."""
        return self._display_name

    @property
    def pending_count(self) -> int | None:
        """Queued messages and events observed in the family roster."""
        return self._pending_count

    async def _family(self) -> _AgentContextSnapshot:
        family = await self._coordinator.agent_context()
        if family.current.id != self.id:
            raise ValueError("Family lookup requires the current managed Agent")
        return family

    async def parent(self) -> Agent | None:
        """Read the current Agent's direct parent, if any."""
        parent = (await self._family()).parent
        return _relative(self._coordinator, parent) if parent else None

    async def siblings(self) -> list[Agent]:
        """List open siblings of the current Agent."""
        return [_relative(self._coordinator, a) for a in (await self._family()).siblings]

    async def children(self) -> list[Agent]:
        """List open direct children of the current Agent across Sessions."""
        return [_relative(self._coordinator, a) for a in (await self._family()).children]

    @property
    def id(self) -> UUID:
        """Return the durable Agent identifier."""

        return self._id

    @property
    def session_id(self) -> UUID:
        """Return the Session that owns this Agent."""

        return self._session_id

    @property
    def model_route_id(self) -> UUID | None:
        """Pinned route ID, or None on a lightweight handle."""

        return self._model_route_id

    @property
    def thinking(self) -> str | int | None:
        """Selected effort or token budget on the pinned route."""
        return self._thinking

    @property
    def approval_mode(self) -> AgentApprovalMode | None:
        """Configured approval mode, or ``None`` on a lightweight unhydrated handle."""

        return self._approval_mode

    @property
    def effective_approval_mode(self) -> AgentApprovalMode | None:
        """Strictest mode across this Agent and its ancestors at read time.

        Fetch the Agent again to observe policy changes. Lightweight handles return ``None``.
        """

        return self._effective_approval_mode

    @property
    def authority(self) -> AgentAuthority | None:
        """Execution authority, or ``None`` on a lightweight unhydrated handle."""

        return self._authority

    @property
    def created_at(self) -> datetime | None:
        """Creation time, or ``None`` on a lightweight unhydrated handle."""

        return self._created_at

    @property
    def closed_at(self) -> datetime | None:
        """Closure time, or ``None`` while this Agent is open."""

        return self._closed_at

    @property
    def memory_namespaces(self) -> tuple[str, ...] | None:
        """Configured namespaces. None allows all namespaces and an empty tuple grants no memory."""

        return self._memory_namespaces

    async def set_model(
        self,
        *,
        model_key: str | None = None,
        connection: str | None = None,
        model_route_id: UUID | str | None = None,
        thinking: str | int | None = None,
    ) -> Agent:
        """Select a model route, or pass only thinking to update the currently pinned route."""

        return await self._coordinator.set_agent_model(
            agent=self,
            model_key=model_key,
            connection=connection,
            model_route_id=model_route_id,
            thinking=thinking,
        )

    async def set_approval_mode(
        self,
        approval_mode: AgentApprovalMode,
    ) -> Agent:
        """Set the Agent approval policy and return a fresh snapshot."""

        return await self._coordinator.set_agent_approval_mode(
            agent=self,
            approval_mode=approval_mode,
        )

    async def set_role(
        self,
        role: AgentAuthority | BuiltInLabRole,
    ) -> Agent:
        """Set the Agent execution role/authority and return a fresh snapshot."""

        return await self._coordinator.set_agent_role(
            agent=self,
            role=role,
        )

    async def set_memory_namespaces(
        self,
        memory_namespaces: Sequence[str] | None,
    ) -> Agent:
        """Set allowed namespaces. None clears restrictions and [] disables memory."""

        return await self._coordinator.set_agent_memory_namespaces(
            agent=self,
            memory_namespaces=memory_namespaces,
        )

    async def send(
        self,
        text: str = "",
        *,
        attachments: Sequence[MessageAttachment] = (),
    ) -> AgentMessageReceipt:
        """Return after this exact message is durably accepted.

        Attach SDK Run or artifact resources, ``run.node(...)`` references, workflows obtained from this
        Session's repositories, their ``.node(...)`` references, or
        :class:`PastedContent`. The server authorizes each resource and projects
        its display metadata at acceptance. Wire payload dictionaries are not
        accepted.
        """

        return await self._coordinator.send_message(
            agent=self,
            text=text,
            attachments=attachments,
        )

    async def stop(self, reason: str | None = None) -> AgentStopReceipt:
        """Durably request interruption of current work without closing this Agent."""

        return await self._coordinator.stop_agent(agent=self, reason=reason)

    async def close(self) -> None:
        """Close this quiescent Agent against future messages and automatic wakes."""

        await self._coordinator.close_agent(agent=self)

    async def resume(self) -> None:
        """Explicitly reopen this closed Agent."""

        await self._coordinator.resume_agent(agent=self)

    async def respond(
        self,
        response: AgentRequestResponse,
    ) -> AgentRequestResponseReceipt:
        """Durably accept one typed response to an exact pending request."""

        return await self._coordinator.respond_to_agent_request(
            agent=self,
            response=response,
        )

    async def items(
        self, *, limit: int = 20, order: Literal["asc", "desc"] = "desc", page_size: int = 50
    ) -> AsyncIterator[AgentItem]:
        """Read at most limit user-visible items, newest first by default."""
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        if order not in ("asc", "desc"):
            raise ValueError("order must be 'asc' or 'desc'")

        async for item in self._coordinator.iter_agent_items(
            agent_id=self._id,
            turn_id=None,
            limit=limit,
            latest=order == "desc",
            page_size=page_size,
        ):
            yield item

    def __repr__(self) -> str:
        return f"Agent(id={self._id!r}, session_id={self._session_id!r})"


def _relative(coordinator: _SessionCoordinator, peer: _RelativeSnapshot) -> Agent:
    return Agent(
        coordinator,
        agent_id=peer.id,
        session_id=peer.session_id,
        parent_agent_id=peer.parent_agent_id,
        display_name=peer.display_name,
        status=peer.status,
        activity=peer.activity,
        active_tools=peer.active_tools,
        pending_count=peer.pending_count,
    )


def _agent(coordinator: _SessionCoordinator, snapshot: _AgentSnapshot) -> Agent:
    return Agent(
        coordinator,
        agent_id=snapshot.id,
        session_id=snapshot.session_id,
        parent_agent_id=snapshot.parent_agent_id,
        status=snapshot.status,
        activity=snapshot.activity,
        active_tools=snapshot.active_tools,
        approval_mode=snapshot.approval_mode,
        effective_approval_mode=snapshot.effective_approval_mode,
        authority=snapshot.authority,
        model_route_id=snapshot.model_route_id,
        thinking=snapshot.thinking,
        created_at=snapshot.created_at,
        closed_at=snapshot.closed_at,
        memory_namespaces=snapshot.memory_namespaces,
    )
