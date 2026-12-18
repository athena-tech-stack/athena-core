"""Block-scoped Repo, Session, and Agent resources.

The objects in this module are ergonomic SDK wrappers over the canonical
``athena.session.v1`` contract. Authentication, lab selection, and transport
construction remain runtime-owned; executing block code receives the composed
client through ``ctx.athena``.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from athena._agent_resource import Agent, _agent
from athena._proto.execution.v1.attempt_pb2 import ComputePoolRef
from athena._replay_identity import agent_response_key as _agent_response_key
from athena._replay_identity import mutation_command as _mutation_command
from athena._repo_resource import Repo, SessionRepo, _repo, _session_repo
from athena._session_resource_helpers import (
    _DEADLINE_EXCEEDED_STATUS,
    _model_selection,
    _validate_agent_identity,
    _wait_deadline_exceeded,
)
from athena._session_resource_types import (
    ActionAgentSubmission,
    AgentActivity,
    AgentApprovalMode,
    AgentAuthority,
    AgentStatus,
    AgentSubmissionOrigin,
    AgentTurnStatus,
    AthenaClientError,
    AthenaClientUnavailable,
    AthenaFieldViolation,
    AthenaIdempotencyConflict,
    AthenaProtocolError,
    AthenaTransportError,
    BuiltInLabRole,
    HumanAgentSubmission,
    ManagedAgentSubmission,
    RepoBranch,
    RepoBranchRetirement,
    RepoBranchRetirementCleanup,
    RepoBranchSource,
    RepoSelection,
    SessionListItem,
    SessionRepoAuthoringProjection,
    SessionRepoAuthoringState,
    _agent_authority,
    _agent_title,
    _approval_mode,
    _canonical_text,
    _memory_namespaces,
    _message_text,
    _page_size,
    _session_title,
    _stop_reason,
    _uuid,
    _wait_timeout,
)
from athena._session_transport_types import (
    SessionTransport,
    _AddSessionReposCommand,
    _AgentContextSnapshot,
    _ArchiveSessionCommand,
    _CloseAgentCommand,
    _CreateAgentCommand,
    _CreateRepoBranchCommand,
    _CreateSessionCommand,
    _HumanSubmissionSnapshot,
    _ManagedSubmissionSnapshot,
    _PublishSessionRepoCommand,
    _ReceiptSnapshot,
    _ReconcileSessionRepoCommand,
    _RemoveSessionRepoCommand,
    _RespondToAgentRequestCommand,
    _ResponseReceiptSnapshot,
    _ResumeAgentCommand,
    _RetireRepoBranchCommand,
    _SendMessageCommand,
    _SessionSnapshot,
    _SetAgentApprovalModeCommand,
    _SetAgentMemoryNamespacesCommand,
    _SetAgentModelCommand,
    _SetAgentRoleCommand,
    _SetSessionAuthoringPoolCommand,
    _StopAgentCommand,
)
from athena.agent_items import (
    AgentApprovalFileChange,
    AgentApprovalRequest,
    AgentApprovalRequestKind,
    AgentApprovalResponse,
    AgentAssistantMessage,
    AgentInterrupt,
    AgentItem,
    AgentItemContent,
    AgentPendingRequest,
    AgentQuestion,
    AgentQuestionAnswer,
    AgentQuestionAnswers,
    AgentQuestionOption,
    AgentQuestionRequest,
    AgentQuestionResponse,
    AgentRequestResponse,
    AgentSystemMessage,
    AgentToolCall,
    AgentToolResult,
    AgentUserMessage,
    CanonicalAgentQuestionAnswer,
)
from athena.message_attachments import MessageAttachment, _message_attachment_input

_RETRY_BASE_DELAY_S = 0.1


class Session:
    """Stable handle to one shared Session and the caller's private repos."""

    __slots__ = (
        "_authoring_pool_id",
        "_authoring_pool_version",
        "_agents",
        "_coordinator",
        "_id",
        "_repos",
        "_title",
    )

    def __init__(self, coordinator: _SessionCoordinator, snapshot: _SessionSnapshot) -> None:
        self._coordinator = coordinator
        self._id = snapshot.id
        self._title = snapshot.title
        self._repos = tuple(
            _session_repo(coordinator, snapshot.id, item) for item in snapshot.repos
        )
        self._authoring_pool_id = snapshot.authoring_pool_id
        self._authoring_pool_version = snapshot.authoring_pool_version
        self._agents = AgentCollection(coordinator, session_id=snapshot.id)

    @property
    def id(self) -> UUID:
        """Return the durable Session identifier."""

        return self._id

    @property
    def title(self) -> str:
        """Return the Session title."""

        return self._title

    @property
    def repos(self) -> tuple[SessionRepo, ...]:
        """Return this caller's ordered private repository selections."""

        return self._repos

    @property
    def agents(self) -> AgentCollection:
        """Return this Session's authorized Agent collection."""

        return self._agents

    @property
    def authoring_pool_id(self) -> UUID | None:
        """Return the selected pool ID, or ``None`` for any visible pool."""

        return self._authoring_pool_id

    async def add_repos(
        self,
        repos: Sequence[RepoSelection],
    ) -> Session:
        """Persist ordered private repository selections and return a fresh snapshot."""

        return await self._coordinator.add_session_repos(
            session_id=self._id,
            repos=repos,
        )

    async def archive(self) -> None:
        """Archive this finished Session, retaining its history and attachments.

        Active work blocks archival. Branch retirement remains a separate
        operation. Retries of the same authored operation reuse its identity.
        """

        await self._coordinator.archive_session(self._id)

    async def remove_repo(self, attachment_id: UUID | str) -> None:
        """Remove one caller-owned attachment without retiring its branch.

        Active work blocks removal. This snapshot remains unchanged; load a
        fresh Session when an updated repository list is needed.
        """

        await self._coordinator.remove_session_repo(self._id, attachment_id)

    async def set_authoring_pool(self, authoring_pool: ComputePoolRef | None) -> Session:
        """Select an exact visible authoring pool, or allow automatic placement with ``None``.

        Leave the pool unrestricted unless authoring must use a particular pool.
        Automatic placement reuses existing checkouts first. For new checkouts,
        it prefers eligible personal endpoints over lab endpoints and chooses
        the endpoint with the fewest active managed worktrees. Eligible endpoints
        must be connected and serve the repository.

        This setting does not change Run execution placement or automatically
        rebalance existing checkouts. Dirty or unpublished work stays host-affine.
        """

        return await self._coordinator.set_session_authoring_pool(
            session_id=self._id,
            authoring_pool=authoring_pool,
            expected_version=self._authoring_pool_version,
        )

    def __repr__(self) -> str:
        return f"Session(id={self._id!r}, title={self._title!r})"


class AgentCollection:
    """Caller-private Agent operations scoped to one exact Session."""

    __slots__ = ("_coordinator", "_session_id")

    def __init__(self, coordinator: _SessionCoordinator, *, session_id: UUID) -> None:
        self._coordinator = coordinator
        self._session_id = session_id

    async def create(
        self,
        *,
        title: str | None = None,
        model_key: str | None = None,
        connection: str | None = None,
        model_route_id: UUID | str | None = None,
        thinking: str | int | None = None,
        approval_mode: AgentApprovalMode | None = None,
        role: AgentAuthority | BuiltInLabRole | None = None,
        memory_namespaces: Sequence[str] | None = None,
    ) -> Agent:
        """Create an Agent with an optional title, model route, or model key.

        Managed children inherit omitted settings from their parent. Roots use
        platform model defaults, edits approval and the caller's authority ceiling.
        Pass ``memory_namespaces=[]`` to disable memory for any Agent.
        """

        return await self._coordinator.create_agent(
            session_id=self._session_id,
            title=title,
            model_key=model_key,
            connection=connection,
            model_route_id=model_route_id,
            thinking=thinking,
            approval_mode=approval_mode,
            role=role,
            memory_namespaces=memory_namespaces,
        )

    async def get(self, agent_id: UUID | str) -> Agent:
        """Load one exact authorized Agent in this Session."""

        return await self._coordinator.get_agent(
            session_id=self._session_id,
            agent_id=agent_id,
        )

    async def list(
        self, *, page_size: int = 50, include_unlisted: bool = False
    ) -> AsyncIterator[Agent]:
        """Iterate active authorized Agents in this Session.

        Managed Agents see themselves and their direct open children in this Session.
        Non-Agent callers pass ``include_unlisted=True`` to include unlisted controller
        or child Agents.
        """

        normalized_page_size = _page_size(page_size)
        page_token: str | None = None
        seen_tokens: set[str] = set()
        seen_agents: set[UUID] = set()
        while True:
            agents, next_page_token = await self._coordinator.list_agents_page(
                session_id=self._session_id,
                page_size=normalized_page_size,
                page_token=page_token,
                include_unlisted=include_unlisted,
            )
            for agent in agents:
                if agent.id in seen_agents:
                    raise AthenaProtocolError(
                        f"ListAgents returned duplicate Agent '{agent.id}' across pages"
                    )
                seen_agents.add(agent.id)
                yield agent
            if next_page_token is None:
                return
            if next_page_token in seen_tokens:
                raise AthenaProtocolError("ListAgents returned a repeated page token")
            seen_tokens.add(next_page_token)
            page_token = next_page_token


@dataclass(frozen=True, slots=True)
class AgentStopReceipt:
    """Durable acceptance of one exact Agent stop request."""

    agent: Agent
    accepted_at: datetime
    had_active_work: bool


# Only a bound REPL cell installs this collector. A timeout or a disconnected
# RPC never reaches the successful receipt check below.
_cell_receipts: ContextVar[set[str] | None] = ContextVar("athena_cell_receipts", default=None)


@contextmanager
def collect_cell_receipts(observed: set[str]) -> Iterator[None]:
    """Collect successful receipt waits for the current REPL cell and its tasks."""
    token = _cell_receipts.set(observed)
    try:
        yield
    finally:
        _cell_receipts.reset(token)


class AgentMessageReceipt:
    """Durable acceptance receipt for one exact Agent submission."""

    __slots__ = ("_accepted_at", "_agent", "_coordinator", "_id", "_origin")

    def __init__(
        self,
        coordinator: _SessionCoordinator,
        *,
        snapshot: _ReceiptSnapshot,
        agent: Agent,
    ) -> None:
        if snapshot.agent_id != agent.id:
            raise AthenaProtocolError(
                f"Message sent to Agent '{agent.id}' returned receipt for '{snapshot.agent_id}'"
            )
        self._coordinator = coordinator
        self._agent = agent
        self._id = snapshot.id
        self._accepted_at = snapshot.accepted_at
        if isinstance(snapshot.origin, _HumanSubmissionSnapshot):
            self._origin: AgentSubmissionOrigin = HumanAgentSubmission(
                principal_user_id=snapshot.origin.principal_user_id
            )
        elif isinstance(snapshot.origin, _ManagedSubmissionSnapshot):
            self._origin = ManagedAgentSubmission(
                principal_user_id=snapshot.origin.principal_user_id,
                agent_id=snapshot.origin.agent_id,
                session_id=snapshot.origin.session_id,
            )
        else:
            self._origin = ActionAgentSubmission(
                principal_user_id=snapshot.origin.principal_user_id,
                run_id=snapshot.origin.run_id,
                node_id=snapshot.origin.node_id,
                execution_attempt_id=snapshot.origin.execution_attempt_id,
            )

    @property
    def id(self) -> UUID:
        """Return this submission receipt's durable identifier."""

        return self._id

    @property
    def agent(self) -> Agent:
        """Return the Agent that accepted the message."""

        return self._agent

    @property
    def accepted_at(self) -> datetime:
        """Return the server-recorded acceptance time."""

        return self._accepted_at

    @property
    def origin(self) -> AgentSubmissionOrigin:
        """Return the authenticated message origin."""

        return self._origin

    async def wait(self, timeout: float | None = None) -> AgentTurn:
        """Wait for this receipt's exact causal turn within one total deadline."""

        turn = await self._coordinator.wait_for_receipt(
            self._id,
            timeout=_wait_timeout(timeout),
        )
        if turn.receipt_id != self._id:
            raise AthenaProtocolError(
                f"Wait for receipt '{self._id}' returned receipt '{turn.receipt_id}'"
            )
        if turn.agent_id != self._agent.id:
            raise AthenaProtocolError(
                f"Wait for Agent '{self._agent.id}' returned Agent '{turn.agent_id}'"
            )
        observed = _cell_receipts.get()
        if observed is not None and turn.status in (
            AgentTurnStatus.COMPLETED,
            AgentTurnStatus.FAILED,
            AgentTurnStatus.INTERRUPTED,
        ):
            observed.add(str(self._id))
        return turn


class AgentRequestResponseReceipt:
    """Durable acceptance receipt for one exact pending-request response."""

    __slots__ = ("_accepted_at", "_agent", "_id", "_request_id")

    def __init__(
        self,
        *,
        snapshot: _ResponseReceiptSnapshot,
        agent: Agent,
        request_id: str,
    ) -> None:
        if snapshot.agent_id != agent.id:
            raise AthenaProtocolError(
                f"Response sent to Agent '{agent.id}' returned receipt for '{snapshot.agent_id}'"
            )
        if snapshot.request_id != request_id:
            raise AthenaProtocolError(
                f"Response for request '{request_id}' returned request '{snapshot.request_id}'"
            )
        self._agent = agent
        self._id = snapshot.id
        self._request_id = snapshot.request_id
        self._accepted_at = snapshot.accepted_at

    @property
    def id(self) -> UUID:
        """Return this response receipt's durable identifier."""

        return self._id

    @property
    def agent(self) -> Agent:
        """Return the Agent that accepted the response."""

        return self._agent

    @property
    def request_id(self) -> str:
        """Return the pending request answered by this response."""

        return self._request_id

    @property
    def accepted_at(self) -> datetime:
        """Return the server-recorded acceptance time."""

        return self._accepted_at


@dataclass(frozen=True, slots=True)
class AgentTurn:
    """The exact submitted receipt's causal terminal or gated state.

    ``final_text`` contains up to 2048 characters of the completed turn's last
    visible assistant answer. Completion alone does not imply task success."""

    receipt_id: UUID
    agent_id: UUID
    turn_id: UUID | None
    status: AgentTurnStatus
    pending_request: AgentPendingRequest | None = None
    final_text: str | None = None
    _coordinator: _SessionCoordinator | None = field(
        default=None,
        repr=False,
        compare=False,
    )

    async def items(self, *, page_size: int = 50) -> AsyncIterator[AgentItem]:
        """Iterate durable items linked directly to this exact engine turn."""

        if self.turn_id is None:
            raise AthenaProtocolError("Agent turn has no engine turn_id")
        if self._coordinator is None:
            raise AthenaProtocolError("Agent turn is not attached to an Athena client")
        async for item in self._coordinator.iter_agent_items(
            agent_id=self.agent_id,
            turn_id=self.turn_id,
            page_size=page_size,
        ):
            yield item


@dataclass(frozen=True, slots=True)
class SessionOrigin:
    """Exact Session and private Agent proven by immutable Run provenance."""

    session: Session
    agent: Agent


class RepoManager:
    """Repository lookup surface injected through ``ctx.athena``."""

    __slots__ = ("_coordinator",)

    def __init__(self, coordinator: _SessionCoordinator) -> None:
        self._coordinator = coordinator

    async def list(self) -> list[Repo]:
        """List repositories known in the active lab."""

        return await self._coordinator.list_repos()

    async def get(self, canonical_repo_ref: str) -> Repo:
        """Load one repository by its canonical reference."""

        return await self._coordinator.get_repo(canonical_repo_ref)


class AgentManager:
    """Exact authorized Agent lookup across Sessions."""

    def __init__(self, coordinator: _SessionCoordinator) -> None:
        self._coordinator = coordinator

    async def current(self) -> Agent:
        """Resolve the authenticated managed Agent. Other callers have no current Agent."""
        return _agent(self._coordinator, (await self._coordinator.agent_context()).current)

    async def get(self, agent_id: UUID | str) -> Agent:
        """Return an authorized Agent by its exact identifier."""
        return await self._coordinator.get_agent(session_id=None, agent_id=agent_id)


class SessionManager:
    """Session create/recovery surface injected through ``ctx.athena``."""

    __slots__ = ("_coordinator",)

    def __init__(self, coordinator: _SessionCoordinator) -> None:
        self._coordinator = coordinator

    async def current(self) -> Session:
        """Resolve the operating Session of the authenticated managed Agent."""
        context = await self._coordinator.agent_context()
        return await self.get(context.current.session_id)

    async def create(
        self,
        *,
        repos: Sequence[RepoSelection],
        title: str | None = None,
        authoring_pool: ComputePoolRef | None = None,
    ) -> Session:
        """Create a Session with ordered caller-private repository selections.

        Success means the Session and selections exist durably. Checkouts are
        materialized automatically when needed. Use ``sessions.get()`` for a
        fresh observation. New branches resolve an exact seed commit during
        creation; resolving an unpublished branch may require a connected
        endpoint.

        Omit ``authoring_pool`` or pass ``None`` to allow automatic placement
        across eligible visible pools. Existing checkouts
        are reused first. For new checkouts, Athena prefers eligible personal endpoints over lab
        endpoints and chooses the endpoint with the fewest active managed
        worktrees. Eligible endpoints must be connected and serve the repository.

        Select a specific pool only when authoring must be restricted to it.
        Authoring placement does not change Run execution placement or
        automatically rebalance existing checkouts.
        """

        return await self._coordinator.create_session(
            repos=repos,
            title=title,
            authoring_pool=authoring_pool,
        )

    async def list(
        self,
        *,
        include_archived: bool = False,
        include_unlisted: bool = False,
    ) -> list[SessionListItem]:
        """List sessions visible in the active lab."""

        return await self._coordinator.list_sessions(
            include_archived=include_archived,
            include_unlisted=include_unlisted,
        )

    async def get(self, session_id: UUID | str) -> Session:
        """Load a fresh Session snapshot without triggering checkout preparation."""

        return await self._coordinator.get_session(session_id)

    async def archive(self, session_id: UUID | str) -> None:
        """Archive by durable ID without first loading an active Session.

        This permits replay after an archive succeeded but its response was
        lost. Active work blocks archival; branch retirement is separate.
        """

        await self._coordinator.archive_session(session_id)


class _SessionCoordinator:
    """One neutral resource owner shared by all client-scoped wrappers."""

    __slots__ = ("_lab_id", "_runs", "_transport")

    def __init__(
        self,
        *,
        transport: SessionTransport,
        lab_id: UUID | None,
        runs: Any = None,
    ) -> None:
        self._transport = transport
        self._lab_id = lab_id
        self._runs = runs

    async def list_repos(self) -> list[Repo]:
        snapshots = await self._transport.list_repos(lab_id=self._lab_id)
        return [_repo(self, snapshot) for snapshot in snapshots]

    async def get_repo(self, canonical_repo_ref: str) -> Repo:
        canonical_ref = _canonical_text("canonical_repo_ref", canonical_repo_ref)
        snapshot = await self._transport.get_repo(
            lab_id=self._lab_id,
            canonical_ref=canonical_ref,
        )
        return _repo(self, snapshot)

    async def list_repo_branches(
        self, canonical_ref: str, *, source: RepoBranchSource
    ) -> tuple[RepoBranch, ...]:
        if source not in ("published", "origin"):
            raise ValueError("source must be published or origin")
        return await self._transport.list_repo_branches(
            lab_id=self._lab_id,
            canonical_ref=canonical_ref,
            source=source,
        )

    async def create_repo_branch(
        self,
        canonical_ref: str,
        *,
        name: str,
        from_commit: str | None = None,
        from_branch: str | None = None,
    ) -> RepoSelection:
        command = _mutation_command(
            "repo.create_branch",
            _CreateRepoBranchCommand,
            lab_id=self._lab_id,
            canonical_ref=canonical_ref,
            name=name,
            from_commit=from_commit,
            from_branch=from_branch,
        )
        return await self._transport.create_repo_branch(command)

    async def retire_repo_branch(self, canonical_ref: str, *, name: str) -> RepoBranchRetirement:
        command = _mutation_command(
            "repo.retire_branch",
            _RetireRepoBranchCommand,
            lab_id=self._lab_id,
            canonical_ref=canonical_ref,
            branch_name=_canonical_text("name", name),
        )
        return await self._transport.retire_repo_branch(command)

    async def create_session(
        self,
        *,
        repos: Sequence[RepoSelection],
        title: str | None,
        authoring_pool: ComputePoolRef | None,
    ) -> Session:
        selections = tuple(repos)
        if not all(isinstance(item, RepoSelection) for item in selections):
            raise TypeError("repos must contain RepoSelection values")
        normalized_title = None if title is None else _session_title(title)
        if authoring_pool is not None and not isinstance(authoring_pool, ComputePoolRef):
            raise TypeError("authoring_pool must be a ComputePoolRef or None")
        command = _mutation_command(
            "session.create",
            _CreateSessionCommand,
            lab_id=self._lab_id,
            title=normalized_title,
            repos=selections,
            authoring_pool=authoring_pool,
        )
        snapshot = await self._transport.create_session(command)
        return Session(self, snapshot)

    async def publish_session_repo(
        self,
        repo: SessionRepo,
        *,
        expected_published_head_sha: str | None,
        upload_code_bundle: bool,
    ) -> SessionRepo:
        if not isinstance(upload_code_bundle, bool):
            raise TypeError("upload_code_bundle must be a boolean")
        expected_sha = (
            None
            if expected_published_head_sha is None
            else _canonical_text("expected_published_head_sha", expected_published_head_sha)
        )
        snapshot = await self._transport.publish_session_repo(
            _PublishSessionRepoCommand(
                session_id=repo._session_id,
                attachment_id=repo.id,
                expected_selection_version=repo._selection_version,
                expected_published_head_sha=expected_sha,
                upload_code_bundle=upload_code_bundle,
            )
        )
        if (
            snapshot.id != repo.id
            or snapshot.selection_version < repo._selection_version
            or snapshot.branch_name != repo.branch_name
            or snapshot.repo.canonical_ref != repo.repo.canonical_ref
        ):
            raise AthenaProtocolError(
                "PublishSessionRepo returned a different repository selection"
            )
        return _session_repo(self, repo._session_id, snapshot)

    async def reconcile_session_repo(
        self,
        repo: SessionRepo,
        *,
        mode: Literal["ff_only", "merge", "rebase"],
        expected_remote_head_sha: str | None,
    ) -> SessionRepo:
        if mode not in {"ff_only", "merge", "rebase"}:
            raise ValueError("mode must be ff_only, merge, or rebase")
        snapshot = await self._transport.reconcile_session_repo(
            _ReconcileSessionRepoCommand(
                session_id=repo._session_id,
                attachment_id=repo.id,
                expected_selection_version=repo._selection_version,
                mode=mode,
                expected_remote_head_sha=expected_remote_head_sha,
            )
        )
        if (
            snapshot.id != repo.id
            or snapshot.selection_version < repo._selection_version
            or snapshot.branch_name != repo.branch_name
            or snapshot.repo.canonical_ref != repo.repo.canonical_ref
        ):
            raise AthenaProtocolError(
                "ReconcileSessionRepo returned a different repository selection"
            )
        return _session_repo(self, repo._session_id, snapshot)

    async def set_session_authoring_pool(
        self,
        *,
        session_id: UUID,
        authoring_pool: ComputePoolRef | None,
        expected_version: int,
    ) -> Session:
        if authoring_pool is not None and not isinstance(authoring_pool, ComputePoolRef):
            raise TypeError("authoring_pool must be a ComputePoolRef or None")
        command = _mutation_command(
            "session.set_authoring_pool",
            _SetSessionAuthoringPoolCommand,
            session_id=session_id,
            authoring_pool=authoring_pool,
            expected_version=expected_version,
        )
        snapshot = await self._transport.set_session_authoring_pool(command)
        if snapshot.id != session_id:
            raise AthenaProtocolError(
                f"Session '{session_id}' pool mutation returned Session '{snapshot.id}'"
            )
        return Session(self, snapshot)

    async def list_sessions(
        self,
        *,
        include_archived: bool = False,
        include_unlisted: bool = False,
    ) -> list[SessionListItem]:
        items = await self._transport.list_sessions(
            lab_id=self._lab_id,
            include_archived=include_archived,
            include_unlisted=include_unlisted,
        )
        return list(items)

    async def get_session(self, session_id: UUID | str) -> Session:
        normalized_id = _uuid(session_id, field_name="session_id")
        snapshot = await self._transport.get_session(normalized_id)
        if snapshot.id != normalized_id:
            raise AthenaProtocolError(
                f"Session service returned '{snapshot.id}' while reading '{normalized_id}'"
            )
        return Session(self, snapshot)

    async def archive_session(self, session_id: UUID | str) -> None:
        normalized_id = _uuid(session_id, field_name="session_id")
        command = _mutation_command(
            "session.archive",
            _ArchiveSessionCommand,
            lab_id=self._lab_id,
            session_id=normalized_id,
        )
        archived_id = await self._transport.archive_session(command)
        if archived_id != normalized_id:
            raise AthenaProtocolError("ArchiveSession returned a different Session")

    async def remove_session_repo(
        self,
        session_id: UUID,
        attachment_id: UUID | str,
    ) -> None:
        normalized_id = _uuid(attachment_id, field_name="attachment_id")
        command = _mutation_command(
            "session.remove_repo",
            _RemoveSessionRepoCommand,
            session_id=session_id,
            attachment_id=normalized_id,
        )
        removed_id = await self._transport.remove_session_repo(command)
        if removed_id != normalized_id:
            raise AthenaProtocolError("RemoveSessionRepo returned a different attachment")

    async def add_session_repos(
        self,
        *,
        session_id: UUID,
        repos: Sequence[RepoSelection],
    ) -> Session:
        selections = tuple(repos)
        if not selections:
            raise ValueError("repos must contain at least one RepoSelection")
        if not all(isinstance(item, RepoSelection) for item in selections):
            raise TypeError("repos must contain RepoSelection values")
        command = _mutation_command(
            "session.add_repos",
            _AddSessionReposCommand,
            session_id=session_id,
            repos=selections,
        )
        snapshot = await self._transport.add_session_repos(command)
        if snapshot.id != session_id:
            raise AthenaProtocolError(
                f"Session '{session_id}' add-repos returned Session '{snapshot.id}'"
            )
        return Session(self, snapshot)

    async def origin(self) -> SessionOrigin:
        snapshot = await self._transport.get_origin()
        if snapshot.agent.session_id != snapshot.session.id:
            raise AthenaProtocolError("Origin service returned an Agent outside the proven Session")
        session = Session(self, snapshot.session)
        agent = _agent(self, snapshot.agent)
        return SessionOrigin(session=session, agent=agent)

    async def create_agent(
        self,
        *,
        session_id: UUID,
        title: str | None = None,
        model_key: str | None,
        connection: str | None,
        model_route_id: UUID | str | None,
        thinking: str | int | None,
        approval_mode: AgentApprovalMode | None,
        role: AgentAuthority | BuiltInLabRole | None = None,
        memory_namespaces: Sequence[str] | None = None,
    ) -> Agent:
        normalized_namespaces = _memory_namespaces(memory_namespaces)
        normalized_title = None if title is None else _agent_title(title)
        command = _mutation_command(
            "agent.create",
            _CreateAgentCommand,
            session_id=session_id,
            **_model_selection(model_key, connection, model_route_id, thinking),
            approval_mode=_approval_mode(approval_mode),
            authority=_agent_authority(role),
            **(
                {"memory_namespaces": normalized_namespaces}
                if memory_namespaces is not None
                else {}
            ),
            **({"title": normalized_title} if normalized_title is not None else {}),
        )
        snapshot = await self._transport.create_agent(command)
        if snapshot.session_id != session_id:
            raise AthenaProtocolError(
                f"Agent created in Session '{session_id}' returned Session '{snapshot.session_id}'"
            )
        return _agent(self, snapshot)

    async def agent_context(self) -> _AgentContextSnapshot:
        return await self._transport.agent_context()

    async def get_agent(
        self,
        *,
        session_id: UUID | None,
        agent_id: UUID | str,
    ) -> Agent:
        normalized_id = _uuid(agent_id, field_name="agent_id")
        snapshot = await self._transport.get_agent(normalized_id)
        _validate_agent_identity(
            snapshot,
            expected_agent_id=normalized_id,
            expected_session_id=session_id if session_id is not None else snapshot.session_id,
        )
        return _agent(self, snapshot)

    async def list_agents_page(
        self,
        *,
        session_id: UUID,
        page_size: int,
        page_token: str | None,
        include_unlisted: bool,
    ) -> tuple[tuple[Agent, ...], str | None]:
        normalized_page_token = (
            None if page_token is None else _canonical_text("page_token", page_token)
        )
        page = await self._transport.list_agents(
            session_id=session_id,
            page_size=page_size,
            page_token=normalized_page_token,
            include_unlisted=include_unlisted,
        )
        agents: list[Agent] = []
        seen: set[UUID] = set()
        for snapshot in page.agents:
            _validate_agent_identity(snapshot, expected_session_id=session_id)
            if snapshot.id in seen:
                raise AthenaProtocolError(f"ListAgents returned duplicate Agent '{snapshot.id}'")
            seen.add(snapshot.id)
            agents.append(_agent(self, snapshot))
        return tuple(agents), page.next_page_token

    async def iter_agent_items(
        self,
        *,
        agent_id: UUID,
        turn_id: UUID | None,
        page_size: int,
        limit: int | None = None,
        latest: bool = False,
    ) -> AsyncIterator[AgentItem]:
        normalized_page_size = _page_size(page_size)
        page_token: str | None = None
        seen_tokens: set[str] = set()
        seen_items: set[UUID] = set()
        previous_sequence: int | None = None
        while True:
            normalized_page_token = (
                None if page_token is None else _canonical_text("page_token", page_token)
            )
            page = await self._transport.list_agent_items(
                agent_id=agent_id,
                turn_id=turn_id,
                page_size=min(normalized_page_size, limit)
                if limit is not None
                else normalized_page_size,
                latest=latest,
                page_token=normalized_page_token,
            )
            for item in reversed(page.items) if latest else page.items:
                if item.agent_id != agent_id:
                    raise AthenaProtocolError(
                        f"ListAgentItems for Agent '{agent_id}' returned Agent '{item.agent_id}'"
                    )
                if item.id in seen_items:
                    raise AthenaProtocolError(
                        f"ListAgentItems returned duplicate item '{item.id}' across pages"
                    )
                if previous_sequence is not None and (
                    item.sequence >= previous_sequence
                    if latest
                    else item.sequence <= previous_sequence
                ):
                    raise AthenaProtocolError(
                        "ListAgentItems returned items outside the requested order"
                    )
                seen_items.add(item.id)
                previous_sequence = item.sequence
                yield item
                if limit is not None:
                    limit -= 1
                    if not limit:
                        return
            next_page_token = page.next_page_token
            if next_page_token is None:
                return
            if next_page_token in seen_tokens:
                raise AthenaProtocolError("ListAgentItems returned a repeated page token")
            seen_tokens.add(next_page_token)
            page_token = next_page_token

    async def set_agent_model(
        self,
        *,
        agent: Agent,
        model_key: str | None,
        connection: str | None,
        model_route_id: UUID | str | None,
        thinking: str | int | None,
    ) -> Agent:
        command = _mutation_command(
            "agent.set_model",
            _SetAgentModelCommand,
            agent_id=agent.id,
            **_model_selection(
                model_key, connection, model_route_id, thinking, allow_thinking_only=True
            ),
        )
        snapshot = await self._transport.set_agent_model(command)
        _validate_agent_identity(
            snapshot,
            expected_agent_id=agent.id,
            expected_session_id=agent.session_id,
        )
        return _agent(self, snapshot)

    async def set_agent_approval_mode(
        self,
        *,
        agent: Agent,
        approval_mode: AgentApprovalMode,
    ) -> Agent:
        normalized_mode = _approval_mode(approval_mode)
        if normalized_mode is None:
            raise TypeError("approval_mode is required")
        command = _mutation_command(
            "agent.set_approval_mode",
            _SetAgentApprovalModeCommand,
            agent_id=agent.id,
            approval_mode=normalized_mode,
        )
        snapshot = await self._transport.set_agent_approval_mode(command)
        _validate_agent_identity(
            snapshot,
            expected_agent_id=agent.id,
            expected_session_id=agent.session_id,
        )
        return _agent(self, snapshot)

    async def set_agent_role(
        self,
        *,
        agent: Agent,
        role: AgentAuthority | BuiltInLabRole,
    ) -> Agent:
        normalized_authority = _agent_authority(role)
        if normalized_authority is None:
            raise TypeError("role is required")
        command = _mutation_command(
            "agent.set_role",
            _SetAgentRoleCommand,
            agent_id=agent.id,
            authority=normalized_authority,
        )
        snapshot = await self._transport.set_agent_role(command)
        _validate_agent_identity(
            snapshot,
            expected_agent_id=agent.id,
            expected_session_id=agent.session_id,
        )
        return _agent(self, snapshot)

    async def set_agent_memory_namespaces(
        self,
        *,
        agent: Agent,
        memory_namespaces: Sequence[str] | None,
    ) -> Agent:
        normalized = (
            _memory_namespaces(memory_namespaces) if memory_namespaces is not None else None
        )
        command = _mutation_command(
            "agent.set_memory_namespaces",
            _SetAgentMemoryNamespacesCommand,
            agent_id=agent.id,
            memory_namespaces=normalized,
        )
        snapshot = await self._transport.set_agent_memory_namespaces(command)
        _validate_agent_identity(
            snapshot,
            expected_agent_id=agent.id,
            expected_session_id=agent.session_id,
        )
        return _agent(self, snapshot)

    async def send_message(
        self,
        *,
        agent: Agent,
        text: str,
        attachments: Sequence[MessageAttachment],
    ) -> AgentMessageReceipt:
        attachment_values = tuple(
            _message_attachment_input(attachment) for attachment in attachments
        )
        message = _message_text(text, has_attachments=bool(attachment_values))
        command = _mutation_command(
            "agent.send",
            _SendMessageCommand,
            agent_id=agent.id,
            text=message,
            attachments=attachment_values,
        )
        snapshot = await self._transport.send_message(command)
        return AgentMessageReceipt(self, snapshot=snapshot, agent=agent)

    async def stop_agent(
        self,
        *,
        agent: Agent,
        reason: str | None,
    ) -> AgentStopReceipt:
        command = _mutation_command(
            "agent.stop",
            _StopAgentCommand,
            agent_id=agent.id,
            reason=_stop_reason(reason),
        )
        snapshot = await self._transport.stop_agent(command)
        if snapshot.agent_id != agent.id:
            raise AthenaProtocolError(
                f"Stop for Agent '{agent.id}' returned Agent '{snapshot.agent_id}'"
            )
        return AgentStopReceipt(
            agent=agent,
            accepted_at=snapshot.accepted_at,
            had_active_work=snapshot.had_active_work,
        )

    async def close_agent(self, *, agent: Agent) -> None:
        command = _mutation_command(
            "agent.close",
            _CloseAgentCommand,
            agent_id=agent.id,
        )
        snapshot = await self._transport.close_agent(command)
        if snapshot.agent_id != agent.id:
            raise AthenaProtocolError(
                f"Close for Agent '{agent.id}' returned Agent '{snapshot.agent_id}'"
            )

    async def resume_agent(self, *, agent: Agent) -> None:
        command = _mutation_command(
            "agent.resume",
            _ResumeAgentCommand,
            agent_id=agent.id,
        )
        snapshot = await self._transport.resume_agent(command)
        if snapshot.agent_id != agent.id:
            raise AthenaProtocolError(
                f"Resume for Agent '{agent.id}' returned Agent '{snapshot.agent_id}'"
            )

    async def wait_for_receipt(
        self,
        receipt_id: UUID,
        *,
        timeout: float | None,
    ) -> AgentTurn:
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else loop.time() + timeout
        retry_attempt = 0
        while True:
            remaining = None if deadline is None else deadline - loop.time()
            if remaining is not None and remaining <= 0:
                raise _wait_deadline_exceeded()
            try:
                if deadline is None:
                    turn = await self._transport.wait_for_turn(receipt_id, timeout=None)
                    return replace(turn, _coordinator=self)
                async with asyncio.timeout_at(deadline):
                    turn = await self._transport.wait_for_turn(
                        receipt_id,
                        timeout=remaining,
                    )
                    return replace(turn, _coordinator=self)
            except TimeoutError:
                raise _wait_deadline_exceeded() from None
            except AthenaTransportError as error:
                if deadline is not None and deadline <= loop.time():
                    raise _wait_deadline_exceeded() from None
                server_wait_boundary = error.transport_status == _DEADLINE_EXCEEDED_STATUS
                if server_wait_boundary:
                    retry_attempt = 0
                    continue
                if not error.retryable:
                    raise
                if deadline is None and retry_attempt >= 10:
                    raise
                delay = min(_RETRY_BASE_DELAY_S * (2 ** min(retry_attempt, 5)), 2.0)
                retry_attempt += 1
                if deadline is None:
                    await asyncio.sleep(delay)
                    continue
                if deadline <= loop.time():
                    raise _wait_deadline_exceeded() from None
                try:
                    async with asyncio.timeout_at(deadline):
                        await asyncio.sleep(delay)
                except TimeoutError:
                    raise _wait_deadline_exceeded() from None

    async def respond_to_agent_request(
        self,
        *,
        agent: Agent,
        response: AgentRequestResponse,
    ) -> AgentRequestResponseReceipt:
        if not isinstance(response, (AgentApprovalResponse, AgentQuestionAnswers)):
            raise TypeError(
                "response must come from AgentApprovalRequest.approve()/reject() "
                "or AgentQuestionRequest.answer()"
            )
        request_id = _canonical_text("request_id", response.request_id)
        command = _RespondToAgentRequestCommand(
            agent_id=agent.id,
            response=response,
            idempotency_key=_agent_response_key(request_id),
        )
        snapshot = await self._transport.respond_to_agent_request(command)
        return AgentRequestResponseReceipt(
            snapshot=snapshot,
            agent=agent,
            request_id=request_id,
        )


__all__ = [
    "AthenaClientError",
    "AthenaClientUnavailable",
    "AthenaFieldViolation",
    "AthenaIdempotencyConflict",
    "AthenaProtocolError",
    "AthenaTransportError",
    "BuiltInLabRole",
    "ActionAgentSubmission",
    "CanonicalAgentQuestionAnswer",
    "Agent",
    "AgentActivity",
    "AgentAssistantMessage",
    "AgentApprovalFileChange",
    "AgentApprovalMode",
    "AgentManager",
    "AgentStatus",
    "AgentApprovalRequest",
    "AgentApprovalRequestKind",
    "AgentApprovalResponse",
    "AgentAuthority",
    "AgentCollection",
    "AgentInterrupt",
    "AgentItem",
    "AgentItemContent",
    "AgentMessageReceipt",
    "AgentPendingRequest",
    "AgentQuestion",
    "AgentQuestionAnswer",
    "AgentQuestionAnswers",
    "AgentQuestionOption",
    "AgentQuestionRequest",
    "AgentQuestionResponse",
    "AgentRequestResponse",
    "AgentRequestResponseReceipt",
    "AgentStopReceipt",
    "AgentSystemMessage",
    "AgentToolCall",
    "AgentToolResult",
    "AgentTurn",
    "AgentTurnStatus",
    "AgentUserMessage",
    "AgentSubmissionOrigin",
    "HumanAgentSubmission",
    "ManagedAgentSubmission",
    "Repo",
    "RepoManager",
    "RepoBranch",
    "RepoBranchRetirement",
    "RepoBranchRetirementCleanup",
    "RepoBranchSource",
    "RepoSelection",
    "Session",
    "SessionListItem",
    "SessionManager",
    "SessionOrigin",
    "SessionRepo",
    "SessionRepoAuthoringProjection",
    "SessionRepoAuthoringState",
]
