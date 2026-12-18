"""Private native DTOs at the Session SDK transport boundary.

These immutable snapshots and commands keep retry identity explicit. Shared
policy references use their canonical Protobuf types.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

if TYPE_CHECKING:
    from athena._proto.execution.v1.attempt_pb2 import ComputePoolRef
    from athena._proto.session.v1 import session_service_pb2 as service_pb
    from athena._proto.session.v1.message_pb2 import MessageAttachmentInput
    from athena.agent_items import AgentItem, AgentRequestResponse
    from athena.inference import InferenceConnection
    from athena.session_resources import (
        AgentActivity,
        AgentApprovalMode,
        AgentAuthority,
        AgentStatus,
        AgentTurn,
        RepoBranch,
        RepoBranchRetirement,
        RepoBranchSource,
        RepoSelection,
        SessionListItem,
        SessionRepoAuthoringProjection,
    )


@dataclass(frozen=True, slots=True)
class _RepoSnapshot:
    canonical_ref: str
    name: str


@dataclass(frozen=True, slots=True)
class _SessionRepoSnapshot:
    id: UUID
    position: int
    repo: _RepoSnapshot
    branch_name: str
    seed_branch_name: str | None
    selection_version: int
    authoring: SessionRepoAuthoringProjection


@dataclass(frozen=True, slots=True)
class _SessionSnapshot:
    id: UUID
    title: str
    repos: tuple[_SessionRepoSnapshot, ...]
    authoring_pool_id: UUID | None = None
    authoring_pool_version: int = 0


@dataclass(frozen=True, slots=True)
class _AgentSnapshot:
    id: UUID
    session_id: UUID
    model_route_id: UUID
    approval_mode: AgentApprovalMode
    effective_approval_mode: AgentApprovalMode
    created_at: datetime
    closed_at: datetime | None = None
    thinking: str | int | None = None
    authority: AgentAuthority | None = None
    memory_namespaces: tuple[str, ...] | None = None
    parent_agent_id: UUID | None = None
    status: AgentStatus | None = None
    activity: AgentActivity | None = None
    active_tools: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _RelativeSnapshot:
    id: UUID
    session_id: UUID
    parent_agent_id: UUID | None
    display_name: str
    status: AgentStatus
    pending_count: int
    activity: AgentActivity | None = None
    active_tools: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _AgentContextSnapshot:
    current: _AgentSnapshot
    parent: _RelativeSnapshot | None
    children: tuple[_RelativeSnapshot, ...]
    siblings: tuple[_RelativeSnapshot, ...]


@dataclass(frozen=True, slots=True)
class _AgentPageSnapshot:
    agents: tuple[_AgentSnapshot, ...]
    next_page_token: str | None


@dataclass(frozen=True, slots=True)
class _AgentItemPageSnapshot:
    items: tuple[AgentItem, ...]
    next_page_token: str | None


@dataclass(frozen=True, slots=True)
class _HumanSubmissionSnapshot:
    principal_user_id: UUID


@dataclass(frozen=True, slots=True)
class _ActionSubmissionSnapshot:
    principal_user_id: UUID
    run_id: UUID
    node_id: str
    execution_attempt_id: UUID


@dataclass(frozen=True, slots=True)
class _ManagedSubmissionSnapshot:
    principal_user_id: UUID
    agent_id: UUID
    session_id: UUID


@dataclass(frozen=True, slots=True)
class _ReceiptSnapshot:
    id: UUID
    agent_id: UUID
    accepted_at: datetime
    origin: _HumanSubmissionSnapshot | _ActionSubmissionSnapshot | _ManagedSubmissionSnapshot


@dataclass(frozen=True, slots=True)
class _ResponseReceiptSnapshot:
    id: UUID
    agent_id: UUID
    request_id: str
    accepted_at: datetime


@dataclass(frozen=True, slots=True)
class _AgentStopReceiptSnapshot:
    agent_id: UUID
    accepted_at: datetime
    had_active_work: bool


@dataclass(frozen=True, slots=True)
class _AgentLifecycleReceiptSnapshot:
    agent_id: UUID


@dataclass(frozen=True, slots=True)
class _OriginSnapshot:
    session: _SessionSnapshot
    agent: _AgentSnapshot


@dataclass(frozen=True, slots=True)
class _CreateRepoBranchCommand:
    lab_id: UUID | None
    canonical_ref: str
    name: str
    from_commit: str | None
    from_branch: str | None
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _RetireRepoBranchCommand:
    lab_id: UUID | None
    canonical_ref: str
    branch_name: str
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _CreateSessionCommand:
    lab_id: UUID | None
    title: str | None
    repos: tuple[RepoSelection, ...]
    idempotency_key: str
    authoring_pool: ComputePoolRef | None = None


@dataclass(frozen=True, slots=True)
class _AddSessionReposCommand:
    session_id: UUID
    repos: tuple[RepoSelection, ...]
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _ArchiveSessionCommand:
    lab_id: UUID | None
    session_id: UUID
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _RemoveSessionRepoCommand:
    session_id: UUID
    attachment_id: UUID
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _ReconcileSessionRepoCommand:
    session_id: UUID
    attachment_id: UUID
    expected_selection_version: int
    mode: str
    expected_remote_head_sha: str | None


@dataclass(frozen=True, slots=True)
class _PublishSessionRepoCommand:
    session_id: UUID
    attachment_id: UUID
    expected_selection_version: int
    expected_published_head_sha: str | None
    upload_code_bundle: bool


@dataclass(frozen=True, slots=True)
class _SetSessionAuthoringPoolCommand:
    session_id: UUID
    authoring_pool: ComputePoolRef | None
    expected_version: int
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _CreateAgentCommand:
    session_id: UUID
    approval_mode: AgentApprovalMode | None
    idempotency_key: str
    model_key: str | None = None
    connection_name: str | None = None
    model_route_id: UUID | None = None
    thinking: str | int | None = None
    authority: AgentAuthority | None = None
    memory_namespaces: tuple[str, ...] | None = None
    title: str | None = None


@dataclass(frozen=True, slots=True)
class _SetAgentModelCommand:
    agent_id: UUID
    idempotency_key: str
    model_key: str | None = None
    connection_name: str | None = None
    model_route_id: UUID | None = None
    thinking: str | int | None = None


@dataclass(frozen=True, slots=True)
class _SetAgentApprovalModeCommand:
    agent_id: UUID
    approval_mode: AgentApprovalMode
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _SetAgentRoleCommand:
    agent_id: UUID
    authority: AgentAuthority
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _SetAgentMemoryNamespacesCommand:
    agent_id: UUID
    memory_namespaces: tuple[str, ...] | None
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _SendMessageCommand:
    agent_id: UUID
    text: str
    idempotency_key: str
    attachments: tuple[MessageAttachmentInput, ...] = ()


@dataclass(frozen=True, slots=True)
class _StopAgentCommand:
    agent_id: UUID
    reason: str | None
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _CloseAgentCommand:
    agent_id: UUID
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _ResumeAgentCommand:
    agent_id: UUID
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class _RespondToAgentRequestCommand:
    agent_id: UUID
    response: AgentRequestResponse
    idempotency_key: str


class SessionTransport(Protocol):
    """Transport boundary implemented by the generated gRPC adapter."""

    def set_metadata(self, metadata: Sequence[tuple[str, str | bytes]]) -> None: ...

    async def register_inference_connection(
        self, request: service_pb.RegisterConnectionRequest
    ) -> InferenceConnection: ...

    async def disable_inference_connection(
        self, request: service_pb.DisableConnectionRequest
    ) -> None: ...

    async def list_repos(self, *, lab_id: UUID | None) -> tuple[_RepoSnapshot, ...]: ...

    async def get_repo(self, *, lab_id: UUID | None, canonical_ref: str) -> _RepoSnapshot: ...

    async def list_repo_branches(
        self, *, lab_id: UUID | None, canonical_ref: str, source: RepoBranchSource
    ) -> tuple[RepoBranch, ...]: ...

    async def create_repo_branch(self, command: _CreateRepoBranchCommand) -> RepoSelection: ...

    async def retire_repo_branch(
        self, command: _RetireRepoBranchCommand
    ) -> RepoBranchRetirement: ...

    async def create_session(self, command: _CreateSessionCommand) -> _SessionSnapshot: ...

    async def get_session(self, session_id: UUID) -> _SessionSnapshot: ...

    async def list_sessions(
        self,
        *,
        lab_id: UUID | None,
        include_archived: bool = False,
        include_unlisted: bool = False,
    ) -> tuple[SessionListItem, ...]: ...

    async def archive_session(self, command: _ArchiveSessionCommand) -> UUID: ...

    async def remove_session_repo(self, command: _RemoveSessionRepoCommand) -> UUID: ...

    async def add_session_repos(
        self,
        command: _AddSessionReposCommand,
    ) -> _SessionSnapshot: ...

    async def reconcile_session_repo(
        self,
        command: _ReconcileSessionRepoCommand,
    ) -> _SessionRepoSnapshot: ...

    async def publish_session_repo(
        self,
        command: _PublishSessionRepoCommand,
    ) -> _SessionRepoSnapshot: ...

    async def set_session_authoring_pool(
        self,
        command: _SetSessionAuthoringPoolCommand,
    ) -> _SessionSnapshot: ...

    async def get_origin(self) -> _OriginSnapshot: ...

    async def create_agent(self, command: _CreateAgentCommand) -> _AgentSnapshot: ...

    async def agent_context(self) -> _AgentContextSnapshot: ...

    async def get_agent(self, agent_id: UUID) -> _AgentSnapshot: ...

    async def list_agents(
        self,
        *,
        session_id: UUID,
        page_size: int,
        page_token: str | None,
        include_unlisted: bool = False,
    ) -> _AgentPageSnapshot: ...

    async def list_agent_items(
        self,
        *,
        agent_id: UUID,
        turn_id: UUID | None,
        page_size: int,
        page_token: str | None,
        latest: bool = False,
    ) -> _AgentItemPageSnapshot: ...

    async def set_agent_model(self, command: _SetAgentModelCommand) -> _AgentSnapshot: ...

    async def set_agent_approval_mode(
        self,
        command: _SetAgentApprovalModeCommand,
    ) -> _AgentSnapshot: ...

    async def set_agent_role(
        self,
        command: _SetAgentRoleCommand,
    ) -> _AgentSnapshot: ...

    async def set_agent_memory_namespaces(
        self,
        command: _SetAgentMemoryNamespacesCommand,
    ) -> _AgentSnapshot: ...

    async def send_message(self, command: _SendMessageCommand) -> _ReceiptSnapshot: ...

    async def stop_agent(self, command: _StopAgentCommand) -> _AgentStopReceiptSnapshot: ...

    async def close_agent(
        self,
        command: _CloseAgentCommand,
    ) -> _AgentLifecycleReceiptSnapshot: ...

    async def resume_agent(
        self,
        command: _ResumeAgentCommand,
    ) -> _AgentLifecycleReceiptSnapshot: ...

    async def wait_for_turn(
        self,
        receipt_id: UUID,
        *,
        timeout: float | None,
    ) -> AgentTurn: ...

    async def respond_to_agent_request(
        self,
        command: _RespondToAgentRequestCommand,
    ) -> _ResponseReceiptSnapshot: ...
