"""Generated gRPC adapter for block-scoped Repo, Session, and Agent resources."""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid5

import grpc

from athena._grpc_errors import grpc_service_failure
from athena._proto.common.v1 import pagination_pb2 as pagination_pb
from athena._proto.common.v1 import permissions_pb2 as permissions_pb
from athena._proto.session.v1 import agent_pb2 as agent_pb
from athena._proto.session.v1 import repo_pb2 as repo_pb
from athena._proto.session.v1 import session_pb2 as session_pb
from athena._proto.session.v1 import session_service_pb2 as service_pb
from athena._proto.session.v1 import session_service_pb2_grpc as session_grpc
from athena._retry import DEFAULT_UNARY_DEADLINE_S, invoke_unary
from athena._session_projection import (
    _decode_agent,
    _decode_agent_item_page,
    _decode_agent_page,
    _decode_lifecycle_receipt,
    _decode_receipt,
    _decode_relative,
    _decode_repo,
    _decode_response_receipt,
    _decode_session,
    _decode_session_repo,
    _decode_stop_receipt,
    _decode_timestamp,
    _decode_turn,
    _wire_uuid,
)
from athena._session_resource_types import (
    RepoBranch,
    RepoBranchRetirement,
    RepoBranchRetirementCleanup,
    RepoBranchSource,
)
from athena._session_transport_types import (
    _AddSessionReposCommand,
    _AgentContextSnapshot,
    _AgentItemPageSnapshot,
    _AgentLifecycleReceiptSnapshot,
    _AgentPageSnapshot,
    _AgentSnapshot,
    _AgentStopReceiptSnapshot,
    _ArchiveSessionCommand,
    _CloseAgentCommand,
    _CreateAgentCommand,
    _CreateRepoBranchCommand,
    _CreateSessionCommand,
    _OriginSnapshot,
    _PublishSessionRepoCommand,
    _ReceiptSnapshot,
    _ReconcileSessionRepoCommand,
    _RemoveSessionRepoCommand,
    _RepoSnapshot,
    _RespondToAgentRequestCommand,
    _ResponseReceiptSnapshot,
    _ResumeAgentCommand,
    _RetireRepoBranchCommand,
    _SendMessageCommand,
    _SessionRepoSnapshot,
    _SessionSnapshot,
    _SetAgentApprovalModeCommand,
    _SetAgentMemoryNamespacesCommand,
    _SetAgentModelCommand,
    _SetAgentRoleCommand,
    _SetSessionAuthoringPoolCommand,
    _StopAgentCommand,
)
from athena.agent_items import (
    AgentApprovalResponse,
    AgentQuestionAnswers,
)
from athena.inference import InferenceConnection
from athena.session_resources import (
    AgentApprovalMode,
    AgentAuthority,
    AgentTurn,
    AthenaFieldViolation,
    AthenaIdempotencyConflict,
    AthenaProtocolError,
    AthenaTransportError,
    BuiltInLabRole,
    RepoSelection,
    SessionListItem,
)

GrpcMetadata = Sequence[tuple[str, str | bytes]]
_IDEMPOTENCY_CONFLICT_CODE = "idempotency_conflict"
_USE_DEFAULT_TIMEOUT = object()
_PREPARATION_TIMEOUT_S = 4 * 60 * 60
_APPROVAL_MODE_TO_WIRE = {
    AgentApprovalMode.ASK: permissions_pb.AGENT_APPROVAL_MODE_ASK,
    AgentApprovalMode.EDITS: permissions_pb.AGENT_APPROVAL_MODE_EDITS,
    AgentApprovalMode.SKIP: permissions_pb.AGENT_APPROVAL_MODE_SKIP,
}
_BUILT_IN_LAB_ROLE_TO_WIRE = {
    BuiltInLabRole.ADMIN: permissions_pb.BUILT_IN_LAB_ROLE_ADMIN,
    BuiltInLabRole.EDITOR: permissions_pb.BUILT_IN_LAB_ROLE_EDITOR,
    BuiltInLabRole.VIEWER: permissions_pb.BUILT_IN_LAB_ROLE_VIEWER,
}


class GrpcSessionTransport:
    """Contract translator around caller-owned generated gRPC stubs."""

    def __init__(
        self,
        channel: grpc.aio.Channel,
        *,
        metadata: GrpcMetadata = (),
        timeout_s: float | None = None,
        reconnect_grace_seconds: int | None = None,
    ) -> None:
        if timeout_s is not None and (
            isinstance(timeout_s, bool)
            or not isinstance(timeout_s, (int, float))
            or not math.isfinite(float(timeout_s))
            or timeout_s <= 0
        ):
            raise ValueError("Session RPC timeout_s must be a finite positive number")
        self._inference_stub: Any = session_grpc.InferenceServiceStub(channel)
        self._repo_stub: Any = session_grpc.RepoServiceStub(channel)
        self._session_stub: Any = session_grpc.SessionServiceStub(channel)
        self._agent_stub: Any = session_grpc.AgentServiceStub(channel)
        self._metadata = tuple(metadata)
        self._reconnect_grace_seconds = reconnect_grace_seconds
        self._timeout_s = DEFAULT_UNARY_DEADLINE_S if timeout_s is None else float(timeout_s)

    def set_metadata(self, metadata: GrpcMetadata) -> None:
        self._metadata = tuple(metadata)

    @classmethod
    def _from_stubs(
        cls,
        *,
        repo_stub: Any,
        session_stub: Any,
        agent_stub: Any,
        metadata: GrpcMetadata = (),
        timeout_s: float | None = None,
        reconnect_grace_seconds: int | None = None,
    ) -> GrpcSessionTransport:
        """Construct around fake stubs without weakening the production API."""

        instance = object.__new__(cls)
        instance._inference_stub = session_stub
        instance._repo_stub = repo_stub
        instance._session_stub = session_stub
        instance._agent_stub = agent_stub
        instance._metadata = tuple(metadata)
        instance._reconnect_grace_seconds = reconnect_grace_seconds
        instance._timeout_s = DEFAULT_UNARY_DEADLINE_S if timeout_s is None else float(timeout_s)
        return instance

    async def register_inference_connection(
        self, request: service_pb.RegisterConnectionRequest
    ) -> InferenceConnection:
        response = await self._unary(
            self._inference_stub.RegisterConnection,
            request,
            operation="register inference connection",
            replay=True,
            idempotent_mutation=True,
        )
        options: list[str | int] = []
        for value in response.thinking_options:
            control = value.WhichOneof("control")
            if control is None:
                raise AthenaProtocolError("Inference connection has an empty thinking option")
            options.append(getattr(value, control))
        return InferenceConnection(
            _wire_uuid(response.connection_id, field_name="connection_id"),
            _wire_uuid(response.model_route_id, field_name="model_route_id"),
            tuple(options),
        )

    async def disable_inference_connection(
        self, request: service_pb.DisableConnectionRequest
    ) -> None:
        await self._unary(
            self._inference_stub.DisableConnection,
            request,
            operation="disable inference connection",
            replay=True,
            idempotent_mutation=True,
        )

    async def list_repos(
        self,
        *,
        lab_id: UUID | None,
    ) -> tuple[_RepoSnapshot, ...]:
        request = service_pb.ListReposRequest()
        if lab_id is not None:
            request.lab_id = str(lab_id)
        response = await self._unary(
            self._repo_stub.ListRepos,
            request,
            operation="list Repos",
            replay=True,
        )
        if not isinstance(response, service_pb.ListReposResponse):
            raise AthenaProtocolError("ListRepos returned a non-ListReposResponse message")
        return tuple(_decode_repo(repo) for repo in response.repos)

    async def get_repo(
        self,
        *,
        lab_id: UUID | None,
        canonical_ref: str,
    ) -> _RepoSnapshot:
        request = service_pb.GetRepoRequest(canonical_ref=canonical_ref)
        if lab_id is not None:
            request.lab_id = str(lab_id)
        response = await self._unary(
            self._repo_stub.GetRepo,
            request,
            operation="get Repo",
            replay=True,
        )
        return _decode_repo(response)

    async def list_repo_branches(
        self, *, lab_id: UUID | None, canonical_ref: str, source: RepoBranchSource
    ) -> tuple[RepoBranch, ...]:
        source_value = {
            "published": repo_pb.REPO_BRANCH_SOURCE_PUBLISHED,
            "origin": repo_pb.REPO_BRANCH_SOURCE_ORIGIN,
        }[source]
        request = service_pb.ListRepoBranchesRequest(
            canonical_ref=canonical_ref,
            source=source_value,
        )
        if lab_id is not None:
            request.lab_id = str(lab_id)
        response = await self._unary(
            self._repo_stub.ListRepoBranches,
            request,
            operation="list Repo branches",
            replay=True,
        )
        if response.source != source_value:
            raise AthenaProtocolError("Repository branch response changed the requested source")
        branches = []
        names = set()
        for branch in response.branches:
            if (
                not branch.name
                or branch.name in names
                or len(branch.commit_sha) != 40
                or any(char not in "0123456789abcdef" for char in branch.commit_sha)
            ):
                raise AthenaProtocolError("Invalid repository branch head")
            names.add(branch.name)
            branches.append(RepoBranch(name=branch.name, commit_sha=branch.commit_sha))
        return tuple(branches)

    async def create_repo_branch(self, command: _CreateRepoBranchCommand) -> RepoSelection:
        request = service_pb.CreateRepoBranchRequest(
            canonical_ref=command.canonical_ref,
            name=command.name,
            from_commit=command.from_commit,
            idempotency_key=command.idempotency_key,
        )
        if command.from_branch is not None:
            request.from_branch = command.from_branch
        if command.lab_id is not None:
            request.lab_id = str(command.lab_id)
        response = await self._unary(
            self._repo_stub.CreateRepoBranch,
            request,
            operation="create Repo branch",
            replay=True,
            idempotent_mutation=True,
        )
        if not response.canonical_ref or not response.branch_name:
            raise AthenaProtocolError("Invalid created branch selection")
        return RepoSelection(
            canonical_ref=response.canonical_ref,
            branch_name=response.branch_name,
        )

    async def retire_repo_branch(self, command: _RetireRepoBranchCommand) -> RepoBranchRetirement:
        request = service_pb.RetireRepoBranchRequest(
            canonical_ref=command.canonical_ref,
            branch_name=command.branch_name,
            idempotency_key=command.idempotency_key,
        )
        if command.lab_id is not None:
            request.lab_id = str(command.lab_id)
        response = await self._unary(
            self._repo_stub.RetireRepoBranch,
            request,
            operation="retire Repo branch",
            replay=True,
            idempotent_mutation=True,
        )
        if not response.HasField("cleanup"):
            raise AthenaProtocolError("Branch retirement returned no cleanup status")
        cleanup = response.cleanup
        if (
            min(cleanup.pending, cleanup.completed, cleanup.retained_repository_roots) < 0
            or cleanup.retained_repository_roots > cleanup.completed
        ):
            raise AthenaProtocolError("Branch retirement returned invalid cleanup counts")
        return RepoBranchRetirement(
            operation_id=_wire_uuid(response.operation_id, field_name="retirement operation_id"),
            cleanup=RepoBranchRetirementCleanup(
                pending=cleanup.pending,
                completed=cleanup.completed,
                retained_repository_roots=cleanup.retained_repository_roots,
            ),
        )

    async def create_session(self, command: _CreateSessionCommand) -> _SessionSnapshot:
        request = service_pb.CreateSessionRequest(
            repos=[_encode_repo_selection(item) for item in command.repos],
            idempotency_key=command.idempotency_key,
        )
        if command.lab_id is not None:
            request.lab_id = str(command.lab_id)
        if command.title is not None:
            request.title = command.title
        if command.authoring_pool is not None:
            request.authoring_pool.CopyFrom(command.authoring_pool)
        response = await self._unary(
            self._session_stub.CreateSession,
            request,
            operation="create Session",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_session(response)

    async def archive_session(self, command: _ArchiveSessionCommand) -> UUID:
        # The existing lifecycle API uses UUID operation identities. Encode the
        # SDK's replay-stable command key without allocating a second operation.
        request = service_pb.ArchiveSessionRequest(
            session_id=str(command.session_id),
            operation_id=str(
                uuid5(NAMESPACE_URL, f"athena:session.archive:{command.idempotency_key}")
            ),
        )
        if command.lab_id is not None:
            request.lab_id = str(command.lab_id)
        response = await self._unary(
            self._session_stub.ArchiveSession,
            request,
            operation="archive Session",
            replay=True,
            idempotent_mutation=True,
        )
        return _wire_uuid(response.session_id, field_name="archived session_id")

    async def remove_session_repo(self, command: _RemoveSessionRepoCommand) -> UUID:
        request = service_pb.RemoveSessionRepoRequest(
            session_id=str(command.session_id),
            attachment_id=str(command.attachment_id),
            operation_id=str(
                uuid5(NAMESPACE_URL, f"athena:session.remove_repo:{command.idempotency_key}")
            ),
        )
        response = await self._unary(
            self._session_stub.RemoveSessionRepo,
            request,
            operation="remove Session repository",
            replay=True,
            idempotent_mutation=True,
        )
        return _wire_uuid(response.attachment_id, field_name="removed attachment_id")

    async def reconcile_session_repo(
        self,
        command: _ReconcileSessionRepoCommand,
    ) -> _SessionRepoSnapshot:
        request = service_pb.ReconcileSessionRepoRequest(
            session_id=str(command.session_id),
            attachment_id=str(command.attachment_id),
            expected_selection_version=command.expected_selection_version,
            mode={
                "ff_only": service_pb.SESSION_REPO_RECONCILE_MODE_FF_ONLY,
                "merge": service_pb.SESSION_REPO_RECONCILE_MODE_MERGE,
                "rebase": service_pb.SESSION_REPO_RECONCILE_MODE_REBASE,
            }[command.mode],
        )
        if command.expected_remote_head_sha is not None:
            request.expected_remote_head_sha = command.expected_remote_head_sha
        response = await self._unary(
            self._session_stub.ReconcileSessionRepo,
            request,
            operation="reconcile Session repository",
            replay=False,
            rpc_timeout=self._timeout_s + _PREPARATION_TIMEOUT_S,
        )
        return _decode_session_repo(response)

    async def publish_session_repo(
        self,
        command: _PublishSessionRepoCommand,
    ) -> _SessionRepoSnapshot:
        request = service_pb.PublishSessionRepoRequest(
            session_id=str(command.session_id),
            attachment_id=str(command.attachment_id),
            expected_selection_version=command.expected_selection_version,
            upload_code_bundle=command.upload_code_bundle,
        )
        if command.expected_published_head_sha is not None:
            request.expected_published_head_sha = command.expected_published_head_sha
        response = await self._unary(
            self._session_stub.PublishSessionRepo,
            request,
            operation="publish Session repository",
            replay=False,
            rpc_timeout=self._timeout_s + _PREPARATION_TIMEOUT_S,
        )
        return _decode_session_repo(response)

    async def set_session_authoring_pool(
        self,
        command: _SetSessionAuthoringPoolCommand,
    ) -> _SessionSnapshot:
        request = service_pb.SetSessionAuthoringPoolRequest(
            session_id=str(command.session_id),
            expected_version=command.expected_version,
            idempotency_key=command.idempotency_key,
        )
        if command.authoring_pool is not None:
            request.authoring_pool.CopyFrom(command.authoring_pool)
        response = await self._unary(
            self._session_stub.SetSessionAuthoringPool,
            request,
            operation="set Session authoring pool",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_session(response)

    async def get_session(self, session_id: UUID) -> _SessionSnapshot:
        response = await self._unary(
            self._session_stub.GetSession,
            service_pb.GetSessionRequest(session_id=str(session_id)),
            operation="get Session",
            replay=True,
        )
        return _decode_session(response)

    async def list_sessions(
        self,
        *,
        lab_id: UUID | None,
        include_archived: bool = False,
        include_unlisted: bool = False,
    ) -> tuple[SessionListItem, ...]:
        request = service_pb.ListSessionsRequest(
            include_archived=include_archived,
            include_unlisted=include_unlisted,
        )
        if lab_id is not None:
            request.lab_id = str(lab_id)
        response = await self._unary(
            self._session_stub.ListSessions,
            request,
            operation="list Sessions",
            replay=True,
        )
        if not isinstance(response, service_pb.ListSessionsResponse):
            raise AthenaProtocolError("ListSessions returned a non-ListSessionsResponse message")
        items: list[SessionListItem] = []
        for item in response.sessions:
            if not item.HasField("created_at"):
                raise AthenaProtocolError("SessionListItem omitted created_at")
            if not item.HasField("updated_at"):
                raise AthenaProtocolError("SessionListItem omitted updated_at")
            items.append(
                SessionListItem(
                    id=_wire_uuid(item.session_id, field_name="SessionListItem.session_id"),
                    lab_id=_wire_uuid(item.lab_id, field_name="SessionListItem.lab_id"),
                    title=item.title,
                    archived=bool(item.archived),
                    unlisted=bool(item.unlisted),
                    run_count=int(item.run_count),
                    created_at=_decode_timestamp(
                        item.created_at, field_name="SessionListItem.created_at"
                    ),
                    updated_at=_decode_timestamp(
                        item.updated_at, field_name="SessionListItem.updated_at"
                    ),
                )
            )
        return tuple(items)

    async def add_session_repos(
        self,
        command: _AddSessionReposCommand,
    ) -> _SessionSnapshot:
        response = await self._unary(
            self._session_stub.AddSessionRepos,
            service_pb.AddSessionReposRequest(
                session_id=str(command.session_id),
                repos=[_encode_repo_selection(item) for item in command.repos],
                idempotency_key=command.idempotency_key,
            ),
            operation="add Session repositories",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_session(response)

    async def get_origin(self) -> _OriginSnapshot:
        response = await self._unary(
            self._session_stub.GetOriginSession,
            service_pb.GetOriginSessionRequest(),
            operation="get originating Session",
            replay=True,
        )
        if not isinstance(response, session_pb.SessionOrigin):
            raise AthenaProtocolError("GetOriginSession returned a non-SessionOrigin message")
        if not response.HasField("session") or not response.HasField("agent"):
            raise AthenaProtocolError("GetOriginSession omitted Session or Agent")
        return _OriginSnapshot(
            session=_decode_session(response.session),
            agent=_decode_agent(response.agent),
        )

    async def create_agent(self, command: _CreateAgentCommand) -> _AgentSnapshot:
        request = service_pb.CreateAgentRequest(
            session_id=str(command.session_id),
            idempotency_key=command.idempotency_key,
        )
        _encode_model_selection(request, command)
        if command.approval_mode is not None:
            request.approval_mode = _APPROVAL_MODE_TO_WIRE[command.approval_mode]
        if command.authority is not None:
            request.authority.CopyFrom(_encode_agent_authority(command.authority))
        if command.memory_namespaces is not None:
            request.memory_namespaces.CopyFrom(
                permissions_pb.MemoryNamespaces(names=command.memory_namespaces)
            )
        if command.title is not None:
            request.title = command.title
        response = await self._unary(
            self._agent_stub.CreateAgent,
            request,
            operation="create Agent",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_agent(response)

    async def agent_context(self) -> _AgentContextSnapshot:
        response = await self._unary(
            self._agent_stub.GetAgentContext,
            service_pb.GetAgentContextRequest(),
            operation="get managed Agent context",
            replay=True,
        )
        if not isinstance(response, agent_pb.AgentContext) or not response.HasField("current"):
            raise AthenaProtocolError("GetAgentContext omitted the current Agent")
        return _AgentContextSnapshot(
            current=_decode_agent(response.current),
            parent=_decode_relative(response.parent) if response.HasField("parent") else None,
            children=tuple(map(_decode_relative, response.children)),
            siblings=tuple(map(_decode_relative, response.siblings)),
        )

    async def get_agent(self, agent_id: UUID) -> _AgentSnapshot:
        response = await self._unary(
            self._agent_stub.GetAgent,
            service_pb.GetAgentRequest(agent_id=str(agent_id)),
            operation="get Agent",
            replay=True,
        )
        return _decode_agent(response)

    async def list_agents(
        self,
        *,
        session_id: UUID,
        page_size: int,
        page_token: str | None,
        include_unlisted: bool = False,
    ) -> _AgentPageSnapshot:
        page = pagination_pb.PageRequest(page_size=page_size)
        if page_token is not None:
            page.page_token = page_token
        response = await self._unary(
            self._agent_stub.ListAgents,
            service_pb.ListAgentsRequest(
                session_id=str(session_id),
                include_unlisted=include_unlisted,
                page=page,
            ),
            operation="list Agents",
            replay=True,
        )
        return _decode_agent_page(response)

    async def list_agent_items(
        self,
        *,
        agent_id: UUID,
        turn_id: UUID | None,
        page_size: int,
        page_token: str | None,
        latest: bool = False,
    ) -> _AgentItemPageSnapshot:
        page = pagination_pb.PageRequest(page_size=page_size)
        if page_token is not None:
            page.page_token = page_token
        request = service_pb.ListAgentItemsRequest(
            agent_id=str(agent_id),
            page=page,
        )
        if latest:
            request.page_anchor = agent_pb.AGENT_ITEM_PAGE_ANCHOR_LATEST
        if turn_id is not None:
            request.turn_id = str(turn_id)
        response = await self._unary(
            self._agent_stub.ListAgentItems,
            request,
            operation="list Agent items",
            replay=True,
        )
        return _decode_agent_item_page(response)

    async def set_agent_model(
        self,
        command: _SetAgentModelCommand,
    ) -> _AgentSnapshot:
        request = service_pb.SetAgentModelRequest(
            agent_id=str(command.agent_id),
            idempotency_key=command.idempotency_key,
        )
        _encode_model_selection(request, command)
        response = await self._unary(
            self._agent_stub.SetAgentModel,
            request,
            operation="set Agent model",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_agent(response)

    async def set_agent_approval_mode(
        self,
        command: _SetAgentApprovalModeCommand,
    ) -> _AgentSnapshot:
        response = await self._unary(
            self._agent_stub.SetAgentApprovalMode,
            service_pb.SetAgentApprovalModeRequest(
                agent_id=str(command.agent_id),
                approval_mode=_APPROVAL_MODE_TO_WIRE[command.approval_mode],
                idempotency_key=command.idempotency_key,
            ),
            operation="set Agent approval mode",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_agent(response)

    async def set_agent_role(
        self,
        command: _SetAgentRoleCommand,
    ) -> _AgentSnapshot:
        response = await self._unary(
            self._agent_stub.SetAgentRole,
            service_pb.SetAgentRoleRequest(
                agent_id=str(command.agent_id),
                authority=_encode_agent_authority(command.authority),
                idempotency_key=command.idempotency_key,
            ),
            operation="set Agent role",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_agent(response)

    async def set_agent_memory_namespaces(
        self,
        command: _SetAgentMemoryNamespacesCommand,
    ) -> _AgentSnapshot:
        response = await self._unary(
            self._agent_stub.SetAgentMemoryNamespaces,
            service_pb.SetAgentMemoryNamespacesRequest(
                agent_id=str(command.agent_id),
                memory_namespaces=(
                    permissions_pb.MemoryNamespaces(names=command.memory_namespaces)
                    if command.memory_namespaces is not None
                    else None
                ),
                idempotency_key=command.idempotency_key,
            ),
            operation="set Agent memory namespaces",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_agent(response)

    async def send_message(self, command: _SendMessageCommand) -> _ReceiptSnapshot:
        response = await self._unary(
            self._agent_stub.SendMessage,
            service_pb.SendMessageRequest(
                agent_id=str(command.agent_id),
                text=command.text,
                idempotency_key=command.idempotency_key,
                attachments=command.attachments,
            ),
            operation="send Agent message",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_receipt(response)

    async def stop_agent(self, command: _StopAgentCommand) -> _AgentStopReceiptSnapshot:
        request = service_pb.StopAgentRequest(
            agent_id=str(command.agent_id),
            idempotency_key=command.idempotency_key,
        )
        if command.reason is not None:
            request.reason = command.reason
        response = await self._unary(
            self._agent_stub.StopAgent,
            request,
            operation="stop Agent",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_stop_receipt(response)

    async def close_agent(self, command: _CloseAgentCommand) -> _AgentLifecycleReceiptSnapshot:
        response = await self._unary(
            self._agent_stub.CloseAgent,
            service_pb.CloseAgentRequest(
                agent_id=str(command.agent_id),
                idempotency_key=command.idempotency_key,
            ),
            operation="close Agent",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_lifecycle_receipt(response)

    async def resume_agent(self, command: _ResumeAgentCommand) -> _AgentLifecycleReceiptSnapshot:
        response = await self._unary(
            self._agent_stub.ResumeAgent,
            service_pb.ResumeAgentRequest(
                agent_id=str(command.agent_id),
                idempotency_key=command.idempotency_key,
            ),
            operation="resume Agent",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_lifecycle_receipt(response)

    async def wait_for_turn(
        self,
        receipt_id: UUID,
        *,
        timeout: float | None = None,
    ) -> AgentTurn:
        response = await self._unary(
            self._agent_stub.WaitForTurn,
            service_pb.WaitForTurnRequest(receipt_id=str(receipt_id)),
            operation="wait for Agent turn",
            replay=False,
            rpc_timeout=timeout,
        )
        return _decode_turn(response)

    async def respond_to_agent_request(
        self,
        command: _RespondToAgentRequestCommand,
    ) -> _ResponseReceiptSnapshot:
        request = service_pb.RespondToAgentRequestRequest(
            agent_id=str(command.agent_id),
            request_id=command.response.request_id,
            idempotency_key=command.idempotency_key,
        )
        if isinstance(command.response, AgentApprovalResponse):
            if command.response.approved:
                request.approve.CopyFrom(agent_pb.ApproveAgentRequest())
            else:
                request.reject.CopyFrom(agent_pb.RejectAgentRequest())
        elif isinstance(command.response, AgentQuestionAnswers):
            request.answers.CopyFrom(
                agent_pb.AnswerAgentQuestions(
                    answers=[
                        _encode_question_answer(question_id, answer)
                        for question_id, answer in command.response.answers
                    ]
                )
            )
        else:
            raise AthenaProtocolError(
                f"unsupported Agent response type {type(command.response).__name__}"
            )
        response = await self._unary(
            self._agent_stub.RespondToAgentRequest,
            request,
            operation="respond to Agent request",
            replay=True,
            idempotent_mutation=True,
        )
        return _decode_response_receipt(response)

    async def _unary(
        self,
        method: Any,
        request: Any,
        *,
        operation: str,
        replay: bool,
        idempotent_mutation: bool = False,
        rpc_timeout: float | None | object = _USE_DEFAULT_TIMEOUT,
    ) -> Any:
        deadline_s = (
            self._timeout_s
            if rpc_timeout is _USE_DEFAULT_TIMEOUT or rpc_timeout is None
            else float(cast(float, rpc_timeout))
        )
        try:
            return await invoke_unary(
                lambda remaining: method(
                    request,
                    **self._rpc_kwargs(rpc_timeout=remaining),
                ),
                replay=replay,
                deadline_s=deadline_s,
                reconnect_grace_seconds=self._reconnect_grace_seconds,
                operation_name=operation,
            )
        except grpc.aio.AioRpcError as exc:
            failure = grpc_service_failure(exc, operation=operation)
            violations = tuple(
                AthenaFieldViolation(field=item.field, description=item.description)
                for item in failure.field_violations
            )
            if idempotent_mutation and (
                exc.code() == grpc.StatusCode.ALREADY_EXISTS
                or failure.error_code == _IDEMPOTENCY_CONFLICT_CODE
            ):
                raise AthenaIdempotencyConflict(
                    failure.message,
                    kind=failure.kind,
                    certainty=failure.certainty,
                    transport_status=failure.transport_status,
                    error_code=failure.error_code,
                    field_violations=violations,
                ) from None
            raise AthenaTransportError(
                failure.message,
                kind=failure.kind,
                certainty=failure.certainty,
                retryable=failure.retryable,
                transport_status=failure.transport_status,
                error_code=failure.error_code,
                field_violations=violations,
            ) from None

    def _rpc_kwargs(
        self,
        *,
        rpc_timeout: float | None | object = _USE_DEFAULT_TIMEOUT,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {}
        if self._metadata:
            kwargs["metadata"] = self._metadata
        effective_timeout = self._timeout_s if rpc_timeout is _USE_DEFAULT_TIMEOUT else rpc_timeout
        if effective_timeout is not None:
            kwargs["timeout"] = effective_timeout
        return kwargs


def _encode_repo_selection(value: RepoSelection) -> repo_pb.RequestedRepoSelection:
    return repo_pb.RequestedRepoSelection(
        canonical_ref=value.canonical_ref,
        branch_name=value.branch_name,
    )


def _encode_question_answer(
    question_id: str,
    answer: str | tuple[str, ...],
) -> agent_pb.AgentQuestionAnswer:
    if isinstance(answer, str):
        return agent_pb.AgentQuestionAnswer(
            question_id=question_id,
            single=answer,
        )
    if isinstance(answer, tuple):
        return agent_pb.AgentQuestionAnswer(
            question_id=question_id,
            multiple=agent_pb.AgentQuestionAnswerList(values=answer),
        )
    raise AthenaProtocolError(f"unsupported Agent answer type {type(answer).__name__}")


def _encode_agent_authority(value: AgentAuthority) -> permissions_pb.AgentAuthority:
    if value.kind == "owner":
        return permissions_pb.AgentAuthority(owner=permissions_pb.AgentOwnerAuthority())
    if value.kind == "built_in_role" and value.built_in_role is not None:
        return permissions_pb.AgentAuthority(
            built_in_role=_BUILT_IN_LAB_ROLE_TO_WIRE[value.built_in_role]
        )
    if value.kind == "custom_role" and value.custom_role_id is not None:
        return permissions_pb.AgentAuthority(custom_role_id=str(value.custom_role_id))
    raise AthenaProtocolError(f"unsupported AgentAuthority {value!r}")


def _encode_model_selection(
    request: service_pb.CreateAgentRequest | service_pb.SetAgentModelRequest,
    command: _CreateAgentCommand | _SetAgentModelCommand,
) -> None:
    if isinstance(command.thinking, str):
        request.thinking.effort = command.thinking
    elif command.thinking is not None:
        request.thinking.budget_tokens = command.thinking
    if command.model_route_id is not None:
        request.model_route_id = str(command.model_route_id)
    elif command.model_key is not None:
        request.model_selector.model_key = command.model_key
        if command.connection_name is not None:
            request.model_selector.connection_name = command.connection_name


__all__ = ["GrpcSessionTransport"]
