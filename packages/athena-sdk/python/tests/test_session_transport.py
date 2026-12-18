"""Wire-contract tests for the canonical Session gRPC adapter."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import grpc
import pytest
from google.protobuf.any_pb2 import Any as AnyMessage
from google.protobuf.message import Message
from google.protobuf.timestamp_pb2 import Timestamp
from google.rpc import status_pb2

from athena import (
    AgentApprovalMode,
    AgentApprovalRequest,
    AgentApprovalRequestKind,
    AgentApprovalResponse,
    AgentAssistantMessage,
    AgentInterrupt,
    AgentQuestionAnswers,
    AgentQuestionRequest,
    AgentQuestionResponse,
    AgentSystemMessage,
    AgentToolCall,
    AgentToolResult,
    AgentTurnStatus,
    AgentUserMessage,
    ArtifactRef,
    BlobRef,
    ComputePoolRef,
    EncodedValue,
    RepoBranchRetirement,
    RepoBranchRetirementCleanup,
    RepoSelection,
)
from athena._proto.common.v1 import errors_pb2 as errors_pb
from athena._proto.common.v1 import pagination_pb2 as pagination_pb
from athena._proto.common.v1 import permissions_pb2 as permissions_pb
from athena._proto.run.v1 import run_pb2 as run_pb
from athena._proto.session.v1 import agent_pb2 as agent_pb
from athena._proto.session.v1 import message_pb2 as message_pb
from athena._proto.session.v1 import repo_pb2 as repo_pb
from athena._proto.session.v1 import session_pb2 as session_pb
from athena._proto.session.v1 import session_service_pb2 as service_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._session_transport_types import (
    _ActionSubmissionSnapshot,
    _AddSessionReposCommand,
    _ArchiveSessionCommand,
    _CloseAgentCommand,
    _CreateAgentCommand,
    _CreateRepoBranchCommand,
    _CreateSessionCommand,
    _ManagedSubmissionSnapshot,
    _ReconcileSessionRepoCommand,
    _RemoveSessionRepoCommand,
    _RespondToAgentRequestCommand,
    _ResumeAgentCommand,
    _RetireRepoBranchCommand,
    _SendMessageCommand,
    _SetAgentApprovalModeCommand,
    _SetAgentModelCommand,
    _SetSessionAuthoringPoolCommand,
    _StopAgentCommand,
)
from athena.session_resources import (
    AthenaIdempotencyConflict,
    AthenaProtocolError,
    AthenaTransportError,
)
from athena.session_transport import GrpcSessionTransport

LAB_ID = UUID("11111111-1111-4111-8111-111111111111")
SESSION_ID = UUID("22222222-2222-4222-8222-222222222222")
AGENT_ID = UUID("33333333-3333-4333-8333-333333333333")
RECEIPT_ID = UUID("44444444-4444-4444-8444-444444444444")
ATTACHMENT_ID = UUID("55555555-5555-4555-8555-555555555555")
TURN_ID = UUID("66666666-6666-4666-8666-666666666666")
USER_ID = UUID("77777777-7777-4777-8777-777777777777")
ITEM_ID = UUID("88888888-8888-4888-8888-888888888888")
TOOL_CALL_ID = UUID("99999999-9999-4999-8999-999999999999")
CREATED_AT = datetime(2026, 7, 29, 20, 0, tzinfo=UTC)
MODEL_ROUTE_ID = UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
OTHER_MODEL_ROUTE_ID = UUID("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
POOL_ID = UUID("cccccccc-cccc-4ccc-8ccc-cccccccccccc")
CLOSED_AT = datetime(2026, 7, 29, 20, 1, tzinfo=UTC)


def _timestamp(value: datetime = CREATED_AT) -> Timestamp:
    result = Timestamp()
    result.FromDatetime(value)
    return result


def _wire_repo() -> repo_pb.Repo:
    return repo_pb.Repo(
        canonical_ref="https://github.com/acme/training.git",
        name="training",
    )


def _wire_session() -> session_pb.Session:
    return session_pb.Session(
        id=str(SESSION_ID),
        title="Candidate search",
        repos=[
            session_pb.SessionRepo(
                id=str(ATTACHMENT_ID),
                position=0,
                repo=_wire_repo(),
                branch_name="candidate",
                seed_branch_name="main",
                selection_version=7,
                authoring=session_pb.SessionRepoAuthoringProjection(
                    state=session_pb.SESSION_REPO_AUTHORING_STATE_AVAILABLE,
                    head_sha="a" * 40,
                    dirty=False,
                ),
            )
        ],
        authoring_compute_pool_id=str(POOL_ID),
        authoring_pool_version=4,
    )


def _wire_agent(
    *,
    approval_mode: int = permissions_pb.AGENT_APPROVAL_MODE_ASK,
    authority: permissions_pb.AgentAuthority | None = None,
    closed_at: datetime | None = None,
) -> agent_pb.Agent:
    result = agent_pb.Agent(
        status="closed" if closed_at else "idle",
        id=str(AGENT_ID),
        session_id=str(SESSION_ID),
        model_route_id=str(MODEL_ROUTE_ID),
        approval_mode=approval_mode,
        effective_approval_mode=permissions_pb.AGENT_APPROVAL_MODE_ASK,
        authority=authority
        or permissions_pb.AgentAuthority(owner=permissions_pb.AgentOwnerAuthority()),
        created_at=_timestamp(),
    )
    if closed_at is not None:
        result.closed_at.CopyFrom(_timestamp(closed_at))
    return result


class FakeStub:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.transient_errors: dict[str, list[grpc.aio.AioRpcError]] = {}
        self.errors: dict[str, grpc.aio.AioRpcError] = {}

    async def _call(self, name: str, request: Any, response: Any, **kwargs: Any) -> Any:
        self.calls.append((name, request, kwargs))
        transient = self.transient_errors.get(name)
        if transient:
            raise transient.pop(0)
        if name in self.errors:
            raise self.errors[name]
        return response

    async def GetRepo(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("GetRepo", request, _wire_repo(), **kwargs)

    async def ListRepoBranches(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "ListRepoBranches",
            request,
            repo_pb.RepoBranches(
                source=request.source,
                branches=[repo_pb.RepoBranch(name="main", commit_sha="a" * 40)],
            ),
            **kwargs,
        )

    async def RetireRepoBranch(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "RetireRepoBranch",
            request,
            repo_pb.RepoBranchRetirement(
                operation_id=str(RECEIPT_ID),
                cleanup=repo_pb.RepoBranchRetirementCleanup(
                    pending=2, completed=1, retained_repository_roots=1
                ),
            ),
            **kwargs,
        )

    async def CreateRepoBranch(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "CreateRepoBranch",
            request,
            repo_pb.RequestedRepoSelection(
                canonical_ref=request.canonical_ref, branch_name=request.name
            ),
            **kwargs,
        )

    async def CreateSession(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("CreateSession", request, _wire_session(), **kwargs)

    async def PublishSessionRepo(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("PublishSessionRepo", request, _wire_session().repos[0], **kwargs)

    async def SetAgentMemoryNamespaces(self, request: Any, **kwargs: Any) -> Any:
        wire = _wire_agent()
        if request.HasField("memory_namespaces"):
            wire.memory_namespaces.CopyFrom(request.memory_namespaces)
        return await self._call("SetAgentMemoryNamespaces", request, wire, **kwargs)

    async def ArchiveSession(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "ArchiveSession",
            request,
            service_pb.ArchiveSessionResponse(session_id=request.session_id),
            **kwargs,
        )

    async def RemoveSessionRepo(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "RemoveSessionRepo",
            request,
            service_pb.RemoveSessionRepoResponse(attachment_id=request.attachment_id),
            **kwargs,
        )

    async def GetSession(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("GetSession", request, _wire_session(), **kwargs)

    async def AddSessionRepos(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("AddSessionRepos", request, _wire_session(), **kwargs)

    async def SetSessionAuthoringPool(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("SetSessionAuthoringPool", request, _wire_session(), **kwargs)

    async def ReconcileSessionRepo(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("ReconcileSessionRepo", request, _wire_session().repos[0], **kwargs)

    async def GetOriginSession(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "GetOriginSession",
            request,
            session_pb.SessionOrigin(session=_wire_session(), agent=_wire_agent()),
            **kwargs,
        )

    async def CreateAgent(self, request: Any, **kwargs: Any) -> Any:
        authority = request.authority if request.HasField("authority") else None
        return await self._call("CreateAgent", request, _wire_agent(authority=authority), **kwargs)

    async def SetAgentRole(self, request: Any, **kwargs: Any) -> Any:
        authority = request.authority if request.HasField("authority") else None
        return await self._call("SetAgentRole", request, _wire_agent(authority=authority), **kwargs)

    async def GetAgent(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("GetAgent", request, _wire_agent(), **kwargs)

    async def ListAgents(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "ListAgents",
            request,
            service_pb.ListAgentsResponse(
                agents=[_wire_agent()],
                page=pagination_pb.PageResponse(next_page_token="next"),
            ),
            **kwargs,
        )

    async def ListAgentItems(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "ListAgentItems",
            request,
            service_pb.ListAgentItemsResponse(
                page=pagination_pb.PageResponse(),
            ),
            **kwargs,
        )

    async def SetAgentModel(self, request: Any, **kwargs: Any) -> Any:
        return await self._call("SetAgentModel", request, _wire_agent(), **kwargs)

    async def SetAgentApprovalMode(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "SetAgentApprovalMode",
            request,
            _wire_agent(approval_mode=request.approval_mode),
            **kwargs,
        )

    async def SendMessage(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "SendMessage",
            request,
            agent_pb.AgentMessageReceipt(
                id=str(RECEIPT_ID),
                agent_id=str(AGENT_ID),
                accepted_at=_timestamp(),
                origin=agent_pb.AgentSubmissionOrigin(
                    principal_user_id=str(USER_ID),
                    human=agent_pb.HumanAgentSubmission(),
                ),
            ),
            **kwargs,
        )

    async def StopAgent(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "StopAgent",
            request,
            agent_pb.AgentStopReceipt(
                agent_id=str(AGENT_ID),
                accepted_at=_timestamp(),
                had_active_work=True,
            ),
            **kwargs,
        )

    async def CloseAgent(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "CloseAgent",
            request,
            agent_pb.AgentLifecycleReceipt(agent_id=str(AGENT_ID)),
            **kwargs,
        )

    async def ResumeAgent(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "ResumeAgent",
            request,
            agent_pb.AgentLifecycleReceipt(agent_id=str(AGENT_ID)),
            **kwargs,
        )

    async def WaitForTurn(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "WaitForTurn",
            request,
            agent_pb.AgentTurn(
                receipt_id=str(RECEIPT_ID),
                agent_id=str(AGENT_ID),
                turn_id=str(TURN_ID),
                status=agent_pb.AGENT_TURN_STATUS_COMPLETED,
            ),
            **kwargs,
        )

    async def RespondToAgentRequest(self, request: Any, **kwargs: Any) -> Any:
        return await self._call(
            "RespondToAgentRequest",
            request,
            agent_pb.AgentRequestResponseReceipt(
                id=str(RECEIPT_ID),
                agent_id=str(AGENT_ID),
                request_id=request.request_id,
                accepted_at=_timestamp(),
            ),
            **kwargs,
        )


def _transport(stub: FakeStub) -> GrpcSessionTransport:
    return GrpcSessionTransport._from_stubs(
        repo_stub=stub,
        session_stub=stub,
        agent_stub=stub,
        metadata=(
            ("authorization", "Bearer action-token"),
            ("x-athena-dispatch-id", "dispatch-1"),
        ),
        timeout_s=30,
    )


@pytest.mark.asyncio
async def test_generated_adapter_encodes_block_scope_and_platform_model_selector() -> None:
    stub = FakeStub()
    transport = _transport(stub)
    repo = await transport.get_repo(
        lab_id=None,
        canonical_ref="https://github.com/acme/training.git",
    )
    session = await transport.create_session(
        _CreateSessionCommand(
            lab_id=None,
            title=None,
            repos=(
                RepoSelection(
                    canonical_ref=repo.canonical_ref,
                    branch_name="candidate",
                ),
            ),
            idempotency_key="session:1",
        )
    )
    agent = await transport.create_agent(
        _CreateAgentCommand(
            session_id=session.id,
            model_key="claude-opus-5",
            connection_name=None,
            approval_mode=None,
            idempotency_key="agent:1",
        )
    )
    receipt = await transport.send_message(
        _SendMessageCommand(
            agent_id=agent.id,
            text="Improve it.",
            idempotency_key="message:1",
            attachments=(
                message_pb.MessageAttachmentInput(
                    artifact=message_pb.MessageArtifactInput(artifact_id=str(RECEIPT_ID))
                ),
            ),
        )
    )
    turn = await transport.wait_for_turn(receipt.id)

    calls = {name: (request, kwargs) for name, request, kwargs in stub.calls}
    get_repo, get_repo_kwargs = calls["GetRepo"]
    assert not get_repo.HasField("lab_id")
    create_session, _ = calls["CreateSession"]
    assert not create_session.HasField("lab_id")
    assert not create_session.HasField("title")
    assert create_session.idempotency_key == "session:1"
    create_agent, _ = calls["CreateAgent"]
    assert create_agent.model_selector.model_key == "claude-opus-5"
    assert not create_agent.model_selector.HasField("connection_name")
    assert not create_agent.HasField("approval_mode")
    assert create_agent.idempotency_key == "agent:1"
    send, _ = calls["SendMessage"]
    assert send.text == "Improve it."
    assert send.idempotency_key == "message:1"
    assert len(send.attachments) == 1
    assert send.attachments[0].WhichOneof("attachment") == "artifact"
    assert send.attachments[0].artifact.artifact_id == str(RECEIPT_ID)
    wait, wait_kwargs = calls["WaitForTurn"]
    assert wait.receipt_id == str(RECEIPT_ID)
    assert wait_kwargs["timeout"] == 30
    assert get_repo_kwargs["metadata"] == (
        ("authorization", "Bearer action-token"),
        ("x-athena-dispatch-id", "dispatch-1"),
    )
    assert get_repo_kwargs["timeout"] == 30
    assert turn.status is AgentTurnStatus.COMPLETED
    assert turn.turn_id == TURN_ID


@pytest.mark.asyncio
async def test_session_authoring_pool_round_trips_semantic_ref_and_private_fence() -> None:
    stub = FakeStub()
    transport = _transport(stub)
    selection = RepoSelection(
        canonical_ref="https://github.com/acme/training.git",
        branch_name="main",
    )
    pool = ComputePoolRef(scope="personal", name="default")

    created = await transport.create_session(
        _CreateSessionCommand(
            lab_id=LAB_ID,
            title="Pool test",
            repos=(selection,),
            idempotency_key="session:pool",
            authoring_pool=pool,
        )
    )
    selected = await transport.set_session_authoring_pool(
        _SetSessionAuthoringPoolCommand(
            session_id=SESSION_ID,
            authoring_pool=ComputePoolRef(scope="lab", name="gpu"),
            expected_version=created.authoring_pool_version,
            idempotency_key="session:pool:set",
        )
    )
    await transport.set_session_authoring_pool(
        _SetSessionAuthoringPoolCommand(
            session_id=SESSION_ID,
            authoring_pool=None,
            expected_version=selected.authoring_pool_version,
            idempotency_key="session:pool:any",
        )
    )

    calls = {name: request for name, request, _kwargs in stub.calls}
    create = calls["CreateSession"]
    assert create.authoring_pool.name == "default"
    assert create.authoring_pool.scope == 1
    exact = [request for name, request, _kwargs in stub.calls if name == "SetSessionAuthoringPool"][
        0
    ]
    automatic = [
        request for name, request, _kwargs in stub.calls if name == "SetSessionAuthoringPool"
    ][1]
    assert exact.authoring_pool.name == "gpu"
    assert exact.authoring_pool.scope == 2
    assert exact.expected_version == 4
    assert exact.idempotency_key == "session:pool:set"
    assert not automatic.HasField("authoring_pool")
    assert created.authoring_pool_id == POOL_ID
    assert created.authoring_pool_version == 4


@pytest.mark.asyncio
async def test_wait_uses_only_the_caller_owned_rpc_deadline() -> None:
    stub = FakeStub()
    turn = await _transport(stub).wait_for_turn(RECEIPT_ID, timeout=12.5)

    _name, request, kwargs = stub.calls[-1]
    assert request.receipt_id == str(RECEIPT_ID)
    assert kwargs["timeout"] == 12.5
    assert turn.status is AgentTurnStatus.COMPLETED


@pytest.mark.asyncio
async def test_origin_request_carries_no_client_selected_identity() -> None:
    stub = FakeStub()
    origin = await _transport(stub).get_origin()

    request = stub.calls[0][1]
    assert request.ListFields() == []
    assert origin.session.id == SESSION_ID
    assert origin.agent.id == AGENT_ID
    assert origin.agent.session_id == origin.session.id


@pytest.mark.asyncio
async def test_session_projection_preserves_attachment_identity_and_authoring_presence() -> None:
    stub = FakeStub()
    snapshot = await _transport(stub).get_session(SESSION_ID)

    attached = snapshot.repos[0]
    assert attached.id == ATTACHMENT_ID
    assert attached.position == 0
    assert attached.selection_version == 7
    assert attached.seed_branch_name == "main"
    assert attached.authoring.head_sha == "a" * 40
    assert attached.authoring.dirty is False
    assert attached.authoring.preparation_failure is None


@pytest.mark.asyncio
async def test_session_read_preserves_per_attachment_preparation_failure() -> None:
    wire = _wire_session()
    failed = wire.repos.add()
    failed.CopyFrom(wire.repos[0])
    failed.id = str(ITEM_ID)
    failed.position = 1
    failed.authoring.CopyFrom(
        session_pb.SessionRepoAuthoringProjection(
            state=session_pb.SESSION_REPO_AUTHORING_STATE_UNAVAILABLE,
            preparation_failure=errors_pb.Failure(
                kind=errors_pb.FAILURE_KIND_FAILED_PRECONDITION,
                code="git_failed",
                message="error: unknown switch 'z'\nusage: git worktree list",
                retryable=False,
                certainty=errors_pb.FAILURE_CERTAINTY_KNOWN,
            ),
        )
    )

    class FailedPreparationStub(FakeStub):
        async def GetSession(self, request: Any, **kwargs: Any) -> Any:
            return await self._call("GetSession", request, wire, **kwargs)

    stub = FailedPreparationStub()
    snapshot = await _transport(stub).get_session(SESSION_ID)
    assert snapshot.repos[0].authoring.preparation_failure is None
    observed = snapshot.repos[1].authoring.preparation_failure
    assert isinstance(observed, errors_pb.Failure)
    assert observed == failed.authoring.preparation_failure
    assert snapshot.repos[1].authoring.head_sha is None
    assert snapshot.repos[1].authoring.dirty is None
    # The resource is a snapshot, independent of subsequent transport messages.
    failed.authoring.ClearField("preparation_failure")
    assert observed.code == "git_failed"


def _status_details(reason: str, message: str, *, grpc_code: grpc.StatusCode) -> bytes:
    failure = AnyMessage()
    failure.Pack(
        errors_pb.Failure(
            kind=errors_pb.FAILURE_KIND_CONFLICT,
            code=reason,
            message=message,
            retryable=False,
            certainty=errors_pb.FAILURE_CERTAINTY_KNOWN,
        )
    )
    return status_pb2.Status(
        code=grpc_code.value[0],
        message=message,
        details=[failure],
    ).SerializeToString()


@pytest.mark.asyncio
async def test_mutation_maps_structured_idempotency_conflict() -> None:
    stub = FakeStub()
    stub.errors["CreateSession"] = grpc.aio.AioRpcError(
        grpc.StatusCode.ALREADY_EXISTS,
        trailing_metadata=grpc.aio.Metadata(
            (
                "grpc-status-details-bin",
                _status_details(
                    "idempotency_conflict",
                    "same key has different content",
                    grpc_code=grpc.StatusCode.ALREADY_EXISTS,
                ),
            )
        ),
        details="conflict",
    )

    with pytest.raises(AthenaIdempotencyConflict) as captured:
        await _transport(stub).create_session(
            _CreateSessionCommand(
                lab_id=LAB_ID,
                title="Changed",
                repos=(
                    RepoSelection(
                        canonical_ref="https://github.com/acme/training.git",
                        branch_name="main",
                    ),
                ),
                idempotency_key="same-key",
            )
        )

    assert captured.value.error_code == "idempotency_conflict"
    assert captured.value.kind == "conflict"
    assert captured.value.certainty == "known"
    assert str(captured.value) == "same key has different content"


@pytest.mark.asyncio
async def test_mutation_recovers_a_lost_response_with_the_exact_command() -> None:
    stub = FakeStub()
    stub.transient_errors["CreateSession"] = [
        grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE,
            details="response lost after commit",
        )
    ]
    command = _CreateSessionCommand(
        lab_id=LAB_ID,
        title="Stable",
        repos=(),
        idempotency_key="session:lost-response",
    )

    snapshot = await _transport(stub).create_session(command)

    calls = [call for call in stub.calls if call[0] == "CreateSession"]
    assert snapshot.id == SESSION_ID
    assert len(calls) == 2
    assert calls[0][1].SerializeToString(deterministic=True) == calls[1][1].SerializeToString(
        deterministic=True
    )
    assert calls[0][1].idempotency_key == "session:lost-response"
    assert calls[1][2]["timeout"] < calls[0][2]["timeout"]


@pytest.mark.asyncio
async def test_receipt_rejects_submicrosecond_timestamp() -> None:
    stub = FakeStub()

    async def send_with_nanos(request: Any, **kwargs: Any) -> Any:
        value = agent_pb.AgentMessageReceipt(
            id=str(RECEIPT_ID),
            agent_id=str(AGENT_ID),
            accepted_at=_timestamp(),
            origin=agent_pb.AgentSubmissionOrigin(
                principal_user_id=str(USER_ID),
                human=agent_pb.HumanAgentSubmission(),
            ),
        )
        value.accepted_at.nanos += 1
        return await stub._call("SendMessageNanos", request, value, **kwargs)

    stub.SendMessage = send_with_nanos  # type: ignore[method-assign]
    with pytest.raises(AthenaProtocolError, match="nanosecond precision"):
        await _transport(stub).send_message(
            _SendMessageCommand(
                agent_id=AGENT_ID,
                text="Improve it.",
                idempotency_key="message:1",
            )
        )


@pytest.mark.asyncio
async def test_receipt_preserves_managed_sender_and_operating_session() -> None:
    stub = FakeStub()
    sender_id = UUID("88888888-8888-4888-8888-888888888888")

    async def send_from_agent(request: Any, **kwargs: Any) -> Any:
        return await stub._call(
            "SendMessage",
            request,
            agent_pb.AgentMessageReceipt(
                id=str(RECEIPT_ID),
                agent_id=str(AGENT_ID),
                accepted_at=_timestamp(),
                origin=agent_pb.AgentSubmissionOrigin(
                    principal_user_id=str(USER_ID),
                    managed_agent=agent_pb.ManagedAgentSubmission(
                        agent_id=str(sender_id), session_id=str(SESSION_ID)
                    ),
                ),
            ),
            **kwargs,
        )

    stub.SendMessage = send_from_agent  # type: ignore[method-assign]
    receipt = await _transport(stub).send_message(
        _SendMessageCommand(agent_id=AGENT_ID, text="Review.", idempotency_key="message:review")
    )
    assert receipt.origin == _ManagedSubmissionSnapshot(
        principal_user_id=USER_ID, agent_id=sender_id, session_id=SESSION_ID
    )


@pytest.mark.asyncio
async def test_receipt_decodes_exact_action_submission_origin() -> None:
    stub = FakeStub()
    run_id = UUID("88888888-8888-4888-8888-888888888888")
    attempt_id = UUID("99999999-9999-4999-8999-999999999999")

    async def send_from_action(request: Any, **kwargs: Any) -> Any:
        return await stub._call(
            "SendMessageAction",
            request,
            agent_pb.AgentMessageReceipt(
                id=str(RECEIPT_ID),
                agent_id=str(AGENT_ID),
                accepted_at=_timestamp(),
                origin=agent_pb.AgentSubmissionOrigin(
                    principal_user_id=str(USER_ID),
                    action=agent_pb.ActionAgentSubmission(
                        run_id=str(run_id),
                        node_id="evaluate",
                        execution_attempt_id=str(attempt_id),
                    ),
                ),
            ),
            **kwargs,
        )

    stub.SendMessage = send_from_action  # type: ignore[method-assign]
    receipt = await _transport(stub).send_message(
        _SendMessageCommand(
            agent_id=AGENT_ID,
            text="Evaluate.",
            idempotency_key="message:action:1",
        )
    )

    assert receipt.origin == _ActionSubmissionSnapshot(
        principal_user_id=USER_ID,
        run_id=run_id,
        node_id="evaluate",
        execution_attempt_id=attempt_id,
    )


@pytest.mark.asyncio
async def test_agent_resource_rpcs_encode_explicit_contract_and_pagination() -> None:
    stub = FakeStub()
    transport = _transport(stub)
    selection = RepoSelection(
        canonical_ref="https://github.com/acme/training.git",
        branch_name="candidate",
    )

    await transport.add_session_repos(
        _AddSessionReposCommand(
            session_id=SESSION_ID,
            repos=(selection,),
            idempotency_key="repos:1",
        )
    )
    await transport.create_agent(
        _CreateAgentCommand(
            session_id=SESSION_ID,
            model_key="claude-opus-5",
            connection_name="Acme inference",
            approval_mode=AgentApprovalMode.SKIP,
            idempotency_key="agent:explicit",
        )
    )
    loaded = await transport.get_agent(AGENT_ID)
    page = await transport.list_agents(
        session_id=SESSION_ID,
        page_size=17,
        page_token="opaque",
        include_unlisted=True,
    )
    await transport.set_agent_model(
        _SetAgentModelCommand(
            agent_id=AGENT_ID,
            model_key="gpt-5.6-sol",
            connection_name=None,
            idempotency_key="model:1",
        )
    )
    await transport.set_agent_approval_mode(
        _SetAgentApprovalModeCommand(
            agent_id=AGENT_ID,
            approval_mode=AgentApprovalMode.ASK,
            idempotency_key="approval:1",
        )
    )

    calls = {name: request for name, request, _kwargs in stub.calls}
    add_repos = calls["AddSessionRepos"]
    assert add_repos.idempotency_key == "repos:1"
    assert add_repos.repos[0].branch_name == "candidate"
    create = calls["CreateAgent"]
    assert create.model_selector.model_key == "claude-opus-5"
    assert create.model_selector.connection_name == "Acme inference"
    assert create.approval_mode == permissions_pb.AGENT_APPROVAL_MODE_SKIP
    listing = calls["ListAgents"]
    assert listing.include_unlisted is True
    assert listing.page.page_size == 17
    assert listing.page.page_token == "opaque"
    assert calls["SetAgentModel"].idempotency_key == "model:1"
    assert calls["SetAgentModel"].model_selector.model_key == "gpt-5.6-sol"
    assert not calls["SetAgentModel"].model_selector.HasField("connection_name")
    assert calls["SetAgentApprovalMode"].approval_mode == permissions_pb.AGENT_APPROVAL_MODE_ASK
    assert loaded.model_route_id == MODEL_ROUTE_ID
    assert loaded.approval_mode is AgentApprovalMode.ASK
    assert page.next_page_token == "next"
    assert page.agents == (loaded,)


@pytest.mark.asyncio
async def test_exact_route_and_thinking_share_one_rpc() -> None:
    stub = FakeStub()
    transport = _transport(stub)
    await transport.create_agent(
        _CreateAgentCommand(
            session_id=SESSION_ID,
            model_route_id=MODEL_ROUTE_ID,
            thinking="low",
            approval_mode=AgentApprovalMode.ASK,
            idempotency_key="create:route",
        )
    )
    await transport.set_agent_model(
        _SetAgentModelCommand(
            agent_id=AGENT_ID,
            model_route_id=OTHER_MODEL_ROUTE_ID,
            thinking=4096,
            idempotency_key="set:route",
        )
    )
    create, update = [request for _, request, _ in stub.calls]
    assert create.model_route_id == str(MODEL_ROUTE_ID)
    assert create.thinking.effort == "low"
    assert create.approval_mode == permissions_pb.AGENT_APPROVAL_MODE_ASK
    assert update.model_route_id == str(OTHER_MODEL_ROUTE_ID)
    assert update.thinking.budget_tokens == 4096
    assert not any(request.HasField("model_selector") for request in (create, update))


@pytest.mark.asyncio
async def test_agent_approval_mode_edits_round_trips_through_wire_adapter() -> None:
    stub = FakeStub()
    transport = _transport(stub)

    agent = await transport.set_agent_approval_mode(
        _SetAgentApprovalModeCommand(
            agent_id=AGENT_ID,
            approval_mode=AgentApprovalMode.EDITS,
            idempotency_key="approval:edits",
        )
    )

    name, request, _kwargs = stub.calls[-1]
    assert name == "SetAgentApprovalMode"
    assert request.approval_mode == permissions_pb.AGENT_APPROVAL_MODE_EDITS
    assert agent.approval_mode is AgentApprovalMode.EDITS
    assert agent.effective_approval_mode is AgentApprovalMode.ASK


@pytest.mark.asyncio
async def test_agent_lifecycle_round_trips_exact_wire_contract() -> None:
    stub = FakeStub()
    transport = _transport(stub)

    async def get_closed_agent(request: Any, **kwargs: Any) -> Any:
        return await stub._call(
            "GetClosedAgent",
            request,
            _wire_agent(closed_at=CLOSED_AT),
            **kwargs,
        )

    stub.GetAgent = get_closed_agent  # type: ignore[method-assign]
    loaded = await transport.get_agent(AGENT_ID)
    assert loaded.closed_at == CLOSED_AT

    stopped = await transport.stop_agent(
        _StopAgentCommand(
            agent_id=AGENT_ID,
            reason="operator requested",
            idempotency_key="stop:1",
        )
    )
    closed = await transport.close_agent(
        _CloseAgentCommand(agent_id=AGENT_ID, idempotency_key="close:1")
    )
    resumed = await transport.resume_agent(
        _ResumeAgentCommand(agent_id=AGENT_ID, idempotency_key="resume:1")
    )

    calls = {name: request for name, request, _kwargs in stub.calls}
    assert calls["StopAgent"].agent_id == str(AGENT_ID)
    assert calls["StopAgent"].reason == "operator requested"
    assert calls["StopAgent"].idempotency_key == "stop:1"
    assert calls["CloseAgent"].idempotency_key == "close:1"
    assert calls["ResumeAgent"].idempotency_key == "resume:1"
    assert stopped.agent_id == AGENT_ID
    assert stopped.had_active_work is True
    assert stopped.accepted_at == CREATED_AT
    assert closed.agent_id == AGENT_ID
    assert resumed.agent_id == AGENT_ID

    await transport.stop_agent(
        _StopAgentCommand(agent_id=AGENT_ID, reason=None, idempotency_key="stop:2")
    )
    _name, request, _kwargs = stub.calls[-1]
    assert not request.HasField("reason")


@pytest.mark.asyncio
async def test_list_agent_items_encodes_scope_and_decodes_closed_typed_content() -> None:
    stub = FakeStub()
    blob = artifact_pb.BlobRef(
        blob_id="blob:transcript-value",
        content_digest="a" * 64,
        size_bytes=42,
        media_type="application/json",
        codec="json",
    )

    def item(sequence: int, **content: Any) -> agent_pb.AgentItem:
        return agent_pb.AgentItem(
            id=str(UUID(int=sequence)),
            agent_id=str(AGENT_ID),
            sequence=sequence,
            turn_id=str(TURN_ID),
            created_at=_timestamp(),
            **content,
        )

    async def list_items(request: Any, **kwargs: Any) -> Any:
        return await stub._call(
            "ListAgentItemsTyped",
            request,
            service_pb.ListAgentItemsResponse(
                items=[
                    item(
                        1,
                        user_message=agent_pb.AgentUserMessage(
                            text="Evaluate.",
                            attachments=[
                                message_pb.MessageAttachment(
                                    artifact=message_pb.MessageArtifactAttachment(
                                        artifact_id=str(RECEIPT_ID),
                                        artifact_name="result",
                                        size_bytes=2**60,
                                        content_hash="a" * 64,
                                    )
                                ),
                                message_pb.MessageAttachment(
                                    run=message_pb.MessageRunAttachment(
                                        run_id=str(RECEIPT_ID),
                                        run_number=1,
                                        status=run_pb.RUN_STATUS_PREPARING,
                                    )
                                ),
                                message_pb.MessageAttachment(
                                    node=message_pb.MessageNodeAttachment(
                                        attachment_id=str(RECEIPT_ID),
                                        workflow_key="workflow",
                                        node_id="train",
                                        label="Train",
                                    )
                                ),
                            ],
                            receipt_id=str(RECEIPT_ID),
                            idempotency_key="message:exact-operation",
                        ),
                    ),
                    item(
                        2,
                        assistant_message=agent_pb.AgentAssistantMessage(
                            text="I will evaluate it."
                        ),
                    ),
                    item(
                        3,
                        tool_call=agent_pb.AgentToolCall(
                            state="running",
                            call_id=str(TOOL_CALL_ID),
                            provider_call_id="provider-call",
                            tool_name="evaluate",
                            input=value_pb.Value(
                                encoded_value=value_pb.EncodedValue(
                                    codec="json",
                                    blob=blob,
                                    media_type="application/json",
                                    schema_uri="urn:athena:candidate",
                                )
                            ),
                        ),
                    ),
                    item(
                        4,
                        tool_result=agent_pb.AgentToolResult(
                            call_id=str(TOOL_CALL_ID),
                            tool_name="evaluate",
                            content="The external side-effect outcome is unknown.",
                            is_error=True,
                            output=value_pb.Value(
                                artifact_ref=artifact_pb.ArtifactRef(
                                    artifact_id=str(ATTACHMENT_ID),
                                    name="candidate",
                                    content=blob,
                                )
                            ),
                            status="outcome_unknown",
                        ),
                    ),
                    item(
                        5,
                        approval=agent_pb.AgentApprovalInteraction(
                            request=agent_pb.AgentApprovalRequest(
                                request_id="permission-1",
                                kind=agent_pb.AGENT_APPROVAL_REQUEST_KIND_TOOL,
                                summary="Run evaluator",
                                ordinal=1,
                                total=1,
                            )
                        ),
                    ),
                    item(
                        6,
                        approval=agent_pb.AgentApprovalInteraction(
                            response=agent_pb.AgentApprovalResponse(
                                request_id="permission-1",
                                approved=True,
                            )
                        ),
                    ),
                    item(
                        7,
                        input=agent_pb.AgentInputInteraction(
                            request_state="resolved",
                            request=agent_pb.AgentQuestionRequest(
                                request_id="question-1",
                                questions=[
                                    agent_pb.AgentQuestion(
                                        question_id="q1",
                                        question="Token?",
                                        header="Input",
                                        secret=True,
                                    )
                                ],
                                ordinal=1,
                                total=1,
                            ),
                        ),
                    ),
                    item(
                        8,
                        input=agent_pb.AgentInputInteraction(
                            response=agent_pb.AgentQuestionResponse(
                                request_id="question-1",
                                answers=[
                                    agent_pb.AgentQuestionAnswer(
                                        question_id="q2",
                                        multiple=agent_pb.AgentQuestionAnswerList(
                                            values=["a", "b"]
                                        ),
                                    )
                                ],
                                redacted_question_ids=["q1"],
                                public_text="Input: [redacted]",
                            )
                        ),
                    ),
                    item(
                        9,
                        system_message=agent_pb.AgentSystemMessage(text="Visible notice"),
                    ),
                    item(10, interrupt=agent_pb.AgentInterrupt(reason="stop")),
                ],
                page=pagination_pb.PageResponse(next_page_token="snapshot-next"),
            ),
            **kwargs,
        )

    stub.ListAgentItems = list_items  # type: ignore[method-assign]
    page = await _transport(stub).list_agent_items(
        agent_id=AGENT_ID,
        turn_id=TURN_ID,
        page_size=7,
        page_token="snapshot-prior",
    )

    _name, request, kwargs = stub.calls[-1]
    assert request.agent_id == str(AGENT_ID)
    assert request.turn_id == str(TURN_ID)
    assert request.page.page_size == 7
    assert request.page.page_token == "snapshot-prior"
    assert kwargs["timeout"] == 30
    assert page.next_page_token == "snapshot-next"
    assert [value.sequence for value in page.items] == list(range(1, 11))
    assert isinstance(page.items[0].content, AgentUserMessage)
    assert page.items[0].content.attachments == (
        {
            "type": "artifact",
            "artifactId": str(RECEIPT_ID),
            "artifactName": "result",
            "contentHash": "a" * 64,
            "sizeBytes": 2**60,
            "nodeId": None,
            "runId": None,
        },
        {
            "type": "run",
            "runId": str(RECEIPT_ID),
            "runName": None,
            "runNumber": 1,
            "status": "preparing",
            "nodeCount": None,
        },
        {
            "type": "node",
            "attachmentId": str(RECEIPT_ID),
            "workflowKey": "workflow",
            "nodeId": "train",
            "label": "Train",
            "blockKey": None,
        },
    )
    assert page.items[0].content.receipt_id == RECEIPT_ID
    assert page.items[0].content.idempotency_key == "message:exact-operation"
    assert isinstance(page.items[1].content, AgentAssistantMessage)
    assert isinstance(page.items[2].content, AgentToolCall)
    assert page.items[2].content.state == "running"
    assert page.items[2].content.input == EncodedValue(
        codec="json",
        body=BlobRef(
            blob_id="blob:transcript-value",
            content_digest="a" * 64,
            size_bytes=42,
            media_type="application/json",
            codec="json",
        ),
        media_type="application/json",
        schema_uri="urn:athena:candidate",
    )
    assert isinstance(page.items[3].content, AgentToolResult)
    assert page.items[3].content.status == "outcome_unknown"
    assert page.items[3].content.output == ArtifactRef(
        artifact_id=ATTACHMENT_ID,
        name="candidate",
        content=BlobRef(
            blob_id="blob:transcript-value",
            content_digest="a" * 64,
            size_bytes=42,
            media_type="application/json",
            codec="json",
        ),
    )
    assert not isinstance(page.items[2].content.input, Message)
    assert not isinstance(page.items[3].content.output, Message)
    assert isinstance(page.items[4].content, AgentApprovalRequest)
    assert isinstance(page.items[5].content, AgentApprovalResponse)
    assert isinstance(page.items[6].content, AgentQuestionRequest)
    assert page.items[6].content.request_state == "resolved"
    assert isinstance(page.items[7].content, AgentQuestionResponse)
    assert page.items[7].content.answers == (("q2", ("a", "b")),)
    assert page.items[7].content.redacted_question_ids == ("q1",)
    assert page.items[7].content.public_text == "Input: [redacted]"
    assert isinstance(page.items[8].content, AgentSystemMessage)
    assert isinstance(page.items[9].content, AgentInterrupt)


@pytest.mark.asyncio
async def test_list_agent_items_rejects_ungoverned_or_malformed_content() -> None:
    stub = FakeStub()

    async def ungoverned_item(request: Any, **kwargs: Any) -> Any:
        return await stub._call(
            "ListAgentItemsUngoverned",
            request,
            service_pb.ListAgentItemsResponse(
                items=[
                    agent_pb.AgentItem(
                        id=str(ITEM_ID),
                        agent_id=str(AGENT_ID),
                        sequence=1,
                        created_at=_timestamp(),
                    )
                ],
                page=pagination_pb.PageResponse(),
            ),
            **kwargs,
        )

    stub.ListAgentItems = ungoverned_item  # type: ignore[method-assign]
    with pytest.raises(AthenaProtocolError, match="governed content"):
        await _transport(stub).list_agent_items(
            agent_id=AGENT_ID,
            turn_id=None,
            page_size=50,
            page_token=None,
        )


@pytest.mark.asyncio
async def test_wait_decodes_typed_approval_and_exact_value() -> None:
    stub = FakeStub()

    async def wait_for_approval(request: Any, **kwargs: Any) -> Any:
        value = agent_pb.AgentTurn(
            receipt_id=str(RECEIPT_ID),
            agent_id=str(AGENT_ID),
            turn_id=str(TURN_ID),
            status=agent_pb.AGENT_TURN_STATUS_WAITING_FOR_APPROVAL,
            approval=agent_pb.AgentApprovalRequest(
                request_id="permission-1",
                kind=agent_pb.AGENT_APPROVAL_REQUEST_KIND_TOOL,
                summary="Run evaluator",
                tool_name="evaluate",
                parameters=value_pb.Value(
                    object_value=value_pb.ObjectValue(
                        fields=[
                            value_pb.ObjectField(
                                name="candidate",
                                value=value_pb.Value(
                                    integer_decimal=("1234567890123456789012345678901234567890")
                                ),
                            )
                        ]
                    )
                ),
                ordinal=1,
                total=1,
            ),
        )
        return await stub._call("WaitForApproval", request, value, **kwargs)

    stub.WaitForTurn = wait_for_approval  # type: ignore[method-assign]
    turn = await _transport(stub).wait_for_turn(RECEIPT_ID)

    assert turn.status is AgentTurnStatus.WAITING_FOR_APPROVAL
    assert isinstance(turn.pending_request, AgentApprovalRequest)
    assert turn.pending_request.kind is AgentApprovalRequestKind.TOOL
    assert turn.pending_request.parameters == {
        "candidate": 1234567890123456789012345678901234567890
    }
    assert turn.pending_request.parameters_present is True
    assert turn.pending_request.approve() == AgentApprovalResponse(
        request_id="permission-1",
        approved=True,
    )

    async def wait_for_question(request: Any, **kwargs: Any) -> Any:
        value = agent_pb.AgentTurn(
            receipt_id=str(RECEIPT_ID),
            agent_id=str(AGENT_ID),
            turn_id=str(TURN_ID),
            status=agent_pb.AGENT_TURN_STATUS_WAITING_FOR_INPUT,
            question=agent_pb.AgentQuestionRequest(
                request_id="question-1",
                questions=[
                    agent_pb.AgentQuestion(
                        question_id="q1",
                        question="Choose",
                        header="Choice",
                        options=[
                            agent_pb.AgentQuestionOption(
                                label="A",
                                description="First",
                            )
                        ],
                        allow_other=True,
                    )
                ],
                ordinal=1,
                total=1,
            ),
        )
        return await stub._call("WaitForQuestion", request, value, **kwargs)

    stub.WaitForTurn = wait_for_question  # type: ignore[method-assign]
    question_turn = await _transport(stub).wait_for_turn(RECEIPT_ID)
    assert isinstance(question_turn.pending_request, AgentQuestionRequest)
    assert question_turn.pending_request.questions[0].options[0].label == "A"
    assert question_turn.pending_request.answer({"q1": ["A", "custom"]}) == AgentQuestionAnswers(
        request_id="question-1",
        answers=(("q1", ("A", "custom")),),
    )


@pytest.mark.asyncio
async def test_respond_encodes_explicit_decision_and_answer_shapes() -> None:
    stub = FakeStub()
    transport = _transport(stub)
    approval = AgentApprovalResponse(request_id="permission-1", approved=False)
    questions = AgentQuestionAnswers(
        request_id="question-1",
        answers=(
            ("q1", "one"),
            ("q2", ("two", "three")),
        ),
    )

    rejected = await transport.respond_to_agent_request(
        _RespondToAgentRequestCommand(
            agent_id=AGENT_ID,
            response=approval,
            idempotency_key="reject:1",
        )
    )
    answered = await transport.respond_to_agent_request(
        _RespondToAgentRequestCommand(
            agent_id=AGENT_ID,
            response=questions,
            idempotency_key="answer:1",
        )
    )

    reject_request = stub.calls[-2][1]
    answer_request = stub.calls[-1][1]
    assert reject_request.WhichOneof("response") == "reject"
    assert reject_request.idempotency_key == "reject:1"
    assert answer_request.WhichOneof("response") == "answers"
    assert answer_request.answers.answers[0].WhichOneof("answer") == "single"
    assert answer_request.answers.answers[1].multiple.values == ["two", "three"]
    assert rejected.request_id == "permission-1"
    assert answered.request_id == "question-1"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode,wire_mode",
    [
        ("ff_only", service_pb.SESSION_REPO_RECONCILE_MODE_FF_ONLY),
        ("merge", service_pb.SESSION_REPO_RECONCILE_MODE_MERGE),
        ("rebase", service_pb.SESSION_REPO_RECONCILE_MODE_REBASE),
    ],
)
@pytest.mark.parametrize("expected_sha", [None, "a" * 40, "a" * 64])
async def test_reconcile_encodes_exact_selection_and_optional_head(mode, wire_mode, expected_sha):
    stub = FakeStub()
    snapshot = await _transport(stub).reconcile_session_repo(
        _ReconcileSessionRepoCommand(
            session_id=SESSION_ID,
            attachment_id=ATTACHMENT_ID,
            expected_selection_version=7,
            mode=mode,
            expected_remote_head_sha=expected_sha,
        )
    )
    assert snapshot.id == ATTACHMENT_ID
    assert len(stub.calls) == 1
    name, request, metadata = stub.calls[0]
    assert name == "ReconcileSessionRepo"
    assert request.session_id == str(SESSION_ID)
    assert request.attachment_id == str(ATTACHMENT_ID)
    assert request.expected_selection_version == 7
    assert request.mode == wire_mode
    assert request.HasField("expected_remote_head_sha") == (expected_sha is not None)
    if expected_sha is not None:
        assert request.expected_remote_head_sha == expected_sha
    assert metadata["metadata"] == _transport(stub)._metadata


@pytest.mark.asyncio
async def test_reconcile_never_replays_an_uncertain_git_mutation():
    stub = FakeStub()
    stub.transient_errors["ReconcileSessionRepo"] = [
        grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE,
            details="response lost after Git mutation",
        )
    ]
    with pytest.raises(AthenaTransportError):
        await _transport(stub).reconcile_session_repo(
            _ReconcileSessionRepoCommand(
                session_id=SESSION_ID,
                attachment_id=ATTACHMENT_ID,
                expected_selection_version=7,
                mode="ff_only",
                expected_remote_head_sha=None,
            )
        )
    assert len(stub.calls) == 1


@pytest.mark.asyncio
async def test_publish_session_repo_sends_exact_fields_and_does_not_replay() -> None:
    from athena._session_transport_types import _PublishSessionRepoCommand

    stub = FakeStub()
    transport = _transport(stub)
    snapshot = await transport.publish_session_repo(
        _PublishSessionRepoCommand(
            session_id=SESSION_ID,
            attachment_id=ATTACHMENT_ID,
            expected_selection_version=7,
            expected_published_head_sha="a" * 40,
            upload_code_bundle=False,
        )
    )
    assert snapshot.id == ATTACHMENT_ID
    name, request, _options = stub.calls[0]
    assert name == "PublishSessionRepo"
    assert request.session_id == str(SESSION_ID)
    assert request.attachment_id == str(ATTACHMENT_ID)
    assert request.expected_selection_version == 7
    assert request.expected_published_head_sha == "a" * 40
    assert request.upload_code_bundle is False

    stub_err = FakeStub()
    stub_err.transient_errors["PublishSessionRepo"] = [
        grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE, grpc.aio.Metadata(), grpc.aio.Metadata(), "lost stream"
        )
    ]
    with pytest.raises(AthenaTransportError):
        await _transport(stub_err).publish_session_repo(
            _PublishSessionRepoCommand(
                session_id=SESSION_ID,
                attachment_id=ATTACHMENT_ID,
                expected_selection_version=7,
                expected_published_head_sha=None,
                upload_code_bundle=True,
            )
        )
    assert len(stub_err.calls) == 1


@pytest.mark.asyncio
async def test_agent_memory_namespaces_round_trip() -> None:
    from athena._session_transport_types import _SetAgentMemoryNamespacesCommand

    stub = FakeStub()
    transport = _transport(stub)
    created = await transport.create_agent(
        _CreateAgentCommand(
            session_id=SESSION_ID,
            approval_mode=None,
            idempotency_key="agent:create:ns",
            model_key="claude-opus-5",
            memory_namespaces=("research", "experiments"),
        )
    )
    assert created.id == AGENT_ID
    name, create_req, _ = stub.calls[0]
    assert name == "CreateAgent"
    assert list(create_req.memory_namespaces.names) == ["research", "experiments"]

    updated = await transport.set_agent_memory_namespaces(
        _SetAgentMemoryNamespacesCommand(
            agent_id=AGENT_ID,
            memory_namespaces=("alpha", "beta"),
            idempotency_key="agent:ns:1",
        )
    )
    assert updated.memory_namespaces == ("alpha", "beta")
    name, set_req, _ = stub.calls[1]
    assert name == "SetAgentMemoryNamespaces"
    assert set_req.agent_id == str(AGENT_ID)
    assert list(set_req.memory_namespaces.names) == ["alpha", "beta"]
    assert set_req.idempotency_key == "agent:ns:1"
    for namespaces in ((), None):
        updated = await transport.set_agent_memory_namespaces(
            _SetAgentMemoryNamespacesCommand(
                agent_id=AGENT_ID,
                memory_namespaces=namespaces,
                idempotency_key=f"agent:ns:{namespaces}",
            )
        )
        assert updated.memory_namespaces == namespaces
        assert stub.calls[-1][1].HasField("memory_namespaces") == (namespaces is not None)


@pytest.mark.asyncio
@pytest.mark.parametrize("lab_id", [LAB_ID, None])
async def test_retire_branch_wire_preserves_identity_on_retry(lab_id: UUID | None) -> None:
    stub = FakeStub()
    stub.transient_errors["RetireRepoBranch"] = [
        grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE, grpc.aio.Metadata(), grpc.aio.Metadata(), "lost response"
        )
    ]
    command = _RetireRepoBranchCommand(
        lab_id, "github.com/acme/training", "candidate", "retire-key"
    )
    result = await _transport(stub).retire_repo_branch(command)
    assert result == RepoBranchRetirement(RECEIPT_ID, RepoBranchRetirementCleanup(2, 1, 1))
    assert len(stub.calls) == 2
    method, request, metadata = stub.calls[0]
    assert method == "RetireRepoBranch"
    assert request == service_pb.RetireRepoBranchRequest(
        lab_id=str(lab_id) if lab_id is not None else None,
        canonical_ref=command.canonical_ref,
        branch_name=command.branch_name,
        idempotency_key=command.idempotency_key,
    )
    assert stub.calls[1][1] == request
    assert stub.calls[1][2]["metadata"] == metadata["metadata"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,error_type",
    [
        (grpc.StatusCode.PERMISSION_DENIED, AthenaTransportError),
        (grpc.StatusCode.FAILED_PRECONDITION, AthenaTransportError),
        (grpc.StatusCode.ALREADY_EXISTS, AthenaIdempotencyConflict),
    ],
)
async def test_retire_branch_does_not_retry_rejected_commands(status, error_type):
    stub = FakeStub()
    stub.errors["RetireRepoBranch"] = grpc.aio.AioRpcError(
        status, grpc.aio.Metadata(), grpc.aio.Metadata(), "retirement rejected"
    )
    command = _RetireRepoBranchCommand(LAB_ID, "github.com/acme/training", "candidate", "key")
    with pytest.raises(error_type):
        await _transport(stub).retire_repo_branch(command)
    assert len(stub.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response",
    [
        repo_pb.RepoBranchRetirement(operation_id=str(RECEIPT_ID)),
        repo_pb.RepoBranchRetirement(
            operation_id="invalid", cleanup=repo_pb.RepoBranchRetirementCleanup()
        ),
        *[
            repo_pb.RepoBranchRetirement(
                operation_id=str(RECEIPT_ID),
                cleanup=repo_pb.RepoBranchRetirementCleanup(**counts),
            )
            for counts in [
                {"pending": -1},
                {"completed": -1},
                {"retained_repository_roots": -1},
                {"completed": 1, "retained_repository_roots": 2},
            ]
        ],
    ],
)
async def test_retire_branch_rejects_invalid_response(response):
    class InvalidRetirement(FakeStub):
        async def RetireRepoBranch(self, request, **kwargs):
            return response

    command = _RetireRepoBranchCommand(LAB_ID, "github.com/acme/training", "candidate", "key")
    with pytest.raises(AthenaProtocolError):
        await _transport(InvalidRetirement()).retire_repo_branch(command)


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["commit", "branch"])
async def test_create_branch_wire_preserves_source_and_replay_key(source: str) -> None:
    stub = FakeStub()
    stub.transient_errors["CreateRepoBranch"] = [
        grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE, grpc.aio.Metadata(), grpc.aio.Metadata(), "lost response"
        )
    ]
    command = _CreateRepoBranchCommand(
        LAB_ID,
        "github.com/acme/training",
        "candidate",
        "a" * 40 if source == "commit" else None,
        "main" if source == "branch" else None,
        "branch-key",
    )
    result = await _transport(stub).create_repo_branch(command)
    assert result == RepoSelection(command.canonical_ref, command.name)
    method, request, _ = stub.calls[0]
    assert method == "CreateRepoBranch"
    assert request == service_pb.CreateRepoBranchRequest(
        lab_id=str(LAB_ID),
        canonical_ref=command.canonical_ref,
        name=command.name,
        from_commit=command.from_commit or "",
        from_branch=command.from_branch,
        idempotency_key=command.idempotency_key,
    )
    assert len(stub.calls) == 2
    assert stub.calls[1][1] == request


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source,wire_source",
    [
        ("published", repo_pb.REPO_BRANCH_SOURCE_PUBLISHED),
        ("origin", repo_pb.REPO_BRANCH_SOURCE_ORIGIN),
    ],
)
async def test_branch_listing_preserves_source_and_repository_identity(source, wire_source):
    from athena import RepoBranch

    stub = FakeStub()
    result = await _transport(stub).list_repo_branches(
        lab_id=LAB_ID,
        canonical_ref="github.com/acme/training",
        source=source,
    )
    assert result == (RepoBranch("main", "a" * 40),)
    assert stub.calls[0][1] == service_pb.ListRepoBranchesRequest(
        lab_id=str(LAB_ID),
        canonical_ref="github.com/acme/training",
        source=wire_source,
    )


@pytest.mark.asyncio
async def test_origin_failure_is_not_replaced_by_published_listing():
    stub = FakeStub()
    stub.errors["ListRepoBranches"] = grpc.aio.AioRpcError(
        grpc.StatusCode.FAILED_PRECONDITION,
        grpc.aio.Metadata(),
        grpc.aio.Metadata(),
        "offline",
    )
    with pytest.raises(AthenaTransportError):
        await _transport(stub).list_repo_branches(
            lab_id=LAB_ID,
            canonical_ref="github.com/acme/training",
            source="origin",
        )
    assert len(stub.calls) == 1
    assert stub.calls[0][1].source == repo_pb.REPO_BRANCH_SOURCE_ORIGIN


@pytest.mark.asyncio
async def test_branch_listing_rejects_a_response_from_another_source():
    class WrongSource(FakeStub):
        async def ListRepoBranches(self, request: Any, **kwargs: Any) -> Any:
            return repo_pb.RepoBranches(source=repo_pb.REPO_BRANCH_SOURCE_PUBLISHED)

    with pytest.raises(AthenaProtocolError, match="source"):
        await _transport(WrongSource()).list_repo_branches(
            lab_id=LAB_ID,
            canonical_ref="github.com/acme/training",
            source="origin",
        )


@pytest.mark.asyncio
async def test_run_scoped_session_requests_share_captured_recovery(monkeypatch):
    from unittest.mock import AsyncMock

    from athena._retry import WorkerRecoveryExhausted

    stub = FakeStub()
    stub.transient_errors["GetRepo"] = [grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE)] * 4
    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    transport = GrpcSessionTransport._from_stubs(
        repo_stub=stub,
        session_stub=stub,
        agent_stub=stub,
        metadata=(("x-athena-dispatch-id", "stable-dispatch"),),
        reconnect_grace_seconds=60,
    )
    await transport.get_repo(lab_id=None, canonical_ref="https://github.com/acme/training.git")
    assert len(stub.calls) == 5
    assert all(request is stub.calls[0][1] for _, request, _ in stub.calls)
    assert all(options["metadata"] == stub.calls[0][2]["metadata"] for _, _, options in stub.calls)
    transport._reconnect_grace_seconds = 0
    stub.errors["GetRepo"] = grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE)
    with pytest.raises(WorkerRecoveryExhausted):
        await transport.get_repo(lab_id=None, canonical_ref="https://github.com/acme/training.git")
    assert len(stub.calls) == 6


@pytest.mark.asyncio
@pytest.mark.parametrize("lab_id", [LAB_ID, None])
async def test_session_cleanup_wire_preserves_operation_identity_on_retry(lab_id):
    stub = FakeStub()
    for method in ["ArchiveSession", "RemoveSessionRepo"]:
        stub.transient_errors[method] = [
            grpc.aio.AioRpcError(
                grpc.StatusCode.UNAVAILABLE,
                grpc.aio.Metadata(),
                grpc.aio.Metadata(),
                "lost response",
            )
        ]
    transport = _transport(stub)
    archived = await transport.archive_session(
        _ArchiveSessionCommand(lab_id, SESSION_ID, "archive")
    )
    removed = await transport.remove_session_repo(
        _RemoveSessionRepoCommand(SESSION_ID, ATTACHMENT_ID, "remove")
    )
    assert archived == SESSION_ID
    assert removed == ATTACHMENT_ID
    assert len(stub.calls) == 4
    archive, archive_retry, remove, remove_retry = stub.calls
    assert archive[:2] == archive_retry[:2]
    assert remove[:2] == remove_retry[:2]
    assert archive[2]["metadata"] == archive_retry[2]["metadata"]
    assert remove[2]["metadata"] == remove_retry[2]["metadata"]
    assert archive[1].session_id == str(SESSION_ID)
    assert archive[1].HasField("lab_id") == (lab_id is not None)
    if lab_id is not None:
        assert archive[1].lab_id == str(lab_id)
    assert remove[1].session_id == str(SESSION_ID)
    assert remove[1].attachment_id == str(ATTACHMENT_ID)
    assert UUID(archive[1].operation_id) != UUID(remove[1].operation_id)
    await transport.archive_session(_ArchiveSessionCommand(lab_id, SESSION_ID, "archive"))
    assert stub.calls[-1][1] == archive[1]


@pytest.mark.asyncio
async def test_lab_connection_registration_replays_exact_url_scope_and_request():
    class InferenceStub(FakeStub):
        async def RegisterConnection(self, request, **kwargs):
            receipt = service_pb.RegisteredInferenceConnection(
                connection_id=str(RECEIPT_ID),
                model_route_id=str(MODEL_ROUTE_ID),
                thinking_options=request.thinking_options,
            )
            return await self._call("RegisterConnection", request, receipt, **kwargs)

    stub = InferenceStub()
    stub.transient_errors["RegisterConnection"] = [
        grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE, grpc.aio.Metadata(), grpc.aio.Metadata(), "lost response"
        )
    ]
    request = service_pb.RegisterConnectionRequest(
        idempotency_key="trajectory-registration",
        name="sampler",
        model_key="qwen",
        endpoint_url="https://sampler.example.test/r/traj/2/v1/chat/completions",
        adapter="openai_chat_completions",
        auth_mode="bearer",
        credential="test-sampler",
        thinking_options=[{"effort": "high"}],
    )
    receipt = await _transport(stub).register_inference_connection(request)
    assert (receipt.connection_id, receipt.model_route_id, receipt.thinking_options) == (
        RECEIPT_ID,
        MODEL_ROUTE_ID,
        ("high",),
    )
    first, replay = stub.calls
    assert first[1] == replay[1] == request
    assert not first[1].HasField("lab_id")
    assert (
        first[2]["metadata"]
        == replay[2]["metadata"]
        == (("authorization", "Bearer action-token"), ("x-athena-dispatch-id", "dispatch-1"))
    )


@pytest.mark.asyncio
async def test_agent_create_and_set_role_encode_decode_and_replay() -> None:
    from athena import AgentAuthority, BuiltInLabRole
    from athena._session_transport_types import _CreateAgentCommand, _SetAgentRoleCommand

    custom_role_id = UUID("dddddddd-dddd-4ddd-8ddd-dddddddddddd")
    stub = FakeStub()
    stub.transient_errors["SetAgentRole"] = [
        grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE,
            grpc.aio.Metadata(),
            grpc.aio.Metadata(),
            "lost response",
        )
    ]
    transport = _transport(stub)

    # Default create omits authority on the wire and decodes owner projection.
    default_agent = await transport.create_agent(
        _CreateAgentCommand(
            session_id=SESSION_ID,
            approval_mode=None,
            idempotency_key="create-default",
            model_route_id=MODEL_ROUTE_ID,
        )
    )
    assert default_agent.authority == AgentAuthority.owner()
    _, create_default_req, _ = stub.calls[-1]
    assert not create_default_req.HasField("authority")

    # Explicit built-in role on create.
    viewer_agent = await transport.create_agent(
        _CreateAgentCommand(
            session_id=SESSION_ID,
            approval_mode=None,
            idempotency_key="create-viewer",
            model_route_id=MODEL_ROUTE_ID,
            authority=AgentAuthority.built_in(BuiltInLabRole.VIEWER),
        )
    )
    assert viewer_agent.authority == AgentAuthority.built_in(BuiltInLabRole.VIEWER)
    _, create_viewer_req, _ = stub.calls[-1]
    assert create_viewer_req.authority.WhichOneof("authority") == "built_in_role"
    assert create_viewer_req.authority.built_in_role == permissions_pb.BUILT_IN_LAB_ROLE_VIEWER

    # Explicit custom role via set_agent_role replays with identical idempotency key.
    updated = await transport.set_agent_role(
        _SetAgentRoleCommand(
            agent_id=AGENT_ID,
            authority=AgentAuthority.custom(custom_role_id),
            idempotency_key="set-custom-role",
        )
    )
    assert updated.authority == AgentAuthority.custom(custom_role_id)
    set_calls = [call for call in stub.calls if call[0] == "SetAgentRole"]
    assert len(set_calls) == 2
    assert set_calls[0][1] == set_calls[1][1]
    assert set_calls[0][1].authority.WhichOneof("authority") == "custom_role_id"
    assert set_calls[0][1].authority.custom_role_id == str(custom_role_id)

    # Validation rejects non-typed roles.
    with pytest.raises(TypeError, match="BuiltInLabRole"):
        AgentAuthority.built_in("admin")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_agent_creation_distinguishes_empty_memory_from_omission() -> None:
    stub = FakeStub()
    transport = _transport(stub)
    for scope in (None, ()):
        await transport.create_agent(
            _CreateAgentCommand(
                session_id=SESSION_ID,
                approval_mode=None,
                idempotency_key=f"memory:{scope}",
                memory_namespaces=scope,
            )
        )
        request = stub.calls[-1][1]
        assert request.HasField("memory_namespaces") is (scope is not None)
        assert not request.HasField("approval_mode")
        assert not request.HasField("model_selector")
