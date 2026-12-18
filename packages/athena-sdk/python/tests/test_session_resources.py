"""Focused tests for block-scoped Repo, Session, and Agent wrappers."""

from __future__ import annotations

import hashlib
import inspect
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import pytest

from athena import (
    AgentApprovalMode,
    AgentApprovalRequest,
    AgentApprovalRequestKind,
    AgentAssistantMessage,
    AgentItem,
    AgentQuestionRequest,
    AgentRequestResponseReceipt,
    AgentStopReceipt,
    AgentTurn,
    AgentTurnStatus,
    ArtifactRef,
    AthenaClient,
    Block,
    BlockContext,
    ComputePoolRef,
    HumanAgentSubmission,
    PastedContent,
    RegisteredArtifact,
    Repo,
    RepoBranchRetirement,
    RepoBranchRetirementCleanup,
    RepoSelection,
    SessionRepoAuthoringProjection,
    SessionRepoAuthoringState,
    Workflow,
)
from athena import workflows as workflows_module
from athena._proto.session.v1 import message_pb2 as message_pb
from athena._session_transport_types import (
    _AddSessionReposCommand,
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
    _HumanSubmissionSnapshot,
    _OriginSnapshot,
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
    _SetAgentModelCommand,
    _SetSessionAuthoringPoolCommand,
    _StopAgentCommand,
)
from athena.runs import DEFAULT_RUN_PROFILE, AttachmentWorkflowSource, RunManager
from athena.runtime import (
    BlockRuntimeContext,
    _RuntimeCallOutput,
    activate_block_runtime_context,
)
from athena.session_resources import (
    AgentQuestion,
    AthenaClientUnavailable,
    AthenaProtocolError,
    AthenaTransportError,
    _repo,
    _session_repo,
    _SessionCoordinator,
)

LAB_ID = UUID("11111111-1111-4111-8111-111111111111")
SESSION_ID = UUID("22222222-2222-4222-8222-222222222222")
AGENT_ID = UUID("33333333-3333-4333-8333-333333333333")
RECEIPT_ID = UUID("44444444-4444-4444-8444-444444444444")
ATTACHMENT_ID = UUID("55555555-5555-4555-8555-555555555555")
TURN_ID = UUID("66666666-6666-4666-8666-666666666666")
ACCEPTED_AT = datetime(2026, 7, 29, 20, 0, tzinfo=UTC)
USER_ID = UUID("77777777-7777-4777-8777-777777777777")
ITEM_ONE_ID = UUID("88888888-8888-4888-8888-888888888888")
ITEM_TWO_ID = UUID("99999999-9999-4999-8999-999999999999")
MODEL_ROUTE_ID = UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
OTHER_MODEL_ROUTE_ID = UUID("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
POOL_ID = UUID("cccccccc-cccc-4ccc-8ccc-cccccccccccc")


async def _unused_runtime_operation(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError("resource identity tests must not use same-Run transport")


async def _unused_runtime_hydration(_output: _RuntimeCallOutput) -> Any:
    raise AssertionError("resource identity tests must not hydrate same-Run outputs")


def _identity_context(task_id: str) -> BlockRuntimeContext:
    return BlockRuntimeContext(
        worker=cast(Any, object()),
        task_id=task_id,
        publish_input=_unused_runtime_operation,
        hydrate_output=_unused_runtime_hydration,
        workspace_path=Path.cwd(),
    )


@pytest.fixture(autouse=True)
def _active_mutation_runtime() -> Any:
    context = _identity_context("resource-test-attempt")
    with activate_block_runtime_context(context):
        yield


def _session_snapshot(
    *,
    authoring_pool_id: UUID | None = None,
    authoring_pool_version: int = 1,
) -> _SessionSnapshot:
    return _SessionSnapshot(
        id=SESSION_ID,
        title="Candidate search",
        repos=(
            _SessionRepoSnapshot(
                id=ATTACHMENT_ID,
                position=0,
                repo=_RepoSnapshot(
                    canonical_ref="https://github.com/acme/training.git",
                    name="training",
                ),
                branch_name="candidate",
                seed_branch_name="candidate",
                selection_version=7,
                authoring=SessionRepoAuthoringProjection(
                    state=SessionRepoAuthoringState.AVAILABLE,
                    head_sha="a" * 40,
                    dirty=True,
                ),
            ),
        ),
        authoring_pool_id=authoring_pool_id,
        authoring_pool_version=authoring_pool_version,
    )


def _agent_snapshot(
    *,
    session_id: UUID = SESSION_ID,
    closed_at: datetime | None = None,
) -> _AgentSnapshot:
    return _AgentSnapshot(
        id=AGENT_ID,
        session_id=session_id,
        model_route_id=MODEL_ROUTE_ID,
        approval_mode=AgentApprovalMode.ASK,
        effective_approval_mode=AgentApprovalMode.ASK,
        created_at=ACCEPTED_AT,
        closed_at=closed_at,
    )


class FakeSessionTransport:
    def __init__(self) -> None:
        self.get_repo_calls: list[tuple[UUID | None, str]] = []
        self.create_branch_calls: list[_CreateRepoBranchCommand] = []
        self.retire_branch_calls: list[_RetireRepoBranchCommand] = []
        self.create_session_calls: list[_CreateSessionCommand] = []
        self.get_session_calls: list[UUID] = []
        self.archive_calls: list[_ArchiveSessionCommand] = []
        self.remove_repo_calls: list[_RemoveSessionRepoCommand] = []
        self.reconcile_calls: list[_ReconcileSessionRepoCommand] = []
        self.add_session_repos_calls: list[_AddSessionReposCommand] = []
        self.set_session_authoring_pool_calls: list[_SetSessionAuthoringPoolCommand] = []
        self.create_agent_calls: list[_CreateAgentCommand] = []
        self.get_agent_calls: list[UUID] = []
        self.list_agents_calls: list[tuple[UUID, int, str | None, bool]] = []
        self.list_agent_items_calls: list[tuple[UUID, UUID | None, int, str | None]] = []
        self.set_agent_model_calls: list[_SetAgentModelCommand] = []
        self.set_agent_approval_calls: list[_SetAgentApprovalModeCommand] = []
        self.send_calls: list[_SendMessageCommand] = []
        self.stop_calls: list[_StopAgentCommand] = []
        self.close_calls: list[_CloseAgentCommand] = []
        self.resume_calls: list[_ResumeAgentCommand] = []
        self.wait_calls: list[tuple[UUID, float | None]] = []
        self.respond_calls: list[_RespondToAgentRequestCommand] = []
        self.origin_calls = 0
        self.get_repo_failures = 0
        self.create_session_failures = 0
        self.add_session_repos_failures = 0
        self.create_agent_failures = 0
        self.agent_mutation_failures = 0
        self.send_failures = 0
        self.lifecycle_failures = 0
        self.wait_failures = 0
        self.respond_failures = 0

    async def get_repo(
        self,
        *,
        lab_id: UUID | None,
        canonical_ref: str,
    ) -> _RepoSnapshot:
        self.get_repo_calls.append((lab_id, canonical_ref))
        if self.get_repo_failures:
            self.get_repo_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _RepoSnapshot(canonical_ref=canonical_ref, name="training")

    async def list_repo_branches(self, *, lab_id, canonical_ref, source):
        from athena import RepoBranch

        assert lab_id == LAB_ID
        assert canonical_ref == "github.com/acme/training"
        return (RepoBranch("main", ("a" if source == "published" else "b") * 40),)

    async def create_repo_branch(self, command: _CreateRepoBranchCommand) -> RepoSelection:
        self.create_branch_calls.append(command)
        return RepoSelection(command.canonical_ref, command.name)

    async def retire_repo_branch(self, command: _RetireRepoBranchCommand) -> RepoBranchRetirement:
        self.retire_branch_calls.append(command)
        return RepoBranchRetirement(RECEIPT_ID, RepoBranchRetirementCleanup(2, 1, 1))

    async def create_session(self, command: _CreateSessionCommand) -> _SessionSnapshot:
        self.create_session_calls.append(command)
        if self.create_session_failures:
            self.create_session_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _session_snapshot()

    async def archive_session(self, command: _ArchiveSessionCommand) -> UUID:
        self.archive_calls.append(command)
        return command.session_id

    async def remove_session_repo(self, command: _RemoveSessionRepoCommand) -> UUID:
        self.remove_repo_calls.append(command)
        return command.attachment_id

    async def get_session(self, session_id: UUID) -> _SessionSnapshot:
        self.get_session_calls.append(session_id)
        return _session_snapshot()

    async def add_session_repos(
        self,
        command: _AddSessionReposCommand,
    ) -> _SessionSnapshot:
        self.add_session_repos_calls.append(command)
        if self.add_session_repos_failures:
            self.add_session_repos_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _session_snapshot()

    async def set_session_authoring_pool(
        self,
        command: _SetSessionAuthoringPoolCommand,
    ) -> _SessionSnapshot:
        self.set_session_authoring_pool_calls.append(command)
        return _session_snapshot(
            authoring_pool_id=None if command.authoring_pool is None else POOL_ID,
            authoring_pool_version=command.expected_version + 1,
        )

    async def get_origin(self) -> _OriginSnapshot:
        self.origin_calls += 1
        return _OriginSnapshot(
            session=_session_snapshot(),
            agent=_agent_snapshot(),
        )

    async def create_agent(self, command: _CreateAgentCommand) -> _AgentSnapshot:
        self.create_agent_calls.append(command)
        if self.create_agent_failures:
            self.create_agent_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _agent_snapshot(session_id=command.session_id)

    async def get_agent(self, agent_id: UUID) -> _AgentSnapshot:
        self.get_agent_calls.append(agent_id)
        return _agent_snapshot()

    async def list_agents(
        self,
        *,
        session_id: UUID,
        page_size: int,
        page_token: str | None,
        include_unlisted: bool = False,
    ) -> _AgentPageSnapshot:
        self.list_agents_calls.append((session_id, page_size, page_token, include_unlisted))
        return _AgentPageSnapshot(
            agents=(_agent_snapshot(session_id=session_id),) if page_token is None else (),
            next_page_token="next" if page_token is None else None,
        )

    async def list_agent_items(
        self,
        *,
        agent_id: UUID,
        turn_id: UUID | None,
        page_size: int,
        page_token: str | None,
        latest: bool = False,
    ) -> _AgentItemPageSnapshot:
        self.list_agent_items_calls.append((agent_id, turn_id, page_size, page_token))
        if page_token is None:
            return _AgentItemPageSnapshot(
                items=(
                    AgentItem(
                        id=ITEM_ONE_ID,
                        agent_id=agent_id,
                        sequence=1,
                        turn_id=turn_id,
                        created_at=ACCEPTED_AT,
                        content=AgentAssistantMessage(text="first"),
                    ),
                ),
                next_page_token="items-next",
            )
        return _AgentItemPageSnapshot(
            items=(
                AgentItem(
                    id=ITEM_TWO_ID,
                    agent_id=agent_id,
                    sequence=2,
                    turn_id=turn_id,
                    created_at=ACCEPTED_AT,
                    content=AgentAssistantMessage(text="second"),
                ),
            ),
            next_page_token=None,
        )

    async def set_agent_model(
        self,
        command: _SetAgentModelCommand,
    ) -> _AgentSnapshot:
        self.set_agent_model_calls.append(command)
        if self.agent_mutation_failures:
            self.agent_mutation_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        snapshot = _agent_snapshot()
        return _AgentSnapshot(
            id=snapshot.id,
            session_id=snapshot.session_id,
            model_route_id=OTHER_MODEL_ROUTE_ID,
            approval_mode=snapshot.approval_mode,
            effective_approval_mode=snapshot.effective_approval_mode,
            created_at=snapshot.created_at,
        )

    async def set_agent_approval_mode(
        self,
        command: _SetAgentApprovalModeCommand,
    ) -> _AgentSnapshot:
        self.set_agent_approval_calls.append(command)
        if self.agent_mutation_failures:
            self.agent_mutation_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        snapshot = _agent_snapshot()
        return _AgentSnapshot(
            id=snapshot.id,
            session_id=snapshot.session_id,
            model_route_id=snapshot.model_route_id,
            approval_mode=command.approval_mode,
            effective_approval_mode=AgentApprovalMode.ASK,
            created_at=snapshot.created_at,
        )

    async def send_message(self, command: _SendMessageCommand) -> _ReceiptSnapshot:
        self.send_calls.append(command)
        if self.send_failures:
            self.send_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _ReceiptSnapshot(
            id=RECEIPT_ID,
            agent_id=command.agent_id,
            accepted_at=ACCEPTED_AT,
            origin=_HumanSubmissionSnapshot(principal_user_id=USER_ID),
        )

    async def stop_agent(self, command: _StopAgentCommand) -> _AgentStopReceiptSnapshot:
        self.stop_calls.append(command)
        if self.lifecycle_failures:
            self.lifecycle_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _AgentStopReceiptSnapshot(
            agent_id=command.agent_id,
            accepted_at=ACCEPTED_AT,
            had_active_work=True,
        )

    async def close_agent(self, command: _CloseAgentCommand) -> _AgentLifecycleReceiptSnapshot:
        self.close_calls.append(command)
        if self.lifecycle_failures:
            self.lifecycle_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _AgentLifecycleReceiptSnapshot(agent_id=command.agent_id)

    async def resume_agent(self, command: _ResumeAgentCommand) -> _AgentLifecycleReceiptSnapshot:
        self.resume_calls.append(command)
        if self.lifecycle_failures:
            self.lifecycle_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _AgentLifecycleReceiptSnapshot(agent_id=command.agent_id)

    async def wait_for_turn(
        self,
        receipt_id: UUID,
        *,
        timeout: float | None,
    ) -> AgentTurn:
        self.wait_calls.append((receipt_id, timeout))
        if self.wait_failures:
            self.wait_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return AgentTurn(
            receipt_id=receipt_id,
            agent_id=AGENT_ID,
            turn_id=TURN_ID,
            status=AgentTurnStatus.COMPLETED,
        )

    async def reconcile_session_repo(
        self, command: _ReconcileSessionRepoCommand
    ) -> _SessionRepoSnapshot:
        self.reconcile_calls.append(command)
        return replace(
            _session_snapshot().repos[0],
            selection_version=command.expected_selection_version + 1,
            authoring=SessionRepoAuthoringProjection(
                state=SessionRepoAuthoringState.AVAILABLE,
                head_sha="b" * 40,
                dirty=False,
            ),
        )

    async def respond_to_agent_request(
        self,
        command: _RespondToAgentRequestCommand,
    ) -> _ResponseReceiptSnapshot:
        self.respond_calls.append(command)
        if self.respond_failures:
            self.respond_failures -= 1
            raise AthenaTransportError("lost response", retryable=True)
        return _ResponseReceiptSnapshot(
            id=RECEIPT_ID,
            agent_id=command.agent_id,
            request_id=command.response.request_id,
            accepted_at=ACCEPTED_AT,
        )


def _client(transport: FakeSessionTransport, *, lab_id: UUID | None = None) -> AthenaClient:
    return AthenaClient(
        _runs=RunManager(transport=cast(Any, object()), lab_id=lab_id),
        _session_transport=transport,
        _lab_id=lab_id,
        _mode="external" if lab_id is not None else "attempt",
    )


@pytest.mark.asyncio
async def test_block_first_resource_flow_builds_stable_commands_and_recovers_wait() -> None:
    transport = FakeSessionTransport()
    transport.wait_failures = 1
    client = _client(transport)

    repo = await client.repos.get("https://github.com/acme/training.git")
    session = await client.sessions.create(
        repos=[repo.at("candidate")],
    )
    agent = await session.agents.create(model_key="claude-opus-5")
    receipt = await agent.send("  Improve workflows/train.py.\n")
    turn = await receipt.wait(timeout=1.0)

    assert transport.get_repo_calls == [(None, "https://github.com/acme/training.git")]
    assert len(transport.create_session_calls) == 1
    assert transport.create_session_calls[0].idempotency_key.startswith("mutation-")
    assert len(transport.create_agent_calls) == 1
    assert transport.create_agent_calls[0].idempotency_key.startswith("mutation-")
    assert len(transport.send_calls) == 1
    assert transport.send_calls[0].idempotency_key.startswith("mutation-")
    assert transport.send_calls[0].text == "  Improve workflows/train.py.\n"
    assert [receipt_id for receipt_id, _ in transport.wait_calls] == [RECEIPT_ID, RECEIPT_ID]
    assert all(timeout is not None and 0 < timeout <= 1 for _, timeout in transport.wait_calls)
    first_timeout = transport.wait_calls[0][1]
    second_timeout = transport.wait_calls[1][1]
    assert first_timeout is not None
    assert second_timeout is not None
    assert second_timeout < first_timeout
    assert receipt.accepted_at == ACCEPTED_AT
    assert receipt.origin == HumanAgentSubmission(principal_user_id=USER_ID)
    assert turn.turn_id == TURN_ID
    assert turn.status is AgentTurnStatus.COMPLETED
    assert not hasattr(receipt, "wait_for_turn")

    await client._aclose()


@pytest.mark.asyncio
async def test_session_authoring_pool_uses_refs_and_hides_version_fence() -> None:
    transport = FakeSessionTransport()
    client = _client(transport, lab_id=LAB_ID)
    selection = RepoSelection(
        canonical_ref="https://github.com/acme/training.git",
        branch_name="main",
    )
    personal = ComputePoolRef(scope="personal", name="default")

    session = await client.sessions.create(
        repos=[selection],
        authoring_pool=personal,
    )
    assert transport.create_session_calls[0].authoring_pool == personal
    assert session.authoring_pool_id is None

    session = await session.set_authoring_pool(ComputePoolRef(scope="lab", name="gpu"))
    changed = transport.set_session_authoring_pool_calls[0]
    assert changed.expected_version == 1
    assert changed.idempotency_key.startswith("mutation-")
    assert session.authoring_pool_id == POOL_ID

    automatic = await session.set_authoring_pool(None)
    reset = transport.set_session_authoring_pool_calls[1]
    assert reset.authoring_pool is None
    assert reset.expected_version == 2
    assert automatic.authoring_pool_id is None

    with pytest.raises(TypeError, match="ComputePoolRef"):
        await session.set_authoring_pool(cast(Any, {"scope": "lab", "name": "gpu"}))

    await client._aclose()


@pytest.mark.asyncio
async def test_agent_send_accepts_attachment_only_messages() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)

    artifact = ArtifactRef(artifact_id=RECEIPT_ID, name="untrusted cached name")
    workflow = session.repos[0].workflow("workflows/train.py:train")
    await agent.send(
        attachments=[
            artifact,
            RegisteredArtifact(ref=artifact, content_hash="untrusted cached hash"),
            workflow,
            workflow.node("train"),
            PastedContent("🦉\nresults"),
        ]
    )

    assert transport.send_calls[0].text == ""
    sent = transport.send_calls[0].attachments
    assert [value.WhichOneof("attachment") for value in sent] == [
        "artifact",
        "artifact",
        "workflow",
        "node",
        "pasted_content",
    ]
    assert sent[0].artifact.artifact_id == sent[1].artifact.artifact_id == str(RECEIPT_ID)
    assert sent[2].workflow.attachment_id == str(ATTACHMENT_ID)
    assert sent[2].workflow.workflow_key == workflow.workflow_key
    assert sent[3].node.attachment_id == str(ATTACHMENT_ID)
    assert sent[3].node.workflow_key == workflow.workflow_key
    assert sent[3].node.node_id == "train"
    assert sent[4].pasted_content.content == "🦉\nresults"
    with pytest.raises(ValueError, match="text or attachments"):
        await agent.send()

    for raw in (
        {"type": "artifact", "artifactId": str(RECEIPT_ID)},
        message_pb.MessagePastedContentAttachment(
            content="body",
            preview="body",
            line_count=1,
            char_count=4,
        ),
    ):
        with pytest.raises(TypeError, match="Message attachments must be"):
            await agent.send(attachments=[cast(Any, raw)])
    with pytest.raises(ValueError, match="SessionRepo.workflow"):
        await agent.send(
            attachments=[
                Workflow(
                    "workflows/train.py:train",
                    repo_url="https://github.com/acme/training.git",
                    branch_name="main",
                )
            ]
        )
    assert len(transport.send_calls) == 1

    await client._aclose()


@pytest.mark.asyncio
async def test_agent_send_projects_run_identity_without_a_status_read() -> None:
    from athena.runs import PublishedRunLaunchSource, Run, RunSnapshot, RunStatus

    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)
    run = Run(
        client.runs,
        RunSnapshot(
            id=RECEIPT_ID,
            lab_id=LAB_ID,
            workflow_key="workflows/train.py:train",
            _launch_source=PublishedRunLaunchSource(
                repo_id="github.com/acme/training",
                repo_url="https://github.com/acme/training.git",
                requested_branch_name="main",
                resolved_commit_sha="a" * 40,
            ),
            _resource_version=1,
            status=RunStatus.RUNNING,
            is_terminal=False,
            failure=None,
            held_node_ids=(),
            created_at=ACCEPTED_AT,
        ),
    )
    await agent.send("Review this run", attachments=[run, run.node("train")])
    sent = transport.send_calls[0].attachments
    assert sent[0].WhichOneof("attachment") == "run"
    assert sent[0].run.run_id == str(RECEIPT_ID)
    assert sent[1].WhichOneof("attachment") == "run_node"
    assert sent[1].run_node.run_id == str(RECEIPT_ID)
    assert sent[1].run_node.node_id == "train"
    await client._aclose()


@pytest.mark.asyncio
async def test_session_resources_do_not_retry_transport_errors() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)

    transport.get_repo_failures = 1
    with pytest.raises(AthenaTransportError, match="lost response"):
        await client.repos.get("https://github.com/acme/training.git")
    assert transport.get_repo_calls == [(None, "https://github.com/acme/training.git")]

    transport.create_session_failures = 1
    with pytest.raises(AthenaTransportError, match="lost response"):
        await client.sessions.create(
            repos=[
                RepoSelection(
                    canonical_ref="https://github.com/acme/training.git",
                    branch_name="main",
                )
            ]
        )
    assert len(transport.create_session_calls) == 1
    assert transport.create_session_calls[0].idempotency_key.startswith("mutation-")

    await client._aclose()


@pytest.mark.asyncio
async def test_logical_mutation_slots_are_stable_across_attempts() -> None:
    first_transport = FakeSessionTransport()
    replay_transport = FakeSessionTransport()
    first_client = _client(first_transport)
    replay_client = _client(replay_transport)
    repo_selection = RepoSelection(
        canonical_ref="https://github.com/acme/training.git",
        branch_name="main",
    )

    async def create_twice(context: BlockRuntimeContext, client: AthenaClient) -> None:
        with activate_block_runtime_context(context):
            for _ in range(2):
                await client.sessions.create(repos=[repo_selection])

    try:
        await create_twice(_identity_context("attempt-one"), first_client)
        await create_twice(_identity_context("attempt-two"), replay_client)
    finally:
        await first_client._aclose()
        await replay_client._aclose()

    first_keys = [command.idempotency_key for command in first_transport.create_session_calls]
    replay_keys = [command.idempotency_key for command in replay_transport.create_session_calls]
    assert first_keys == replay_keys
    assert len(set(first_keys)) == 2
    assert first_keys[0].rsplit("-", 1)[-1] == "1"
    assert first_keys[1].rsplit("-", 1)[-1] == "2"
    assert all(key.startswith("mutation-") for key in first_keys)
    assert all("attempt-" not in key for key in first_keys)


@pytest.mark.asyncio
async def test_action_client_omits_lab_and_derives_internal_identities() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    repo = await client.repos.get("https://github.com/acme/training.git")

    session = await client.sessions.create(
        repos=[repo.at("main")],
        title="Evaluation",
    )
    agent = await session.agents.create(model_key="claude-opus-5")
    _ = await agent.send("Evaluate.")

    assert transport.create_session_calls[0].lab_id is None
    keys = [
        transport.create_session_calls[0].idempotency_key,
        transport.create_agent_calls[0].idempotency_key,
        transport.send_calls[0].idempotency_key,
    ]
    assert all(key.startswith("mutation-") for key in keys)
    assert len(set(keys)) == 3


@pytest.mark.asyncio
async def test_session_title_uses_canonical_server_normalization() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    repo = await client.repos.get("https://github.com/acme/training.git")

    await client.sessions.create(
        repos=[repo.at("main")],
        title="  Candidate Search  ",
    )

    assert transport.create_session_calls[0].title == "Candidate Search"
    with pytest.raises(ValueError, match="non-empty"):
        await client.sessions.create(repos=[repo.at("main")], title=" \n ")
    with pytest.raises(ValueError, match="255"):
        await client.sessions.create(repos=[repo.at("main")], title="é" * 256)

    await client._aclose()


@pytest.mark.asyncio
async def test_public_session_and_agent_signatures_hide_idempotency_keys() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)

    methods = (
        client.sessions.create,
        session.add_repos,
        session.set_authoring_pool,
        session.agents.create,
        agent.set_model,
        agent.set_approval_mode,
        agent.send,
        agent.stop,
        agent.close,
        agent.resume,
        agent.respond,
    )
    assert all("idempotency_key" not in inspect.signature(method).parameters for method in methods)

    await client._aclose()


@pytest.mark.asyncio
async def test_agent_lifecycle_is_exact_and_explicit() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)

    stop = await agent.stop("  operator requested  ")
    assert isinstance(stop, AgentStopReceipt)
    assert stop.agent is agent
    assert stop.accepted_at == ACCEPTED_AT
    assert stop.had_active_work is True
    assert len(transport.stop_calls) == 1
    assert transport.stop_calls[0].reason == "operator requested"

    assert await agent.close() is None
    assert len(transport.close_calls) == 1

    assert await agent.resume() is None
    assert transport.resume_calls[0].agent_id == agent.id
    assert (
        len(
            {
                transport.stop_calls[0].idempotency_key,
                transport.close_calls[0].idempotency_key,
                transport.resume_calls[0].idempotency_key,
            }
        )
        == 3
    )

    idle_stop = await agent.stop(" \n ")
    assert idle_stop.agent.id == agent.id
    assert transport.stop_calls[-1].reason is None
    with pytest.raises(TypeError, match="reason"):
        await agent.stop(cast(Any, 7))

    await client._aclose()


@pytest.mark.asyncio
async def test_thinking_only_update_leaves_route_resolution_to_server() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)

    await agent.set_model(thinking="high")
    (command,) = transport.set_agent_model_calls
    assert command.model_route_id is None
    assert command.model_key is None
    assert command.thinking == "high"
    with pytest.raises(ValueError):
        await agent.set_model()
    with pytest.raises(ValueError):
        await agent.set_model(connection="other", thinking="high")
    await client._aclose()


@pytest.mark.asyncio
async def test_session_and_agent_managers_cover_explicit_resource_operations() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    repo = await client.repos.get("https://github.com/acme/training.git")
    session = await client.sessions.get(SESSION_ID)

    fresh_session = await session.add_repos(
        [repo.at("experiment")],
    )
    agent = await fresh_session.agents.create(
        model_key="claude-opus-5",
        connection="Acme inference",
        approval_mode=AgentApprovalMode.SKIP,
    )
    loaded = await fresh_session.agents.get(agent.id)
    listed = [item async for item in fresh_session.agents.list(page_size=17, include_unlisted=True)]
    model_agent = await loaded.set_model(
        model_key="gpt-5.6-sol",
    )
    approval_agent = await model_agent.set_approval_mode(
        AgentApprovalMode.SKIP,
    )

    assert len(transport.add_session_repos_calls) == 1
    assert transport.add_session_repos_calls[0].repos[0].branch_name == "experiment"
    assert transport.add_session_repos_calls[0].idempotency_key.startswith("mutation-")
    assert len(transport.create_agent_calls) == 1
    assert transport.create_agent_calls[0].model_key == "claude-opus-5"
    assert transport.create_agent_calls[0].connection_name == "Acme inference"
    assert transport.create_agent_calls[0].approval_mode is AgentApprovalMode.SKIP
    assert transport.get_agent_calls == [AGENT_ID]
    assert transport.list_agents_calls == [
        (SESSION_ID, 17, None, True),
        (SESSION_ID, 17, "next", True),
    ]
    assert [item.id for item in listed] == [AGENT_ID]
    assert len(transport.set_agent_model_calls) == 1
    assert transport.set_agent_model_calls[0].model_key == "gpt-5.6-sol"
    assert transport.set_agent_model_calls[0].connection_name is None
    assert approval_agent.approval_mode is AgentApprovalMode.SKIP
    assert approval_agent.effective_approval_mode is AgentApprovalMode.ASK

    assert not hasattr(fresh_session, "new_agent")
    assert not hasattr(fresh_session, "get_agent")
    assert not hasattr(fresh_session, "list_agents")
    assert not hasattr(fresh_session, "agent")

    await client._aclose()


@pytest.mark.asyncio
async def test_agent_approval_mode_supports_edits_and_rejects_untyped_values() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)

    agent = await session.agents.create(
        model_key="claude-opus-5",
        approval_mode=AgentApprovalMode.EDITS,
    )
    updated = await agent.set_approval_mode(
        AgentApprovalMode.EDITS,
    )

    assert transport.create_agent_calls[0].approval_mode is AgentApprovalMode.EDITS
    assert transport.set_agent_approval_calls[0].approval_mode is AgentApprovalMode.EDITS
    assert updated.approval_mode is AgentApprovalMode.EDITS

    with pytest.raises(TypeError, match="AgentApprovalMode.EDITS"):
        await agent.set_approval_mode(  # type: ignore[arg-type]
            "edits",
        )

    await client._aclose()


@pytest.mark.asyncio
async def test_agent_and_turn_items_transparently_page_one_snapshot() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)

    agent_items = [item async for item in agent.items(page_size=17, order="asc")]
    receipt = await agent.send("Evaluate.")
    turn = await receipt.wait()
    turn_items = [item async for item in turn.items(page_size=9)]

    assert [item.id for item in agent_items] == [ITEM_ONE_ID, ITEM_TWO_ID]
    assert [item.id for item in turn_items] == [ITEM_ONE_ID, ITEM_TWO_ID]
    assert transport.list_agent_items_calls == [
        (AGENT_ID, None, 17, None),
        (AGENT_ID, None, 17, "items-next"),
        (AGENT_ID, TURN_ID, 9, None),
        (AGENT_ID, TURN_ID, 9, "items-next"),
    ]

    await client._aclose()


@pytest.mark.asyncio
async def test_agent_items_reject_repeated_tokens_and_duplicate_items() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)

    async def repeated_token_page(
        *,
        agent_id: UUID,
        turn_id: UUID | None,
        page_size: int,
        page_token: str | None,
        latest: bool = False,
    ) -> _AgentItemPageSnapshot:
        del agent_id, turn_id, page_size, page_token
        return _AgentItemPageSnapshot(items=(), next_page_token="same")

    transport.list_agent_items = repeated_token_page  # type: ignore[method-assign]
    with pytest.raises(AthenaProtocolError, match="repeated page token"):
        _ = [item async for item in agent.items()]

    calls = 0

    async def duplicate_item_page(
        *,
        agent_id: UUID,
        turn_id: UUID | None,
        page_size: int,
        page_token: str | None,
        latest: bool = False,
    ) -> _AgentItemPageSnapshot:
        nonlocal calls
        del turn_id, page_size
        calls += 1
        return _AgentItemPageSnapshot(
            items=(
                AgentItem(
                    id=ITEM_ONE_ID,
                    agent_id=agent_id,
                    sequence=calls,
                    turn_id=None,
                    created_at=ACCEPTED_AT,
                    content=AgentAssistantMessage(text="visible"),
                ),
            ),
            next_page_token="next" if page_token is None else None,
        )

    transport.list_agent_items = duplicate_item_page  # type: ignore[method-assign]
    with pytest.raises(AthenaProtocolError, match="duplicate item"):
        _ = [item async for item in agent.items()]

    await client._aclose()


@pytest.mark.asyncio
async def test_turn_items_require_one_direct_engine_turn() -> None:
    turn = AgentTurn(
        receipt_id=RECEIPT_ID,
        agent_id=AGENT_ID,
        turn_id=None,
        status=AgentTurnStatus.WAITING_FOR_APPROVAL,
    )

    with pytest.raises(AthenaProtocolError, match="no engine turn_id"):
        _ = [item async for item in turn.items()]


@pytest.mark.asyncio
async def test_typed_pending_response_uses_stable_command_identity() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)
    request = AgentApprovalRequest(
        request_id="permission-1",
        kind=AgentApprovalRequestKind.TOOL,
        summary="Run evaluator",
        reason=None,
        tool_name="evaluate",
        parameters={"candidate": 7},
        parameters_present=True,
        command=(),
        cwd=None,
        file_changes=(),
        ordinal=1,
        total=1,
    )

    receipt = await agent.respond(
        request.approve(),
    )

    assert isinstance(receipt, AgentRequestResponseReceipt)
    assert receipt.agent is agent
    assert receipt.request_id == "permission-1"
    assert receipt.accepted_at == ACCEPTED_AT
    assert len(transport.respond_calls) == 1
    expected_key = "chat-respond-" + hashlib.sha256(b"permission-1").hexdigest()
    assert transport.respond_calls[0].idempotency_key == expected_key

    question = AgentQuestionRequest(
        request_id="question-1",
        questions=(
            AgentQuestion(
                question_id="q1",
                question="Choose",
                header="Choice",
                options=(),
                multi_select=False,
                allow_other=True,
                secret=False,
            ),
        ),
        ordinal=1,
        total=1,
    )
    answer = question.answer({"q1": "custom"})
    _ = await agent.respond(answer)
    assert transport.respond_calls[-1].response is answer

    await client._aclose()


@pytest.mark.asyncio
async def test_origin_is_exact_and_has_no_caller_supplied_identity() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)

    origin = await client.origin()

    assert origin.session.id == SESSION_ID
    assert origin.agent.id == AGENT_ID
    assert origin.agent.session_id == origin.session.id
    assert transport.origin_calls == 1

    await client._aclose()


def test_repo_and_session_repo_factories_return_canonical_resource_types() -> None:
    published = _RepoSnapshot(
        canonical_ref="https://github.com/acme/training.git",
        name="training",
    )
    resource = _repo(_SessionCoordinator(transport=FakeSessionTransport(), lab_id=None), published)
    branch_workflow = resource.workflow("workflows/train.py:train", branch="main")
    commit_block = resource.block("blocks/evaluate.py:evaluate", commit="a" * 40)

    attached = _session_repo(
        _SessionCoordinator(transport=FakeSessionTransport(), lab_id=None),
        SESSION_ID,
        _session_snapshot().repos[0],
    )
    attachment_workflow = attached.workflow("workflows/train.py:train")
    attachment_block = attached.block("blocks/evaluate.py:evaluate")

    assert isinstance(branch_workflow, Workflow)
    assert branch_workflow.branch_name == "main"
    assert isinstance(commit_block, Block)
    assert commit_block.commit_sha == "a" * 40
    assert isinstance(attachment_workflow, Workflow)
    assert isinstance(attachment_block, Block)
    assert attached.id == ATTACHMENT_ID
    assert attachment_workflow._attachment_source == AttachmentWorkflowSource(
        source_id=f"attachment:{ATTACHMENT_ID}",
        selection_version=7,
    )
    assert attachment_block.repo_url == attached.repo.canonical_ref
    assert attachment_block.branch_name == attached.branch_name
    assert attachment_block.commit_sha is None


def test_session_repo_resources_call_the_selected_published_branch_in_the_same_run(
    monkeypatch,
) -> None:
    attached = _session_repo(
        _SessionCoordinator(transport=FakeSessionTransport(), lab_id=None),
        SESSION_ID,
        _session_snapshot().repos[0],
    )
    workflow = attached.workflow("workflows/train.py:train")
    block = attached.block("blocks/evaluate.py:evaluate")
    calls: list[dict[str, Any]] = []

    class _RuntimeContext:
        def _register_call(self, **kwargs: Any) -> int:
            calls.append(kwargs)
            return len(calls)

    runtime_context = _RuntimeContext()
    monkeypatch.setattr(
        "athena.runtime.active_block_runtime_context",
        lambda: runtime_context,
    )

    assert workflow(candidate=1) == 1
    assert block(candidate=2) == 2
    assert calls == [
        {
            "source": {
                "kind": "graph_static",
                "workflow_key": "workflows/train.py:train",
            },
            "code_selector": {
                "repo_url": attached.repo.canonical_ref,
                "branch_name": attached.branch_name,
            },
            "args": (),
            "kwargs": {"candidate": 1},
            "label": "train",
        },
        {
            "source": {
                "kind": "block",
                "block_key": "blocks/evaluate.py:evaluate",
            },
            "code_selector": {
                "repo_url": attached.repo.canonical_ref,
                "branch_name": attached.branch_name,
            },
            "args": (),
            "kwargs": {"candidate": 2},
            "label": "evaluate",
        },
    ]


@pytest.mark.asyncio
async def test_session_repo_workflow_launch_submits_exact_attachment_source(
    monkeypatch,
) -> None:
    attached = _session_repo(
        _SessionCoordinator(transport=FakeSessionTransport(), lab_id=None),
        SESSION_ID,
        _session_snapshot().repos[0],
    )
    workflow = attached.workflow("workflows/train.py:train")
    calls: list[dict[str, Any]] = []

    class _LaunchManager:
        async def _launch_workflow(self, **kwargs: Any) -> str:
            calls.append(kwargs)
            return "launched"

    monkeypatch.setattr(
        workflows_module,
        "_active_run_context",
        lambda: SimpleNamespace(
            athena=SimpleNamespace(runs=_LaunchManager()),
        ),
    )

    result = await workflow.run(candidate=7)

    assert result == "launched"
    assert calls == [
        {
            "workflow_key": "workflows/train.py:train",
            "source": AttachmentWorkflowSource(
                source_id=f"attachment:{ATTACHMENT_ID}",
                selection_version=7,
            ),
            "inputs": {"candidate": 7},
            "profile": DEFAULT_RUN_PROFILE,
        }
    ]


@pytest.mark.asyncio
async def test_receipt_rejects_mismatched_turn_identity() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)
    receipt = await agent.send("Evaluate.")
    transport.wait_for_turn = cast(
        Any,
        lambda _receipt_id, *, timeout: _mismatched_turn(),
    )

    with pytest.raises(AthenaProtocolError, match="returned receipt"):
        await receipt.wait()

    await client._aclose()


@pytest.mark.asyncio
async def test_repl_observes_only_successfully_returned_waits() -> None:
    from athena.session_resources import _cell_receipts

    transport = FakeSessionTransport()
    client = _client(transport)
    receipt = await (await client.agents.get(AGENT_ID)).send("Analyze.")
    observed: set[str] = set()
    token = _cell_receipts.set(observed)
    try:
        transport.wait_failures = 1
        with pytest.raises(AthenaTransportError):
            await receipt.wait(timeout=0.01)
        assert not observed
        await receipt.wait()
        await receipt.wait()
        assert observed == {str(receipt.id)}
    finally:
        _cell_receipts.reset(token)
        await client._aclose()


@pytest.mark.asyncio
async def test_receipt_wait_uses_one_deadline_across_retry_backoff() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)
    receipt = await agent.send("Evaluate.")
    transport.wait_failures = 1

    with pytest.raises(AthenaTransportError) as captured:
        await receipt.wait(timeout=0.01)

    assert captured.value.transport_status == "deadline_exceeded"
    assert captured.value.retryable is False
    assert len(transport.wait_calls) == 1
    receipt_id, timeout = transport.wait_calls[0]
    assert receipt_id == RECEIPT_ID
    assert timeout == pytest.approx(0.01, abs=0.005)

    with pytest.raises(ValueError, match="positive and finite"):
        await receipt.wait(timeout=0)
    assert len(transport.wait_calls) == 1

    for invalid in (-1, float("inf"), float("nan")):
        with pytest.raises(ValueError, match="positive and finite"):
            await receipt.wait(timeout=invalid)
    with pytest.raises(TypeError, match="number of seconds"):
        await receipt.wait(timeout=True)

    await client._aclose()


@pytest.mark.asyncio
async def test_receipt_wait_reissues_blocking_unary_without_polling() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)
    receipt = await agent.send("Evaluate.")
    transport.wait_failures = 3
    turn = await receipt.wait()

    assert turn.turn_id == TURN_ID
    assert transport.wait_calls == [(RECEIPT_ID, None)] * 4
    await client._aclose()


@pytest.mark.asyncio
async def test_receipt_wait_reissues_server_internal_deadline_before_caller_deadline() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.get(AGENT_ID)
    receipt = await agent.send("Evaluate.")
    attempts: list[tuple[UUID, float | None]] = []

    async def wait_across_server_boundary(
        receipt_id: UUID,
        *,
        timeout: float | None,
    ) -> AgentTurn:
        attempts.append((receipt_id, timeout))
        if len(attempts) == 1:
            raise AthenaTransportError(
                "server wait boundary elapsed",
                retryable=False,
                transport_status="deadline_exceeded",
            )
        return AgentTurn(
            receipt_id=receipt_id,
            agent_id=AGENT_ID,
            turn_id=TURN_ID,
            status=AgentTurnStatus.COMPLETED,
        )

    transport.wait_for_turn = wait_across_server_boundary  # type: ignore[method-assign]
    turn = await receipt.wait(timeout=1)

    assert turn.turn_id == TURN_ID
    assert [receipt_id for receipt_id, _timeout in attempts] == [
        RECEIPT_ID,
        RECEIPT_ID,
    ]
    assert all(timeout is not None and 0 < timeout <= 1 for _id, timeout in attempts)
    assert attempts[1][1] < attempts[0][1]  # type: ignore[operator]
    await client._aclose()


async def _mismatched_turn() -> AgentTurn:
    return AgentTurn(
        receipt_id=UUID("77777777-7777-4777-8777-777777777777"),
        agent_id=AGENT_ID,
        turn_id=None,
        status=AgentTurnStatus.FAILED,
    )


@pytest.mark.asyncio
async def test_block_context_has_one_canonical_client_surface() -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    context = BlockContext(athena=client)
    try:
        assert context.athena is client
        assert not hasattr(context, "runs")
        assert not hasattr(context.athena, "refresh")
        assert not hasattr(context.athena, "wait_until_idle")
        assert not hasattr(context.athena, "live")
        assert not hasattr(context.athena, "history")
    finally:
        await context.close()
        await client._aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["ff_only", "merge", "rebase"])
async def test_reconcile_fences_selection_and_returns_fresh_snapshot(mode) -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    attached = session.repos[0]

    updated = await attached.reconcile(mode=mode, expected_remote_head_sha="b" * 40)

    assert updated is not attached
    assert updated.authoring.head_sha == "b" * 40
    assert updated.authoring.dirty is False
    assert attached.authoring.head_sha == "a" * 40
    assert transport.reconcile_calls == [
        _ReconcileSessionRepoCommand(
            session_id=SESSION_ID,
            attachment_id=ATTACHMENT_ID,
            expected_selection_version=7,
            mode=mode,
            expected_remote_head_sha="b" * 40,
        )
    ]
    await client._aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "arguments",
    [
        {"mode": "pull"},
    ],
)
async def test_reconcile_rejects_invalid_inputs_before_transport(arguments) -> None:
    transport = FakeSessionTransport()
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    with pytest.raises(ValueError):
        await session.repos[0].reconcile(**arguments)
    assert not transport.reconcile_calls
    await client._aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes", [{"selection_version": 6}, {"selection_version": 8, "branch_name": "other"}]
)
async def test_reconcile_rejects_changed_selection_in_response(changes) -> None:
    transport = FakeSessionTransport()

    async def changed(_command):
        return replace(_session_snapshot().repos[0], **changes)

    transport.reconcile_session_repo = changed
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    with pytest.raises(AthenaProtocolError, match="different repository selection"):
        await session.repos[0].reconcile(mode="ff_only")
    await client._aclose()


@pytest.mark.asyncio
async def test_prepare_methods_are_removed_from_session_and_session_repo() -> None:
    from athena import Session, SessionRepo

    assert not hasattr(Session, "prepare")
    assert not hasattr(SessionRepo, "prepare")


@pytest.mark.asyncio
async def test_session_repo_publish_has_no_required_args_and_returns_fresh_handle() -> None:
    transport = FakeSessionTransport()
    published_repo = replace(_session_snapshot().repos[0], selection_version=8)
    publish_calls: list[Any] = []

    async def publish_repo(command: Any) -> Any:
        publish_calls.append(command)
        return published_repo

    transport.publish_session_repo = publish_repo  # type: ignore[attr-defined]
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    result = await session.repos[0].publish()
    assert result._selection_version == 8
    assert session.repos[0]._selection_version == 7
    assert publish_calls[0].expected_published_head_sha is None
    assert publish_calls[0].upload_code_bundle is False

    result2 = await result.publish(expected_published_head_sha="b" * 40, upload_code_bundle=True)
    assert result2._selection_version == 8
    assert publish_calls[1].expected_selection_version == 8
    assert publish_calls[1].expected_published_head_sha == "b" * 40
    assert publish_calls[1].upload_code_bundle is True
    await client._aclose()


@pytest.mark.asyncio
async def test_default_agent_creation_keeps_the_original_replay_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[tuple[str, dict[str, Any]]] = []

    def allocate(self: BlockRuntimeContext, operation: str, request: dict[str, Any]) -> str:
        requests.append((operation, request))
        return f"command-{len(requests)}"

    monkeypatch.setattr(BlockRuntimeContext, "_allocate_logical_mutation_key", allocate)
    client = _client(FakeSessionTransport())
    session = await client.sessions.get(SESSION_ID)
    await session.agents.create(model_key="claude-opus-5")
    await session.agents.create(model_key="claude-opus-5", memory_namespaces=[])
    await session.agents.create(model_key="claude-opus-5", memory_namespaces=["shared"])
    await client._aclose()
    default, empty, scoped = requests
    assert empty[1] == {**default[1], "memory_namespaces": ()}
    assert default[0] == "chat.create"
    assert "memory_namespaces" not in default[1]
    assert scoped[1] == {**default[1], "memory_namespaces": ("shared",)}


@pytest.mark.asyncio
async def test_agent_memory_namespaces_create_and_update() -> None:
    transport = FakeSessionTransport()
    ns_calls: list[Any] = []

    async def create_agent(command: Any) -> Any:
        transport.create_agent_calls.append(command)
        return replace(_agent_snapshot(), memory_namespaces=command.memory_namespaces)

    async def set_ns(command: Any) -> Any:
        ns_calls.append(command)
        return replace(_agent_snapshot(), memory_namespaces=command.memory_namespaces)

    transport.create_agent = create_agent  # type: ignore[method-assign]
    transport.set_agent_memory_namespaces = set_ns  # type: ignore[attr-defined]
    client = _client(transport)
    session = await client.sessions.get(SESSION_ID)
    agent = await session.agents.create(
        model_key="claude-opus-5",
        memory_namespaces=["team-a", "shared"],
    )
    assert agent.memory_namespaces == ("team-a", "shared")

    updated = await agent.set_memory_namespaces(["team-b"])
    assert updated.memory_namespaces == ("team-b",)
    assert ns_calls[0].memory_namespaces == ("team-b",)
    await client._aclose()


@pytest.mark.asyncio
async def test_exact_commit_branch_is_attachable_and_reconstructs_replay_identity() -> None:
    transport = FakeSessionTransport()
    client = _client(transport, lab_id=LAB_ID)

    async def create(context: BlockRuntimeContext) -> None:
        with activate_block_runtime_context(context):
            repo = await client.repos.get("github.com/acme/training")
            child = await repo.create_branch(name="candidate-001", from_commit="a" * 40)
            assert child == RepoSelection(repo.canonical_ref, "candidate-001")
            await client.sessions.create(repos=[child])

    await create(_identity_context("attempt-one"))
    await create(_identity_context("attempt-two"))
    assert transport.create_branch_calls[0] == transport.create_branch_calls[1]
    assert transport.create_branch_calls[0].lab_id == LAB_ID
    assert transport.create_branch_calls[0].from_commit == "a" * 40


@pytest.mark.asyncio
@pytest.mark.parametrize("commit", ["main", "a" * 39, "A" * 40, " a" * 20, "g" * 40])
async def test_create_branch_preserves_commit_for_rust_admission(commit: str) -> None:
    transport = FakeSessionTransport()
    repo = await _client(transport).repos.get("github.com/acme/training")
    await repo.create_branch(name="candidate", from_commit=commit)
    assert transport.create_branch_calls[0].from_commit == commit


@pytest.mark.asyncio
async def test_repo_branches_requires_source_and_preserves_distinct_heads() -> None:
    from athena import RepoBranch

    repo = await _client(FakeSessionTransport(), lab_id=LAB_ID).repos.get(
        "github.com/acme/training"
    )
    assert await repo.branches(source="published") == (RepoBranch("main", "a" * 40),)
    assert await repo.branches(source="origin") == (RepoBranch("main", "b" * 40),)
    with pytest.raises(ValueError, match="source"):
        await repo.branches(source="merged")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_branch_source_is_preserved_for_replay() -> None:
    transport = FakeSessionTransport()
    client = _client(transport, lab_id=LAB_ID)
    for attempt in ["first", "second"]:
        with activate_block_runtime_context(_identity_context(attempt)):
            repo = await client.repos.get("github.com/acme/training")
            child = await repo.create_branch(name="child", from_branch="main")
            await client.sessions.create(repos=[child])
    first, second = transport.create_branch_calls
    assert first == second
    assert first.from_branch == "main"
    assert first.from_commit is None


@pytest.mark.asyncio
@pytest.mark.parametrize("selectors", [{}, {"from_commit": "a" * 40, "from_branch": "main"}])
async def test_branch_creation_preserves_selectors_for_rust_admission(selectors) -> None:
    transport = FakeSessionTransport()
    repo = await _client(transport).repos.get("github.com/acme/training")
    await repo.create_branch(name="child", **selectors)
    assert transport.create_branch_calls[0].from_commit == selectors.get("from_commit")
    assert transport.create_branch_calls[0].from_branch == selectors.get("from_branch")


@pytest.mark.asyncio
async def test_branch_retirement_reconstructs_replay_identity_and_keeps_new_calls_distinct():
    transport = FakeSessionTransport()
    client = _client(transport, lab_id=LAB_ID)

    async def retire(context: BlockRuntimeContext) -> None:
        with activate_block_runtime_context(context):
            repo = await client.repos.get("github.com/acme/training")
            for _ in range(2):
                result = await repo.retire_branch(name="candidate")
                assert result == RepoBranchRetirement(
                    RECEIPT_ID, RepoBranchRetirementCleanup(2, 1, 1)
                )

    await retire(_identity_context("first"))
    await retire(_identity_context("replay"))
    first, second, replay_first, replay_second = transport.retire_branch_calls
    assert first == replay_first
    assert second == replay_second
    assert first.idempotency_key != second.idempotency_key
    assert first.lab_id == LAB_ID
    assert first.canonical_ref == "github.com/acme/training"
    assert first.branch_name == "candidate"
    await client._aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["", " ", " candidate", "candidate "])
async def test_branch_retirement_rejects_invalid_names_before_dispatch(name: str):
    transport = FakeSessionTransport()
    client = _client(transport)
    repo = await client.repos.get("github.com/acme/training")
    with pytest.raises(ValueError, match="name"):
        await repo.retire_branch(name=name)
    assert not transport.retire_branch_calls
    await client._aclose()


@pytest.mark.asyncio
async def test_interactive_mutations_use_fresh_keys_without_block_context(monkeypatch):
    with pytest.raises(AthenaClientUnavailable, match="loaded through an Athena client"):
        await Repo("github.com/acme/training", "training").retire_branch(name="candidate")
    transport = FakeSessionTransport()
    client = _client(transport)
    monkeypatch.setattr("athena.runtime.active_block_runtime_context", lambda: None)
    repo = await client.repos.get("github.com/acme/training")
    await repo.retire_branch(name="candidate")
    session = await client.sessions.get(SESSION_ID)
    for _ in range(2):
        child = await session.agents.create()
        await child.send("review")
    assert len({x.idempotency_key for x in transport.create_agent_calls}) == 2
    assert len({x.idempotency_key for x in transport.send_calls}) == 2
    await client._aclose()


@pytest.mark.asyncio
async def test_session_cleanup_replays_across_attempts_without_reading_archived_session():
    transport = FakeSessionTransport()
    client = _client(transport)

    async def cleanup(context):
        with activate_block_runtime_context(context):
            session = await client.sessions.get(SESSION_ID)
            await session.remove_repo(ATTACHMENT_ID)
            await session.archive()
            # Direct-by-ID archival must work even when GetSession is unavailable
            # after a previous attempt already completed the archive operation.
            await client.sessions.archive(SESSION_ID)

    await cleanup(_identity_context("first"))
    await cleanup(_identity_context("replay"))
    assert transport.get_session_calls == [SESSION_ID, SESSION_ID]
    first, second, replay_first, replay_second = transport.archive_calls
    assert first == replay_first
    assert second == replay_second
    assert first.idempotency_key != second.idempotency_key
    assert first.lab_id is None
    assert first.session_id == SESSION_ID
    remove, replay_remove = transport.remove_repo_calls
    assert remove == replay_remove
    assert remove.session_id == SESSION_ID
    assert remove.attachment_id == ATTACHMENT_ID
    await client._aclose()


@pytest.mark.asyncio
async def test_session_cleanup_rejects_mismatched_receipts():
    class WrongReceiptTransport(FakeSessionTransport):
        async def archive_session(self, command):
            return AGENT_ID

        async def remove_session_repo(self, command):
            return AGENT_ID

    client = _client(WrongReceiptTransport())
    session = await client.sessions.get(SESSION_ID)
    with pytest.raises(AthenaProtocolError):
        await session.archive()
    with pytest.raises(AthenaProtocolError):
        await session.remove_repo(ATTACHMENT_ID)
    await client._aclose()


def test_wait_returns_the_answer_even_when_a_completed_turn_reports_failure():
    from athena._proto.session.v1 import agent_pb2
    from athena._session_projection import _decode_turn

    turn = agent_pb2.AgentTurn(
        agent_id=str(AGENT_ID),
        receipt_id=str(RECEIPT_ID),
        turn_id=str(TURN_ID),
        status=agent_pb2.AGENT_TURN_STATUS_COMPLETED,
        final_text="Execution denied.",
    )
    assert _decode_turn(turn).final_text == "Execution denied."
    turn.ClearField("final_text")
    assert _decode_turn(turn).final_text is None


@pytest.mark.asyncio
async def test_managed_context_current_family_and_bounded_latest_history() -> None:
    from athena import AgentActivity, AgentStatus
    from athena._session_transport_types import _AgentContextSnapshot, _RelativeSnapshot

    class ManagedTransport(FakeSessionTransport):
        async def agent_context(self) -> _AgentContextSnapshot:
            return _AgentContextSnapshot(
                current=replace(
                    _agent_snapshot(), status=AgentStatus.RUNNING, activity=AgentActivity.MODEL
                ),
                parent=None,
                children=(
                    _RelativeSnapshot(
                        id=ITEM_TWO_ID,
                        session_id=ITEM_ONE_ID,
                        parent_agent_id=AGENT_ID,
                        display_name="Reviewer",
                        status=AgentStatus.RUNNING,
                        pending_count=1,
                        activity=AgentActivity.TOOL,
                        active_tools=("exec_command", "athena_python"),
                    ),
                ),
                siblings=(),
            )

        async def list_agent_items(
            self,
            *,
            agent_id: UUID,
            turn_id: UUID | None,
            page_size: int,
            page_token: str | None,
            latest: bool = False,
        ) -> _AgentItemPageSnapshot:
            assert latest and page_token is None and page_size == 2
            return _AgentItemPageSnapshot(
                items=tuple(
                    AgentItem(
                        id=id_,
                        agent_id=agent_id,
                        sequence=number,
                        turn_id=turn_id,
                        created_at=ACCEPTED_AT,
                        content=AgentAssistantMessage(text=str(number)),
                    )
                    for number, id_ in [(12, ITEM_ONE_ID), (13, ITEM_TWO_ID)]
                ),
                next_page_token="older",
            )

    transport = ManagedTransport()
    client = _client(transport)
    me = await client.agents.current()
    assert me.status == AgentStatus.RUNNING
    assert me.activity == AgentActivity.MODEL
    assert me.active_tools == ()
    assert await me.parent() is None
    assert await me.siblings() == []
    (child,) = await me.children()
    assert (child.id, child.parent_agent_id, child.status, child.pending_count) == (
        ITEM_TWO_ID,
        AGENT_ID,
        AgentStatus.RUNNING,
        1,
    )
    assert child.activity == AgentActivity.TOOL
    assert child.active_tools == ("exec_command", "athena_python")
    assert child.session_id != me.session_id
    session = await client.sessions.current()
    assert session.id == me.session_id
    assert (await client.agents.get(me.id)).id == me.id
    assert [item.sequence async for item in me.items(limit=2)] == [13, 12]
    await session.agents.create()
    assert transport.create_agent_calls[-1].model_route_id is None
    assert transport.create_agent_calls[-1].memory_namespaces is None
    assert transport.origin_calls == 0
    await client._aclose()
