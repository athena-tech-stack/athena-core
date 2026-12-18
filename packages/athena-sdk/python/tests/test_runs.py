"""Focused tests for the transport-independent workflow Run SDK."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

import athena as athena_module
from athena import (
    ArtifactRef,
    AthenaClient,
    AthenaClientUnavailable,
    Block,
    BlockContext,
    RunContextUnavailable,
    RunFailed,
    RunFailure,
    RunKilled,
    RunOutputs,
    RunProfile,
    RunProfileSpec,
    RunSnapshot,
    RunStatus,
    RunWaitTimeout,
    Workflow,
    block,
    workflow,
)
from athena._proto.execution.v1 import output_pb2 as output_pb
from athena._run_protocol import _RunTransport
from athena.runs import (
    DEFAULT_RUN_PROFILE,
    AttachmentPreparingRevision,
    AttachmentPublishedRevision,
    AttachmentRunLaunchSource,
    AttachmentWorkflowSource,
    PublishedBranchWorkflowSource,
    PublishedCommitWorkflowSource,
    PublishedRunLaunchSource,
    RequestedRunSource,
    RunLaunchSource,
    RunManager,
    RunProfileSelectionKind,
    RunProtocolError,
    RunTransportError,
    RunWatchDeleted,
    RunWatchSnapshot,
    RunWatchSnapshotComplete,
    RunWatchUpdate,
    _LaunchRunRequest,
)
from athena.runtime import (
    BlockRuntimeContext,
    _RuntimeCallOutput,
    activate_block_runtime_context,
)

LAB_ID = UUID("11111111-1111-4111-8111-111111111111")
RUN_ID = UUID("22222222-2222-4222-8222-222222222222")
CREATED_AT = datetime(2026, 7, 29, 12, 0, tzinfo=UTC)
EXACT_SOURCE = PublishedRunLaunchSource(
    repo_id="https://example.com/repo",
    repo_url="https://example.com/repo.git",
    requested_commit_sha="a" * 40,
    resolved_commit_sha="a" * 40,
)
DEFAULT_SOURCE = PublishedCommitWorkflowSource(
    repo_url="https://example.com/repo.git",
    commit_sha="a" * 40,
)
WORKSPACE_ID = UUID("44444444-4444-4444-8444-444444444444")
AUTHORING_CONTEXT_ID = UUID("55555555-5555-4555-8555-555555555555")


def _durable_source(source: RequestedRunSource) -> RunLaunchSource:
    if isinstance(source, PublishedBranchWorkflowSource):
        return PublishedRunLaunchSource(
            repo_id=source.repo_url.removesuffix(".git"),
            repo_url=source.repo_url,
            requested_branch_name=source.branch_name,
            resolved_commit_sha="b" * 40,
        )
    if isinstance(source, PublishedCommitWorkflowSource):
        return PublishedRunLaunchSource(
            repo_id=source.repo_url.removesuffix(".git"),
            repo_url=source.repo_url,
            requested_commit_sha=source.commit_sha,
            resolved_commit_sha=source.commit_sha,
        )
    return AttachmentRunLaunchSource(
        attachment_id=UUID(source.source_id.removeprefix("attachment:")),
        workspace_id=WORKSPACE_ID,
        authoring_context_id=AUTHORING_CONTEXT_ID,
        repo_id="https://example.com/repo",
        repo_url="https://example.com/repo.git",
        branch_name="main",
        revision=AttachmentPublishedRevision(commit_sha="c" * 40),
    )


def _snapshot(
    *,
    run_id: UUID = RUN_ID,
    lab_id: UUID = LAB_ID,
    status: RunStatus = RunStatus.RUNNING,
    version: int = 1,
    workflow_key: str = "workflows/evaluate.py:evaluate",
    launch_source: RunLaunchSource = EXACT_SOURCE,
) -> RunSnapshot:
    failure = (
        RunFailure(
            kind="internal",
            code=status.value,
            message=f"{status.value} detail",
            retryable=False,
            certainty="known",
        )
        if status in {RunStatus.FAILED, RunStatus.KILLED}
        else None
    )
    return RunSnapshot(
        id=run_id,
        lab_id=lab_id,
        workflow_key=workflow_key,
        _launch_source=launch_source,
        _resource_version=version,
        status=status,
        is_terminal=status in {RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.KILLED},
        failure=failure,
        held_node_ids=("review",) if status is RunStatus.PAUSED else (),
        created_at=CREATED_AT,
        started_at=CREATED_AT,
        completed_at=CREATED_AT
        if status in {RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.KILLED}
        else None,
    )


class FakeRunTransport(_RunTransport):
    def __init__(self) -> None:
        self.snapshots: dict[UUID, RunSnapshot] = {RUN_ID: _snapshot()}
        self.launch_requests: list[_LaunchRunRequest] = []
        self.results: dict[UUID, RunOutputs] = {}
        self.result_reads: list[UUID] = []
        self.output_ids: dict[tuple[UUID, str], UUID] = {}
        self.metric_values: dict[tuple[UUID, str], float | None] = {}
        self.watch_batches: list[tuple[UUID, ...]] = []
        self.watch_started = asyncio.Event()
        self.block_watch = False
        self.watch_failures = 0
        self.launch_failures = 0
        self.paced_terminal_updates = False
        self.launch_source_override: RunLaunchSource | None = None
        self.control_keys: list[str] = []
        self.kill_calls: list[tuple[UUID, str]] = []
        self.release_calls: list[tuple[UUID, tuple[str, ...], str]] = []
        self.kill_failures = 0
        self.release_failures = 0

    async def launch_run(self, request: _LaunchRunRequest) -> RunSnapshot:
        self.launch_requests.append(request)
        if self.launch_failures:
            self.launch_failures -= 1
            raise RunTransportError("lost launch response", retryable=True)
        current = self.snapshots.get(RUN_ID, _snapshot())
        launch_source = self.launch_source_override or _durable_source(request.source)
        snapshot = _snapshot(
            status=current.status,
            version=current._resource_version,
            workflow_key=request.workflow_key,
            launch_source=launch_source,
        )
        self.snapshots[snapshot.id] = snapshot
        return snapshot

    async def get_run(self, run_id: UUID) -> RunSnapshot:
        return self.snapshots[run_id]

    async def _watch(self, run_ids: tuple[UUID, ...]) -> AsyncIterator[RunWatchUpdate]:
        self.watch_batches.append(run_ids)
        self.watch_started.set()
        if self.watch_failures:
            self.watch_failures -= 1
            raise RunTransportError("transient disconnect", retryable=True)
        for run_id in run_ids:
            snapshot = self.snapshots.get(run_id)
            if snapshot is None:
                yield RunWatchDeleted(run_id)
            else:
                yield RunWatchSnapshot(snapshot)
        yield RunWatchSnapshotComplete()
        if self.paced_terminal_updates:
            for run_id in run_ids:
                await asyncio.sleep(0)
                current = self.snapshots[run_id]
                terminal = _snapshot(
                    run_id=run_id,
                    status=RunStatus.SUCCEEDED,
                    version=current._resource_version + 1,
                    workflow_key=current.workflow_key,
                    launch_source=current._launch_source,
                )
                self.snapshots[run_id] = terminal
                yield RunWatchSnapshot(terminal)
            return
        if self.block_watch:
            await asyncio.Event().wait()

    def watch_runs(self, run_ids: tuple[UUID, ...]) -> AsyncIterator[RunWatchUpdate]:
        return self._watch(run_ids)

    async def get_run_result(self, run_id: UUID) -> RunOutputs:
        self.result_reads.append(run_id)
        return self.results[run_id]

    async def get_run_output_id(self, run_id: UUID, name: str) -> UUID:
        return self.output_ids[(run_id, name)]

    async def get_run_metric(self, run_id: UUID, name: str) -> float | None:
        return self.metric_values.get((run_id, name))

    async def pause_run(
        self, run_id: UUID, *, idempotency_key: str, reason: str | None = None
    ) -> RunSnapshot:
        self.control_keys.append(idempotency_key)
        return self.snapshots[run_id]

    async def resume_run(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        expected_review_id: str,
        input_json: str | None = None,
    ) -> RunSnapshot:
        self.control_keys.append(idempotency_key)
        return self.snapshots[run_id]

    async def kill_nodes(
        self, run_id: UUID, *, node_ids: tuple[str, ...], idempotency_key: str
    ) -> RunSnapshot:
        self.control_keys.append(idempotency_key)
        return self.snapshots[run_id]

    async def kill_run(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
    ) -> RunSnapshot:
        self.kill_calls.append((run_id, idempotency_key))
        if self.kill_failures:
            self.kill_failures -= 1
            raise RunTransportError("lost kill response", retryable=True)
        current = self.snapshots[run_id]
        snapshot = _snapshot(
            run_id=run_id,
            status=RunStatus.KILLING,
            version=current._resource_version + 1,
            workflow_key=current.workflow_key,
            launch_source=current._launch_source,
        )
        self.snapshots[run_id] = snapshot
        return snapshot

    async def release_held_nodes(
        self,
        run_id: UUID,
        *,
        node_ids: tuple[str, ...],
        idempotency_key: str,
        expected_review_ids: dict[str, str],
        input_json: str | None = None,
    ) -> RunSnapshot:
        self.release_calls.append((run_id, node_ids, idempotency_key))
        if self.release_failures:
            self.release_failures -= 1
            raise RunTransportError("lost release response", retryable=True)
        current = self.snapshots[run_id]
        snapshot = _snapshot(
            run_id=run_id,
            status=RunStatus.RUNNING,
            version=current._resource_version + 1,
            workflow_key=current.workflow_key,
            launch_source=current._launch_source,
        )
        self.snapshots[run_id] = snapshot
        return snapshot


async def _publish_input(
    _call_key: str,
    _input_name: str,
    _value: Any,
) -> output_pb.RuntimeInput:
    raise AssertionError("same-Run transport must not be used by Workflow.run()")


async def _hydrate_output(_output: _RuntimeCallOutput) -> Any:
    raise AssertionError("same-Run transport must not be used by Workflow.run()")


class _NoRuntimeWorker:
    """Independent-Run tests must never enter the same-Run worker path."""


def _runtime_context(
    manager: RunManager | None,
    *,
    task_id: str = "task-a",
) -> BlockRuntimeContext:
    athena_client = (
        AthenaClient(
            _runs=manager,
            _session_transport=cast(Any, object()),
            _lab_id=manager._bound_lab_id,
        )
        if manager is not None
        else None
    )
    return BlockRuntimeContext(
        worker=_NoRuntimeWorker(),  # type: ignore[arg-type]
        task_id=task_id,
        publish_input=_publish_input,
        hydrate_output=_hydrate_output,
        workspace_path=Path.cwd(),
        athena=athena_client,
    )


@pytest.mark.asyncio
async def test_explicit_workflow_run_launches_through_injected_manager() -> None:
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID, default_source=DEFAULT_SOURCE)
    context = _runtime_context(manager)
    target = Workflow(
        "workflows/evaluate.py:evaluate",
        repo_url="https://example.com/repo.git",
        branch_name="main",
    )

    try:
        with activate_block_runtime_context(context):
            run = await target.run(candidate={"id": 7})
            await target.run(
                candidate={"id": 8},
                profile=None,
            )
            await target.run(
                candidate={"id": 9},
                profile=RunProfileSpec(
                    {"execution": {"defaults": {"pool_ref": {"scope": "personal", "name": "gpu"}}}}
                ),
            )
            await target.run(
                candidate={"id": 10},
                profile=RunProfile(
                    id=uuid4(),
                    lab_id=LAB_ID,
                    name="saved",
                    spec=RunProfileSpec(
                        {
                            "execution": {
                                "defaults": {"pool_ref": {"scope": "personal", "name": "cpu"}}
                            }
                        }
                    ),
                    created_at=CREATED_AT,
                ),
            )
    finally:
        await manager._aclose()

    assert run.id == RUN_ID
    request = transport.launch_requests[0]
    assert request.idempotency_key.startswith("mutation-")
    assert len({item.idempotency_key for item in transport.launch_requests}) == 4
    assert request.inputs == {"candidate": {"id": 7}}
    assert request.profile.kind is RunProfileSelectionKind.DEFAULT
    assert transport.launch_requests[1].profile.kind is RunProfileSelectionKind.NO_PROFILE
    assert transport.launch_requests[2].profile.kind is RunProfileSelectionKind.INLINE
    assert transport.launch_requests[3].profile.kind is RunProfileSelectionKind.SAVED
    assert request.source == PublishedBranchWorkflowSource(
        repo_url="https://example.com/repo.git",
        branch_name="main",
    )


@pytest.mark.asyncio
async def test_decorated_workflow_run_uses_exact_injected_default_source() -> None:
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID, default_source=DEFAULT_SOURCE)
    context = _runtime_context(manager)

    @workflow
    def evaluate(candidate: int):
        return {"score": candidate}

    try:
        with activate_block_runtime_context(context):
            run = await evaluate.run(candidate=9)
    finally:
        await manager._aclose()

    assert run.id == RUN_ID
    request = transport.launch_requests[0]
    assert request.source is DEFAULT_SOURCE
    assert request.workflow_key.endswith("tests/test_runs.py:evaluate")
    assert request.idempotency_key.startswith("mutation-")


@pytest.mark.asyncio
async def test_workflow_run_delegates_retryable_error_once_with_generated_identity() -> None:
    transport = FakeRunTransport()
    transport.launch_failures = 1
    manager = RunManager(transport=transport, lab_id=LAB_ID, default_source=DEFAULT_SOURCE)
    context = _runtime_context(manager)

    @workflow
    def evaluate(candidate: int):
        return {"score": candidate}

    try:
        with (
            activate_block_runtime_context(context),
            pytest.raises(RunTransportError, match="lost launch response"),
        ):
            await evaluate.run(candidate=9)
    finally:
        await manager._aclose()

    assert len(transport.launch_requests) == 1
    assert transport.launch_requests[0].idempotency_key.startswith("mutation-")


@pytest.mark.asyncio
async def test_workflow_run_logical_slot_is_stable_across_attempt_contexts() -> None:
    first_transport = FakeRunTransport()
    replay_transport = FakeRunTransport()
    first_manager = RunManager(
        transport=first_transport,
        lab_id=LAB_ID,
        default_source=DEFAULT_SOURCE,
    )
    replay_manager = RunManager(
        transport=replay_transport,
        lab_id=LAB_ID,
        default_source=DEFAULT_SOURCE,
    )
    first_context = _runtime_context(first_manager, task_id="attempt-one")
    replay_context = _runtime_context(replay_manager, task_id="attempt-two")

    @workflow
    def evaluate(candidate: int):
        return {"score": candidate}

    async def launch(context: BlockRuntimeContext) -> None:
        with activate_block_runtime_context(context):
            await evaluate.run(candidate=9)

    try:
        await launch(first_context)
        await launch(replay_context)
    finally:
        await first_manager._aclose()
        await replay_manager._aclose()

    first_key = first_transport.launch_requests[0].idempotency_key
    replay_key = replay_transport.launch_requests[0].idempotency_key
    assert first_key == replay_key
    assert first_key.startswith("mutation-")
    assert "attempt-one" not in first_key
    assert "attempt-two" not in first_key


@pytest.mark.asyncio
async def test_attempt_scoped_manager_omits_lab_for_every_sequential_launch() -> None:
    transport = FakeRunTransport()
    manager = RunManager(
        transport=transport,
        lab_id=None,
        default_source=DEFAULT_SOURCE,
    )
    context = _runtime_context(manager)

    @workflow
    def evaluate(candidate: int):
        return {"score": candidate}

    try:
        assert manager._bound_lab_id is None
        with activate_block_runtime_context(context):
            first = await evaluate.run(candidate=9)
            assert manager._bound_lab_id == LAB_ID
            second = await evaluate.run(candidate=10)
        recovered = await manager.get(second.id)
    finally:
        await manager._aclose()

    assert [request.lab_id for request in transport.launch_requests] == [None, None]
    launch_keys = [request.idempotency_key for request in transport.launch_requests]
    assert all(key.startswith("mutation-") for key in launch_keys)
    assert len(set(launch_keys)) == 2
    assert manager._bound_lab_id == LAB_ID
    assert first.id == RUN_ID
    assert recovered.id == second.id


@pytest.mark.asyncio
async def test_attempt_scoped_manager_rejects_cross_lab_response_after_binding() -> None:
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=None)

    await manager.get(RUN_ID)
    assert manager._bound_lab_id == LAB_ID

    transport.snapshots[RUN_ID] = _snapshot(lab_id=uuid4(), version=2)
    with pytest.raises(RunProtocolError, match="not manager lab"):
        await manager.get(RUN_ID)
    await manager._aclose()


@pytest.mark.asyncio
async def test_invalid_first_response_does_not_bind_attempt_manager_lab() -> None:
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=None)
    transport.snapshots[RUN_ID] = _snapshot(run_id=uuid4(), lab_id=uuid4())

    with pytest.raises(RunProtocolError, match="while reading"):
        await manager.get(RUN_ID)

    assert manager._bound_lab_id is None
    await manager._aclose()


@pytest.mark.asyncio
async def test_workflow_run_requires_active_injected_context() -> None:
    target = Workflow(
        "workflows/evaluate.py:evaluate",
        repo_url="https://example.com/repo.git",
        commit_sha="a" * 40,
    )
    with pytest.raises(RunContextUnavailable):
        await target.run(candidate=1)

    context = _runtime_context(None)
    with activate_block_runtime_context(context), pytest.raises(RunContextUnavailable):
        await target.run(candidate=1)


def test_workflow_inputs_reserve_run_control_argument_names() -> None:
    @workflow
    def valid(idempotency_key: str):
        return {"value": idempotency_key}

    assert "idempotency_key" in inspect.signature(valid).parameters

    with pytest.raises(TypeError, match="profile"):

        @workflow
        def invalid(profile: str):
            return {"value": profile}


def test_blocks_do_not_expose_independent_run() -> None:
    @block(outputs=["value"])
    def child(ctx, value: int):  # noqa: ARG001
        return {"value": value}

    assert not hasattr(Block, "run")
    assert not hasattr(child, "run")


def test_public_call_and_launch_surfaces_hide_recovery_tokens() -> None:
    @block(outputs=["value"])
    def child(ctx, value: int):  # noqa: ARG001
        return {"value": value}

    @workflow
    def flow(value: int):
        return {"value": value}

    workflow_ref = Workflow(
        "workflows/evaluate.py:evaluate",
        repo_url="https://example.com/repo.git",
        branch_name="main",
    )
    block_ref = Block(
        "blocks/evaluate.py:evaluate",
        repo_url="https://example.com/repo.git",
        branch_name="main",
    )

    assert not hasattr(child, "call")
    assert not hasattr(flow, "call")
    assert not hasattr(workflow_ref, "call")
    assert not hasattr(block_ref, "call")
    assert "idempotency_key" not in inspect.signature(flow.run).parameters
    assert "idempotency_key" not in inspect.signature(workflow_ref.run).parameters
    assert not hasattr(athena_module, "LaunchRunRequest")
    assert not hasattr(athena_module, "RunTransport")


def test_attachment_selector_is_canonical_and_positive() -> None:
    attachment_id = uuid4()
    assert (
        AttachmentWorkflowSource(
            source_id=f"attachment:{attachment_id}",
            selection_version=1,
        ).source_id
        == f"attachment:{attachment_id}"
    )
    with pytest.raises(ValueError, match="attachment:<uuid>"):
        AttachmentWorkflowSource(source_id=str(attachment_id), selection_version=1)
    with pytest.raises(ValueError, match="positive i32"):
        AttachmentWorkflowSource(
            source_id=f"attachment:{attachment_id}",
            selection_version=0,
        )


def test_run_outputs_reject_duplicate_names() -> None:
    with pytest.raises(ValueError, match="unique"):
        RunOutputs([("reward", 1.0), ("reward", 2.0)])


def test_run_snapshot_failure_only_exists_on_failed_or_killed() -> None:
    failure = RunFailure(
        kind="internal",
        code="terminal",
        message="terminal detail",
        retryable=False,
        certainty="known",
    )
    for status in (
        RunStatus.PREPARING,
        RunStatus.CREATED,
        RunStatus.RUNNING,
        RunStatus.PAUSED,
        RunStatus.KILLING,
        RunStatus.SUCCEEDED,
    ):
        with pytest.raises(ValueError, match="cannot carry"):
            replace(_snapshot(status=status), failure=failure)

    for status in (RunStatus.FAILED, RunStatus.KILLED):
        with pytest.raises(ValueError, match="must carry"):
            replace(_snapshot(status=status), failure=None)


@pytest.mark.asyncio
async def test_launch_rejects_mismatched_durable_source_identity() -> None:
    attachment_id = uuid4()
    wrong_attachment_id = uuid4()
    requested_attachment = AttachmentWorkflowSource(
        source_id=f"attachment:{attachment_id}",
        selection_version=4,
    )
    wrong_attachment = _durable_source(
        AttachmentWorkflowSource(
            source_id=f"attachment:{wrong_attachment_id}",
            selection_version=4,
        )
    )
    cases: list[tuple[RequestedRunSource, RunLaunchSource]] = [
        (
            PublishedBranchWorkflowSource(
                repo_url="https://example.com/repo.git",
                branch_name="main",
            ),
            PublishedRunLaunchSource(
                repo_id="https://example.com/repo",
                repo_url="https://example.com/repo.git",
                requested_branch_name="other",
                resolved_commit_sha="b" * 40,
            ),
        ),
        (
            DEFAULT_SOURCE,
            PublishedRunLaunchSource(
                repo_id="https://example.com/repo",
                repo_url="https://example.com/repo.git",
                requested_commit_sha="d" * 40,
                resolved_commit_sha="d" * 40,
            ),
        ),
        (requested_attachment, wrong_attachment),
    ]

    for requested, durable in cases:
        transport = FakeRunTransport()
        transport.launch_source_override = durable
        manager = RunManager(transport=transport, lab_id=LAB_ID)
        with (
            activate_block_runtime_context(_runtime_context(manager)),
            pytest.raises(RunProtocolError, match="does not match"),
        ):
            await manager._launch_workflow(
                workflow_key="workflows/evaluate.py:evaluate",
                source=requested,
                inputs={"candidate": 1},
                profile=DEFAULT_RUN_PROFILE,
            )
        await manager._aclose()


@pytest.mark.asyncio
async def test_attachment_source_only_evolves_from_preparing_to_published() -> None:
    run_id = uuid4()
    attachment_id = uuid4()
    preparing = AttachmentRunLaunchSource(
        attachment_id=attachment_id,
        workspace_id=WORKSPACE_ID,
        authoring_context_id=AUTHORING_CONTEXT_ID,
        repo_id="https://example.com/repo",
        repo_url="https://example.com/repo.git",
        branch_name="main",
        revision=AttachmentPreparingRevision(
            observed_head_sha="a" * 40,
            is_dirty=True,
        ),
    )
    published = replace(
        preparing,
        revision=AttachmentPublishedRevision(commit_sha="b" * 40),
    )
    transport = FakeRunTransport()
    transport.snapshots[run_id] = _snapshot(
        run_id=run_id,
        status=RunStatus.PREPARING,
        launch_source=preparing,
    )
    manager = RunManager(transport=transport, lab_id=LAB_ID)
    run = await manager.get(run_id)

    transport.snapshots[run_id] = _snapshot(
        run_id=run_id,
        status=RunStatus.RUNNING,
        version=2,
        launch_source=published,
    )
    assert (await run.status()).source.commit_sha == "b" * 40
    assert run.source.commit_sha == "b" * 40

    transport.snapshots[run_id] = _snapshot(
        run_id=run_id,
        status=RunStatus.RUNNING,
        version=3,
        launch_source=replace(
            published,
            revision=AttachmentPublishedRevision(commit_sha="c" * 40),
        ),
    )
    with pytest.raises(RunProtocolError, match="launch source changed"):
        await run.status()
    await manager._aclose()


@pytest.mark.asyncio
async def test_recovery_status_multiplexed_wait_and_result() -> None:
    transport = FakeRunTransport()
    other_id = uuid4()
    transport.snapshots[other_id] = _snapshot(run_id=other_id)
    manager = RunManager(
        transport=transport,
        lab_id=LAB_ID,
        default_source=DEFAULT_SOURCE,
    )
    first = await manager.get(RUN_ID)
    second = await manager.get(str(other_id))
    assert (await first.status()).status is RunStatus.RUNNING

    transport.snapshots[RUN_ID] = _snapshot(status=RunStatus.SUCCEEDED, version=2)
    transport.snapshots[other_id] = _snapshot(
        run_id=other_id,
        status=RunStatus.SUCCEEDED,
        version=2,
    )
    artifact = ArtifactRef(artifact_id=uuid4(), name="model")
    transport.results[RUN_ID] = RunOutputs([("reward", 0.75), ("model", artifact)])

    first_terminal, second_terminal = await asyncio.gather(first.wait(), second.wait())
    assert transport.result_reads == []
    assert not hasattr(first, "result")
    result = await first
    assert transport.result_reads == [RUN_ID]
    await manager._aclose()

    assert first_terminal.status is RunStatus.SUCCEEDED
    assert second_terminal.status is RunStatus.SUCCEEDED
    assert result["reward"] == 0.75
    assert result["model"] == artifact
    with pytest.raises(AttributeError):
        _ = result.reward
    assert len(transport.watch_batches) == 1
    assert set(transport.watch_batches[0]) == {RUN_ID, other_id}


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["dataset", "output", "wait", "id"])
async def test_run_output_is_symbolic_until_resolved_without_materializing_result(name) -> None:
    transport = FakeRunTransport()
    transport.paced_terminal_updates = True
    output_id = uuid4()
    transport.output_ids[(RUN_ID, name)] = output_id
    manager = RunManager(transport=transport, lab_id=LAB_ID)

    try:
        run = await manager.get(RUN_ID)
        output = run.output(name)
        assert output.run_id == RUN_ID
        assert output.output_name == name
        with pytest.raises(AttributeError):
            _ = run.dataset
        with pytest.raises(TypeError):
            _ = run[name]
        assert transport.watch_batches == []
        assert await output._resolve_id() == output_id
        assert RUN_ID not in transport.results
        with pytest.raises(ValueError, match="Run output name"):
            run.output("")
    finally:
        await manager._aclose()


@pytest.mark.asyncio
async def test_terminal_recovery_wait_uses_seeded_snapshot_without_stream() -> None:
    transport = FakeRunTransport()
    transport.snapshots[RUN_ID] = _snapshot(status=RunStatus.SUCCEEDED, version=2)
    manager = RunManager(transport=transport, lab_id=LAB_ID)

    run = await manager.get(RUN_ID)
    assert (await run.wait()).status is RunStatus.SUCCEEDED
    await manager._aclose()

    assert transport.watch_batches == []


@pytest.mark.asyncio
async def test_result_raises_typed_terminal_errors() -> None:
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID)
    run = await manager.get(RUN_ID)

    transport.snapshots[RUN_ID] = _snapshot(status=RunStatus.FAILED, version=2)
    assert (await run.wait()).status is RunStatus.FAILED
    with pytest.raises(RunFailed):
        await run
    assert transport.result_reads == []

    transport.snapshots[RUN_ID] = _snapshot(status=RunStatus.KILLED, version=3)
    # The internal cache cannot regress from one terminal state; a recovered
    # manager observes the new authoritative fixture independently.
    await manager._aclose()
    manager = RunManager(transport=transport, lab_id=LAB_ID)
    run = await manager.get(RUN_ID)
    assert (await run.wait()).status is RunStatus.KILLED
    with pytest.raises(RunKilled):
        await run
    assert transport.result_reads == []
    await manager._aclose()


@pytest.mark.asyncio
async def test_replayed_control_keys_identify_the_observed_review() -> None:
    async def decide(review_id: str) -> tuple[str, str]:
        transport = FakeRunTransport()
        manager = RunManager(transport=transport, lab_id=LAB_ID)
        try:
            with activate_block_runtime_context(_runtime_context(manager)):
                run = await manager.get(RUN_ID)
                await run.resume(expected_review_id=review_id)
                await run.release_held_nodes(["review"], expected_review_ids={"review": review_id})
            return transport.control_keys[0], transport.release_calls[0][2]
        finally:
            await manager._aclose()

    first = await decide("review-1")
    assert await decide("review-1") == first
    resume_key, release_key = await decide("review-2")
    assert resume_key != first[0]
    assert release_key != first[1]


@pytest.mark.asyncio
async def test_metric_and_controls_delegate_with_stable_commands() -> None:
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID)
    run = await manager.get(RUN_ID)
    transport.metric_values[(RUN_ID, "reward")] = 0.875

    assert await run.metric("missing") is None
    assert await run.metric("reward") == 0.875
    killing = await run.kill()
    released = await run.release_held_nodes(["review"], expected_review_ids={"review": "hold-1"})
    await manager._aclose()

    assert killing.status is RunStatus.KILLING
    assert released.status is RunStatus.RUNNING
    assert len(transport.kill_calls) == 1
    assert UUID(transport.kill_calls[0][1])
    assert len(transport.release_calls) == 1
    assert UUID(transport.release_calls[0][2])
    assert str(RUN_ID) not in transport.release_calls[0][2]


@pytest.mark.asyncio
async def test_run_controls_do_not_retry_transport_errors() -> None:
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID)
    run = await manager.get(RUN_ID)

    transport.kill_failures = 1
    with pytest.raises(RunTransportError, match="lost kill response"):
        await run.kill()
    assert len(transport.kill_calls) == 1
    assert UUID(transport.kill_calls[0][1])

    transport.release_failures = 1
    with pytest.raises(RunTransportError, match="lost release response"):
        await run.release_held_nodes(["review"], expected_review_ids={"review": "hold-1"})
    assert len(transport.release_calls) == 1
    assert UUID(transport.release_calls[0][2])

    await manager._aclose()


@pytest.mark.asyncio
async def test_controller_reconstructs_each_authored_run_command_on_restart() -> None:
    async def execute_controller(nodes: list[str]) -> list[str]:
        transport = FakeRunTransport()
        manager = RunManager(transport=transport, lab_id=LAB_ID)
        with activate_block_runtime_context(_runtime_context(manager)):
            for _ in range(2):
                run = await manager.get(RUN_ID)
                await run.pause(reason="review")
                await run.resume(input={"accepted": True}, expected_review_id="pause-1")
                await run.kill_nodes(nodes)
                await run.release_held_nodes(
                    nodes, expected_review_ids={"review": "one", "approval": "two"}
                )
        await manager._aclose()
        assert all(call[1] == ("approval", "review") for call in transport.release_calls)
        return transport.control_keys + [call[2] for call in transport.release_calls]

    first = await execute_controller([" review ", "approval"])
    replay = await execute_controller(["approval", "review"])
    assert len(set(first)) == 8
    assert replay == first


@pytest.mark.asyncio
async def test_held_decision_replay_follows_payload_across_reordering() -> None:
    async def execute(scores: list[int]) -> dict[int, str]:
        transport = FakeRunTransport()
        manager = RunManager(transport=transport, lab_id=LAB_ID)
        with activate_block_runtime_context(_runtime_context(manager)):
            run = await manager.get(RUN_ID)
            for score in scores:
                await run.release_held_nodes(
                    ["review"], expected_review_ids={"review": "hold"}, input={"score": score}
                )
        await manager._aclose()
        return {score: call[2] for score, call in zip(scores, transport.release_calls, strict=True)}

    first = await execute([1, 2])
    assert first[1] != first[2]
    assert await execute([2, 1]) == first


@pytest.mark.asyncio
async def test_wait_timeout_and_cancellation_are_local() -> None:
    transport = FakeRunTransport()
    transport.block_watch = True
    manager = RunManager(transport=transport, lab_id=LAB_ID)
    run = await manager.get(RUN_ID)

    with pytest.raises(RunWaitTimeout):
        await run.wait(timeout=0.01)

    task = asyncio.create_task(run.wait())
    await transport.watch_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await manager._aclose()

    assert transport.kill_calls == []


@pytest.mark.asyncio
async def test_cancelling_one_waiter_preserves_shared_watch_and_close_stops_it() -> None:
    stopped = asyncio.Event()

    class BlockingTransport(FakeRunTransport):
        async def _watch(self, run_ids: tuple[UUID, ...]) -> AsyncIterator[RunWatchUpdate]:
            self.watch_started.set()
            try:
                yield RunWatchSnapshot(self.snapshots[run_ids[0]])
                await asyncio.Event().wait()
            finally:
                stopped.set()

    transport = BlockingTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID)
    run = await manager.get(RUN_ID)
    first = asyncio.create_task(run.wait())
    second = asyncio.create_task(run.wait())
    try:
        await asyncio.wait_for(transport.watch_started.wait(), timeout=1)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert not stopped.is_set()
        assert not second.done()
    finally:
        await manager._aclose()
        await asyncio.gather(first, second, return_exceptions=True)
    assert stopped.is_set()
    assert second.cancelled()
    assert transport.kill_calls == []


@pytest.mark.asyncio
async def test_wait_does_not_renew_transport_recovery() -> None:
    transport = FakeRunTransport()
    transport.watch_failures = 1
    manager = RunManager(
        transport=transport,
        lab_id=LAB_ID,
    )
    run = await manager.get(RUN_ID)
    transport.snapshots[RUN_ID] = _snapshot(status=RunStatus.SUCCEEDED, version=2)

    with pytest.raises(RunTransportError, match="transient disconnect"):
        await run.wait()
    await manager._aclose()

    assert len(transport.watch_batches) == 1


@pytest.mark.asyncio
async def test_thousand_paced_terminal_updates_use_one_bounded_stream() -> None:
    transport = FakeRunTransport()
    run_ids = tuple(UUID(int=index + 100) for index in range(1_000))
    for run_id in run_ids:
        transport.snapshots[run_id] = _snapshot(run_id=run_id)
    manager = RunManager(
        transport=transport,
        lab_id=LAB_ID,
        watch_max_runs=1_000,
    )
    runs = await asyncio.gather(*(manager.get(run_id) for run_id in run_ids))
    transport.paced_terminal_updates = True

    terminal = await asyncio.gather(*(run.wait() for run in runs))
    await manager._aclose()

    assert all(snapshot.status is RunStatus.SUCCEEDED for snapshot in terminal)
    assert len(transport.watch_batches) == 1
    assert len(transport.watch_batches[0]) == 1_000


@pytest.mark.asyncio
async def test_block_context_exposes_only_injected_athena_client() -> None:
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID)
    athena_client = AthenaClient(
        _runs=manager,
        _session_transport=cast(Any, object()),
        _lab_id=LAB_ID,
    )
    injected = BlockContext(athena=athena_client)
    missing = BlockContext()

    try:
        assert injected.athena is athena_client
        assert injected.athena.runs is manager
        with pytest.raises(AthenaClientUnavailable):
            _ = missing.athena
    finally:
        await injected.close()
        await missing.close()
        await manager._aclose()
