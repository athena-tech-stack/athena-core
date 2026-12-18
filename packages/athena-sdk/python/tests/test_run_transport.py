"""Wire-contract tests for the async Run Protobuf transport."""

from __future__ import annotations

import asyncio
import hashlib
import json
import pickle
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import grpc
import httpx
import pytest
from google.protobuf.any_pb2 import Any as AnyMessage
from google.protobuf.timestamp_pb2 import Timestamp
from google.rpc import error_details_pb2, status_pb2

from athena import ArtifactRef, RunProfileSpec, RunStatus
from athena._proto.common.v1 import errors_pb2 as errors_pb
from athena._proto.execution.v1 import output_pb2 as output_pb
from athena._proto.run.v1 import run_pb2 as run_pb
from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._run_wire import _decode_snapshot
from athena._structured_values import INLINE_BYTES, MESSAGE_BYTES
from athena._value_codec import encode_value
from athena._value_tree import concrete_tree
from athena.run_transport import GrpcRunTransport
from athena.runs import (
    AttachmentPreparingRevision,
    AttachmentPublishedRevision,
    AttachmentRunLaunchSource,
    AttachmentWorkflowSource,
    PublishedBranchWorkflowSource,
    PublishedCommitWorkflowSource,
    PublishedRunLaunchSource,
    RunIdempotencyConflict,
    RunManager,
    RunProfileSelection,
    RunProtocolError,
    RunTransportError,
    RunWaitTimeout,
    RunWatchDeleted,
    RunWatchSnapshot,
    RunWatchSnapshotComplete,
    _LaunchRunRequest,
)
from athena.value_types import BlobRef, EncodedValue, InlineBytes


def _wire_failure(code: str, message: str) -> errors_pb.Failure:
    return errors_pb.Failure(
        kind=errors_pb.FAILURE_KIND_INTERNAL,
        code=code,
        message=message,
        retryable=False,
        certainty=errors_pb.FAILURE_CERTAINTY_KNOWN,
    )


LAB_ID = UUID("11111111-1111-4111-8111-111111111111")
RUN_ID = UUID("22222222-2222-4222-8222-222222222222")
ATTACHMENT_ID = UUID("33333333-3333-4333-8333-333333333333")
WORKSPACE_ID = UUID("44444444-4444-4444-8444-444444444444")
AUTHORING_CONTEXT_ID = UUID("55555555-5555-4555-8555-555555555555")
ATTEMPT_ID = UUID("66666666-6666-4666-8666-666666666666")
PROFILE_ID = UUID("77777777-7777-4777-8777-777777777777")
ARTIFACT_ID = UUID("88888888-8888-4888-8888-888888888888")
CREATED_AT = datetime(2026, 7, 29, 12, 0, tzinfo=UTC)
TRANSFER_EXPIRES_AT = datetime(2099, 1, 1, tzinfo=UTC)


def _timestamp(value: datetime = CREATED_AT) -> Timestamp:
    timestamp = Timestamp()
    timestamp.FromDatetime(value)
    return timestamp


def _named_output(
    name: str,
    value: value_pb.Value,
    *,
    execution_output_id: UUID | None = None,
) -> output_pb.NamedExecutionOutput:
    return output_pb.NamedExecutionOutput(
        name=name,
        output=output_pb.ExecutionOutput(
            execution_output_id=str(execution_output_id or uuid4()),
            run_id=str(RUN_ID),
            execution_attempt_id=str(ATTEMPT_ID),
            node_id="evaluate",
            output_name=name,
            resolution_origin=output_pb.OUTPUT_RESOLUTION_ORIGIN_EXECUTED,
            value=value,
        ),
    )


def _status_details(
    reason: str,
    message: str,
    *,
    grpc_code: grpc.StatusCode,
    kind: int = errors_pb.FAILURE_KIND_INTERNAL,
    retryable: bool = False,
    certainty: int = errors_pb.FAILURE_CERTAINTY_KNOWN,
    field: str | None = None,
    description: str | None = None,
) -> bytes:
    failure = AnyMessage()
    failure.Pack(
        errors_pb.Failure(
            kind=kind,
            code=reason,
            message=message,
            retryable=retryable,
            certainty=certainty,
        )
    )
    details = [failure]
    if field is not None:
        bad_request = AnyMessage()
        bad_request.Pack(
            error_details_pb2.BadRequest(
                field_violations=[
                    error_details_pb2.BadRequest.FieldViolation(
                        field=field,
                        description=description or "",
                    )
                ]
            )
        )
        details.append(bad_request)
    return status_pb2.Status(
        code=grpc_code.value[0],
        message=message,
        details=details,
    ).SerializeToString()


def _published_launch_source(*, branch: bool = False) -> run_pb.RunLaunchSource:
    source = run_pb.PublishedRunLaunchSource(
        repo_id="https://example.com/repo",
        repo_url="https://example.com/repo.git",
        resolved_commit_sha="a" * 40,
    )
    if branch:
        source.branch_name = "main"
    else:
        source.requested_commit_sha = "a" * 40
    return run_pb.RunLaunchSource(published=source)


def _wire_snapshot(
    *,
    run_id: UUID = RUN_ID,
    source: run_pb.RunLaunchSource | None = None,
    status: int = run_pb.RUN_STATUS_RUNNING,
    version: int = 1,
) -> run_pb.RunSnapshot:
    terminal = status in {
        run_pb.RUN_STATUS_SUCCEEDED,
        run_pb.RUN_STATUS_FAILED,
        run_pb.RUN_STATUS_KILLED,
    }
    snapshot = run_pb.RunSnapshot(
        run_id=str(run_id),
        lab_id=str(LAB_ID),
        workflow_key="workflows/evaluate.py:evaluate",
        launch_source=source or _published_launch_source(),
        resource_version=version,
        status=status,
        is_terminal=terminal,
        created_at=_timestamp(),
        capabilities=run_pb.RunCapabilities(
            can_start=False,
            can_pause=status == run_pb.RUN_STATUS_RUNNING,
            can_resume=status == run_pb.RUN_STATUS_PAUSED,
            can_kill=not terminal,
        ),
    )
    if status in {run_pb.RUN_STATUS_FAILED, run_pb.RUN_STATUS_KILLED}:
        snapshot.failure.CopyFrom(_wire_failure("terminal", "terminal detail"))
    if terminal:
        snapshot.completed_at.CopyFrom(_timestamp())
    return snapshot


class FakeRunStub:
    def __init__(self) -> None:
        self.snapshot = _wire_snapshot()
        self.result = run_pb.RunOutputPage(
            outputs=output_pb.ExecutionOutputPage(),
        )
        self.result_pages: dict[str, run_pb.RunOutputPage] = {}
        self.metric = run_pb.RunMetric()
        self.capability = artifact_pb.TransferCapability(
            url="https://data.example/output",
            expires_at=_timestamp(TRANSFER_EXPIRES_AT),
        )
        self.capabilities: dict[tuple[str, str], artifact_pb.TransferCapability] = {}
        self.watch_messages: list[run_pb.WatchRunsResponse] = []
        self.watch_errors: list[grpc.aio.AioRpcError] = []
        self.watch_sequences: list[list[run_pb.WatchRunsResponse | grpc.aio.AioRpcError]] = []
        self.transient_errors: dict[str, list[grpc.aio.AioRpcError]] = {}
        self.errors: dict[str, grpc.aio.AioRpcError] = {}
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []

    async def _unary(self, name: str, request: Any, response: Any, **kwargs: Any) -> Any:
        self.calls.append((name, request, kwargs))
        transient = self.transient_errors.get(name)
        if transient:
            raise transient.pop(0)
        error = self.errors.get(name)
        if error is not None:
            raise error
        return response

    async def LaunchRun(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary("LaunchRun", request, self.snapshot, **kwargs)

    async def PrepareRunInputUpload(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary(
            "PrepareRunInputUpload",
            request,
            service_pb.PrepareRunInputUploadResponse(
                upload_required=True,
                target=artifact_pb.TransferCapability(
                    url="https://data.example/input", expires_at=_timestamp(TRANSFER_EXPIRES_AT)
                ),
            ),
            **kwargs,
        )

    async def CommitRunInputUpload(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary("CommitRunInputUpload", request, request.value, **kwargs)

    async def GetRun(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary("GetRun", request, self.snapshot, **kwargs)

    def WatchRuns(
        self,
        request: Any,
        **kwargs: Any,
    ) -> AsyncIterator[run_pb.WatchRunsResponse]:
        self.calls.append(("WatchRuns", request, kwargs))

        async def stream() -> AsyncIterator[run_pb.WatchRunsResponse]:
            if self.watch_errors:
                raise self.watch_errors.pop(0)
            error = self.errors.get("WatchRuns")
            if error is not None:
                raise error
            messages = self.watch_sequences.pop(0) if self.watch_sequences else self.watch_messages
            for message in messages:
                if isinstance(message, grpc.aio.AioRpcError):
                    raise message
                yield message

        return stream()

    async def ListRunOutputs(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary(
            "ListRunOutputs",
            request,
            self.result_pages.get(request.page_token, self.result),
            **kwargs,
        )

    async def GetRunOutput(self, request: Any, **kwargs: Any) -> Any:
        output = next(
            (output for output in self.result.outputs.outputs if output.name == request.name), None
        )
        if output is None:
            raise grpc.aio.AioRpcError(grpc.StatusCode.NOT_FOUND, (), (), "output not found")
        return await self._unary("GetRunOutput", request, output, **kwargs)

    async def GetRunMetric(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary("GetRunMetric", request, self.metric, **kwargs)

    async def AcquireOutputDownload(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary(
            "AcquireOutputDownload",
            request,
            self.capabilities.get((request.execution_output_id, request.blob_id), self.capability),
            **kwargs,
        )

    async def KillRun(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary("KillRun", request, self.snapshot, **kwargs)

    async def ReleaseHeldNodes(self, request: Any, **kwargs: Any) -> Any:
        return await self._unary("ReleaseHeldNodes", request, self.snapshot, **kwargs)


def _transport(
    run_stub: FakeRunStub,
    data_client: httpx.AsyncClient,
    *,
    grace: int | None = None,
) -> GrpcRunTransport:
    return GrpcRunTransport._from_stubs(
        run_stub=run_stub,
        data_client=data_client,
        metadata=(("authorization", "Bearer attempt-token"),),
        timeout_s=17,
        reconnect_grace_seconds=grace,
    )


@pytest.mark.asyncio
async def test_launch_maps_sources_profiles_and_typed_values_without_number_loss() -> None:
    run_stub = FakeRunStub()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: httpx.Response(500))
    ) as data_client:
        transport = _transport(run_stub, data_client)
        artifact = ArtifactRef(
            artifact_id=ARTIFACT_ID,
            name="candidate",
        )
        sources = (
            AttachmentWorkflowSource(
                source_id=f"attachment:{ATTACHMENT_ID}",
                selection_version=9,
            ),
            PublishedBranchWorkflowSource(
                repo_url="https://example.com/repo.git",
                branch_name="main",
            ),
            PublishedCommitWorkflowSource(
                repo_url="https://example.com/repo.git",
                commit_sha="b" * 40,
            ),
        )
        profiles = (
            RunProfileSelection.default(),
            RunProfileSelection.no_profile(),
            RunProfileSelection.saved(PROFILE_ID),
            RunProfileSelection.inline(
                RunProfileSpec(
                    {
                        "config": {
                            "overrides": [
                                {"node": "score", "values": {"pool": "gpu", "limits": {"gpus": 2}}}
                            ]
                        }
                    }
                )
            ),
        )
        for index, profile in enumerate(profiles):
            await transport.launch_run(
                _LaunchRunRequest(
                    lab_id=LAB_ID,
                    workflow_key="workflows/evaluate.py:evaluate",
                    source=sources[index % len(sources)],
                    inputs={
                        "large_integer": 10**100 + 123,
                        "large_negative_integer": -(10**100 + 456),
                        "label": "café",
                        "artifact": artifact,
                    },
                    profile=profile,
                    idempotency_key=f"eval:{index}",
                )
            )

    requests = [call[1] for call in run_stub.calls]
    assert requests[0].source.WhichOneof("source") == "attachment"
    assert requests[0].source.attachment.source_id == f"attachment:{ATTACHMENT_ID}"
    assert requests[0].source.attachment.selection_version == 9
    assert requests[1].source.WhichOneof("source") == "published_branch"
    assert requests[2].source.WhichOneof("source") == "published_commit"
    assert [request.profile.WhichOneof("selection") for request in requests] == [
        "default_profile",
        "no_profile",
        "saved_profile",
        "inline_profile",
    ]
    assert requests[2].profile.saved_profile.profile_id == str(PROFILE_ID)
    inline_spec = requests[3].profile.inline_profile.spec
    assert inline_spec.config_overrides[0].node == "score"
    config_fields = {
        field.name: field.value
        for field in inline_spec.config_overrides[0].values.object_value.fields
    }
    assert config_fields["pool"].string_value == "gpu"
    input_values = {item.name: item.value for item in requests[0].inputs}
    assert input_values["large_integer"].new_value.integer_decimal == str(10**100 + 123)
    assert input_values["large_negative_integer"].new_value.integer_decimal == str(-(10**100 + 456))
    assert input_values["label"].new_value.string_value == "café"
    artifact_wire = input_values["artifact"].new_value.artifact_ref
    assert artifact_wire.artifact_id == str(ARTIFACT_ID)
    assert artifact_wire.name == "candidate"
    assert run_stub.calls[0][2] == {
        "metadata": (("authorization", "Bearer attempt-token"),),
        "timeout": 17,
    }


@pytest.mark.asyncio
async def test_launch_preserves_explicit_values_without_opaque_upload() -> None:
    run_stub = FakeRunStub()
    blob = BlobRef(blob_id=str(uuid4()), content_digest="a" * 64, size_bytes=123, codec="bytes")
    values = {
        "nested": [
            blob,
            InlineBytes(data=b"raw", media_type="application/octet-stream"),
            EncodedValue(codec="bytes", body=b"encoded", schema_uri="urn:test:v1"),
            EncodedValue(codec="bytes", body=blob),
        ]
    }

    def unexpected_upload(request):
        raise AssertionError("Explicit wire values must not be uploaded as opaque objects")

    async with httpx.AsyncClient(transport=httpx.MockTransport(unexpected_upload)) as data_client:
        await _transport(run_stub, data_client).launch_run(
            _LaunchRunRequest(
                lab_id=LAB_ID,
                workflow_key="workflows/evaluate.py:evaluate",
                source=PublishedCommitWorkflowSource(
                    repo_url="https://example.com/repo.git", commit_sha="a" * 40
                ),
                inputs=values,
                profile=RunProfileSelection.no_profile(),
                idempotency_key="explicit-values",
            )
        )

    # This verifies encoding; server admission separately authorizes references
    # and decides which explicit representations a launch may accept.
    assert [name for name, _, _ in run_stub.calls] == ["LaunchRun"]
    request = run_stub.calls[0][1]
    assert concrete_tree(request.inputs[0].value) == encode_value(values["nested"], path="nested")


@pytest.mark.parametrize(
    ("document", "unknown_field"),
    [
        ({"gate_polciy": {"gates": []}}, "gate_polciy"),
        (
            {
                "execution": {
                    "defaults": {
                        "placement": {
                            "priorty": 10,
                        }
                    }
                }
            },
            "priorty",
        ),
    ],
)
@pytest.mark.asyncio
async def test_launch_rejects_unknown_inline_profile_keys(
    document: dict[str, object],
    unknown_field: str,
) -> None:
    run_stub = FakeRunStub()
    async with httpx.AsyncClient() as data_client:
        transport = _transport(run_stub, data_client)
        with pytest.raises(TypeError, match=unknown_field):
            await transport.launch_run(
                _LaunchRunRequest(
                    lab_id=LAB_ID,
                    workflow_key="workflows/evaluate.py:evaluate",
                    source=AttachmentWorkflowSource(
                        source_id=f"attachment:{ATTACHMENT_ID}",
                        selection_version=1,
                    ),
                    inputs={},
                    profile=RunProfileSelection.inline(RunProfileSpec(document)),
                    idempotency_key="strict-profile",
                )
            )
    assert run_stub.calls == []


@pytest.mark.asyncio
async def test_launch_rejects_values_that_cannot_round_trip_through_exact_json() -> None:
    run_stub = FakeRunStub()
    async with httpx.AsyncClient() as data_client:
        transport = _transport(run_stub, data_client)
        with pytest.raises(ValueError, match="NaN"):
            await transport.launch_run(
                _LaunchRunRequest(
                    lab_id=LAB_ID,
                    workflow_key="workflows/evaluate.py:evaluate",
                    source=PublishedCommitWorkflowSource(
                        repo_url="https://example.com/repo.git",
                        commit_sha="a" * 40,
                    ),
                    inputs={"score": float("nan")},
                    profile=RunProfileSelection.default(),
                    idempotency_key="invalid",
                )
            )
        with pytest.raises(TypeError, match="non-string"):
            await transport.launch_run(
                _LaunchRunRequest(
                    lab_id=LAB_ID,
                    workflow_key="workflows/evaluate.py:evaluate",
                    source=PublishedCommitWorkflowSource(
                        repo_url="https://example.com/repo.git",
                        commit_sha="a" * 40,
                    ),
                    inputs={"nested": {1: "invalid"}},
                    profile=RunProfileSelection.default(),
                    idempotency_key="invalid-key",
                )
            )
    assert run_stub.calls == []


@pytest.mark.asyncio
async def test_attempt_scoped_launch_omits_client_asserted_lab_identity() -> None:
    run_stub = FakeRunStub()
    async with httpx.AsyncClient() as data_client:
        await _transport(run_stub, data_client).launch_run(
            _LaunchRunRequest(
                lab_id=None,
                workflow_key="workflows/evaluate.py:evaluate",
                source=PublishedCommitWorkflowSource(
                    repo_url="https://example.com/repo.git",
                    commit_sha="a" * 40,
                ),
                inputs={"candidate": 1},
                profile=RunProfileSelection.default(),
                idempotency_key="eval:attempt:1",
            )
        )

    assert not run_stub.calls[0][1].HasField("lab_id")


@pytest.mark.asyncio
async def test_snapshot_maps_durable_published_and_preparing_attachment_sources() -> None:
    run_stub = FakeRunStub()
    async with httpx.AsyncClient() as data_client:
        transport = _transport(run_stub, data_client)
        published = await transport.get_run(RUN_ID)
        attachment_source = run_pb.AttachmentRunLaunchSource(
            attachment_id=str(ATTACHMENT_ID),
            workspace_id=str(WORKSPACE_ID),
            authoring_context_id=str(AUTHORING_CONTEXT_ID),
            repo_id="https://example.com/repo",
            repo_url="https://example.com/repo.git",
            branch_name="feature",
            preparing=run_pb.PreparingAttachmentRevision(
                observed_head_sha="c" * 40,
                is_dirty=True,
            ),
        )
        run_stub.snapshot = _wire_snapshot(
            source=run_pb.RunLaunchSource(attachment=attachment_source),
            status=run_pb.RUN_STATUS_PREPARING,
            version=2,
        )
        preparing = await transport.get_run(RUN_ID)

    assert published.source.repo_url == "https://example.com/repo.git"
    assert published.source.branch_name is None
    assert published.source.commit_sha == "a" * 40
    assert published._launch_source == PublishedRunLaunchSource(
        repo_id="https://example.com/repo",
        repo_url="https://example.com/repo.git",
        requested_commit_sha="a" * 40,
        resolved_commit_sha="a" * 40,
    )
    assert preparing.source.repo_url == "https://example.com/repo.git"
    assert preparing.source.branch_name == "feature"
    assert preparing.source.commit_sha is None
    assert preparing._launch_source == AttachmentRunLaunchSource(
        attachment_id=ATTACHMENT_ID,
        workspace_id=WORKSPACE_ID,
        authoring_context_id=AUTHORING_CONTEXT_ID,
        repo_id="https://example.com/repo",
        repo_url="https://example.com/repo.git",
        branch_name="feature",
        revision=AttachmentPreparingRevision(
            observed_head_sha="c" * 40,
            is_dirty=True,
        ),
    )
    assert preparing.status is RunStatus.PREPARING
    assert preparing._resource_version == 2


@pytest.mark.asyncio
async def test_watch_enforces_initial_barrier_then_maps_updates_and_deletion() -> None:
    run_stub = FakeRunStub()
    run_stub.watch_messages = [
        run_pb.WatchRunsResponse(snapshot=_wire_snapshot(version=1)),
        run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
        run_pb.WatchRunsResponse(
            snapshot=_wire_snapshot(
                status=run_pb.RUN_STATUS_SUCCEEDED,
                version=2,
            )
        ),
        run_pb.WatchRunsResponse(run_deleted=run_pb.RunDeleted(run_id=str(RUN_ID))),
    ]
    async with httpx.AsyncClient() as data_client:
        stream = _transport(run_stub, data_client).watch_runs((RUN_ID,))
        updates = [await anext(stream) for _ in range(4)]
        await stream.aclose()

    assert isinstance(updates[0], RunWatchSnapshot)
    assert isinstance(updates[1], RunWatchSnapshotComplete)
    assert isinstance(updates[2], RunWatchSnapshot)
    assert updates[2].snapshot.status is RunStatus.SUCCEEDED
    assert updates[2].snapshot._resource_version == 2
    assert updates[3] == RunWatchDeleted(RUN_ID)
    assert run_stub.calls[0][2] == {"metadata": (("authorization", "Bearer attempt-token"),)}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code, details",
    [
        (grpc.StatusCode.DEADLINE_EXCEEDED, "watch expired"),
        (grpc.StatusCode.UNAVAILABLE, "connection lost"),
        (grpc.StatusCode.INTERNAL, "Received RST_STREAM with error code 2"),
        (grpc.StatusCode.INTERNAL, "transport reset with different diagnostic wording"),
        (grpc.StatusCode.UNKNOWN, "connection interrupted"),
        (
            grpc.StatusCode.INTERNAL,
            "Stream removed (RST_STREAM (Received RST_STREAM with error code 2))",
        ),
    ],
)
async def test_wait_and_result_reconnect_after_watch_interruption(
    code: grpc.StatusCode,
    details: str,
) -> None:
    run_stub = FakeRunStub()
    run_stub.watch_errors.append(grpc.aio.AioRpcError(code, details=details))
    run_stub.watch_messages = [
        run_pb.WatchRunsResponse(snapshot=_wire_snapshot(version=1)),
        run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
        run_pb.WatchRunsResponse(
            snapshot=_wire_snapshot(status=run_pb.RUN_STATUS_SUCCEEDED, version=2)
        ),
    ]
    async with httpx.AsyncClient() as data_client:
        manager = RunManager(
            transport=_transport(run_stub, data_client),
            lab_id=LAB_ID,
        )
        try:
            run = await manager.get(RUN_ID)
            terminal, outputs = await asyncio.gather(run.wait(timeout=1), run)
        finally:
            await manager._aclose()

    assert terminal.status is RunStatus.SUCCEEDED
    assert len(outputs) == 0
    assert [name for name, _, _ in run_stub.calls] == [
        "GetRun",
        "WatchRuns",
        "WatchRuns",
        "ListRunOutputs",
    ]


@pytest.mark.asyncio
async def test_partial_watch_reconciliation_cannot_renew_recovery(monkeypatch):
    from unittest.mock import AsyncMock

    stub = FakeRunStub()
    interruption = grpc.aio.AioRpcError(
        grpc.StatusCode.UNAVAILABLE, details="partial snapshot lost"
    )
    stub.watch_sequences = [
        [run_pb.WatchRunsResponse(snapshot=_wire_snapshot()), interruption] for _ in range(4)
    ]
    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    async with httpx.AsyncClient() as data:
        stream = _transport(stub, data).watch_runs((RUN_ID, uuid4()))
        assert isinstance(await anext(stream), RunWatchSnapshot)
        with pytest.raises(RunTransportError, match="partial snapshot lost"):
            await anext(stream)
        await stream.aclose()
    assert len(stub.calls) == 3


@pytest.mark.asyncio
async def test_watch_restores_authoritative_snapshots_after_each_interruption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_stub = FakeRunStub()
    reset = grpc.aio.AioRpcError(
        grpc.StatusCode.INTERNAL,
        details="Stream removed (RST_STREAM (Received RST_STREAM with error code 2))",
    )
    # Each authoritative response ends that interruption. A later disconnect
    # gets its own operation recovery; repeated failed reconnects share one budget.
    for version in [1] * 11 + [2]:
        run_stub.watch_sequences.append(
            [
                run_pb.WatchRunsResponse(snapshot=_wire_snapshot(version=version)),
                run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
                reset,
            ]
        )
    run_stub.watch_sequences.append(
        [
            run_pb.WatchRunsResponse(snapshot=_wire_snapshot(version=2)),
            run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
            run_pb.WatchRunsResponse(
                snapshot=_wire_snapshot(status=run_pb.RUN_STATUS_SUCCEEDED, version=3),
            ),
        ]
    )
    ceilings: list[float] = []

    def immediate_backoff(low: float, high: float) -> float:
        assert low == high / 2
        ceilings.append(high)
        return 0

    monkeypatch.setattr("athena._retry.random.uniform", immediate_backoff)
    async with httpx.AsyncClient() as data_client:
        manager = RunManager(transport=_transport(run_stub, data_client), lab_id=LAB_ID)
        try:
            run = await manager.get(RUN_ID)
            terminal = await run.wait(timeout=1)
        finally:
            await manager._aclose()
    assert terminal.status is RunStatus.SUCCEEDED
    assert terminal._resource_version == 3
    assert ceilings == [0.1] * 12
    assert [name for name, _, _ in run_stub.calls] == ["GetRun"] + ["WatchRuns"] * 13
    assert all(
        request.run_ids == [str(RUN_ID)]
        for name, request, _ in run_stub.calls
        if name == "WatchRuns"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [grpc.StatusCode.INTERNAL, grpc.StatusCode.DEADLINE_EXCEEDED])
async def test_explicit_nonretryable_service_failure_overrides_watch_recovery(
    code: grpc.StatusCode,
) -> None:
    run_stub = FakeRunStub()
    message = "Stream removed (RST_STREAM (Received RST_STREAM with error code 2))"
    run_stub.errors["WatchRuns"] = grpc.aio.AioRpcError(
        code,
        trailing_metadata=grpc.aio.Metadata(
            (
                "grpc-status-details-bin",
                _status_details("watch_rejected", message, grpc_code=code, retryable=False),
            )
        ),
        details=message,
    )
    async with httpx.AsyncClient() as data_client:
        manager = RunManager(transport=_transport(run_stub, data_client), lab_id=LAB_ID)
        try:
            run = await manager.get(RUN_ID)
            with pytest.raises(RunTransportError) as caught:
                await run.wait(timeout=1)
        finally:
            await manager._aclose()
    assert caught.value.error_code == "watch_rejected"
    assert not caught.value.retryable
    assert str(caught.value) == message
    assert [name for name, _, _ in run_stub.calls] == ["GetRun", "WatchRuns"]


@pytest.mark.asyncio
async def test_reset_classification_does_not_enable_unary_replay() -> None:
    run_stub = FakeRunStub()
    run_stub.errors["GetRun"] = grpc.aio.AioRpcError(
        grpc.StatusCode.INTERNAL,
        details="Stream removed (RST_STREAM (Received RST_STREAM with error code 2))",
    )
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(RunTransportError) as caught:
            await _transport(run_stub, data_client).get_run(RUN_ID)
    assert not caught.value.retryable
    assert [name for name, _, _ in run_stub.calls] == ["GetRun"]


@pytest.mark.asyncio
async def test_wait_timeout_ends_long_reconnect_backoff_without_killing_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_stub = FakeRunStub()
    run_stub.errors["WatchRuns"] = grpc.aio.AioRpcError(
        grpc.StatusCode.INTERNAL,
        details="Received RST_STREAM with error code 2",
    )
    monkeypatch.setattr("athena._retry.random.uniform", lambda _low, high: high)
    async with httpx.AsyncClient() as data_client:
        manager = RunManager(
            transport=_transport(run_stub, data_client),
            lab_id=LAB_ID,
        )
        try:
            run = await manager.get(RUN_ID)
            with pytest.raises(RunWaitTimeout):
                await run.wait(timeout=0.05)
            pump = manager._waiter._pump
            if pump is not None:
                await asyncio.wait_for(asyncio.shield(pump), timeout=1)
            assert manager._waiter._pump is None
        finally:
            await manager._aclose()
    assert [name for name, _, _ in run_stub.calls] == ["GetRun", "WatchRuns"]


@pytest.mark.asyncio
async def test_repeated_watch_deadlines_preserve_local_wait_timeout() -> None:
    run_stub = FakeRunStub()
    run_stub.errors["WatchRuns"] = grpc.aio.AioRpcError(
        grpc.StatusCode.DEADLINE_EXCEEDED,
        details="watch expired",
    )
    async with httpx.AsyncClient() as data_client:
        manager = RunManager(
            transport=_transport(run_stub, data_client, grace=2),
            lab_id=LAB_ID,
        )
        try:
            run = await manager.get(RUN_ID)
            async with asyncio.timeout(2):
                with pytest.raises(RunWaitTimeout):
                    await run.wait(timeout=0.2)
        finally:
            await manager._aclose()

    assert len([call for call in run_stub.calls if call[0] == "WatchRuns"]) == 1
    assert all(name in {"GetRun", "WatchRuns"} for name, _, _ in run_stub.calls)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code",
    [
        grpc.StatusCode.PERMISSION_DENIED,
        grpc.StatusCode.INVALID_ARGUMENT,
        grpc.StatusCode.UNAUTHENTICATED,
    ],
)
async def test_wait_does_not_reconnect_after_permanent_watch_failure(code: grpc.StatusCode) -> None:
    run_stub = FakeRunStub()
    run_stub.errors["WatchRuns"] = grpc.aio.AioRpcError(code, details="watch rejected")
    async with httpx.AsyncClient() as data_client:
        manager = RunManager(
            transport=_transport(run_stub, data_client),
            lab_id=LAB_ID,
        )
        try:
            run = await manager.get(RUN_ID)
            with pytest.raises(RunTransportError) as captured:
                await run.wait(timeout=1)
        finally:
            await manager._aclose()

    assert captured.value.transport_status == code.name.lower()
    assert not captured.value.retryable
    assert [name for name, _, _ in run_stub.calls] == ["GetRun", "WatchRuns"]


@pytest.mark.asyncio
async def test_wait_coordinator_retries_governed_capacity_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_stub = FakeRunStub()
    capacity = grpc.aio.AioRpcError(
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        trailing_metadata=grpc.aio.Metadata(
            (
                "grpc-status-details-bin",
                _status_details(
                    "watch_runs_capacity_exceeded",
                    "WatchRuns capacity is exhausted",
                    grpc_code=grpc.StatusCode.RESOURCE_EXHAUSTED,
                    kind=errors_pb.FAILURE_KIND_RESOURCE_EXHAUSTED,
                    retryable=True,
                ),
            )
        ),
        details="capacity",
    )
    run_stub.watch_errors.extend([capacity, capacity])
    run_stub.watch_messages = [
        run_pb.WatchRunsResponse(
            snapshot=_wire_snapshot(status=run_pb.RUN_STATUS_SUCCEEDED, version=2)
        ),
        run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
    ]
    delays: list[float] = []

    def record_delay(low: float, high: float) -> float:
        assert low == high / 2
        delays.append(high)
        return 0

    monkeypatch.setattr("athena._retry.random.uniform", record_delay)
    async with httpx.AsyncClient() as data_client:
        manager = RunManager(transport=_transport(run_stub, data_client), lab_id=LAB_ID)
        try:
            run = await manager.get(RUN_ID)
            assert (await run.wait(timeout=1)).status is RunStatus.SUCCEEDED
        finally:
            await manager._aclose()

    assert len([call for call in run_stub.calls if call[0] == "WatchRuns"]) == 3
    assert delays == [0.1, 0.2]
    assert all(
        call[1].run_ids == [str(RUN_ID)] for call in run_stub.calls if call[0] == "WatchRuns"
    )


@pytest.mark.asyncio
async def test_watch_does_not_retry_unrelated_resource_exhaustion() -> None:
    run_stub = FakeRunStub()
    run_stub.watch_errors.append(
        grpc.aio.AioRpcError(
            grpc.StatusCode.RESOURCE_EXHAUSTED,
            trailing_metadata=grpc.aio.Metadata(
                (
                    "grpc-status-details-bin",
                    _status_details(
                        "another_limit",
                        "Another limit was exceeded",
                        grpc_code=grpc.StatusCode.RESOURCE_EXHAUSTED,
                        kind=errors_pb.FAILURE_KIND_RESOURCE_EXHAUSTED,
                    ),
                )
            ),
            details="another limit",
        )
    )
    async with httpx.AsyncClient() as data_client:
        stream = _transport(run_stub, data_client).watch_runs((RUN_ID,))
        with pytest.raises(RunTransportError) as captured:
            await anext(stream)

    assert captured.value.transport_status == "resource_exhausted"
    assert captured.value.error_code == "another_limit"


@pytest.mark.asyncio
async def test_watch_rejects_incomplete_initial_snapshot_barrier() -> None:
    other_id = uuid4()
    run_stub = FakeRunStub()
    run_stub.watch_messages = [
        run_pb.WatchRunsResponse(snapshot=_wire_snapshot()),
        run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
    ]
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(RunProtocolError, match=str(other_id)):
            _ = [
                update
                async for update in _transport(
                    run_stub,
                    data_client,
                ).watch_runs((RUN_ID, other_id))
            ]


@pytest.mark.asyncio
async def test_result_hydrates_declared_codecs_checks_integrity_and_preserves_artifacts() -> None:
    payloads = {
        "/reward": json.dumps(0.875).encode(),
        "/raw": b"candidate-bytes",
        "/python": pickle.dumps({"tuple": (1, 2)}),
    }

    def data_response(request: httpx.Request) -> httpx.Response:
        assert request.headers["x-signed-token"] == "signed"
        return httpx.Response(200, content=payloads[request.url.path])

    run_stub = FakeRunStub()
    outputs: list[output_pb.NamedExecutionOutput] = []
    for name, path, codec in (
        ("reward", "/reward", "json"),
        ("raw", "/raw", "bytes"),
        ("python", "/python", "pickle"),
    ):
        payload = payloads[path]
        execution_output_id = uuid4()
        outputs.append(
            _named_output(
                name,
                value_pb.Value(
                    blob_ref=artifact_pb.BlobRef(
                        blob_id=f"sha256:{hashlib.sha256(payload).hexdigest()}",
                        codec=codec,
                        content_digest=hashlib.sha256(payload).hexdigest(),
                        size_bytes=len(payload),
                    )
                ),
                execution_output_id=execution_output_id,
            )
        )
        run_stub.capabilities[
            (str(execution_output_id), f"sha256:{hashlib.sha256(payload).hexdigest()}")
        ] = artifact_pb.TransferCapability(
            url=f"https://data.example{path}",
            headers=[artifact_pb.TransferHeader(name="x-signed-token", value="signed")],
            expires_at=_timestamp(TRANSFER_EXPIRES_AT),
        )
    outputs.append(
        _named_output(
            "model",
            value_pb.Value(
                artifact_ref=artifact_pb.ArtifactRef(
                    artifact_id=str(ARTIFACT_ID),
                    name="best",
                )
            ),
        )
    )
    run_stub.result = run_pb.RunOutputPage(outputs=output_pb.ExecutionOutputPage(outputs=outputs))

    async with httpx.AsyncClient(transport=httpx.MockTransport(data_response)) as data_client:
        result = await _transport(run_stub, data_client).get_run_result(RUN_ID)

    assert tuple(result) == ("reward", "raw", "python", "model")
    assert result["reward"] == 0.875
    assert result["raw"] == b"candidate-bytes"
    assert result["python"] == {"tuple": (1, 2)}
    assert result["model"] == ArtifactRef(
        artifact_id=ARTIFACT_ID,
        name="best",
    )


@pytest.mark.asyncio
async def test_output_ref_launches_another_run_without_downloading_data() -> None:
    run_stub = FakeRunStub()
    run_stub.snapshot = _wire_snapshot(status=run_pb.RUN_STATUS_SUCCEEDED)
    output_id = uuid4()
    run_stub.result = run_pb.RunOutputPage(
        outputs=output_pb.ExecutionOutputPage(
            outputs=[
                output_pb.NamedExecutionOutput(
                    name="dataset",
                    output=output_pb.ExecutionOutput(
                        execution_output_id=str(output_id),
                        run_id=str(RUN_ID),
                        node_id="__workflow__",
                        output_name="dataset",
                        resolution_origin=output_pb.OUTPUT_RESOLUTION_ORIGIN_RUN_PROJECTION,
                        value=value_pb.Value(
                            blob_ref=artifact_pb.BlobRef(
                                blob_id="sha256:" + "a" * 64,
                                content_digest="a" * 64,
                                size_bytes=1_000_000,
                                codec="bytes",
                            )
                        ),
                    ),
                )
            ]
        )
    )

    def unexpected_download(_request: httpx.Request) -> httpx.Response:
        pytest.fail("selecting an output reference must not download its bytes")

    async with httpx.AsyncClient(transport=httpx.MockTransport(unexpected_download)) as data_client:
        transport = _transport(run_stub, data_client)
        manager = RunManager(transport=transport, lab_id=LAB_ID)
        producer = await manager.get(RUN_ID)
        reference = producer.output("dataset")
        assert reference.run_id == RUN_ID
        assert reference.output_name == "dataset"
        assert not any(name == "ListRunOutputs" for name, _request, _kwargs in run_stub.calls)

        await transport.launch_run(
            _LaunchRunRequest(
                lab_id=LAB_ID,
                workflow_key="workflows/consume.py:consume",
                source=PublishedCommitWorkflowSource(
                    repo_url="https://example.com/repo.git",
                    commit_sha="a" * 40,
                ),
                inputs={"dataset": reference, "nested": {"sources": [reference]}},
                profile=RunProfileSelection.default(),
                idempotency_key="consume:1",
            )
        )
        with pytest.raises(RunTransportError, match="output not found"):
            await transport.get_run_output_id(RUN_ID, "missing")
        await manager._aclose()

    launch = next(request for name, request, _kwargs in run_stub.calls if name == "LaunchRun")
    assert launch.inputs[0].value.WhichOneof("source") == "execution_output_id"
    assert launch.inputs[0].value.execution_output_id == str(output_id)
    nested = launch.inputs[1].value.object.fields[0].value.list.items[0]
    assert nested.execution_output_id == str(output_id)
    assert not any(name == "AcquireOutputDownload" for name, _request, _kwargs in run_stub.calls)


@pytest.mark.asyncio
async def test_result_fails_closed_on_corrupt_download() -> None:
    expected = b"expected"
    run_stub = FakeRunStub()
    execution_output_id = uuid4()
    run_stub.result = run_pb.RunOutputPage(
        outputs=output_pb.ExecutionOutputPage(
            outputs=[
                _named_output(
                    "reward",
                    value_pb.Value(
                        blob_ref=artifact_pb.BlobRef(
                            blob_id=f"sha256:{hashlib.sha256(expected).hexdigest()}",
                            codec="json",
                            content_digest=hashlib.sha256(expected).hexdigest(),
                            size_bytes=len(expected),
                        )
                    ),
                    execution_output_id=execution_output_id,
                )
            ]
        )
    )
    run_stub.capabilities[
        (str(execution_output_id), f"sha256:{hashlib.sha256(expected).hexdigest()}")
    ] = artifact_pb.TransferCapability(
        url="https://data.example/reward",
        expires_at=_timestamp(TRANSFER_EXPIRES_AT),
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: httpx.Response(200, content=b"corrupt!"))
    ) as data_client:
        with pytest.raises(RunProtocolError, match="SHA-256"):
            await _transport(run_stub, data_client).get_run_result(RUN_ID)


@pytest.mark.asyncio
async def test_metric_and_controls_preserve_presence_and_optionals() -> None:
    run_stub = FakeRunStub()
    async with httpx.AsyncClient() as data_client:
        transport = _transport(run_stub, data_client)
        assert await transport.get_run_metric(RUN_ID, "reward") is None
        run_stub.metric = run_pb.RunMetric(value=0.0)
        assert await transport.get_run_metric(RUN_ID, "reward") == 0.0
        await transport.kill_run(RUN_ID, idempotency_key="kill:1")
        await transport.release_held_nodes(
            RUN_ID,
            node_ids=("review",),
            idempotency_key="release:1",
            expected_review_ids={"review": "hold-1"},
        )

    kill_request = next(call[1] for call in run_stub.calls if call[0] == "KillRun")
    assert kill_request.idempotency_key == "kill:1"
    release_request = next(call[1] for call in run_stub.calls if call[0] == "ReleaseHeldNodes")
    assert tuple(release_request.node_ids) == ("review",)
    assert release_request.idempotency_key == "release:1"


@pytest.mark.asyncio
async def test_grpc_errors_preserve_structured_details_and_retry_classification() -> None:
    run_stub = FakeRunStub()
    run_stub.errors["GetRun"] = grpc.aio.AioRpcError(
        grpc.StatusCode.UNAVAILABLE,
        trailing_metadata=grpc.aio.Metadata(
            (
                "grpc-status-details-bin",
                _status_details(
                    "invalid_source",
                    "source was rejected",
                    grpc_code=grpc.StatusCode.UNAVAILABLE,
                    kind=errors_pb.FAILURE_KIND_UNAVAILABLE,
                    retryable=True,
                    certainty=errors_pb.FAILURE_CERTAINTY_UNKNOWN,
                    field="source",
                    description="not published",
                ),
            )
        ),
        details="transport details",
    )
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(RunTransportError) as captured:
            await _transport(run_stub, data_client).get_run(RUN_ID)

    error = captured.value
    assert error.kind == "unavailable"
    assert error.retryable
    assert error.certainty == "unknown"
    assert error.transport_status == "unavailable"
    assert error.error_code == "invalid_source"
    assert str(error) == "source was rejected"
    assert [(item.field, item.description) for item in error.field_violations] == [
        ("source", "not published")
    ]


@pytest.mark.asyncio
async def test_launch_maps_idempotency_conflict_to_typed_error() -> None:
    run_stub = FakeRunStub()
    run_stub.errors["LaunchRun"] = grpc.aio.AioRpcError(
        grpc.StatusCode.ALREADY_EXISTS,
        trailing_metadata=grpc.aio.Metadata(
            (
                "grpc-status-details-bin",
                _status_details(
                    "idempotency_conflict",
                    "same key has different content",
                    grpc_code=grpc.StatusCode.ALREADY_EXISTS,
                    kind=errors_pb.FAILURE_KIND_CONFLICT,
                ),
            )
        ),
        details="conflict",
    )
    request = _LaunchRunRequest(
        lab_id=LAB_ID,
        workflow_key="workflows/evaluate.py:evaluate",
        source=PublishedCommitWorkflowSource(
            repo_url="https://example.com/repo.git",
            commit_sha="a" * 40,
        ),
        inputs={"candidate": 1},
        profile=RunProfileSelection.default(),
        idempotency_key="eval:1",
    )
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(RunIdempotencyConflict) as captured:
            await _transport(run_stub, data_client).launch_run(request)

    assert captured.value.transport_status == "already_exists"
    assert captured.value.error_code == "idempotency_conflict"
    assert captured.value.kind == "conflict"
    assert captured.value.certainty == "known"
    assert str(captured.value) == "same key has different content"


@pytest.mark.asyncio
async def test_launch_recovers_a_lost_response_with_the_exact_request() -> None:
    run_stub = FakeRunStub()
    run_stub.transient_errors["LaunchRun"] = [
        grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE,
            details="response lost after commit",
        )
    ]
    request = _LaunchRunRequest(
        lab_id=LAB_ID,
        workflow_key="workflows/evaluate.py:evaluate",
        source=PublishedCommitWorkflowSource(
            repo_url="https://example.com/repo.git",
            commit_sha="a" * 40,
        ),
        inputs={"candidate": 1},
        profile=RunProfileSelection.default(),
        idempotency_key="eval:lost-response",
    )
    async with httpx.AsyncClient() as data_client:
        snapshot = await _transport(run_stub, data_client).launch_run(request)

    calls = [call for call in run_stub.calls if call[0] == "LaunchRun"]
    assert snapshot.id == RUN_ID
    assert len(calls) == 2
    assert calls[0][1].SerializeToString(deterministic=True) == calls[1][1].SerializeToString(
        deterministic=True
    )
    assert calls[0][1].idempotency_key == "eval:lost-response"
    assert calls[1][2]["timeout"] < calls[0][2]["timeout"]


@pytest.mark.parametrize("timeout", [True, 0, -1, float("inf"), "5"])
def test_transport_rejects_ambiguous_rpc_deadlines(timeout: object) -> None:
    with pytest.raises(ValueError, match="finite positive number"):
        GrpcRunTransport(
            object(),  # type: ignore[arg-type]
            data_client=httpx.AsyncClient(),
            timeout_s=timeout,  # type: ignore[arg-type]
        )


@pytest.mark.asyncio
async def test_watch_rejects_invalid_identity_sets_before_opening_a_stream() -> None:
    run_stub = FakeRunStub()
    too_many = tuple(UUID(int=index + 1) for index in range(1_001))
    async with httpx.AsyncClient() as data_client:
        transport = _transport(run_stub, data_client)
        for run_ids, message in (
            ((), "at least one"),
            ((RUN_ID, RUN_ID), "must be unique"),
            (too_many, "at most 1000"),
        ):
            stream = transport.watch_runs(run_ids)
            with pytest.raises(ValueError, match=message):
                await anext(stream)
    assert run_stub.calls == []


@pytest.mark.parametrize(
    ("messages", "message"),
    [
        ([object()], "non-WatchRunsResponse"),
        (
            [
                run_pb.WatchRunsResponse(snapshot=_wire_snapshot()),
                run_pb.WatchRunsResponse(snapshot=_wire_snapshot()),
            ],
            "repeated initial snapshot",
        ),
        (
            [
                run_pb.WatchRunsResponse(run_deleted=run_pb.RunDeleted(run_id=str(RUN_ID))),
                run_pb.WatchRunsResponse(run_deleted=run_pb.RunDeleted(run_id=str(RUN_ID))),
            ],
            "repeated initial state",
        ),
        ([run_pb.WatchRunsResponse()], "empty update"),
        (
            [
                run_pb.WatchRunsResponse(snapshot=_wire_snapshot()),
                run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
                run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
            ],
            "more than once",
        ),
        (
            [
                run_pb.WatchRunsResponse(snapshot=_wire_snapshot()),
                run_pb.WatchRunsResponse(snapshot_complete=run_pb.SnapshotComplete()),
            ],
            "ended unexpectedly",
        ),
    ],
)
@pytest.mark.asyncio
async def test_watch_fails_closed_on_malformed_authoritative_streams(
    messages: list[object],
    message: str,
) -> None:
    run_stub = FakeRunStub()
    run_stub.watch_messages = messages  # type: ignore[assignment]
    async with httpx.AsyncClient() as data_client:
        stream = _transport(run_stub, data_client).watch_runs((RUN_ID,))
        with pytest.raises(RunProtocolError, match=message):
            async for _update in stream:
                pass


@pytest.mark.asyncio
async def test_watch_rejects_unrequested_run_identity() -> None:
    run_stub = FakeRunStub()
    run_stub.watch_messages = [run_pb.WatchRunsResponse(snapshot=_wire_snapshot(run_id=uuid4()))]
    async with httpx.AsyncClient() as data_client:
        stream = _transport(run_stub, data_client).watch_runs((RUN_ID,))
        with pytest.raises(RunProtocolError, match="unrequested Run"):
            await anext(stream)


@pytest.mark.parametrize(
    ("result", "message"),
    [
        (object(), "non-RunOutputPage"),
        (run_pb.RunOutputPage(), "empty result"),
        (
            run_pb.RunOutputPage(
                error=run_pb.TerminalRunError(
                    status=run_pb.RUN_STATUS_FAILED,
                    failure=_wire_failure("worker", "crashed"),
                )
            ),
            "terminal failed: worker: crashed",
        ),
        (
            run_pb.RunOutputPage(
                outputs=output_pb.ExecutionOutputPage(
                    outputs=[_named_output("", value_pb.Value(string_value="bad"))]
                )
            ),
            "empty or duplicate output name",
        ),
        (
            run_pb.RunOutputPage(
                outputs=output_pb.ExecutionOutputPage(
                    outputs=[
                        _named_output("same", value_pb.Value(string_value="one")),
                        _named_output("same", value_pb.Value(string_value="two")),
                    ]
                )
            ),
            "empty or duplicate output name",
        ),
    ],
)
@pytest.mark.asyncio
async def test_result_rejects_malformed_terminal_and_output_envelopes(
    result: object,
    message: str,
) -> None:
    run_stub = FakeRunStub()
    run_stub.result = result  # type: ignore[assignment]
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(RunProtocolError, match=message):
            await _transport(run_stub, data_client).get_run_result(RUN_ID)


@pytest.mark.parametrize(
    ("named", "message"),
    [
        (output_pb.NamedExecutionOutput(name="answer"), "omitted its occurrence"),
        (
            output_pb.NamedExecutionOutput(
                name="answer",
                output=output_pb.ExecutionOutput(
                    execution_output_id=str(uuid4()),
                    run_id=str(RUN_ID),
                    node_id="score",
                    output_name="answer",
                    resolution_origin=output_pb.OUTPUT_RESOLUTION_ORIGIN_EXECUTED,
                ),
            ),
            "omitted its value",
        ),
        (
            _named_output("answer", value_pb.Value(string_value="ok")),
            "unknown resolution origin",
        ),
        (
            output_pb.NamedExecutionOutput(
                name="answer",
                output=output_pb.ExecutionOutput(
                    execution_output_id=str(uuid4()),
                    run_id=str(RUN_ID),
                    node_id="score",
                    output_name="different",
                    resolution_origin=output_pb.OUTPUT_RESOLUTION_ORIGIN_EXECUTED,
                    value=value_pb.Value(string_value="ok"),
                ),
            ),
            "named itself 'different'",
        ),
    ],
)
@pytest.mark.asyncio
async def test_result_occurrence_identity_and_value_are_strict(
    named: output_pb.NamedExecutionOutput,
    message: str,
) -> None:
    if "unknown resolution" in message:
        named.output.resolution_origin = 999
    run_stub = FakeRunStub()
    run_stub.result = run_pb.RunOutputPage(outputs=output_pb.ExecutionOutputPage(outputs=[named]))
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(RunProtocolError, match=message):
            await _transport(run_stub, data_client).get_run_result(RUN_ID)


@pytest.mark.parametrize("metric", [object(), run_pb.RunMetric(value=float("nan"))])
@pytest.mark.asyncio
async def test_metric_rejects_wrong_messages_and_non_finite_values(metric: object) -> None:
    run_stub = FakeRunStub()
    run_stub.metric = metric  # type: ignore[assignment]
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(RunProtocolError):
            await _transport(run_stub, data_client).get_run_metric(RUN_ID, "loss")


def test_snapshot_and_launch_source_require_complete_canonical_state() -> None:
    malformed: list[tuple[object, str]] = [(object(), "non-RunSnapshot")]

    missing_source = _wire_snapshot()
    missing_source.ClearField("launch_source")
    malformed.append((missing_source, "omitted launch_source"))

    missing_time = _wire_snapshot()
    missing_time.ClearField("created_at")
    malformed.append((missing_time, "omitted created_at"))

    unknown_status = _wire_snapshot()
    unknown_status.status = 999
    malformed.append((unknown_status, "unknown RunStatus"))

    no_requested_ref = _wire_snapshot(
        source=run_pb.RunLaunchSource(
            published=run_pb.PublishedRunLaunchSource(
                repo_id="repo",
                repo_url="https://example.com/repo.git",
                resolved_commit_sha="a" * 40,
            )
        )
    )
    malformed.append((no_requested_ref, "omitted requested_ref"))

    no_attachment_revision = _wire_snapshot(
        source=run_pb.RunLaunchSource(
            attachment=run_pb.AttachmentRunLaunchSource(
                attachment_id=str(ATTACHMENT_ID),
                workspace_id=str(WORKSPACE_ID),
                authoring_context_id=str(AUTHORING_CONTEXT_ID),
                repo_id="repo",
                repo_url="https://example.com/repo.git",
                branch_name="main",
            )
        )
    )
    malformed.append((no_attachment_revision, "omitted revision"))

    submicrosecond = _wire_snapshot()
    submicrosecond.created_at.nanos = 1
    malformed.append((submicrosecond, "nanosecond precision"))

    for snapshot, message in malformed:
        with pytest.raises(RunProtocolError, match=message):
            _decode_snapshot(snapshot)


def test_snapshot_maps_branch_and_published_attachment_revisions() -> None:
    branch = _decode_snapshot(_wire_snapshot(source=_published_launch_source(branch=True)))
    assert branch._launch_source == PublishedRunLaunchSource(
        repo_id="https://example.com/repo",
        repo_url="https://example.com/repo.git",
        requested_branch_name="main",
        resolved_commit_sha="a" * 40,
    )

    attachment = run_pb.AttachmentRunLaunchSource(
        attachment_id=str(ATTACHMENT_ID),
        workspace_id=str(WORKSPACE_ID),
        authoring_context_id=str(AUTHORING_CONTEXT_ID),
        repo_id="repo",
        repo_url="https://example.com/repo.git",
        branch_name="main",
        published=run_pb.PublishedAttachmentRevision(commit_sha="b" * 40),
    )
    decoded = _decode_snapshot(_wire_snapshot(source=run_pb.RunLaunchSource(attachment=attachment)))
    assert decoded._launch_source.revision == AttachmentPublishedRevision(commit_sha="b" * 40)


def test_snapshot_preserves_every_terminal_failure_field() -> None:
    snapshot = _wire_snapshot(status=run_pb.RUN_STATUS_FAILED)
    snapshot.failure.CopyFrom(
        errors_pb.Failure(
            kind=errors_pb.FAILURE_KIND_UNAVAILABLE,
            code="evaluation_provider_unavailable",
            message="evaluation provider is unavailable",
            retryable=True,
            certainty=errors_pb.FAILURE_CERTAINTY_UNKNOWN,
        )
    )

    failure = _decode_snapshot(snapshot).failure
    assert failure is not None
    assert failure.kind == "unavailable"
    assert failure.code == "evaluation_provider_unavailable"
    assert failure.message == "evaluation provider is unavailable"
    assert failure.retryable
    assert failure.certainty == "unknown"


def _blob_value(payload: bytes, *, codec: str = "bytes") -> artifact_pb.BlobRef:
    return artifact_pb.BlobRef(
        blob_id=f"sha256:{hashlib.sha256(payload).hexdigest()}",
        codec=codec,
        content_digest=hashlib.sha256(payload).hexdigest(),
        size_bytes=len(payload),
    )


@pytest.mark.asyncio
async def test_structured_result_hydrates_each_blob_and_preserves_artifact_and_literal_objects() -> (
    None
):
    from athena._value_codec import encode_value

    raw = b"raw-leaf"
    encoded = pickle.dumps((1, 2))
    raw_ref = _blob_value(raw)
    encoded_ref = _blob_value(encoded, codec="pickle")
    value = encode_value(
        {
            "items": [ArtifactRef(artifact_id=ARTIFACT_ID), None, None],
            "literal": {"__artifact_ref__": True, "artifact_id": "ordinary string"},
            "empty": [],
        },
        path="nested",
    )
    items = value.object_value.fields[0].value.list_value.items
    items[1].CopyFrom(value_pb.Value(blob_ref=raw_ref))
    items[2].CopyFrom(
        value_pb.Value(
            encoded_value=value_pb.EncodedValue(
                codec="pickle",
                blob=encoded_ref,
            )
        )
    )
    output = _named_output("nested", value)
    stub = FakeRunStub()
    stub.result = run_pb.RunOutputPage(outputs=output_pb.ExecutionOutputPage(outputs=[output]))
    for reference, path in [(raw_ref, "/raw"), (encoded_ref, "/encoded")]:
        stub.capabilities[(output.output.execution_output_id, reference.blob_id)] = (
            artifact_pb.TransferCapability(
                url=f"https://data.example{path}",
                expires_at=_timestamp(TRANSFER_EXPIRES_AT),
            )
        )
    payloads = {"/raw": raw, "/encoded": encoded}
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, content=payloads[request.url.path])
        )
    ) as client:
        result = await _transport(stub, client).get_run_result(RUN_ID)
    assert result["nested"] == {
        "items": [ArtifactRef(artifact_id=ARTIFACT_ID), raw, (1, 2)],
        "literal": {"__artifact_ref__": True, "artifact_id": "ordinary string"},
        "empty": [],
    }
    downloads = [request for name, request, _ in stub.calls if name == "AcquireOutputDownload"]
    assert [(request.execution_output_id, request.blob_id) for request in downloads] == [
        (output.output.execution_output_id, raw_ref.blob_id),
        (output.output.execution_output_id, encoded_ref.blob_id),
    ]


@pytest.mark.parametrize(
    ("value", "capability", "message"),
    [
        (
            artifact_pb.BlobRef(
                blob_id="sha256:bad", codec="bytes", content_digest="NOT-A-DIGEST", size_bytes=2
            ),
            artifact_pb.TransferCapability(),
            "SHA-256 digest",
        ),
        (
            _blob_value(b"ok"),
            artifact_pb.TransferCapability(
                url="file:///tmp/output", expires_at=_timestamp(TRANSFER_EXPIRES_AT)
            ),
            "invalid URL",
        ),
        (
            _blob_value(b"ok"),
            artifact_pb.TransferCapability(url="https://data.example/output"),
            "omitted expires_at",
        ),
        (
            _blob_value(b"ok"),
            artifact_pb.TransferCapability(
                url="https://data.example/output",
                expires_at=_timestamp(TRANSFER_EXPIRES_AT),
                headers=[artifact_pb.TransferHeader(name="", value="bad")],
            ),
            "duplicate headers",
        ),
        (
            _blob_value(b"ok"),
            artifact_pb.TransferCapability(
                url="https://data.example/output",
                expires_at=_timestamp(TRANSFER_EXPIRES_AT),
                headers=[
                    artifact_pb.TransferHeader(name="x-token", value="one"),
                    artifact_pb.TransferHeader(name="x-token", value="two"),
                ],
            ),
            "duplicate headers",
        ),
    ],
)
@pytest.mark.asyncio
async def test_blob_download_rejects_unsafe_metadata_before_network_access(
    value: artifact_pb.BlobRef,
    capability: artifact_pb.TransferCapability,
    message: str,
) -> None:
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: pytest.fail("network must not be reached"))
    ) as data_client:
        with pytest.raises(RunProtocolError, match=message):
            stub = FakeRunStub()
            occurrence = _named_output("answer", value_pb.Value(blob_ref=value)).output
            stub.capabilities[
                (occurrence.execution_output_id, occurrence.value.blob_ref.blob_id)
            ] = capability
            await _transport(stub, data_client)._decode_output_value("answer", occurrence)


@pytest.mark.parametrize(
    ("response", "message", "retryable"),
    [
        (httpx.Response(429), "HTTP 429", True),
        (httpx.Response(404), "HTTP 404", False),
        (httpx.Response(200, content=b"x"), "size mismatch", None),
    ],
)
@pytest.mark.asyncio
async def test_blob_download_classifies_http_and_integrity_failures(
    response: httpx.Response,
    message: str,
    retryable: bool | None,
) -> None:
    payload = b"expected"
    capability = artifact_pb.TransferCapability(
        url="https://data.example/output",
        expires_at=_timestamp(TRANSFER_EXPIRES_AT),
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: response)
    ) as data_client:
        expected_error = RunTransportError if retryable is not None else RunProtocolError
        with pytest.raises(expected_error, match=message) as captured:
            stub = FakeRunStub()
            occurrence = _named_output(
                "answer", value_pb.Value(blob_ref=_blob_value(payload))
            ).output
            stub.capabilities[
                (occurrence.execution_output_id, occurrence.value.blob_ref.blob_id)
            ] = capability
            await _transport(stub, data_client)._decode_output_value("answer", occurrence)
    if retryable is not None:
        assert captured.value.retryable is retryable


@pytest.mark.asyncio
async def test_blob_download_maps_network_failure_to_retryable_transport_error() -> None:
    def fail(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("offline")

    capability = artifact_pb.TransferCapability(
        url="https://data.example/output",
        expires_at=_timestamp(TRANSFER_EXPIRES_AT),
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(fail)) as data_client:
        with pytest.raises(RunTransportError, match="Blob transfer transport failed") as captured:
            stub = FakeRunStub()
            occurrence = _named_output(
                "answer", value_pb.Value(blob_ref=_blob_value(b"expected"))
            ).output
            stub.capabilities[
                (occurrence.execution_output_id, occurrence.value.blob_ref.blob_id)
            ] = capability
            await _transport(stub, data_client)._decode_output_value("answer", occurrence)
    assert captured.value.retryable
    assert captured.value.transport_status == "data_download"


@pytest.mark.asyncio
async def test_run_launch_uses_shared_bulk_policy_and_one_budget_for_all_inputs() -> None:
    stub = FakeRunStub()
    uploaded = []

    def upload(request: httpx.Request) -> httpx.Response:
        assert request.method == "PUT"
        uploaded.append(request.content)
        return httpx.Response(200)

    first = "x" * (INLINE_BYTES // 2)
    second = ["y" * (INLINE_BYTES // 2)]
    artifact = ArtifactRef(artifact_id=ARTIFACT_ID)
    async with httpx.AsyncClient(transport=httpx.MockTransport(upload)) as data_client:
        await _transport(stub, data_client).launch_run(
            _LaunchRunRequest(
                lab_id=LAB_ID,
                workflow_key="workflows/evaluate.py:evaluate",
                source=PublishedCommitWorkflowSource(
                    repo_url="https://example.test/repo.git", commit_sha="a" * 40
                ),
                inputs={"first": first, "second": second, "artifact": artifact},
                profile=RunProfileSelection.no_profile(),
                idempotency_key="size-budget",
            )
        )
    assert len(uploaded) == 1
    assert json.loads(uploaded[0]) == second
    request = next(request for name, request, _ in stub.calls if name == "LaunchRun")
    fields = {field.name: field.value for field in request.inputs}
    assert fields["first"].new_value.string_value == first
    assert fields["second"].new_value.blob_ref.codec == "json"
    assert fields["artifact"].new_value.artifact_ref.artifact_id == str(ARTIFACT_ID)
    assert request.ByteSize() < MESSAGE_BYTES


@pytest.mark.asyncio
async def test_run_uploads_opaque_leaves_and_honors_explicit_codec() -> None:
    from athena.output_handle import OutputHandle

    class UploadStub(FakeRunStub):
        async def PrepareRunInputUpload(self, request, **kwargs):
            return await self._unary(
                "PrepareRunInputUpload",
                request,
                service_pb.PrepareRunInputUploadResponse(
                    upload_required=True, target=self.capability
                ),
                **kwargs,
            )

        async def CommitRunInputUpload(self, request, **kwargs):
            return await self._unary("CommitRunInputUpload", request, request.value, **kwargs)

    stub = UploadStub()
    uploaded = []

    def put(request):
        assert request.method == "PUT"
        uploaded.append(request.content)
        return httpx.Response(200)

    async with httpx.AsyncClient(transport=httpx.MockTransport(put)) as client:
        await _transport(stub, client).launch_run(
            _LaunchRunRequest(
                lab_id=LAB_ID,
                workflow_key="workflow.py:evaluate",
                source=PublishedCommitWorkflowSource(
                    repo_url="https://example.com/repo.git", commit_sha="a" * 40
                ),
                inputs={
                    "payload": {
                        "opaque": {1, 2},
                        "explicit": OutputHandle.from_data(b"abc", format="pickle"),
                        "count": 2,
                    }
                },
                profile=RunProfileSelection.default(),
                idempotency_key="upload-test",
            )
        )
    assert pickle.loads(uploaded[0]) == {1, 2}
    assert pickle.loads(uploaded[1]) == b"abc"
    launch = next(request for name, request, _ in stub.calls if name == "LaunchRun")
    fields = launch.inputs[0].value.object.fields
    assert fields[0].value.new_value.blob_ref.codec == "pickle"
    assert fields[1].value.new_value.blob_ref.codec == "pickle"
    assert fields[2].value.new_value.integer_decimal == "2"
    assert len({fields[i].value.new_value.blob_ref.blob_id for i in (0, 1)}) == 2


@pytest.mark.asyncio
async def test_await_run_output_ref_downloads_only_selected_output() -> None:
    stub = FakeRunStub()
    stub.snapshot = _wire_snapshot(status=run_pb.RUN_STATUS_SUCCEEDED)
    payload = b"selected"
    selected = _named_output("selected", value_pb.Value(blob_ref=_blob_value(payload)))
    other = _named_output("other", value_pb.Value(blob_ref=_blob_value(b"unrequested")))
    stub.result = run_pb.RunOutputPage(
        outputs=output_pb.ExecutionOutputPage(outputs=[selected, other])
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, content=payload))
    ) as client:
        manager = RunManager(transport=_transport(stub, client), lab_id=LAB_ID)
        run = await manager.get(RUN_ID)
        assert await run.output("selected") == payload
        await manager._aclose()
    assert not any(name == "ListRunOutputs" for name, _, _ in stub.calls)
    assert [request.name for name, request, _ in stub.calls if name == "GetRunOutput"] == [
        "selected"
    ]
    downloads = [request for name, request, _ in stub.calls if name == "AcquireOutputDownload"]
    assert [request.execution_output_id for request in downloads] == [
        selected.output.execution_output_id
    ]


@pytest.mark.asyncio
async def test_call_output_reference_can_launch_independent_run_without_hydration() -> None:
    from types import SimpleNamespace

    from athena.runtime import CallOutputRef, _RuntimeCallOutput

    output_id = uuid4()
    waited = []

    async def wait(name):
        waited.append(name)
        return _RuntimeCallOutput(output_id, value_pb.Value(blob_ref=_blob_value(b"opaque")))

    reference = CallOutputRef(SimpleNamespace(_wait_output=wait), "checkpoint")
    stub = FakeRunStub()

    def no_download(request):
        pytest.fail("Reference forwarding must not transfer payload bytes")

    async with httpx.AsyncClient(transport=httpx.MockTransport(no_download)) as client:
        await _transport(stub, client).launch_run(
            _LaunchRunRequest(
                lab_id=LAB_ID,
                workflow_key="workflow.py:evaluate",
                source=PublishedCommitWorkflowSource(
                    repo_url="https://example.com/repo.git", commit_sha="a" * 40
                ),
                inputs={"nested": [reference]},
                profile=RunProfileSelection.default(),
                idempotency_key="call-ref-test",
            )
        )
    launch = next(request for name, request, _ in stub.calls if name == "LaunchRun")
    assert launch.inputs[0].value.list.items[0].execution_output_id == str(output_id)
    assert waited == ["checkpoint"]


@pytest.mark.asyncio
async def test_run_result_reads_all_bounded_pages_in_order() -> None:
    stub = FakeRunStub()
    values = {f"part{i}": str(i) * (800 * 1024) for i in range(6)}
    outputs = [
        _named_output(name, value_pb.Value(string_value=value)) for name, value in values.items()
    ]
    stub.result_pages = {
        "": run_pb.RunOutputPage(
            outputs=output_pb.ExecutionOutputPage(outputs=outputs[:3], next_page_token="second")
        ),
        "second": run_pb.RunOutputPage(outputs=output_pb.ExecutionOutputPage(outputs=outputs[3:])),
    }
    assert all(page.ByteSize() < MESSAGE_BYTES for page in stub.result_pages.values())
    async with httpx.AsyncClient() as client:
        result = await _transport(stub, client).get_run_result(RUN_ID)
    assert dict(result) == values
    assert [request.page_token for name, request, _ in stub.calls if name == "ListRunOutputs"] == [
        "",
        "second",
    ]
    assert not any(name == "AcquireOutputDownload" for name, _, _ in stub.calls)


@pytest.mark.asyncio
async def test_run_result_rejects_repeated_page_cursor() -> None:
    stub = FakeRunStub()
    stub.result_pages = {
        "": run_pb.RunOutputPage(
            outputs=output_pb.ExecutionOutputPage(
                outputs=[_named_output("a", value_pb.Value(string_value="a"))],
                next_page_token="again",
            )
        ),
        "again": run_pb.RunOutputPage(
            outputs=output_pb.ExecutionOutputPage(
                outputs=[_named_output("b", value_pb.Value(string_value="b"))],
                next_page_token="again",
            )
        ),
    }
    async with httpx.AsyncClient() as client:
        with pytest.raises(RunProtocolError, match="pagination did not advance"):
            await _transport(stub, client).get_run_result(RUN_ID)


@pytest.mark.asyncio
async def test_paged_result_reads_and_downloads_under_the_public_output_anchor() -> None:
    root_id, page_id = str(uuid4()), str(uuid4())
    payload = b"[2,3]"
    blob = _blob_value(payload, codec="json")
    output = _named_output(
        "items",
        value_pb.Value(list_ref=value_pb.ListRef(execution_output_id=root_id, item_count=3)),
    )

    class PagedRunStub(FakeRunStub):
        async def ReadOutputListPage(self, request: Any, **kwargs: Any) -> Any:
            assert request.execution_output_id == output.output.execution_output_id
            assert list(request.value_path) == [root_id]
            if request.item_index == 0:
                page = value_pb.ListPage(
                    start_index=0,
                    item_count=1,
                    page_output_id=str(uuid4()),
                    value=encode_value([1], path="page"),
                )
            else:
                assert request.item_index == 1
                page = value_pb.ListPage(
                    start_index=1,
                    item_count=2,
                    page_output_id=page_id,
                    value=value_pb.Value(blob_ref=blob),
                )
            return await self._unary("ReadOutputListPage", request, page, **kwargs)

    stub = PagedRunStub()
    stub.result = run_pb.RunOutputPage(outputs=output_pb.ExecutionOutputPage(outputs=[output]))
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=payload))
    ) as client:
        result = await _transport(stub, client).get_run_result(RUN_ID)
    assert result["items"] == [1, 2, 3]
    page_reads = [request for name, request, _ in stub.calls if name == "ReadOutputListPage"]
    assert [request.item_index for request in page_reads] == [0, 1]
    downloads = [request for name, request, _ in stub.calls if name == "AcquireOutputDownload"]
    assert len(downloads) == 1
    assert downloads[0].execution_output_id == output.output.execution_output_id
    assert list(downloads[0].value_path) == [root_id, page_id]
    assert downloads[0].blob_id == blob.blob_id


@pytest.mark.asyncio
async def test_run_scoped_resource_read_uses_captured_grace_beyond_three_attempts(monkeypatch):
    from unittest.mock import AsyncMock

    stub = FakeRunStub()
    stub.transient_errors["GetRun"] = [grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE)] * 4
    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    async with httpx.AsyncClient() as data:
        result = await _transport(stub, data, grace=60).get_run(RUN_ID)
    assert result.id == RUN_ID
    assert len(stub.calls) == 5
    assert all(request is stub.calls[0][1] for _, request, _ in stub.calls)
    assert all(options["metadata"] == stub.calls[0][2]["metadata"] for _, _, options in stub.calls)


@pytest.mark.asyncio
async def test_run_scoped_watch_exhaustion_reaches_waiter_without_outer_retries():
    from athena._retry import WorkerRecoveryExhausted

    stub = FakeRunStub()
    stub.errors["WatchRuns"] = grpc.aio.AioRpcError(
        grpc.StatusCode.UNAVAILABLE, details="connection reset"
    )
    async with httpx.AsyncClient() as data:
        manager = RunManager(transport=_transport(stub, data, grace=0), lab_id=LAB_ID)
        try:
            run = await manager.get(RUN_ID)
            with pytest.raises(WorkerRecoveryExhausted) as raised:
                await run.wait()
            assert raised.value.failure.message == "connection reset"
            assert not raised.value.retryable
        finally:
            await manager._aclose()
    assert [name for name, _, _ in stub.calls] == ["GetRun", "WatchRuns"]


@pytest.mark.asyncio
async def test_run_scoped_input_upload_recovers_with_same_blob_and_bytes(monkeypatch):
    from unittest.mock import AsyncMock

    class RefreshingUploadStub(FakeRunStub):
        async def PrepareRunInputUpload(self, request, **kwargs):
            response = await super().PrepareRunInputUpload(request, **kwargs)
            response.target.url += f"?capability={len(self.calls)}"
            return response

    stub = RefreshingUploadStub()
    uploads = []

    def upload(request):
        uploads.append((str(request.url), request.content))
        return httpx.Response(503 if len(uploads) < 5 else 200)

    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    async with httpx.AsyncClient(transport=httpx.MockTransport(upload)) as data:
        await _transport(stub, data, grace=60).launch_run(
            _LaunchRunRequest(
                lab_id=LAB_ID,
                workflow_key="workflows/evaluate.py:evaluate",
                source=PublishedCommitWorkflowSource(
                    repo_url="https://example.test/repo.git", commit_sha="a" * 40
                ),
                inputs={"large": "a" * (INLINE_BYTES + 1)},
                profile=RunProfileSelection.no_profile(),
                idempotency_key="stable-launch",
            )
        )
    assert len(uploads) == 5
    assert len({url for url, _ in uploads}) == 5
    assert [payload for _, payload in uploads] == [uploads[0][1]] * 5
    assert [name for name, _, _ in stub.calls] == ["PrepareRunInputUpload"] * 5 + [
        "CommitRunInputUpload",
        "LaunchRun",
    ]
    assert all(request is stub.calls[0][1] for _, request, _ in stub.calls[:5])
    assert stub.calls[0][1].value == stub.calls[5][1].value
    assert stub.calls[-1][1].idempotency_key == "stable-launch"


@pytest.mark.asyncio
@pytest.mark.parametrize("grace", [None, 60])
async def test_input_publication_reconciles_a_commit_whose_response_was_lost(monkeypatch, grace):
    from unittest.mock import AsyncMock

    class AcceptedCommitStub(FakeRunStub):
        committed_id = None

        async def PrepareRunInputUpload(self, request, **kwargs):
            response = await super().PrepareRunInputUpload(request, **kwargs)
            response.upload_required = self.committed_id is None
            return response

        async def CommitRunInputUpload(self, request, **kwargs):
            response = await super().CommitRunInputUpload(request, **kwargs)
            if self.committed_id is None:
                self.committed_id = request.value.blob_id
                raise grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, details="response lost")
            assert request.value.blob_id == self.committed_id
            return response

    stub = AcceptedCommitStub()
    uploads = []

    def upload(request):
        uploads.append(request.content)
        return httpx.Response(200)

    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    async with httpx.AsyncClient(transport=httpx.MockTransport(upload)) as data:
        await _transport(stub, data, grace=grace).launch_run(
            _LaunchRunRequest(
                lab_id=LAB_ID,
                workflow_key="workflows/evaluate.py:evaluate",
                source=PublishedCommitWorkflowSource(
                    repo_url="https://example.test/repo.git", commit_sha="a" * 40
                ),
                inputs={"large": "a" * (INLINE_BYTES + 1)},
                profile=RunProfileSelection.no_profile(),
                idempotency_key="lost-commit-launch",
            )
        )
    assert len(uploads) == 1
    assert [name for name, _, _ in stub.calls] == [
        "PrepareRunInputUpload",
        "CommitRunInputUpload",
        "PrepareRunInputUpload",
        "CommitRunInputUpload",
        "LaunchRun",
    ]
    assert stub.calls[0][1] is stub.calls[2][1]
    assert stub.calls[1][1] is stub.calls[3][1]


@pytest.mark.asyncio
async def test_standalone_download_has_one_three_attempt_allowance(monkeypatch):
    from unittest.mock import AsyncMock

    stub = FakeRunStub()
    stub.errors["AcquireOutputDownload"] = grpc.aio.AioRpcError(
        grpc.StatusCode.UNAVAILABLE,
        details="storage unavailable",
    )
    occurrence = _named_output("answer", value_pb.Value(blob_ref=_blob_value(b"expected"))).output
    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    async with httpx.AsyncClient() as data:
        with pytest.raises(RunTransportError, match="storage unavailable"):
            await _transport(stub, data)._decode_output_value("answer", occurrence)
    assert [name for name, _, _ in stub.calls] == ["AcquireOutputDownload"] * 3
