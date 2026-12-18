from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import grpc
import pytest

from athena._failure import FailureError
from athena._proto.execution.v1 import output_pb2 as execution_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena._retry import WorkerRecoveryExhausted
from athena.block_worker_client import (
    WORKER_ADMISSION_TOKEN_ENV,
    WORKER_COMPUTE_ENDPOINT_BACKEND_ID_ENV,
    WORKER_COMPUTE_ENDPOINT_ID_ENV,
    WORKER_DISPATCH_ID_ENV,
    WORKER_ENDPOINT_ENV,
    WORKER_EXECUTION_ATTEMPT_ID_ENV,
    BlockWorkerClient,
    BlockWorkerClientError,
    BlockWorkerLaunch,
    connect_block_worker_from_environment,
)


class _Unary:
    def __init__(self, responses: list[Any]) -> None:
        self.responses = responses
        self.requests: list[Any] = []
        self.kwargs: list[dict[str, Any]] = []

    async def __call__(self, request: Any, **kwargs: Any) -> Any:
        self.requests.append(request)
        self.kwargs.append(kwargs)
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        if callable(response):
            return response(request)
        return response


class _BidiCall:
    def __init__(self, *, acknowledge_events: bool = False) -> None:
        self.requests: list[Any] = []
        self.closed = False
        self.acknowledge_events = acknowledge_events

    async def write(self, request: Any) -> None:
        self.requests.append(request)

    async def read(self) -> Any:
        assert self.acknowledge_events
        return block_pb.PublishEventsResponse(event_id=self.requests[-1].event_id)

    async def done_writing(self) -> None:
        self.closed = True

    def cancel(self) -> bool:
        self.closed = True
        return True


class _BidiFactory:
    def __init__(self, call: _BidiCall) -> None:
        self.call = call
        self.kwargs: list[dict[str, Any]] = []

    def __call__(self, request: Any | None = None, **kwargs: Any) -> _BidiCall:
        if request is not None:
            self.call.requests.append(request)
        self.kwargs.append(kwargs)
        return self.call


class _BidiSequence:
    def __init__(self, calls: list[_BidiCall]) -> None:
        self.calls = calls
        self.opened: list[_BidiCall] = []

    def __call__(self, request: Any | None = None, **_kwargs: Any) -> _BidiCall:
        assert request is None
        call = self.calls[len(self.opened)]
        self.opened.append(call)
        return call


class _Stub:
    def __init__(self, *, finish_retry: bool = False) -> None:
        self.OpenWorker = _Unary(
            [
                block_pb.OpenWorkerResponse(
                    worker_session_id="session-a",
                    protocol_revision=(block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18),
                    max_input_descriptors_per_page=2,
                    max_event_bytes=1024,
                    heartbeat_interval_ms=5000,
                )
            ]
        )
        self.ReadTaskInputs = _Unary(
            [
                block_pb.ReadTaskInputsResponse(
                    descriptors=[
                        block_pb.TaskInputDescriptor(
                            kind=block_pb.TASK_INPUT_KIND_INPUT,
                            name="first",
                        )
                    ],
                    next_page_token="next",
                ),
                block_pb.ReadTaskInputsResponse(
                    descriptors=[
                        block_pb.TaskInputDescriptor(
                            kind=block_pb.TASK_INPUT_KIND_SECRET,
                            name="TOKEN",
                        )
                    ]
                ),
            ]
        )
        finish_responses: list[Any]
        if finish_retry:
            finish_responses = [
                grpc.aio.AioRpcError(
                    grpc.StatusCode.UNAVAILABLE,
                    details="response lost after durable receipt",
                ),
                block_pb.FinishAttemptResponse(
                    disposition=(block_pb.FINISH_DISPOSITION_ALREADY_APPLIED)
                ),
                block_pb.FinishAttemptResponse(
                    disposition=(block_pb.FINISH_DISPOSITION_ALREADY_APPLIED)
                ),
            ]
        else:
            finish_responses = [
                block_pb.FinishAttemptResponse(disposition=block_pb.FINISH_DISPOSITION_APPLIED),
                block_pb.FinishAttemptResponse(
                    disposition=(block_pb.FINISH_DISPOSITION_ALREADY_APPLIED)
                ),
            ]
        self.FinishAttempt = _Unary(finish_responses)
        self._control_call = _BidiCall()
        self._event_call = _BidiCall(acknowledge_events=True)
        self.AssignmentControl = _BidiFactory(self._control_call)
        self.PublishEvents = _BidiFactory(self._event_call)


class _ControlChannel:
    def close(self) -> None:
        pass


class _Channel:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


def _remote_environment() -> dict[str, str]:
    return {
        WORKER_ENDPOINT_ENV: "https://worker.example.test:8443",
        "ATHENA_BLOCK_WORKER_ID": "worker-a",
        "ATHENA_BLOCK_WORKER_VERSION": "0.1.0",
        "ATHENA_BLOCK_WORKER_PROTOCOL_REVISION": str(
            block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18
        ),
        WORKER_ADMISSION_TOKEN_ENV: "dispatch-token",
        WORKER_DISPATCH_ID_ENV: "dispatch-a",
        WORKER_EXECUTION_ATTEMPT_ID_ENV: "11111111-1111-4111-8111-111111111111",
        WORKER_COMPUTE_ENDPOINT_ID_ENV: "22222222-2222-4222-8222-222222222222",
        WORKER_COMPUTE_ENDPOINT_BACKEND_ID_ENV: "33333333-3333-4333-8333-333333333333",
    }


def _client(
    environment: dict[str, str],
    stub: _Stub,
) -> tuple[BlockWorkerClient, _Channel]:
    channel = _Channel()
    client = BlockWorkerClient(
        BlockWorkerLaunch.from_environment(environment),
        channel=channel,  # type: ignore[arg-type]
        stub=stub,  # type: ignore[arg-type]
        control_channel=_ControlChannel(),  # type: ignore[arg-type]
        control_stub=stub,  # type: ignore[arg-type]
        mutable_environment=environment,
    )
    client._capture_task(
        block_pb.BlockTaskDescriptor(
            task_id="task-a",
            runner_reconnect_grace_seconds=60,
        )
    )
    return client, channel


def test_launch_contract_has_no_legacy_alias_and_requires_remote_fence() -> None:
    remote = BlockWorkerLaunch.from_environment(_remote_environment())
    assert remote.channel_target == "worker.example.test:8443"
    assert "dispatch-token" not in repr(remote)

    incomplete = _remote_environment()
    incomplete.pop(WORKER_DISPATCH_ID_ENV)
    with pytest.raises(
        BlockWorkerClientError,
        match=WORKER_DISPATCH_ID_ENV,
    ):
        BlockWorkerLaunch.from_environment(incomplete)

    legacy = _remote_environment()
    legacy.pop(WORKER_ENDPOINT_ENV)
    legacy["ATHENA_BLOCK_WORKER_SOCKET"] = "/tmp/worker.sock"
    with pytest.raises(BlockWorkerClientError, match=WORKER_ENDPOINT_ENV):
        BlockWorkerLaunch.from_environment(legacy)


def test_worker_channel_uses_tls(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []
    channel = _Channel()
    credentials = object()
    monkeypatch.setattr(grpc, "ssl_channel_credentials", lambda: credentials)
    monkeypatch.setattr(
        grpc.aio, "secure_channel", lambda target, creds: calls.append((target, creds)) or channel
    )
    monkeypatch.setattr(
        "athena.block_worker_client.block_grpc.BlockWorkerServiceStub", lambda channel: _Stub()
    )
    monkeypatch.setattr(grpc, "secure_channel", lambda target, creds: _ControlChannel())
    BlockWorkerClient(BlockWorkerLaunch.from_environment(_remote_environment()))
    assert calls == [("worker.example.test:8443", credentials)]


@pytest.mark.asyncio
async def test_https_removes_inherited_admission_and_repeats_exact_authority() -> None:
    environment = _remote_environment()
    stub = _Stub()
    launch = BlockWorkerLaunch.from_environment(environment)
    client, _ = _client(environment, stub)
    await client.open()
    metadata = launch.rpc_metadata()

    assert WORKER_ADMISSION_TOKEN_ENV not in environment
    assert stub.OpenWorker.kwargs[0]["metadata"] == launch.rpc_metadata()
    assert launch.rpc_metadata()[0] == (
        "x-athena-worker-admission",
        "dispatch-token",
    )
    assert metadata == (
        ("x-athena-worker-admission", "dispatch-token"),
        ("x-athena-dispatch-id", "dispatch-a"),
        (
            "x-athena-execution-attempt-id",
            "11111111-1111-4111-8111-111111111111",
        ),
        (
            "x-athena-compute-endpoint-id",
            "22222222-2222-4222-8222-222222222222",
        ),
        (
            "x-athena-compute-endpoint-backend-id",
            "33333333-3333-4333-8333-333333333333",
        ),
    )

    inputs = [
        descriptor
        async for descriptor in client.read_task_inputs(
            "task-a",
            page_size=1,
        )
    ]
    assert [item.name for item in inputs] == ["first", "TOKEN"]
    await client.open_assignment_control()
    heartbeats = stub._control_call.requests[0]
    assert next(heartbeats) == block_pb.AssignmentControlRequest(fence=client.fence)
    heartbeats.close()
    await client.publish_event(
        event_id="event-a",
        task_id="task-a",
        metric=block_pb.WorkerMetricEvent(
            name="loss",
            value=0.5,
            step=1.5,
        ),
    )

    assert all(kwargs["metadata"] == metadata for kwargs in stub.ReadTaskInputs.kwargs)
    assert stub.AssignmentControl.kwargs == [{"metadata": metadata}]
    assert stub.PublishEvents.kwargs == [{"metadata": metadata}]
    await client.close()


@pytest.mark.asyncio
async def test_open_worker_recovers_the_same_session_after_response_loss() -> None:
    response = block_pb.OpenWorkerResponse(
        worker_session_id="session-a",
        protocol_revision=block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18,
        max_input_descriptors_per_page=2,
        max_event_bytes=1024,
        heartbeat_interval_ms=5000,
    )
    stub = _Stub()
    stub.OpenWorker = _Unary(
        [
            grpc.aio.AioRpcError(
                grpc.StatusCode.UNAVAILABLE,
                details="response lost after worker admission",
            ),
            response,
        ]
    )
    client, _ = _client(_remote_environment(), stub)

    assert await client.open() == response

    requests = stub.OpenWorker.requests
    assert len(requests) == 2
    assert requests[0].SerializeToString(deterministic=True) == requests[1].SerializeToString(
        deterministic=True
    )
    assert stub.OpenWorker.kwargs[0]["metadata"] == stub.OpenWorker.kwargs[1]["metadata"]
    await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["completed", "failed", "cancelled"])
async def test_finish_retries_ambiguous_response_with_identical_request(outcome: str) -> None:
    stub = _Stub(finish_retry=True)
    client, _ = _client(_remote_environment(), stub)
    await client.open()
    from athena._failure import failure_value

    terminal = {
        "completed": block_pb.BlockCompletion(outputs=block_pb.BlockOutputs()),
        "failed": block_pb.BlockFailure(
            failure=failure_value(
                kind="internal",
                code="user_failure",
                message="original failure",
                retryable=False,
                certainty="known",
            ),
            traceback="original traceback",
        ),
        "cancelled": block_pb.BlockCancelled(reason="user requested cancellation"),
    }[outcome]

    assert (
        await client.finish_attempt(
            task_id="task-a",
            **{outcome: terminal},
        )
        == block_pb.FINISH_DISPOSITION_ALREADY_APPLIED
    )
    assert len(stub.FinishAttempt.requests) == 2
    assert stub.FinishAttempt.requests[0].SerializeToString(
        deterministic=True
    ) == stub.FinishAttempt.requests[1].SerializeToString(deterministic=True)
    assert (
        await client.finish_attempt(
            task_id="task-a",
            **{outcome: terminal},
        )
        == block_pb.FINISH_DISPOSITION_ALREADY_APPLIED
    )
    await client.close()


@pytest.mark.asyncio
async def test_artifact_prepare_replays_one_authoritative_upload_identity() -> None:
    stub = _Stub()
    stub.PrepareArtifactUpload = _Unary(
        [
            grpc.aio.AioRpcError(
                grpc.StatusCode.UNAVAILABLE,
                details="response lost after reservation",
            ),
            lambda request: block_pb.PrepareArtifactUploadResponse(
                artifact_upload_id=request.artifact_upload_id,
                upload_required=False,
            ),
        ]
    )
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    prepared = await client.prepare_artifact_upload(
        task_id="task-a",
        byte_length=3,
        sha256=b"x" * 32,
    )

    requests = stub.PrepareArtifactUpload.requests
    assert len(requests) == 2
    assert requests[0].artifact_upload_id == prepared.artifact_upload_id
    assert requests[1].artifact_upload_id == prepared.artifact_upload_id
    assert requests[0].SerializeToString(deterministic=True) == requests[1].SerializeToString(
        deterministic=True
    )
    assert (
        0
        < stub.PrepareArtifactUpload.kwargs[1]["timeout"]
        <= stub.PrepareArtifactUpload.kwargs[0]["timeout"]
    )
    await client.close()


@pytest.mark.asyncio
async def test_output_prepare_recovers_one_authoritative_identity_after_response_loss() -> None:
    response = block_pb.PrepareOutputResponse(
        output_upload_id="55555555-5555-4555-8555-555555555555",
        upload_required=False,
    )
    stub = _Stub()
    stub.PrepareOutput = _Unary(
        [
            grpc.aio.AioRpcError(
                grpc.StatusCode.UNAVAILABLE,
                details="response lost after output reservation",
            ),
            response,
        ]
    )
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    assert (
        await client.prepare_output(
            task_id="task-a",
            output_name="summary",
            kind=block_pb.OUTPUT_KIND_ARTIFACT,
            byte_length=3,
            sha256=b"x" * 32,
        )
        == response
    )

    requests = stub.PrepareOutput.requests
    assert len(requests) == 2
    assert requests[0].SerializeToString(deterministic=True) == requests[1].SerializeToString(
        deterministic=True
    )
    assert 0 < stub.PrepareOutput.kwargs[1]["timeout"] <= stub.PrepareOutput.kwargs[0]["timeout"]
    await client.close()


@pytest.mark.asyncio
async def test_wait_until_runnable_polls_explicit_waiting_state() -> None:
    stub = _Stub()
    stub.GetTaskReadiness = _Unary(
        [
            block_pb.GetTaskReadinessResponse(
                run_id="run-a", node_id="node-a", waiting={"poll_after_ms": 1}
            ),
            block_pb.GetTaskReadinessResponse(run_id="run-a", node_id="node-a", runnable={}),
        ]
    )
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    response = await client.wait_until_runnable(task_id="task-a")

    assert response.run_id == "run-a"
    assert len(stub.GetTaskReadiness.requests) == 2
    assert stub.GetTaskReadiness.requests[0].SerializeToString(
        deterministic=True
    ) == stub.GetTaskReadiness.requests[1].SerializeToString(deterministic=True)
    await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED])
async def test_external_artifact_registration_recovers_with_same_attempt_identity(
    monkeypatch: pytest.MonkeyPatch, status: grpc.StatusCode
) -> None:
    metadata = block_pb.ArtifactMetadata(
        artifact=artifact_pb.ArtifactRef(artifact_id="artifact-a"),
        tags=["checkpoint"],
        byte_delivery=block_pb.ARTIFACT_BYTE_DELIVERY_REFERENCE_ONLY,
    )
    stub = _Stub()
    stub.RegisterExternalArtifact = _Unary(
        [
            grpc.aio.AioRpcError(
                status,
                details="response lost after durable registration",
            ),
            metadata,
        ]
    )
    retry = AsyncMock()
    monkeypatch.setattr("athena._retry._sleep", retry)
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    try:
        artifact = await client.register_external_artifact(
            task_id="task-a",
            uri="s3://bucket/model",
            provider_connection_name="research-s3",
            registration=block_pb.ArtifactRegistration(name="model", tags=["checkpoint"]),
        )
        assert artifact == metadata
        requests = stub.RegisterExternalArtifact.requests
        assert len(requests) == 2
        assert requests[0].fence == client.fence
        assert requests[0].SerializeToString(deterministic=True) == requests[1].SerializeToString(
            deterministic=True
        )
        assert (
            stub.RegisterExternalArtifact.kwargs[0]["metadata"]
            == stub.RegisterExternalArtifact.kwargs[1]["metadata"]
        )
        retry.assert_awaited_once_with(1.0)
    finally:
        await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status", [grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.FAILED_PRECONDITION]
)
async def test_external_artifact_registration_does_not_replay_permanent_rejections(
    status: grpc.StatusCode,
) -> None:
    stub = _Stub()
    stub.RegisterExternalArtifact = _Unary([grpc.aio.AioRpcError(status, details="rejected")])
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    try:
        with pytest.raises(FailureError) as captured:
            await client.register_external_artifact(
                task_id="task-a",
                uri="s3://bucket/model",
                provider_connection_name="research-s3",
                registration=block_pb.ArtifactRegistration(name="model"),
            )
        assert not captured.value.retryable
        assert len(stub.RegisterExternalArtifact.requests) == 1
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_external_artifact_registration_respects_zero_reconnect_grace() -> None:
    stub = _Stub()
    stub.RegisterExternalArtifact = _Unary(
        [grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, details="connection reset")]
    )
    client, _ = _client(_remote_environment(), stub)
    client._capture_task(
        block_pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=0)
    )
    await client.open()

    try:
        with pytest.raises(WorkerRecoveryExhausted) as captured:
            await client.register_external_artifact(
                task_id="task-a",
                uri="s3://bucket/model",
                provider_connection_name="research-s3",
                registration=block_pb.ArtifactRegistration(name="model"),
            )

        assert not captured.value.retryable
        assert len(stub.RegisterExternalArtifact.requests) == 1
    finally:
        await client.close()


@pytest.mark.parametrize(
    ("endpoint", "message"),
    [
        ("unix://relative.sock", "must use https"),
        ("unix:///", "must use https"),
        ("unix:///tmp/worker.sock?query=1", "must use https"),
        ("https://user@worker.example", "https://host"),
        ("https://worker.example/path", "https://host"),
        ("https://worker.example:bad", "invalid HTTPS port"),
        ("http://worker.example", "must use https"),
    ],
)
def test_launch_rejects_endpoints_that_cannot_preserve_worker_authority(
    endpoint: str,
    message: str,
) -> None:
    environment = _remote_environment()
    environment[WORKER_ENDPOINT_ENV] = endpoint

    with pytest.raises(BlockWorkerClientError, match=message):
        BlockWorkerLaunch.from_environment(environment)


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        (
            "ATHENA_BLOCK_WORKER_PROTOCOL_REVISION",
            "1",
            f"expected {block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18}, received 1",
        ),
    ],
)
def test_launch_rejects_noncanonical_protocol_configuration(
    name: str,
    value: str,
    message: str,
) -> None:
    environment = _remote_environment()
    environment[name] = value

    with pytest.raises(BlockWorkerClientError, match=message):
        BlockWorkerLaunch.from_environment(environment)


def test_remote_launch_authority_is_independent_of_supervisor_generation() -> None:
    environment = _remote_environment()
    launch = BlockWorkerLaunch.from_environment(environment)
    assert all(name != "x-athena-connection-generation" for name, _ in launch.rpc_metadata())


def test_client_requires_injected_channel_and_stub_as_one_boundary() -> None:
    launch = BlockWorkerLaunch.from_environment(_remote_environment())

    with pytest.raises(ValueError, match="both be supplied or omitted"):
        BlockWorkerClient(launch, channel=_Channel())  # type: ignore[arg-type]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "message"),
    [
        (
            block_pb.OpenWorkerResponse(
                protocol_revision=block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18,
                max_input_descriptors_per_page=1,
                max_event_bytes=1,
                heartbeat_interval_ms=5000,
            ),
            "omitted worker_session_id",
        ),
        (
            block_pb.OpenWorkerResponse(
                worker_session_id="session",
                protocol_revision=block_pb.BLOCK_WORKER_PROTOCOL_REVISION_UNSPECIFIED,
                max_input_descriptors_per_page=1,
                max_event_bytes=1,
                heartbeat_interval_ms=5000,
            ),
            "different protocol revision",
        ),
        (
            block_pb.OpenWorkerResponse(
                worker_session_id="session",
                protocol_revision=block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18,
                max_input_descriptors_per_page=0,
                max_event_bytes=1,
                heartbeat_interval_ms=5000,
            ),
            "non-positive protocol limits",
        ),
    ],
)
async def test_open_rejects_incomplete_worker_negotiation(
    response: block_pb.OpenWorkerResponse,
    message: str,
) -> None:
    stub = _Stub()
    stub.OpenWorker = _Unary([response])
    client, _ = _client(_remote_environment(), stub)

    with pytest.raises(BlockWorkerClientError, match=message):
        await client.open()


@pytest.mark.asyncio
async def test_open_is_single_use_and_fence_is_a_defensive_copy() -> None:
    stub = _Stub()
    client, _ = _client(_remote_environment(), stub)
    await client.open()
    fence = client.fence
    fence.worker_session_id = "mutated"

    assert client.fence.worker_session_id == "session-a"
    with pytest.raises(BlockWorkerClientError, match="already completed"):
        await client.open()
    await client.close()


@pytest.mark.asyncio
async def test_worker_data_plane_projects_every_typed_rpc() -> None:
    stub = _Stub()
    sha256 = b"x" * 32
    stub.AcquireInputDownload = _Unary([artifact_pb.TransferCapability(url="https://input")])
    list_page = value_pb2.ListPage(
        start_index=64,
        item_count=1,
        page_output_id="page",
        value=value_pb2.Value(
            list_value=value_pb2.ListValue(items=[value_pb2.Value(integer_decimal="64")])
        ),
    )
    stub.ReadInputListPage = _Unary([list_page])
    stub.GetTaskReadiness = _Unary([block_pb.GetTaskReadinessResponse(runnable={})])
    stub.PrepareOutput = _Unary(
        [
            block_pb.PrepareOutputResponse(
                output_upload_id="output-upload",
                upload_required=True,
                local=block_pb.LocalOutputTarget(path="/tmp/output"),
            )
        ]
    )
    stub.CommitOutput = _Unary(
        [
            block_pb.CommitOutputResponse(
                output_name="result",
                value=value_pb2.Value(string_value="done"),
            )
        ]
    )
    stub.PrepareArtifactUpload = _Unary(
        [
            lambda request: block_pb.PrepareArtifactUploadResponse(
                artifact_upload_id=request.artifact_upload_id,
                upload_required=False,
            )
        ]
    )
    metadata = block_pb.ArtifactMetadata(artifact=artifact_pb.ArtifactRef(artifact_id="artifact-a"))
    stub.CommitArtifactUpload = _Unary([metadata])
    stub.RegisterExternalArtifact = _Unary([metadata])
    stub.GetArtifact = _Unary([metadata])
    stub.AcquireArtifactDownload = _Unary([artifact_pb.TransferCapability(url="https://artifact")])
    committed_input = execution_pb.RuntimeInput(
        new_value=value_pb2.Value(string_value="cached"),
    )
    stub.PrepareRuntimeCallInputUpload = _Unary(
        [
            block_pb.PrepareRuntimeCallInputUploadResponse(
                input_upload_id="input-upload",
                upload_required=False,
                committed_input=committed_input,
            )
        ]
    )
    stub.CommitRuntimeCallInputUpload = _Unary([committed_input])
    snapshot = block_pb.RuntimeCallSnapshot(
        runtime_call_id="call-a",
        call_key="child",
        state=block_pb.RUNTIME_CALL_STATE_RUNNING,
        version=1,
    )
    stub.CreateRuntimeCall = _Unary([snapshot])
    stub.GetRuntimeCall = _Unary([snapshot])
    stub.ConsumeRuntimeCall = _Unary([snapshot])
    stub.CancelRuntimeCall = _Unary([snapshot])
    output = execution_pb.NamedExecutionOutput(
        name="value",
        output=execution_pb.ExecutionOutput(
            output_name="value", value=value_pb2.Value(integer_decimal="42")
        ),
    )
    stub.GetRuntimeCallOutput = _Unary([output])
    page = execution_pb.ExecutionOutputPage(outputs=[output])
    stub.ListRuntimeCallOutputs = _Unary([page])
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    assert (
        await client.acquire_input_download(
            task_id="task-a", blob_id="blob", value_path=("root", "page")
        )
    ).url == "https://input"
    assert (
        await client.read_input_list_page(task_id="task-a", value_path=("root",), item_index=64)
        == list_page
    )
    assert stub.ReadInputListPage.requests[0] == block_pb.ReadInputListPageRequest(
        fence=client.fence, task_id="task-a", value_path=["root"], item_index=64
    )
    assert list(stub.AcquireInputDownload.requests[0].value_path) == ["root", "page"]
    await client.wait_until_runnable(task_id="task-a")
    prepared = await client.prepare_output(
        task_id="task-a",
        output_name="result",
        kind=block_pb.OUTPUT_KIND_VALUE,
        byte_length=10,
        sha256=sha256,
        media_type="application/json",
        codec="json",
        source_artifact_id="source-a",
    )
    assert prepared.local.path == "/tmp/output"
    committed = await client.commit_output(
        task_id="task-a",
        output_upload_id="output-upload",
        byte_length=10,
        sha256=sha256,
    )
    assert committed.value.string_value == "done"
    prepared_artifact = await client.prepare_artifact_upload(
        task_id="task-a",
        byte_length=10,
        sha256=sha256,
        media_type="application/octet-stream",
    )
    assert (
        prepared_artifact.artifact_upload_id
        == stub.PrepareArtifactUpload.requests[0].artifact_upload_id
    )
    registration = block_pb.ArtifactRegistration(name="weights")
    assert (
        await client.commit_artifact_upload(
            task_id="task-a",
            artifact_upload_id=prepared_artifact.artifact_upload_id,
            registration=registration,
        )
    ).artifact.artifact_id == "artifact-a"
    assert (
        await client.register_external_artifact(
            task_id="task-a",
            uri="s3://bucket/model",
            provider_connection_name="research-s3",
            registration=registration,
        )
    ).artifact.artifact_id == "artifact-a"
    assert (
        await client.get_artifact(task_id="task-a", artifact_id="artifact-a")
    ).artifact.artifact_id == "artifact-a"
    assert (
        await client.acquire_artifact_download(task_id="task-a", artifact_id="artifact-a")
    ).url == "https://artifact"
    prepared_input = await client.prepare_runtime_call_input_upload(
        task_id="task-a",
        call_key="child",
        input_name="dataset",
        byte_length=10,
        sha256=sha256,
        media_type="application/json",
        codec="json",
    )
    assert prepared_input.committed_input == committed_input
    assert (
        await client.commit_runtime_call_input_upload(
            task_id="task-a",
            call_key="child",
            input_name="dataset",
            input_upload_id="input-upload",
        )
    ) == committed_input
    source = workflow_pb.CallSource(block_key="blocks.py:child")
    for result in (
        await client.create_runtime_call(
            task_id="task-a",
            call_key="child",
            source=source,
            code_selector=None,
            inputs=[execution_pb.NamedRuntimeInput(name="dataset", value=committed_input)],
        ),
        await client.get_runtime_call(task_id="task-a", call_key="child"),
        await client.consume_runtime_call(task_id="task-a", call_key="child"),
        await client.cancel_runtime_call(task_id="task-a", call_key="child"),
    ):
        assert result.runtime_call_id == "call-a"

    assert (
        await client.get_runtime_call_output(task_id="task-a", call_key="child", name="value")
        == output
    )
    assert (
        await client.list_runtime_call_outputs(
            task_id="task-a", call_key="child", page_token="cursor"
        )
        == page
    )
    assert stub.GetRuntimeCallOutput.requests[0].name == "value"
    assert stub.ListRuntimeCallOutputs.requests[0].page_token == "cursor"
    assert stub.GetRuntimeCallOutput.requests[0].fence == client.fence

    assert stub.PrepareOutput.requests[0].source_artifact_id == "source-a"
    assert stub.CreateRuntimeCall.requests[0].source.block_key == "blocks.py:child"
    await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "response", "message"),
    [
        (
            "prepare_output",
            block_pb.PrepareOutputResponse(output_upload_id="upload", upload_required=True),
            "requires a target",
        ),
        (
            "prepare_output",
            block_pb.PrepareOutputResponse(
                output_upload_id="upload",
                upload_required=False,
                local=block_pb.LocalOutputTarget(path="/tmp/out"),
            ),
            "target when upload is not required",
        ),
        (
            "prepare_artifact_upload",
            block_pb.PrepareArtifactUploadResponse(
                artifact_upload_id="upload",
                upload_required=True,
            ),
            "requires a target",
        ),
        (
            "prepare_runtime_call_input_upload",
            block_pb.PrepareRuntimeCallInputUploadResponse(
                input_upload_id="upload",
                upload_required=False,
            ),
            "without committed input",
        ),
    ],
)
async def test_upload_preparation_rejects_incoherent_server_state(
    method: str,
    response: Any,
    message: str,
) -> None:
    stub = _Stub()
    setattr(
        stub,
        {
            "prepare_output": "PrepareOutput",
            "prepare_artifact_upload": "PrepareArtifactUpload",
            "prepare_runtime_call_input_upload": "PrepareRuntimeCallInputUpload",
        }[method],
        _Unary([response]),
    )
    client, _ = _client(_remote_environment(), stub)
    await client.open()
    kwargs: dict[str, Any] = {"task_id": "task-a", "byte_length": 0, "sha256": b"x" * 32}
    if method == "prepare_output":
        kwargs.update(output_name="result", kind=block_pb.OUTPUT_KIND_VALUE)
    elif method == "prepare_runtime_call_input_upload":
        kwargs.update(call_key="child", input_name="dataset")

    with pytest.raises(BlockWorkerClientError, match=message):
        await getattr(client, method)(**kwargs)
    await client.close()


@pytest.mark.asyncio
async def test_control_closure_and_event_streams_fail_closed_on_protocol_drift() -> None:
    stub = _Stub()
    client, _ = _client(_remote_environment(), stub)
    await client.open()
    control = await client.open_assignment_control()
    await control.close()
    await control.close()

    assert stub._control_call.closed
    with pytest.raises(BlockWorkerClientError, match="already open"):
        await client.open_assignment_control()

    stub._event_call.read = AsyncMock(
        return_value=block_pb.PublishEventsResponse(event_id="different")
    )
    with pytest.raises(BlockWorkerClientError, match="different event"):
        await client.publish_event(
            event_id="event-a",
            task_id="task-a",
            progress=block_pb.WorkerProgressEvent(name="download", completed=1, total=2),
        )
    await client.close()


@pytest.mark.asyncio
async def test_rejected_event_raises_without_an_unconfirmed_delivery_diagnostic() -> None:
    stub = _Stub()
    rejected = _BidiCall(acknowledge_events=True)
    rejected.read = AsyncMock(
        side_effect=grpc.aio.AioRpcError(  # type: ignore[method-assign]
            grpc.StatusCode.INVALID_ARGUMENT,
            details="metric value must be finite",
        )
    )
    accepted = _BidiCall(acknowledge_events=True)
    streams = _BidiSequence([rejected, accepted])
    stub.PublishEvents = streams  # type: ignore[assignment]
    client, _ = _client(_remote_environment(), stub)
    await client.open()
    try:
        with pytest.raises(FailureError) as caught:
            await client.publish_event(
                event_id="event-invalid",
                task_id="task-a",
                metric=block_pb.WorkerMetricEvent(name="loss", value=float("nan")),
            )
        assert caught.value.kind == "invalid_argument"
        await client.publish_event(
            event_id="event-valid",
            task_id="task-a",
            metric=block_pb.WorkerMetricEvent(name="loss", value=0.5),
        )
        await client.finish_attempt(
            task_id="task-a",
            completed=block_pb.BlockCompletion(outputs=block_pb.BlockOutputs()),
        )
        assert streams.opened == [rejected, accepted]
        assert not stub.FinishAttempt.requests[0].HasField("event_delivery_diagnostic")
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_event_write_failure_reopens_stream_and_preserves_event_id() -> None:
    stub = _Stub()
    broken = _BidiCall(acknowledge_events=True)
    broken.write = AsyncMock(side_effect=grpc.aio.UsageError("stream closed"))  # type: ignore[method-assign]
    recovered = _BidiCall(acknowledge_events=True)
    streams = _BidiSequence([broken, recovered])
    stub.PublishEvents = streams  # type: ignore[assignment]
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    await client.publish_event(
        event_id="event-a",
        task_id="task-a",
        metric=block_pb.WorkerMetricEvent(name="loss", value=0.5),
    )
    await client.publish_event(
        event_id="event-b",
        task_id="task-a",
        progress=block_pb.WorkerProgressEvent(name="progress", completed=1, total=2),
    )

    assert broken.closed
    assert broken.write.await_args.args[0].event_id == "event-a"
    assert [request.event_id for request in recovered.requests] == ["event-a", "event-b"]
    assert streams.opened == [broken, recovered]
    await client.close()


@pytest.mark.asyncio
async def test_lost_event_ack_replays_same_id_after_server_stream_cleanup_race() -> None:
    stub = _Stub()
    lost_ack = _BidiCall(acknowledge_events=True)
    lost_ack.read = AsyncMock(  # type: ignore[method-assign]
        side_effect=grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE,
            details="ack lost after durable receipt",
        )
    )
    still_closing = _BidiCall(acknowledge_events=True)
    still_closing.read = AsyncMock(  # type: ignore[method-assign]
        side_effect=grpc.aio.AioRpcError(
            grpc.StatusCode.ALREADY_EXISTS,
            details="worker session already has an event stream",
        )
    )
    recovered = _BidiCall(acknowledge_events=True)
    streams = _BidiSequence([lost_ack, still_closing, recovered])
    stub.PublishEvents = streams  # type: ignore[assignment]
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    await client.publish_event(
        event_id="event-a",
        task_id="task-a",
        metric=block_pb.WorkerMetricEvent(name="loss", value=0.5),
    )

    assert lost_ack.closed and still_closing.closed
    assert [call.requests[0].event_id for call in streams.opened] == [
        "event-a",
        "event-a",
        "event-a",
    ]
    await client.finish_attempt(
        task_id="task-a",
        completed=block_pb.BlockCompletion(outputs=block_pb.BlockOutputs()),
    )
    assert not stub.FinishAttempt.requests[0].HasField("event_delivery_diagnostic")
    await client.close()


@pytest.mark.asyncio
async def test_closed_event_stream_reopens_before_next_event() -> None:
    stub = _Stub()
    ended = _BidiCall(acknowledge_events=True)
    ended.read = AsyncMock(return_value=grpc.aio.EOF)  # type: ignore[method-assign]
    recovered = _BidiCall(acknowledge_events=True)
    streams = _BidiSequence([ended, recovered])
    stub.PublishEvents = streams  # type: ignore[assignment]
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    await client.publish_event(
        event_id="event-a",
        task_id="task-a",
        metric=block_pb.WorkerMetricEvent(name="loss", value=0.5),
    )

    assert ended.closed
    assert [call.requests[0].event_id for call in streams.opened] == [
        "event-a",
        "event-a",
    ]
    await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["completed", "failed", "cancelled"])
async def test_exhausted_event_retries_leave_next_event_a_fresh_stream(
    monkeypatch: pytest.MonkeyPatch,
    outcome: str,
) -> None:
    stub = _Stub()
    failed = [_BidiCall(acknowledge_events=True)]
    for call in failed:
        call.write = AsyncMock(  # type: ignore[method-assign]
            side_effect=grpc.aio.AioRpcError(
                grpc.StatusCode.UNAVAILABLE,
                details="h2 protocol error",
            )
        )
    recovered = _BidiCall(acknowledge_events=True)
    streams = _BidiSequence([*failed, recovered])
    stub.PublishEvents = streams  # type: ignore[assignment]
    client, _ = _client(_remote_environment(), stub)
    await client.open()

    client._capture_task(
        block_pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=0)
    )
    with pytest.raises(FailureError):
        await client.publish_event(
            event_id="event-a",
            task_id="task-a",
            metric=block_pb.WorkerMetricEvent(name="loss", value=0.5),
        )
    await client.publish_event(
        event_id="event-b",
        task_id="task-a",
        progress=block_pb.WorkerProgressEvent(name="progress", completed=1, total=2),
    )

    assert all(call.closed for call in failed)
    assert [call.write.await_args.args[0].event_id for call in failed] == ["event-a"]
    assert [request.event_id for request in recovered.requests] == ["event-b"]
    await client.finish_attempt(
        task_id="task-a",
        completed=block_pb.BlockCompletion(outputs=block_pb.BlockOutputs())
        if outcome == "completed"
        else None,
        failed=block_pb.BlockFailure() if outcome == "failed" else None,
        cancelled=block_pb.BlockCancelled(reason="cancelled") if outcome == "cancelled" else None,
    )
    assert stub.FinishAttempt.requests[0].WhichOneof("outcome") == outcome
    diagnostic = stub.FinishAttempt.requests[0].event_delivery_diagnostic
    assert diagnostic.unconfirmed_count == 1
    assert diagnostic.first_event_id == diagnostic.last_event_id == "event-a"
    assert diagnostic.last_error.startswith("rpc_unavailable:")
    assert "h2 protocol error" in diagnostic.last_error
    await client.close()


@pytest.mark.asyncio
async def test_connect_closes_channel_when_admission_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = AsyncMock()
    client.open.side_effect = RuntimeError("admission rejected")
    monkeypatch.setattr(BlockWorkerClient, "from_environment", lambda environment: client)

    with pytest.raises(RuntimeError, match="admission rejected"):
        await connect_block_worker_from_environment({})

    client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_completion_size_checks_full_envelope_before_sending() -> None:
    from athena._proto.value.v1 import value_pb2
    from athena._structured_values import MESSAGE_BYTES, ValueSizeError

    stub = _Stub()
    client, _ = _client(_remote_environment(), stub)
    await client.open()
    completion = block_pb.BlockCompletion(
        outputs=block_pb.BlockOutputs(
            outputs=[
                block_pb.NamedBlockOutput(
                    name="result", value=value_pb2.Value(string_value="x" * (MESSAGE_BYTES - 1024))
                ),
            ]
        )
    )
    assert completion.ByteSize() < MESSAGE_BYTES
    with pytest.raises(ValueSizeError, match="including the envelope"):
        await client.finish_attempt(task_id="t" * 2048, completed=completion)
    assert stub.FinishAttempt.requests == []
    await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("structured", [False, True])
async def test_exhausted_rpc_preserves_canonical_failure_and_local_retry_count(structured):
    from google.protobuf.any_pb2 import Any as ProtoAny
    from google.rpc.status_pb2 import Status

    from athena._proto.common.v1 import errors_pb2 as errors_pb

    failure = errors_pb.Failure(
        kind=errors_pb.FAILURE_KIND_UNAVAILABLE,
        code="storage_unavailable",
        message="Input storage unavailable",
        retryable=True,
        certainty=errors_pb.FAILURE_CERTAINTY_UNKNOWN,
    )
    metadata = grpc.aio.Metadata()
    if structured:
        detail = ProtoAny()
        detail.Pack(failure)
        status = Status(
            code=grpc.StatusCode.UNAVAILABLE.value[0], message=failure.message, details=[detail]
        )
        metadata = grpc.aio.Metadata(("grpc-status-details-bin", status.SerializeToString()))
    error = grpc.aio.AioRpcError(
        grpc.StatusCode.UNAVAILABLE, details=failure.message, trailing_metadata=metadata
    )
    stub = _Stub()
    stub.ReadTaskInputs = _Unary([error])
    client, _ = _client(_remote_environment(), stub)
    client._capture_task(
        block_pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=0)
    )
    await client.open()
    with pytest.raises(FailureError) as captured:
        async for _ in client.read_task_inputs("task-a"):
            pytest.fail("failed input RPC must not yield a descriptor")
    assert len(stub.ReadTaskInputs.requests) == 1
    if structured:
        failure.retryable = False
        assert captured.value.failure == failure
    else:
        assert captured.value.failure.code == "rpc_unavailable"
        assert not captured.value.retryable
    await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("retryable", [True, False])
async def test_controller_recovers_storage_poll_without_reexecuting_or_reporting_failure(
    monkeypatch: pytest.MonkeyPatch, retryable: bool
) -> None:
    import httpx
    from google.protobuf.any_pb2 import Any as ProtoAny
    from google.rpc.status_pb2 import Status

    from athena import harness
    from athena._proto.common.v1 import errors_pb2 as errors_pb

    code = grpc.StatusCode.UNAVAILABLE if retryable else grpc.StatusCode.INTERNAL
    failure = errors_pb.Failure(
        kind=errors_pb.FAILURE_KIND_UNAVAILABLE if retryable else errors_pb.FAILURE_KIND_INTERNAL,
        code="worker_storage_unavailable" if retryable else "internal",
        message="Worker storage is temporarily unavailable",
        retryable=retryable,
        certainty=errors_pb.FAILURE_CERTAINTY_KNOWN,
    )
    detail = ProtoAny()
    detail.Pack(failure)
    status = Status(code=code.value[0], message=failure.message, details=[detail])
    error = grpc.aio.AioRpcError(
        code,
        details=failure.message,
        trailing_metadata=grpc.aio.Metadata(
            ("grpc-status-details-bin", status.SerializeToString())
        ),
    )
    stub = _Stub()
    stub.GetRuntimeCall = _Unary([error, block_pb.RuntimeCallSnapshot(call_key="existing-child")])
    client, _ = _client(_remote_environment(), stub)
    task = block_pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=60)

    async def controller(worker, task, data_client):
        await worker.get_runtime_call(task_id=task.task_id, call_key="existing-child")
        return block_pb.BlockCompletion()

    execution = AsyncMock(side_effect=controller)
    monkeypatch.setattr(harness, "_execute_task", execution)
    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    try:
        await client.open()
        async with httpx.AsyncClient() as data_client:
            await harness._execute_and_finish(client, task, data_client)
        execution.assert_awaited_once()
        assert len(stub.GetRuntimeCall.requests) == (2 if retryable else 1)
        if retryable:
            assert stub.GetRuntimeCall.requests[0] == stub.GetRuntimeCall.requests[1]
        assert len(stub.FinishAttempt.requests) == 1
        assert stub.FinishAttempt.requests[0].WhichOneof("outcome") == (
            "completed" if retryable else "failed"
        )
    finally:
        await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("disconnect", [False, True])
async def test_control_heartbeats_continue_while_user_event_loop_is_blocked(disconnect) -> None:
    import asyncio
    import time
    from concurrent.futures import ThreadPoolExecutor

    from athena._proto.runtime.block.v1 import block_worker_pb2_grpc as wire

    frames = []

    class Service(wire.BlockWorkerServiceServicer):
        def OpenWorker(self, request, context):
            return block_pb.OpenWorkerResponse(
                worker_session_id="session-a",
                protocol_revision=block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18,
                max_input_descriptors_per_page=2,
                max_event_bytes=1024,
                heartbeat_interval_ms=10,
            )

        def AssignmentControl(self, requests, context):
            for frame in requests:
                frames.append(frame)
                if len(frames) == 5:
                    if disconnect:
                        context.abort(grpc.StatusCode.UNAVAILABLE, "control connection dropped")
                    yield block_pb.AssignmentControlResponse(
                        cancel_task=block_pb.CancelBlockTask(task_id="task-a", reason="test")
                    )
                    return

    with ThreadPoolExecutor(max_workers=2) as executor:
        server = grpc.server(executor)
        wire.add_BlockWorkerServiceServicer_to_server(Service(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
        control_channel = grpc.insecure_channel(f"127.0.0.1:{port}")
        client = BlockWorkerClient(
            BlockWorkerLaunch.from_environment(_remote_environment()),
            channel=channel,
            stub=wire.BlockWorkerServiceStub(channel),
            control_channel=control_channel,
            control_stub=wire.BlockWorkerServiceStub(control_channel),
        )
        try:
            await client.open()
            control = await client.open_assignment_control()
            # Intentionally block the user loop longer than the heartbeat window.
            time.sleep(0.3)
            assert len(frames) == 5
            if disconnect:
                with pytest.raises(FailureError) as failure:
                    await asyncio.wait_for(anext(control.__aiter__()), timeout=2)
                assert failure.value.retryable
            else:
                message = await asyncio.wait_for(anext(control.__aiter__()), timeout=2)
                assert message.WhichOneof("body") == "cancel_task"
            assert all(frame.fence == client.fence for frame in frames)
        finally:
            await client.close()
            server.stop(None).wait()


@pytest.fixture(autouse=True)
def deterministic_retry_jitter(monkeypatch):
    monkeypatch.setattr("athena._retry.random.uniform", lambda _low, high: high)
