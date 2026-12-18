"""Typed client for a disposable user-code process and its Block worker service.

This module is intentionally not a daemon implementation. It connects only to
the exact inherited HTTPS endpoint, exchanges the scoped admission
token for a ``WorkerFence``, and then uses generated protobuf messages for task
I/O.
"""

from __future__ import annotations

import asyncio
import math
import os
from collections.abc import AsyncIterator, Callable, Mapping, MutableMapping
from contextlib import suppress
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, Final, Self, cast
from urllib.parse import urlsplit
from uuid import uuid4

import grpc

from athena._failure import FailureError, failure_value
from athena._grpc_errors import grpc_failure_value
from athena._proto.execution.v1 import output_pb2 as execution_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.runtime.block.v1 import block_worker_pb2_grpc as block_grpc
from athena._proto.value.v1 import artifact_pb2 as value_pb
from athena._proto.value.v1 import value_pb2 as logical_value_pb
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena._retry import DEFAULT_UNARY_DEADLINE_S, invoke_unary, recover_operation
from athena._structured_values import validate_message_size
from athena._worker_control_transport import AssignmentControlCall

WORKER_ENDPOINT_ENV: Final = "ATHENA_BLOCK_WORKER_ENDPOINT"
WORKER_ID_ENV: Final = "ATHENA_BLOCK_WORKER_ID"
WORKER_VERSION_ENV: Final = "ATHENA_BLOCK_WORKER_VERSION"
WORKER_PROTOCOL_REVISION_ENV: Final = "ATHENA_BLOCK_WORKER_PROTOCOL_REVISION"
WORKER_ADMISSION_TOKEN_ENV: Final = "ATHENA_BLOCK_WORKER_ADMISSION_TOKEN"
WORKER_ADMISSION_METADATA: Final = "x-athena-worker-admission"
WORKER_DISPATCH_ID_ENV: Final = "ATHENA_BLOCK_WORKER_DISPATCH_ID"
WORKER_EXECUTION_ATTEMPT_ID_ENV: Final = "ATHENA_BLOCK_WORKER_EXECUTION_ATTEMPT_ID"
WORKER_COMPUTE_ENDPOINT_ID_ENV: Final = "ATHENA_BLOCK_WORKER_COMPUTE_ENDPOINT_ID"
WORKER_COMPUTE_ENDPOINT_BACKEND_ID_ENV: Final = "ATHENA_BLOCK_WORKER_COMPUTE_ENDPOINT_BACKEND_ID"
_EVENT_ATTEMPT_TIMEOUT_S: Final = 10.0

EXACT_PROTOCOL_REVISION: Final = block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18


class BlockWorkerClientError(RuntimeError):
    """The worker protocol or inherited launch configuration is invalid."""


class _EventStreamEnded(BlockWorkerClientError):
    """An event stream ended without acknowledging its outstanding event."""


@dataclass(slots=True)
class _EventDeliveryFailures:
    count: int = 0
    first_event_id: str = ""
    last_event_id: str = ""
    last_error: str = ""

    def record(self, event_id: str, error: Exception) -> None:
        if self.count == 0:
            self.first_event_id = event_id
        self.count += 1
        self.last_event_id = event_id
        cause = error if isinstance(error, FailureError) else error.__cause__ or error
        code = (
            cause.failure.code
            if isinstance(cause, FailureError)
            else cause.code().name
            if isinstance(cause, grpc.aio.AioRpcError)
            else type(cause).__name__
        )
        self.last_error = f"{code}: {' '.join(str(cause).split())}"[:512]

    def to_proto(self) -> block_pb.EventDeliveryDiagnostic:
        return block_pb.EventDeliveryDiagnostic(
            unconfirmed_count=self.count,
            first_event_id=self.first_event_id,
            last_event_id=self.last_event_id,
            last_error=self.last_error,
        )


def _parse_worker_endpoint(endpoint: str) -> str:
    parsed = urlsplit(endpoint)
    if parsed.scheme == "https":
        try:
            port = parsed.port
        except ValueError as error:
            raise BlockWorkerClientError(
                f"{WORKER_ENDPOINT_ENV} has an invalid HTTPS port"
            ) from error
        del port
        if (
            parsed.hostname is None
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path not in ("", "/")
            or parsed.query
            or parsed.fragment
        ):
            raise BlockWorkerClientError(f"{WORKER_ENDPOINT_ENV} must use https://host[:port]")
        return parsed.netloc
    raise BlockWorkerClientError(f"{WORKER_ENDPOINT_ENV} must use https://host[:port]")


@dataclass(frozen=True, slots=True)
class BlockWorkerLaunch:
    endpoint: str
    channel_target: str
    worker_id: str
    worker_version: str
    protocol_revision: int
    admission_token: str = field(repr=False)
    dispatch_id: str
    execution_attempt_id: str
    compute_endpoint_id: str
    compute_endpoint_backend_id: str

    @classmethod
    def from_environment(
        cls,
        environment: Mapping[str, str] | None = None,
    ) -> Self:
        values = os.environ if environment is None else environment
        endpoint = _required_environment(values, WORKER_ENDPOINT_ENV)
        channel_target = _parse_worker_endpoint(endpoint)
        worker_id = _required_environment(values, WORKER_ID_ENV)
        worker_version = _required_environment(values, WORKER_VERSION_ENV)
        admission_token = _required_environment(values, WORKER_ADMISSION_TOKEN_ENV)
        protocol_revision = _required_environment_integer(values, WORKER_PROTOCOL_REVISION_ENV)
        if protocol_revision != EXACT_PROTOCOL_REVISION:
            raise BlockWorkerClientError(
                "The inherited Block worker protocol revision does not match this SDK: "
                f"expected {EXACT_PROTOCOL_REVISION}, received {protocol_revision}"
            )
        dispatch_id = _required_environment(values, WORKER_DISPATCH_ID_ENV)
        execution_attempt_id = _required_environment(
            values,
            WORKER_EXECUTION_ATTEMPT_ID_ENV,
        )
        compute_endpoint_id = _required_environment(
            values,
            WORKER_COMPUTE_ENDPOINT_ID_ENV,
        )
        compute_endpoint_backend_id = _required_environment(
            values,
            WORKER_COMPUTE_ENDPOINT_BACKEND_ID_ENV,
        )
        return cls(
            endpoint=endpoint,
            channel_target=channel_target,
            worker_id=worker_id,
            worker_version=worker_version,
            protocol_revision=protocol_revision,
            admission_token=admission_token,
            dispatch_id=dispatch_id,
            execution_attempt_id=execution_attempt_id,
            compute_endpoint_id=compute_endpoint_id,
            compute_endpoint_backend_id=compute_endpoint_backend_id,
        )

    def rpc_metadata(self) -> tuple[tuple[str, str], ...]:
        """Return complete stateless public authority for this transport.

        Every HTTPS call repeats the dispatch capability and exact attempt
        identity so it may land on any API replica.
        """

        return (
            (WORKER_ADMISSION_METADATA, self.admission_token),
            ("x-athena-dispatch-id", self.dispatch_id),
            ("x-athena-execution-attempt-id", self.execution_attempt_id),
            ("x-athena-compute-endpoint-id", self.compute_endpoint_id),
            (
                "x-athena-compute-endpoint-backend-id",
                self.compute_endpoint_backend_id,
            ),
        )


class BlockWorkerControl:
    """One assignment/control stream, opened by the child before assignment."""

    def __init__(
        self,
        call: AssignmentControlCall,
        *,
        reconnect: Callable[[], Any] | None = None,
        on_assignment: Callable[[block_pb.BlockTaskDescriptor], None] | None = None,
    ) -> None:
        self._call = call
        self._reconnect = reconnect
        self._on_assignment = on_assignment
        self._closed = False

    def __aiter__(self) -> AsyncIterator[block_pb.AssignmentControlResponse]:
        return self._responses()

    async def _responses(
        self,
    ) -> AsyncIterator[block_pb.AssignmentControlResponse]:
        task: block_pb.BlockTaskDescriptor | None = None
        responses = self._call.__aiter__()
        while not self._closed:
            try:
                async for response in responses:
                    body = response.WhichOneof("body")
                    if body is None:
                        raise BlockWorkerClientError("AssignmentControl response omitted its body")
                    if body == "assign_task":
                        task = block_pb.BlockTaskDescriptor()
                        task.CopyFrom(response.assign_task.task)
                        if self._on_assignment is not None:
                            self._on_assignment(task)
                    yield response
            except grpc.aio.AioRpcError as error:
                failure = grpc_failure_value(
                    error,
                    operation="AssignmentControl",
                    resumable_stream=True,
                )
                interruption = FailureError(failure)
                if not failure.retryable or self._reconnect is None or task is None:
                    raise interruption from error
            else:
                if self._closed or self._reconnect is None or task is None:
                    return
                interruption = FailureError(
                    failure_value(
                        kind="unavailable",
                        code="worker_control_closed",
                        message="AssignmentControl stream ended",
                        retryable=True,
                        certainty="unknown",
                    )
                )

            if not task.HasField("runner_reconnect_grace_seconds"):
                raise BlockWorkerClientError("Worker task omitted its reconnect-grace policy")
            if task.runner_reconnect_grace_seconds == 0:
                raise BlockWorkerClientError(
                    "AssignmentControl disconnected with no reconnect grace"
                )
            self._call.cancel()

            async def reconnect(
                expected_task: block_pb.BlockTaskDescriptor = cast(
                    block_pb.BlockTaskDescriptor, task
                ),
            ) -> AsyncIterator[block_pb.AssignmentControlResponse]:
                assert self._reconnect is not None
                self._call = self._reconnect()
                iterator: AsyncIterator[block_pb.AssignmentControlResponse] = self._call.__aiter__()
                try:
                    async with asyncio.timeout(DEFAULT_UNARY_DEADLINE_S):
                        first = await anext(iterator)
                except asyncio.CancelledError:
                    self._call.cancel()
                    raise
                except grpc.aio.AioRpcError as error:
                    raise FailureError(
                        grpc_failure_value(
                            error,
                            operation="AssignmentControl",
                            resumable_stream=True,
                        )
                    ) from error
                except (TimeoutError, StopAsyncIteration) as error:
                    self._call.cancel()
                    raise FailureError(
                        failure_value(
                            kind="unavailable",
                            code="worker_control_unavailable",
                            message="AssignmentControl did not restore the active task",
                            retryable=True,
                            certainty="unknown",
                        )
                    ) from error
                if (
                    first.WhichOneof("body") != "assign_task"
                    or first.assign_task.task != expected_task
                ):
                    self._call.cancel()
                    raise BlockWorkerClientError(
                        "Reconnected AssignmentControl changed the active task"
                    )
                # Re-admission confirms the same immutable attempt; never execute it twice.
                return iterator

            responses = await recover_operation(
                reconnect,
                reconnect_grace_seconds=task.runner_reconnect_grace_seconds,
                interruption=interruption,
            )

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._call.cancel()


class BlockWorkerClient:
    """Generated-protobuf client for one disposable worker process."""

    def __init__(
        self,
        launch: BlockWorkerLaunch,
        *,
        channel: grpc.aio.Channel | None = None,
        stub: block_grpc.BlockWorkerServiceStub | None = None,
        control_channel: grpc.Channel | None = None,
        control_stub: block_grpc.BlockWorkerServiceStub | None = None,
        mutable_environment: MutableMapping[str, str] | None = None,
        rpc_deadline_s: float = DEFAULT_UNARY_DEADLINE_S,
    ) -> None:
        if (control_channel is None) != (control_stub is None):
            raise ValueError("control_channel and control_stub must both be supplied or omitted")
        if (channel is None) != (stub is None):
            raise ValueError("channel and stub must either both be supplied or omitted")
        if (
            isinstance(rpc_deadline_s, bool)
            or not isinstance(rpc_deadline_s, (int, float))
            or not math.isfinite(float(rpc_deadline_s))
            or rpc_deadline_s <= 0
        ):
            raise ValueError("rpc_deadline_s must be a finite positive number")
        self._launch = launch
        self._rpc_deadline_s = float(rpc_deadline_s)
        if channel is not None:
            self._channel = channel
        else:
            self._channel = grpc.aio.secure_channel(
                launch.channel_target,
                grpc.ssl_channel_credentials(),
            )
        self._stub = stub or block_grpc.BlockWorkerServiceStub(  # type: ignore[no-untyped-call]
            self._channel
        )
        self._control_channel = control_channel or grpc.secure_channel(
            launch.channel_target, grpc.ssl_channel_credentials()
        )
        self._control_stub = control_stub or block_grpc.BlockWorkerServiceStub(
            self._control_channel
        )
        self._mutable_environment = mutable_environment
        self._fence: block_pb.WorkerFence | None = None
        self._max_input_descriptors_per_page = 0
        self._max_event_bytes = 0
        self._heartbeat_interval_s = 0.0
        self._control: BlockWorkerControl | None = None
        self._task: block_pb.BlockTaskDescriptor | None = None
        self._event_call: (
            grpc.aio.StreamStreamCall[
                block_pb.PublishEventsRequest,
                block_pb.PublishEventsResponse,
            ]
            | None
        ) = None
        self._event_lock = asyncio.Lock()
        self._event_failures: dict[str, _EventDeliveryFailures] = {}
        self._closed = False

    @classmethod
    def from_environment(
        cls,
        environment: MutableMapping[str, str] | None = None,
    ) -> Self:
        mutable_environment = os.environ if environment is None else environment
        return cls(
            BlockWorkerLaunch.from_environment(mutable_environment),
            mutable_environment=mutable_environment,
        )

    @property
    def fence(self) -> block_pb.WorkerFence:
        if self._fence is None:
            raise BlockWorkerClientError("OpenWorker has not completed")
        fence = block_pb.WorkerFence()
        fence.CopyFrom(self._fence)
        return fence

    @property
    def reconnect_grace_seconds(self) -> int:
        if self._task is None:
            raise BlockWorkerClientError("Worker has no assigned task policy")
        return self._task.runner_reconnect_grace_seconds

    async def __aenter__(self) -> Self:
        await self.open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        del exc_type, exc, traceback
        await self.close()

    async def _unary(
        self,
        method: Any,
        request: Any,
        *,
        metadata: tuple[tuple[str, str], ...],
        replay: bool,
        deadline_s: float | None = None,
    ) -> Any:
        validate_message_size(request)
        frozen_metadata = tuple(metadata)
        admission = isinstance(request, block_pb.OpenWorkerRequest)
        if not admission and (self._task is None or request.task_id != self._task.task_id):
            raise BlockWorkerClientError("RPC does not belong to the assigned task")

        operation = request.DESCRIPTOR.name.removesuffix("Request")
        try:
            return await invoke_unary(
                lambda remaining: method(request, metadata=frozen_metadata, timeout=remaining),
                replay=replay,
                deadline_s=self._rpc_deadline_s if deadline_s is None else deadline_s,
                reconnect_grace_seconds=(None if admission else self.reconnect_grace_seconds),
                operation_name=operation,
            )
        except grpc.aio.AioRpcError as error:
            raise FailureError(
                grpc_failure_value(error, operation=operation),
                transport_status=error.code().name.lower(),
            ) from error

    def _capture_task(self, task: block_pb.BlockTaskDescriptor) -> None:
        if not task.HasField("runner_reconnect_grace_seconds"):
            raise BlockWorkerClientError("Worker task omitted its reconnect-grace policy")
        self._task = block_pb.BlockTaskDescriptor()
        self._task.CopyFrom(task)

    async def open(self, *, timeout: float = 10.0) -> block_pb.OpenWorkerResponse:
        self._ensure_open_client()
        if self._fence is not None:
            raise BlockWorkerClientError("OpenWorker already completed")
        admission_token = self._launch.admission_token
        request = block_pb.OpenWorkerRequest(
            worker_id=self._launch.worker_id,
            worker_version=self._launch.worker_version,
            protocol_revision=cast(Any, self._launch.protocol_revision),
            process_id=os.getpid(),
        )
        response = cast(
            block_pb.OpenWorkerResponse,
            await self._unary(
                self._stub.OpenWorker,
                request,
                metadata=self._launch.rpc_metadata(),
                replay=True,
                deadline_s=timeout,
            ),
        )
        if not response.worker_session_id.strip():
            raise BlockWorkerClientError("OpenWorker omitted worker_session_id")
        if response.protocol_revision != EXACT_PROTOCOL_REVISION:
            raise BlockWorkerClientError("OpenWorker returned a different protocol revision")
        if (
            response.max_input_descriptors_per_page <= 0
            or response.max_event_bytes <= 0
            or response.heartbeat_interval_ms <= 0
        ):
            raise BlockWorkerClientError("OpenWorker returned non-positive protocol limits")
        self._fence = block_pb.WorkerFence(
            worker_id=self._launch.worker_id,
            worker_session_id=response.worker_session_id,
        )
        self._max_input_descriptors_per_page = response.max_input_descriptors_per_page
        self._max_event_bytes = response.max_event_bytes
        self._heartbeat_interval_s = response.heartbeat_interval_ms / 1000.0
        self._discard_admission_token(admission_token)
        return response

    async def open_assignment_control(self) -> BlockWorkerControl:
        self._ensure_open_client()
        if self._control is not None:
            raise BlockWorkerClientError("AssignmentControl is already open")

        def open_call() -> AssignmentControlCall:
            return AssignmentControlCall(
                self._control_stub.AssignmentControl,
                self.fence,
                self._heartbeat_interval_s,
                self._launch.rpc_metadata(),
            )

        self._control = BlockWorkerControl(
            open_call(),
            reconnect=open_call,
            on_assignment=self._capture_task,
        )
        return self._control

    async def read_task_inputs(
        self,
        task_id: str,
        *,
        page_size: int | None = None,
    ) -> AsyncIterator[block_pb.TaskInputDescriptor]:
        _required_text(task_id, "task_id")
        requested_page_size = (
            self._max_input_descriptors_per_page if page_size is None else page_size
        )
        if not 0 < requested_page_size <= self._max_input_descriptors_per_page:
            raise BlockWorkerClientError("page_size exceeds the endpoint's advertised input limit")
        page_token: str | None = None
        seen_tokens: set[str] = set()
        while True:
            response = cast(
                block_pb.ReadTaskInputsResponse,
                await self._unary(
                    self._stub.ReadTaskInputs,
                    block_pb.ReadTaskInputsRequest(
                        fence=self.fence,
                        task_id=task_id,
                        page_size=requested_page_size,
                        page_token=page_token,
                    ),
                    metadata=self._launch.rpc_metadata(),
                    replay=True,
                ),
            )
            if len(response.descriptors) > requested_page_size:
                raise BlockWorkerClientError("ReadTaskInputs exceeded the requested page size")
            for descriptor in response.descriptors:
                yield descriptor
            if not response.HasField("next_page_token"):
                return
            next_page_token = response.next_page_token
            if (
                not next_page_token
                or next_page_token == page_token
                or next_page_token in seen_tokens
            ):
                raise BlockWorkerClientError("ReadTaskInputs returned a repeated page token")
            seen_tokens.add(next_page_token)
            page_token = next_page_token

    async def acquire_input_download(
        self,
        *,
        task_id: str,
        blob_id: str,
        value_path: tuple[str, ...] = (),
    ) -> value_pb.TransferCapability:
        _required_text(task_id, "task_id")
        _required_text(blob_id, "blob_id")
        return cast(
            value_pb.TransferCapability,
            await self._unary(
                self._stub.AcquireInputDownload,
                block_pb.AcquireInputDownloadRequest(
                    fence=self.fence,
                    task_id=task_id,
                    blob_id=blob_id,
                    value_path=value_path,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def read_input_list_page(
        self,
        *,
        task_id: str,
        value_path: tuple[str, ...],
        item_index: int,
    ) -> logical_value_pb.ListPage:
        _required_text(task_id, "task_id")
        return cast(
            logical_value_pb.ListPage,
            await self._unary(
                self._stub.ReadInputListPage,
                block_pb.ReadInputListPageRequest(
                    fence=self.fence,
                    task_id=task_id,
                    value_path=value_path,
                    item_index=item_index,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def get_task_readiness(
        self,
        *,
        task_id: str,
        pause_request_id: str | None = None,
    ) -> block_pb.GetTaskReadinessResponse:
        _required_text(task_id, "task_id")
        request = block_pb.GetTaskReadinessRequest(fence=self.fence, task_id=task_id)
        if pause_request_id is not None:
            request.pause_request_id = _required_text(pause_request_id, "pause_request_id")
        return cast(
            block_pb.GetTaskReadinessResponse,
            await self._unary(
                self._stub.GetTaskReadiness,
                request,
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def request_pause(
        self,
        *,
        task_id: str,
        reason: str | None = None,
        input_schema_json: str | None = None,
        request_id: str,
    ) -> block_pb.RequestPauseResponse:
        _required_text(task_id, "task_id")
        request = block_pb.RequestPauseRequest(
            fence=self.fence,
            task_id=task_id,
            request_id=_required_text(request_id, "request_id"),
        )
        if reason is not None:
            request.reason = reason
        if input_schema_json is not None:
            request.input_schema_json = input_schema_json
        return cast(
            block_pb.RequestPauseResponse,
            await self._unary(
                self._stub.RequestPause,
                request,
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def wait_until_runnable(
        self,
        *,
        task_id: str,
        pause_request_id: str | None = None,
    ) -> block_pb.GetTaskReadinessResponse:
        _required_text(task_id, "task_id")
        while True:
            response = await self.get_task_readiness(
                task_id=task_id, pause_request_id=pause_request_id
            )
            readiness = response.WhichOneof("readiness")
            if readiness == "runnable":
                return response
            if readiness != "waiting" or response.waiting.poll_after_ms == 0:
                raise BlockWorkerClientError(
                    "Task readiness omitted a valid waiting/runnable state"
                )
            # A successful observation ends transport recovery. Cooperative
            # pause/hold time never consumes the reconnect budget.
            await asyncio.sleep(response.waiting.poll_after_ms / 1000)

    async def prepare_output(
        self,
        *,
        task_id: str,
        output_name: str,
        kind: int,
        byte_length: int,
        sha256: bytes,
        media_type: str | None = None,
        codec: str | None = None,
        source_artifact_id: str | None = None,
    ) -> block_pb.PrepareOutputResponse:
        _required_text(task_id, "task_id")
        _required_text(output_name, "output_name")
        if kind not in {
            block_pb.OUTPUT_KIND_VALUE,
            block_pb.OUTPUT_KIND_ARTIFACT,
        }:
            raise BlockWorkerClientError("output kind is invalid")
        _validate_output_bytes(byte_length, sha256)
        if media_type is not None:
            _required_text(media_type, "media_type")
        if codec is not None:
            _required_text(codec, "codec")
        if source_artifact_id is not None:
            _required_text(source_artifact_id, "source_artifact_id")
        response = cast(
            block_pb.PrepareOutputResponse,
            await self._unary(
                self._stub.PrepareOutput,
                block_pb.PrepareOutputRequest(
                    fence=self.fence,
                    task_id=task_id,
                    output_name=output_name,
                    kind=cast(Any, kind),
                    byte_length=byte_length,
                    sha256=sha256,
                    media_type=media_type,
                    codec=codec,
                    source_artifact_id=source_artifact_id,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )
        if not response.output_upload_id.strip():
            raise BlockWorkerClientError("PrepareOutput omitted output_upload_id")
        if response.upload_required and response.WhichOneof("target") not in {
            "local",
            "signed",
        }:
            raise BlockWorkerClientError("PrepareOutput requires a target when upload is required")
        if not response.upload_required and response.WhichOneof("target") is not None:
            raise BlockWorkerClientError(
                "PrepareOutput returned a target when upload is not required"
            )
        return response

    async def commit_output(
        self,
        *,
        task_id: str,
        output_upload_id: str,
        byte_length: int,
        sha256: bytes,
    ) -> block_pb.CommitOutputResponse:
        _required_text(task_id, "task_id")
        _required_text(output_upload_id, "output_upload_id")
        _validate_output_bytes(byte_length, sha256)
        response = cast(
            block_pb.CommitOutputResponse,
            await self._unary(
                self._stub.CommitOutput,
                block_pb.CommitOutputRequest(
                    fence=self.fence,
                    task_id=task_id,
                    output_upload_id=output_upload_id,
                    byte_length=byte_length,
                    sha256=sha256,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )
        if not response.output_name.strip():
            raise BlockWorkerClientError("CommitOutput omitted output_name")
        if response.WhichOneof("published") not in {"value", "artifact"}:
            raise BlockWorkerClientError("CommitOutput omitted its published value")
        return response

    async def prepare_artifact_upload(
        self,
        *,
        task_id: str,
        byte_length: int,
        sha256: bytes,
        media_type: str | None = None,
    ) -> block_pb.PrepareArtifactUploadResponse:
        _required_text(task_id, "task_id")
        _validate_output_bytes(byte_length, sha256)
        if media_type is not None:
            _required_text(media_type, "media_type")
        artifact_upload_id = str(uuid4())
        response = cast(
            block_pb.PrepareArtifactUploadResponse,
            await self._unary(
                self._stub.PrepareArtifactUpload,
                block_pb.PrepareArtifactUploadRequest(
                    fence=self.fence,
                    task_id=task_id,
                    byte_length=byte_length,
                    sha256=sha256,
                    media_type=media_type,
                    artifact_upload_id=artifact_upload_id,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )
        if response.upload_required and response.WhichOneof("target") not in {
            "local",
            "signed",
        }:
            raise BlockWorkerClientError(
                "PrepareArtifactUpload requires a target when upload is required"
            )
        if not response.upload_required and response.WhichOneof("target") is not None:
            raise BlockWorkerClientError(
                "PrepareArtifactUpload returned a target when upload is not required"
            )
        if response.artifact_upload_id != artifact_upload_id:
            raise BlockWorkerClientError(
                "PrepareArtifactUpload returned a different artifact_upload_id"
            )
        return response

    async def commit_artifact_upload(
        self,
        *,
        task_id: str,
        artifact_upload_id: str,
        registration: block_pb.ArtifactRegistration,
    ) -> block_pb.ArtifactMetadata:
        _required_text(task_id, "task_id")
        _required_text(artifact_upload_id, "artifact_upload_id")
        return cast(
            block_pb.ArtifactMetadata,
            await self._unary(
                self._stub.CommitArtifactUpload,
                block_pb.CommitArtifactUploadRequest(
                    fence=self.fence,
                    task_id=task_id,
                    artifact_upload_id=artifact_upload_id,
                    registration=registration,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def register_external_artifact(
        self,
        *,
        task_id: str,
        uri: str,
        provider_connection_name: str,
        registration: block_pb.ArtifactRegistration,
    ) -> block_pb.ArtifactMetadata:
        _required_text(task_id, "task_id")
        _required_text(uri, "uri")
        _required_text(provider_connection_name, "provider_connection_name")
        return cast(
            block_pb.ArtifactMetadata,
            await self._unary(
                self._stub.RegisterExternalArtifact,
                block_pb.RegisterExternalArtifactRequest(
                    fence=self.fence,
                    task_id=task_id,
                    uri=uri,
                    provider_connection_name=provider_connection_name,
                    registration=registration,
                ),
                metadata=self._launch.rpc_metadata(),
                # The store deduplicates external registrations by producing
                # attempt, URI, and provider connection. Replaying this fenced
                # request recovers the same artifact after a lost response.
                replay=True,
            ),
        )

    async def get_artifact(
        self,
        *,
        task_id: str,
        artifact_id: str,
    ) -> block_pb.ArtifactMetadata:
        _required_text(task_id, "task_id")
        _required_text(artifact_id, "artifact_id")
        return cast(
            block_pb.ArtifactMetadata,
            await self._unary(
                self._stub.GetArtifact,
                block_pb.GetArtifactRequest(
                    fence=self.fence,
                    task_id=task_id,
                    artifact_id=artifact_id,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def acquire_artifact_download(
        self,
        *,
        task_id: str,
        artifact_id: str,
    ) -> value_pb.TransferCapability:
        _required_text(task_id, "task_id")
        _required_text(artifact_id, "artifact_id")
        return cast(
            value_pb.TransferCapability,
            await self._unary(
                self._stub.AcquireArtifactDownload,
                block_pb.AcquireArtifactDownloadRequest(
                    fence=self.fence,
                    task_id=task_id,
                    artifact_id=artifact_id,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def prepare_runtime_call_input_upload(
        self,
        *,
        task_id: str,
        call_key: str,
        input_name: str,
        byte_length: int,
        sha256: bytes,
        media_type: str | None = None,
        codec: str | None = None,
    ) -> block_pb.PrepareRuntimeCallInputUploadResponse:
        _required_text(task_id, "task_id")
        _required_text(call_key, "call_key")
        _required_text(input_name, "input_name")
        _validate_output_bytes(byte_length, sha256)
        if media_type is not None:
            _required_text(media_type, "media_type")
        if codec is not None:
            _required_text(codec, "codec")
        response = cast(
            block_pb.PrepareRuntimeCallInputUploadResponse,
            await self._unary(
                self._stub.PrepareRuntimeCallInputUpload,
                block_pb.PrepareRuntimeCallInputUploadRequest(
                    fence=self.fence,
                    task_id=task_id,
                    call_key=call_key,
                    input_name=input_name,
                    byte_length=byte_length,
                    sha256=sha256,
                    media_type=media_type,
                    codec=codec,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )
        _required_text(response.input_upload_id, "input_upload_id")
        if response.upload_required and response.WhichOneof("target") not in {
            "local",
            "signed",
        }:
            raise BlockWorkerClientError(
                "PrepareRuntimeCallInputUpload requires a target when upload is required"
            )
        if response.upload_required and response.HasField("committed_input"):
            raise BlockWorkerClientError(
                "PrepareRuntimeCallInputUpload returned committed input before upload"
            )
        if not response.upload_required:
            if response.WhichOneof("target") is not None:
                raise BlockWorkerClientError(
                    "PrepareRuntimeCallInputUpload returned a target when upload is not required"
                )
            if not response.HasField("committed_input"):
                raise BlockWorkerClientError(
                    "PrepareRuntimeCallInputUpload skipped upload without committed input"
                )
        return response

    async def commit_runtime_call_input_upload(
        self,
        *,
        task_id: str,
        call_key: str,
        input_name: str,
        input_upload_id: str,
    ) -> execution_pb.RuntimeInput:
        for value, name in (
            (task_id, "task_id"),
            (call_key, "call_key"),
            (input_name, "input_name"),
            (input_upload_id, "input_upload_id"),
        ):
            _required_text(value, name)
        return cast(
            execution_pb.RuntimeInput,
            await self._unary(
                self._stub.CommitRuntimeCallInputUpload,
                block_pb.CommitRuntimeCallInputUploadRequest(
                    fence=self.fence,
                    task_id=task_id,
                    call_key=call_key,
                    input_name=input_name,
                    input_upload_id=input_upload_id,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def create_runtime_call(
        self,
        *,
        task_id: str,
        call_key: str,
        source: workflow_pb.CallSource,
        code_selector: workflow_pb.CodeSelector | None,
        inputs: list[execution_pb.NamedRuntimeInput],
    ) -> block_pb.RuntimeCallSnapshot:
        _required_text(task_id, "task_id")
        _required_text(call_key, "call_key")
        return cast(
            block_pb.RuntimeCallSnapshot,
            await self._unary(
                self._stub.CreateRuntimeCall,
                block_pb.CreateRuntimeCallRequest(
                    fence=self.fence,
                    task_id=task_id,
                    call_key=call_key,
                    source=source,
                    code_selector=code_selector,
                    inputs=inputs,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def get_runtime_call(
        self,
        *,
        task_id: str,
        call_key: str,
    ) -> block_pb.RuntimeCallSnapshot:
        _required_text(task_id, "task_id")
        _required_text(call_key, "call_key")
        return cast(
            block_pb.RuntimeCallSnapshot,
            await self._unary(
                self._stub.GetRuntimeCall,
                block_pb.GetRuntimeCallRequest(
                    fence=self.fence,
                    task_id=task_id,
                    call_key=call_key,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def get_runtime_call_output(
        self,
        *,
        task_id: str,
        call_key: str,
        name: str,
    ) -> execution_pb.NamedExecutionOutput:
        _required_text(task_id, "task_id")
        _required_text(call_key, "call_key")
        _required_text(name, "name")
        return cast(
            execution_pb.NamedExecutionOutput,
            await self._unary(
                self._stub.GetRuntimeCallOutput,
                block_pb.GetRuntimeCallOutputRequest(
                    fence=self.fence, task_id=task_id, call_key=call_key, name=name
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def list_runtime_call_outputs(
        self,
        *,
        task_id: str,
        call_key: str,
        page_token: str | None = None,
    ) -> execution_pb.ExecutionOutputPage:
        _required_text(task_id, "task_id")
        _required_text(call_key, "call_key")
        return cast(
            execution_pb.ExecutionOutputPage,
            await self._unary(
                self._stub.ListRuntimeCallOutputs,
                block_pb.ListRuntimeCallOutputsRequest(
                    fence=self.fence, task_id=task_id, call_key=call_key, page_token=page_token
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def consume_runtime_call(
        self,
        *,
        task_id: str,
        call_key: str,
    ) -> block_pb.RuntimeCallSnapshot:
        _required_text(task_id, "task_id")
        _required_text(call_key, "call_key")
        return cast(
            block_pb.RuntimeCallSnapshot,
            await self._unary(
                self._stub.ConsumeRuntimeCall,
                block_pb.ConsumeRuntimeCallRequest(
                    fence=self.fence,
                    task_id=task_id,
                    call_key=call_key,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def cancel_runtime_call(
        self,
        *,
        task_id: str,
        call_key: str,
    ) -> block_pb.RuntimeCallSnapshot:
        _required_text(task_id, "task_id")
        _required_text(call_key, "call_key")
        return cast(
            block_pb.RuntimeCallSnapshot,
            await self._unary(
                self._stub.CancelRuntimeCall,
                block_pb.CancelRuntimeCallRequest(
                    fence=self.fence,
                    task_id=task_id,
                    call_key=call_key,
                ),
                metadata=self._launch.rpc_metadata(),
                replay=True,
            ),
        )

    async def finish_attempt(
        self,
        *,
        task_id: str,
        completed: block_pb.BlockCompletion | None = None,
        failed: block_pb.BlockFailure | None = None,
        cancelled: block_pb.BlockCancelled | None = None,
    ) -> int:
        _required_text(task_id, "task_id")
        outcomes = [outcome for outcome in (completed, failed, cancelled) if outcome is not None]
        if len(outcomes) != 1:
            raise BlockWorkerClientError("FinishAttempt requires exactly one typed outcome")
        request = block_pb.FinishAttemptRequest(
            fence=self.fence,
            task_id=task_id,
            completed=completed,
            failed=failed,
            cancelled=cancelled,
            event_delivery_diagnostic=(
                self._event_failures[task_id].to_proto()
                if task_id in self._event_failures
                else None
            ),
        )
        response = cast(
            block_pb.FinishAttemptResponse,
            await self._unary(
                self._stub.FinishAttempt,
                request,
                metadata=self._launch.rpc_metadata(),
                # Hosted commits the outcome before acknowledging it. Replay
                # the exact outcome to recover a lost response.
                replay=True,
            ),
        )
        if response.disposition not in {
            block_pb.FINISH_DISPOSITION_APPLIED,
            block_pb.FINISH_DISPOSITION_ALREADY_APPLIED,
            block_pb.FINISH_DISPOSITION_STALE_REJECTED,
        }:
            raise BlockWorkerClientError("FinishAttempt returned an invalid disposition")
        self._event_failures.pop(task_id, None)
        return response.disposition

    async def publish_event(
        self,
        *,
        event_id: str,
        task_id: str,
        log: block_pb.WorkerLogEvent | None = None,
        progress: block_pb.WorkerProgressEvent | None = None,
        metric: block_pb.WorkerMetricEvent | None = None,
    ) -> None:
        self._ensure_open_session()
        _required_text(event_id, "event_id")
        _required_text(task_id, "task_id")
        if sum(event is not None for event in (log, progress, metric)) != 1:
            raise BlockWorkerClientError("PublishEvents requires exactly one typed event")
        request = block_pb.PublishEventsRequest(
            fence=self.fence,
            event_id=event_id,
            task_id=task_id,
            log=log,
            progress=progress,
            metric=metric,
        )
        try:
            await self._publish_event_request(request, event_id)
        except Exception as error:
            if isinstance(error, FailureError) and error.kind == "invalid_argument":
                raise
            self._event_failures.setdefault(task_id, _EventDeliveryFailures()).record(
                event_id, error
            )
            raise

    async def _publish_event_request(
        self, request: block_pb.PublishEventsRequest, event_id: str
    ) -> None:
        if request.ByteSize() > self._max_event_bytes:
            raise BlockWorkerClientError(
                "worker event exceeds the endpoint's advertised byte limit"
            )
        if self._task is None or request.task_id != self._task.task_id:
            raise BlockWorkerClientError("Event does not belong to the assigned task")
        async with self._event_lock:

            async def deliver() -> None:
                self._ensure_open_session()
                try:
                    async with asyncio.timeout(min(self._rpc_deadline_s, _EVENT_ATTEMPT_TIMEOUT_S)):
                        if self._event_call is None:
                            self._event_call = self._stub.PublishEvents(
                                metadata=self._launch.rpc_metadata()
                            )
                        assert self._event_call is not None
                        await self._event_call.write(request)
                        response = await self._event_call.read()
                    if not isinstance(response, block_pb.PublishEventsResponse):
                        raise _EventStreamEnded(
                            "PublishEvents closed before acknowledging the event"
                        )
                    if response.event_id != event_id:
                        raise BlockWorkerClientError("PublishEvents acknowledged a different event")
                except grpc.aio.AioRpcError as error:
                    self._discard_event_call()
                    raise FailureError(
                        grpc_failure_value(
                            error,
                            operation="PublishEvents",
                            resumable_stream=True,
                        ),
                        transport_status=error.code().name.lower(),
                    ) from error
                except (TimeoutError, _EventStreamEnded, grpc.aio.UsageError) as error:
                    self._discard_event_call()
                    raise FailureError(
                        failure_value(
                            kind="unavailable",
                            code="worker_event_interrupted",
                            message=str(error).strip() or "PublishEvents acknowledgement timed out",
                            retryable=True,
                            certainty="unknown",
                        )
                    ) from error
                except BaseException:
                    self._discard_event_call()
                    raise

            await recover_operation(
                deliver,
                reconnect_grace_seconds=self._task.runner_reconnect_grace_seconds,
            )

    def _discard_event_call(self) -> None:
        call = self._event_call
        self._event_call = None
        if call is not None:
            with suppress(Exception):
                call.cancel()

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            if self._control is not None:
                await self._control.close()
        finally:
            try:
                try:
                    await asyncio.wait_for(self._event_lock.acquire(), timeout=2.0)
                except TimeoutError:
                    call = self._event_call
                    self._event_call = None
                    if call is not None:
                        with suppress(Exception):
                            call.cancel()
                else:
                    try:
                        call = self._event_call
                        self._event_call = None
                        if call is not None:
                            try:
                                await asyncio.wait_for(call.done_writing(), timeout=2.0)
                            except Exception:
                                with suppress(Exception):
                                    call.cancel()
                    finally:
                        self._event_lock.release()
            finally:
                self._control_channel.close()
                await self._channel.close()

    def _ensure_open_client(self) -> None:
        if self._closed:
            raise BlockWorkerClientError("Block worker client is closed")

    def _ensure_open_session(self) -> None:
        self._ensure_open_client()
        if self._fence is None:
            raise BlockWorkerClientError("OpenWorker has not completed")

    def _discard_admission_token(self, admission_token: str) -> None:
        environment = self._mutable_environment
        if (
            environment is not None
            and environment.get(WORKER_ADMISSION_TOKEN_ENV) == admission_token
        ):
            environment.pop(WORKER_ADMISSION_TOKEN_ENV, None)


async def connect_block_worker_from_environment(
    environment: MutableMapping[str, str] | None = None,
) -> BlockWorkerClient:
    """Open the typed session and remove inherited authority from the environment."""

    client = BlockWorkerClient.from_environment(environment)
    try:
        await client.open()
    except BaseException:
        await client.close()
        raise
    return client


def _required_environment(values: Mapping[str, str], name: str) -> str:
    value = values.get(name)
    if value is None:
        raise BlockWorkerClientError(f"{name} is required")
    return _required_text(value, name)


def _required_environment_integer(values: Mapping[str, str], name: str) -> int:
    value = _required_environment(values, name)
    try:
        parsed = int(value)
    except ValueError as exc:
        raise BlockWorkerClientError(f"{name} must be an integer") from exc
    if str(parsed) != value:
        raise BlockWorkerClientError(f"{name} must use canonical decimal spelling")
    return parsed


def _required_text(value: str, field_name: str) -> str:
    if not value or value.strip() != value:
        raise BlockWorkerClientError(f"{field_name} must be nonempty and already normalized")
    return value


def _validate_output_bytes(byte_length: int, sha256: bytes) -> None:
    if byte_length < 0:
        raise BlockWorkerClientError("byte_length must not be negative")
    if len(sha256) != 32:
        raise BlockWorkerClientError("sha256 must contain exactly 32 bytes")


__all__ = [
    "BlockWorkerClient",
    "BlockWorkerClientError",
    "BlockWorkerControl",
    "BlockWorkerLaunch",
    "connect_block_worker_from_environment",
]
