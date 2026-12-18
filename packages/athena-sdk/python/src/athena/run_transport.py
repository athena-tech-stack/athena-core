"""Async Protobuf transport for independent workflow Runs.

This module is an injected runtime adapter, not a user-facing client. The
runtime owns the gRPC channel, authentication metadata, and clean data-plane
HTTP client; :class:`GrpcRunTransport` owns only contract translation.
"""

from __future__ import annotations

import asyncio
import hashlib
import math
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import grpc
import httpx

from athena._artifact_transport import _ArtifactTransport
from athena._failure import FailureError
from athena._gate_event_transport import _GateEventTransport
from athena._metric_transport import _MetricTransport
from athena._note_transport import _NoteTransport
from athena._proto.execution.v1 import output_pb2 as output_pb
from athena._proto.run.v1 import run_pb2 as run_pb
from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._proto.run.v1 import run_service_pb2_grpc as run_grpc
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._retry import invoke_unary, recover_operation
from athena._run_rpc import GrpcMetadata, _RunRpc
from athena._run_watch import watch_runs
from athena._run_wire import (
    _decode_required_failure,
    _decode_run_summary,
    _decode_snapshot,
    _decode_status,
    _encode_profile,
    _encode_requested_source,
    _service_error,
    _wire_uuid,
)
from athena._structured_values import InlineBudget, validate_message_size
from athena._transfer_errors import transfer_failures
from athena._value_codec import (
    ProtoValueError,
)
from athena._value_tree import encode_tree, path_segment
from athena.run_profile_transport import GrpcRunProfileTransport
from athena.runs import (
    RunIdempotencyConflict,
    RunListPage,
    RunOutputs,
    RunProtocolError,
    RunSnapshot,
    RunTransportError,
    RunWatchUpdate,
    _LaunchRunRequest,
)
from athena.value_wire import encode_bulk_value, hydrate_value

_IDEMPOTENCY_CONFLICT_CODE = "idempotency_conflict"
_OUTPUT_ORIGINS = {
    output_pb.OUTPUT_RESOLUTION_ORIGIN_EXECUTED,
    output_pb.OUTPUT_RESOLUTION_ORIGIN_CACHED,
    output_pb.OUTPUT_RESOLUTION_ORIGIN_SEEDED,
    output_pb.OUTPUT_RESOLUTION_ORIGIN_RUN_PROJECTION,
}


class GrpcRunTransport(
    GrpcRunProfileTransport,
    _GateEventTransport,
    _MetricTransport,
    _ArtifactTransport,
    _NoteTransport,
):
    """Concrete ``grpc.aio`` implementation of Athena's private Run transport protocol.

    ``channel`` and ``data_client`` remain caller-owned. The data client must
    not carry Athena action credentials or cookies: signed output access is an
    independent, least-authority data-plane capability.
    """

    def __init__(
        self,
        channel: grpc.aio.Channel,
        *,
        data_client: httpx.AsyncClient,
        metadata: GrpcMetadata = (),
        timeout_s: float | None = None,
        reconnect_grace_seconds: int | None = None,
    ) -> None:
        super().__init__(
            channel,
            metadata=metadata,
            timeout_s=timeout_s,
            reconnect_grace_seconds=reconnect_grace_seconds,
        )
        self._run_stub: Any = run_grpc.RunServiceStub(  # type: ignore[no-untyped-call]
            channel
        )
        self._event_stub: Any = run_grpc.RunEventServiceStub(  # type: ignore[no-untyped-call]
            channel
        )
        self._data_client = data_client

    @classmethod
    def _from_stubs(
        cls,
        *,
        run_stub: Any,
        data_client: httpx.AsyncClient,
        event_stub: Any = None,
        profile_stub: Any = None,
        metadata: GrpcMetadata = (),
        timeout_s: float | None = None,
        reconnect_grace_seconds: int | None = None,
    ) -> GrpcRunTransport:
        """Construct around fake stubs without weakening the production API."""

        instance = object.__new__(cls)
        instance._run_stub = run_stub
        instance._event_stub = event_stub
        instance._profile_stub = profile_stub
        instance._data_client = data_client
        _RunRpc.__init__(instance, metadata, timeout_s, reconnect_grace_seconds)
        return instance

    async def launch_run(self, request: _LaunchRunRequest) -> RunSnapshot:
        source = _encode_requested_source(request.source)
        profile = _encode_profile(request.profile)
        budget = InlineBudget()
        inputs = [
            output_pb.NamedRuntimeInput(
                name=name,
                value=await encode_tree(
                    value,
                    path=path_segment(name),
                    budget=budget,
                    publish_leaf=lambda path, item: self._publish_run_input(request, path, item),
                ),
            )
            for name, value in request.inputs.items()
        ]
        wire_request = service_pb.LaunchRunRequest(
            workflow_key=request.workflow_key,
            source=source,
            inputs=inputs,
            profile=profile,
            idempotency_key=request.idempotency_key,
        )
        # Action-scoped callers deliberately omit lab identity. The server
        # derives lab and principal only from the fenced parent attempt.
        if request.lab_id is not None:
            wire_request.lab_id = str(request.lab_id)
        validate_message_size(wire_request)
        try:
            response = await invoke_unary(
                lambda remaining: self._run_stub.LaunchRun(
                    wire_request,
                    **self._rpc_kwargs(timeout_s=remaining),
                ),
                replay=True,
                deadline_s=self._timeout_s,
                reconnect_grace_seconds=self._reconnect_grace_seconds,
                operation_name="launch Run",
            )
        except grpc.aio.AioRpcError as exc:
            error = _service_error(exc, operation="launch Run")
            if (
                exc.code() == grpc.StatusCode.ALREADY_EXISTS
                or error.error_code == _IDEMPOTENCY_CONFLICT_CODE
            ):
                raise RunIdempotencyConflict(
                    str(error),
                    kind=error.kind,
                    certainty=error.certainty,
                    transport_status=error.transport_status,
                    error_code=error.error_code,
                    field_violations=error.field_violations,
                ) from None
            raise error from None
        return _decode_snapshot(response)

    async def _publish_run_input(
        self,
        request: _LaunchRunRequest,
        _path: str,
        value: Any,
    ) -> value_pb.Value:
        payload, codec, media_type = encode_bulk_value(value)
        blob = artifact_pb.BlobRef(
            blob_id=str(uuid4()),
            content_digest=hashlib.sha256(payload).hexdigest(),
            size_bytes=len(payload),
            codec=codec,
            media_type=media_type,
        )
        prepare = service_pb.PrepareRunInputUploadRequest(value=blob)
        commit = service_pb.CommitRunInputUploadRequest(value=blob)
        if request.lab_id is not None:
            prepare.lab_id = str(request.lab_id)
            commit.lab_id = str(request.lab_id)

        async def publish() -> value_pb.Value:
            # Publication owns recovery across preparation, transfer, and commit.
            # Each RPC sends once; replay keeps the blob identity and refreshes
            # the transfer capability instead of retaining an expiring URL.
            prepared = await self._unary(
                self._run_stub.PrepareRunInputUpload,
                prepare,
                operation="prepare Run input upload",
                replay=False,
            )
            if prepared.upload_required:
                if not prepared.HasField("target"):
                    raise RunProtocolError("Run input upload omitted its transfer capability")
                target = prepared.target
                parsed = urlsplit(target.url)
                if parsed.scheme not in {"http", "https"} or not parsed.netloc:
                    raise RunProtocolError("Run input upload returned an invalid transfer URL")
                with transfer_failures():
                    response = await self._data_client.put(
                        target.url,
                        content=payload,
                        headers={header.name: header.value for header in target.headers},
                        timeout=self._timeout_s,
                    )
                    response.raise_for_status()
            committed = await self._unary(
                self._run_stub.CommitRunInputUpload,
                commit,
                operation="commit Run input upload",
                replay=False,
            )
            if committed != blob:
                raise RunProtocolError("Run input upload committed different content metadata")
            return value_pb.Value(blob_ref=committed)

        return await recover_operation(
            publish,
            reconnect_grace_seconds=self._reconnect_grace_seconds,
            deadline_s=self._timeout_s,
            operation_name="publish Run input",
        )

    async def get_run(self, run_id: UUID) -> RunSnapshot:
        response = await self._unary(
            self._run_stub.GetRun,
            service_pb.GetRunRequest(run_id=str(run_id)),
            operation="get Run",
            replay=True,
        )
        return _decode_snapshot(response)

    def watch_runs(self, run_ids: tuple[UUID, ...]) -> AsyncIterator[RunWatchUpdate]:
        return watch_runs(
            run_ids,
            lambda request: self._run_stub.WatchRuns(request, **self._rpc_kwargs(streaming=True)),
            reconnect_grace_seconds=self._reconnect_grace_seconds,
            timeout_s=self._timeout_s,
        )

    async def get_run_result(self, run_id: UUID) -> RunOutputs:
        outputs = await self._get_named_outputs(run_id)
        entries = await asyncio.gather(
            *(self._decode_named_output_value(output, run_id) for output in outputs)
        )
        try:
            return RunOutputs(entries)
        except (TypeError, ValueError) as exc:
            raise RunProtocolError(f"ListRunOutputs returned invalid named outputs: {exc}") from exc

    async def get_run_output_id(self, run_id: UUID, name: str) -> UUID:
        return self._decode_output_id(await self._get_named_output(run_id, name), run_id)

    async def get_run_output_value(self, run_id: UUID, name: str) -> Any:
        output = await self._get_named_output(run_id, name)
        return (await self._decode_named_output_value(output, run_id))[1]

    async def _get_named_output(self, run_id: UUID, name: str) -> output_pb.NamedExecutionOutput:
        response = await self._unary(
            self._run_stub.GetRunOutput,
            service_pb.GetRunOutputRequest(run_id=str(run_id), name=name),
            operation="get Run output",
            replay=True,
        )
        if not isinstance(response, output_pb.NamedExecutionOutput) or response.name != name:
            raise RunProtocolError("GetRunOutput returned a different output")
        return response

    async def _get_named_outputs(self, run_id: UUID) -> tuple[output_pb.NamedExecutionOutput, ...]:
        outputs: list[output_pb.NamedExecutionOutput] = []
        names: set[str] = set()
        seen_tokens: set[str] = set()
        token: str | None = None
        while True:
            response = await self._unary(
                self._run_stub.ListRunOutputs,
                service_pb.ListRunOutputsRequest(run_id=str(run_id), page_token=token),
                operation="list Run outputs",
                replay=True,
            )
            if not isinstance(response, run_pb.RunOutputPage):
                raise RunProtocolError("ListRunOutputs returned a non-RunOutputPage message")
            result_kind = response.WhichOneof("result")
            if result_kind == "error":
                status = _decode_status(response.error.status)
                failure = _decode_required_failure(response.error.failure)
                raise RunProtocolError(
                    f"ListRunOutputs returned terminal {status.value}: {failure.code}: {failure.message}"
                )
            if result_kind != "outputs":
                raise RunProtocolError("ListRunOutputs returned an empty result")
            for output in response.outputs.outputs:
                if not output.name.strip() or output.name in names:
                    raise RunProtocolError(
                        "ListRunOutputs returned an empty or duplicate output name"
                    )
                names.add(output.name)
                outputs.append(output)
            if not response.outputs.HasField("next_page_token"):
                return tuple(outputs)
            token = response.outputs.next_page_token
            if not token or token in seen_tokens or not response.outputs.outputs:
                raise RunProtocolError("ListRunOutputs pagination did not advance")
            seen_tokens.add(token)

    async def get_run_metric(self, run_id: UUID, name: str) -> float | None:
        response = await self._unary(
            self._run_stub.GetRunMetric,
            service_pb.GetRunMetricRequest(run_id=str(run_id), name=name),
            operation="get Run metric",
            replay=True,
        )
        if not isinstance(response, run_pb.RunMetric):
            raise RunProtocolError("GetRunMetric returned a non-RunMetric message")
        if not response.HasField("value"):
            return None
        value = float(response.value)
        if not math.isfinite(value):
            raise RunProtocolError("GetRunMetric returned a non-finite value")
        return value

    async def pause_run(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        reason: str | None = None,
    ) -> RunSnapshot:
        request = service_pb.PauseRunRequest(
            run_id=str(run_id),
            idempotency_key=idempotency_key,
        )
        if reason is not None:
            request.reason = reason
        response = await self._unary(
            self._run_stub.PauseRun,
            request,
            operation="pause Run",
            replay=True,
        )
        return _decode_snapshot(response)

    async def resume_run(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        input_json: str | None = None,
        expected_review_id: str,
    ) -> RunSnapshot:
        request = service_pb.ResumeRunRequest(
            run_id=str(run_id),
            expected_review_id=expected_review_id,
            idempotency_key=idempotency_key,
        )
        if input_json is not None:
            request.input_json = input_json
        response = await self._unary(
            self._run_stub.ResumeRun,
            request,
            operation="resume Run",
            replay=True,
        )
        return _decode_snapshot(response)

    async def kill_run(self, run_id: UUID, *, idempotency_key: str) -> RunSnapshot:
        response = await self._unary(
            self._run_stub.KillRun,
            service_pb.KillRunRequest(
                run_id=str(run_id),
                idempotency_key=idempotency_key,
            ),
            operation="kill Run",
            replay=True,
        )
        return _decode_snapshot(response)

    async def kill_nodes(
        self,
        run_id: UUID,
        *,
        node_ids: tuple[str, ...],
        idempotency_key: str,
    ) -> RunSnapshot:
        response = await self._unary(
            self._run_stub.KillNodes,
            service_pb.KillNodesRequest(
                run_id=str(run_id),
                idempotency_key=idempotency_key,
                node_ids=node_ids,
            ),
            operation="kill Run nodes",
            replay=True,
        )
        return _decode_snapshot(response)

    async def release_held_nodes(
        self,
        run_id: UUID,
        *,
        node_ids: tuple[str, ...],
        idempotency_key: str,
        input_json: str | None = None,
        expected_review_ids: dict[str, str],
    ) -> RunSnapshot:
        request = service_pb.ReleaseHeldNodesRequest(
            run_id=str(run_id),
            expected_review_ids=expected_review_ids,
            idempotency_key=idempotency_key,
            node_ids=node_ids,
        )
        if input_json is not None:
            request.input_json = input_json
        response = await self._unary(
            self._run_stub.ReleaseHeldNodes,
            request,
            operation="release held Run nodes",
            replay=True,
        )
        return _decode_snapshot(response)

    async def list_runs(
        self,
        *,
        lab_id: UUID | None = None,
        session_id: UUID | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> RunListPage:
        request = service_pb.ListRunsRequest(limit=limit, offset=offset)
        if lab_id is not None:
            request.lab_id = str(lab_id)
        if session_id is not None:
            request.session_id = str(session_id)
        if status is not None:
            request.status = status
        response = await self._unary(
            self._run_stub.ListRuns,
            request,
            operation="list Runs",
            replay=True,
        )
        if not isinstance(response, service_pb.ListRunsResponse):
            raise RunProtocolError("ListRuns returned a non-ListRunsResponse message")
        return RunListPage(
            runs=[_decode_run_summary(item) for item in response.runs],
            total=int(response.total),
            has_more=bool(response.has_more),
        )

    async def fail_run(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        error_message: str | None = None,
    ) -> RunSnapshot:
        request = service_pb.FailRunRequest(
            run_id=str(run_id),
            idempotency_key=idempotency_key,
        )
        if error_message is not None:
            request.error_message = error_message
        response = await self._unary(
            self._run_stub.FailRun,
            request,
            operation="fail Run",
            replay=True,
        )
        return _decode_snapshot(response)

    async def delete_run(self, run_id: UUID, *, lab_id: UUID, idempotency_key: str) -> UUID:
        response = await self._unary(
            self._run_stub.DeleteRun,
            service_pb.DeleteRunRequest(
                run_id=str(run_id), lab_id=str(lab_id), idempotency_key=idempotency_key
            ),
            operation="delete Run",
            replay=True,
        )
        if not isinstance(response, service_pb.DeleteRunResponse):
            raise RunProtocolError("DeleteRun returned a non-DeleteRunResponse message")
        return _wire_uuid(response.run_id, field_name="DeleteRunResponse.run_id")

    async def _decode_named_output_value(
        self,
        named: output_pb.NamedExecutionOutput,
        run_id: UUID,
    ) -> tuple[str, Any]:
        self._decode_output_id(named, run_id)
        return named.name, await self._decode_output_value(named.name, named.output)

    @staticmethod
    def _decode_output_id(
        named: output_pb.NamedExecutionOutput,
        run_id: UUID,
    ) -> UUID:
        name = named.name
        if not name.strip():
            raise RunProtocolError("Run output descriptor has an empty name")
        if not named.HasField("output"):
            raise RunProtocolError(f"Run output '{name}' omitted its occurrence")
        occurrence = named.output
        if not occurrence.HasField("value"):
            raise RunProtocolError(f"Run output '{name}' omitted its value")
        if occurrence.resolution_origin not in _OUTPUT_ORIGINS:
            raise RunProtocolError(f"Run output '{name}' used an unknown resolution origin")
        output_id = _wire_uuid(
            occurrence.execution_output_id,
            field_name=f"Run output '{name}' execution_output_id",
        )
        output_run_id = _wire_uuid(
            occurrence.run_id,
            field_name=f"Run output '{name}' run_id",
        )
        if occurrence.HasField("execution_attempt_id"):
            _wire_uuid(
                occurrence.execution_attempt_id,
                field_name=f"Run output '{name}' execution_attempt_id",
            )
        if occurrence.HasField("source_execution_output_id"):
            _wire_uuid(
                occurrence.source_execution_output_id,
                field_name=f"Run output '{name}' source_execution_output_id",
            )
        if not occurrence.node_id.strip():
            raise RunProtocolError(f"Run output '{name}' occurrence omitted its node ID")
        if occurrence.output_name != name:
            raise RunProtocolError(
                f"Run output '{name}' occurrence named itself '{occurrence.output_name}'"
            )
        if output_run_id != run_id:
            raise RunProtocolError(f"Run output '{name}' belongs to a different Run")
        return output_id

    async def _decode_output_value(
        self,
        name: str,
        occurrence: output_pb.ExecutionOutput,
    ) -> Any:
        # Hydration owns retries across capability acquisition and transfer.
        # Inner reads send once so they cannot multiply a standalone allowance.
        async def acquire(
            blob_id: str, value_path: tuple[str, ...]
        ) -> artifact_pb.TransferCapability:
            capability = await self._unary(
                self._run_stub.AcquireOutputDownload,
                service_pb.AcquireOutputDownloadRequest(
                    execution_output_id=occurrence.execution_output_id,
                    blob_id=blob_id,
                    value_path=value_path[1:],
                ),
                operation=f"acquire Run output '{name}' download",
                replay=False,
            )
            if not isinstance(capability, artifact_pb.TransferCapability):
                raise RunProtocolError(
                    "AcquireOutputDownload returned a non-TransferCapability message"
                )
            return capability

        async def read_page(value_path: tuple[str, ...], item_index: int) -> value_pb.ListPage:
            page = await self._unary(
                self._run_stub.ReadOutputListPage,
                service_pb.ReadOutputListPageRequest(
                    execution_output_id=occurrence.execution_output_id,
                    value_path=value_path[1:],
                    item_index=item_index,
                ),
                operation=f"read Run output '{name}' list page",
                replay=False,
            )
            if not isinstance(page, value_pb.ListPage):
                raise RunProtocolError("ReadOutputListPage returned a non-ListPage message")
            return page

        async def hydrate() -> Any:
            return await hydrate_value(
                occurrence.value,
                field_name=f"Run output '{name}'",
                acquire=acquire,
                data_client=self._data_client,
                read_list_page=read_page,
                value_path=(occurrence.execution_output_id,),
            )

        try:
            return await recover_operation(
                hydrate,
                reconnect_grace_seconds=self._reconnect_grace_seconds,
                deadline_s=self._timeout_s,
                operation_name=f"download Run output '{name}'",
            )
        except ProtoValueError as exc:
            raise RunProtocolError(str(exc)) from exc
        except FailureError as exc:
            raise RunTransportError(
                str(exc),
                kind=exc.kind,
                certainty=exc.certainty,
                retryable=exc.retryable,
                error_code=exc.failure.code,
                transport_status="data_download",
            ) from exc


__all__ = ["GrpcRunTransport"]
