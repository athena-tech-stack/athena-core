"""Disposable Python user-code worker for Athena's typed BlockWorkerService."""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import inspect
import logging
import os
import sys
import traceback
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any
from uuid import UUID

import grpc
import httpx

from athena._failure import FailureError
from athena._proto.common.v1 import errors_pb2 as errors_pb
from athena._proto.execution.v1 import output_pb2 as execution_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._retry import recover_operation
from athena._structured_values import InlineBudget, ValueSizeError, validate_message_size
from athena._value_codec import encode_value
from athena._value_tree import concrete_tree, encode_tree, path_segment
from athena.block_worker_client import (
    BlockWorkerClient,
    BlockWorkerClientError,
    connect_block_worker_from_environment,
)
from athena.client import AthenaClient
from athena.context import (
    ArtifactData,
    BlockContext,
    RegisteredArtifact,
    _write_upload_target,
)
from athena.decorators import block_target, get_block_spec, normalize_block_result
from athena.grpc_channel import grpc_channel_for_http_url
from athena.module_loading import candidate_import_roots, prepend_sys_path
from athena.run_transport import GrpcRunTransport
from athena.runs import PublishedCommitWorkflowSource, RunManager
from athena.runtime import (
    BlockRuntimeContext,
    _RuntimeCallOutput,
    activate_block_runtime_context,
)
from athena.session_transport import GrpcSessionTransport
from athena.value_wire import (
    encode_bulk_value,
    hydrate_value,
)

logger = logging.getLogger(__name__)

CONTROL_ENDPOINT_ENV = "ATHENA_CONTROL_ENDPOINT"
_CONTROL_QUEUE_CAPACITY = 8


def _load_entrypoint(file_path: str, entrypoint: str) -> Any:
    full_path = Path(file_path)
    if not full_path.exists():
        raise FileNotFoundError(f"Block file not found: {full_path}")
    if not full_path.is_file():
        raise ValueError(f"Block path must be a regular file: {full_path}")

    module_name = f"athena_block_{full_path.stem}"
    with prepend_sys_path(candidate_import_roots(full_path)):
        spec = importlib.util.spec_from_file_location(module_name, full_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Could not load module from {full_path}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
    if not hasattr(module, entrypoint):
        raise AttributeError(f"Entrypoint '{entrypoint}' not found in {file_path}")
    return getattr(module, entrypoint)


def _control_endpoint() -> str:
    endpoint = os.environ.get(CONTROL_ENDPOINT_ENV, "").strip()
    if not endpoint:
        raise RuntimeError(f"{CONTROL_ENDPOINT_ENV} must be set")
    return endpoint


def _attempt_metadata(
    attempt: block_pb.AttemptBinding,
) -> tuple[tuple[str, str], ...]:
    if (
        not attempt.dispatch_token
        or not attempt.dispatch_id
        or not attempt.execution_attempt_id
        or not attempt.compute_endpoint_id
        or not attempt.compute_endpoint_backend_id
    ):
        raise RuntimeError("Block task contains an incomplete AttemptBinding")
    return (
        ("authorization", f"Bearer {attempt.dispatch_token}"),
        ("x-athena-dispatch-id", attempt.dispatch_id),
        ("x-athena-execution-attempt-id", attempt.execution_attempt_id),
        ("x-athena-compute-endpoint-id", attempt.compute_endpoint_id),
        (
            "x-athena-compute-endpoint-backend-id",
            attempt.compute_endpoint_backend_id,
        ),
    )


@asynccontextmanager
async def _attempt_athena_client(
    task: block_pb.BlockTaskDescriptor,
    data_client: httpx.AsyncClient,
) -> AsyncIterator[AthenaClient]:
    """Own one typed endpoint task's canonical Athena resource client."""

    if not task.HasField("runner_reconnect_grace_seconds"):
        raise RuntimeError("Block task omitted its reconnect-grace policy")
    if not task.HasField("attempt"):
        raise RuntimeError("Block task omitted AttemptBinding")
    if not task.HasField("code_ref"):
        raise RuntimeError("Block task omitted exact CodeRef")
    if not task.code_ref.repo_url or not task.code_ref.commit_sha:
        raise RuntimeError("Block task CodeRef is incomplete")

    channel = grpc_channel_for_http_url(
        _control_endpoint(),
        field_name=CONTROL_ENDPOINT_ENV,
    )
    athena_client: AthenaClient | None = None
    try:
        metadata = _attempt_metadata(task.attempt)
        transport = GrpcRunTransport(
            channel,
            data_client=data_client,
            metadata=metadata,
            reconnect_grace_seconds=task.runner_reconnect_grace_seconds,
        )
        run_manager = RunManager(
            transport=transport,
            lab_id=None,
            default_source=PublishedCommitWorkflowSource(
                repo_url=task.code_ref.repo_url,
                commit_sha=task.code_ref.commit_sha,
            ),
        )
        session_transport = GrpcSessionTransport(
            channel,
            metadata=metadata,
            reconnect_grace_seconds=task.runner_reconnect_grace_seconds,
        )
        task_lab_id = UUID(task.lab_id) if task.HasField("lab_id") and task.lab_id.strip() else None
        athena_client = AthenaClient(
            _runs=run_manager,
            _session_transport=session_transport,
            _lab_id=task_lab_id,
            _mode="attempt",
        )
        yield athena_client
    finally:
        try:
            if athena_client is not None:
                await athena_client._aclose()
        finally:
            await channel.close()


async def _read_task_inputs(
    worker: BlockWorkerClient,
    task: block_pb.BlockTaskDescriptor,
    data_client: httpx.AsyncClient,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, str]]:
    config: dict[str, Any] = {}
    inputs: dict[str, Any] = {}
    secrets: dict[str, str] = {}
    destinations = {
        block_pb.TASK_INPUT_KIND_CONFIG: config,
        block_pb.TASK_INPUT_KIND_INPUT: inputs,
        block_pb.TASK_INPUT_KIND_SECRET: secrets,
        block_pb.TASK_INPUT_KIND_SECRET_ENVIRONMENT: secrets,
        block_pb.TASK_INPUT_KIND_SECRET_FILE: secrets,
    }
    async for descriptor in worker.read_task_inputs(task.task_id):
        destination = destinations.get(descriptor.kind)
        if destination is None:
            raise RuntimeError(
                f"Task input {descriptor.name!r} has an unknown kind {descriptor.kind}"
            )
        if not descriptor.name or descriptor.name in destination:
            raise RuntimeError("Task inputs contain an empty or duplicate name for one kind")
        if not descriptor.HasField("value"):
            raise RuntimeError(f"Task input {descriptor.name!r} omitted its typed Value")

        async def acquire(
            blob_id: str, value_path: tuple[str, ...]
        ) -> artifact_pb.TransferCapability:
            return await worker.acquire_input_download(
                task_id=task.task_id,
                blob_id=blob_id,
                value_path=value_path,
            )

        async def read_page(value_path: tuple[str, ...], item_index: int) -> value_pb.ListPage:
            return await worker.read_input_list_page(
                task_id=task.task_id, value_path=value_path, item_index=item_index
            )

        async def hydrate(descriptor: block_pb.TaskInputDescriptor = descriptor) -> Any:
            return await hydrate_value(
                descriptor.value,
                field_name=f"task input {descriptor.name!r}",
                acquire=acquire,
                data_client=data_client,
                read_list_page=read_page,
            )

        value = await recover_operation(
            hydrate, reconnect_grace_seconds=task.runner_reconnect_grace_seconds
        )
        if descriptor.kind == block_pb.TASK_INPUT_KIND_SECRET_ENVIRONMENT:
            if not isinstance(value, str) or not value or "=" in value or "\0" in value:
                raise RuntimeError(
                    f"Task secret {descriptor.name!r} has an invalid environment source"
                )
            if value not in os.environ:
                raise RuntimeError(f"Kubernetes secret for {descriptor.name!r} was not supplied")
            secrets[descriptor.name] = os.environ[value]
        elif descriptor.kind == block_pb.TASK_INPUT_KIND_SECRET_FILE:
            if not isinstance(value, str) or not value.startswith("/") or "\0" in value:
                raise RuntimeError(f"Task secret {descriptor.name!r} has an invalid file source")
            try:
                secrets[descriptor.name] = Path(value).read_bytes().decode("utf-8")
            except (OSError, UnicodeError):
                # Filesystem and decoding errors can contain secret bytes. The
                # worker reports only the logical declaration to the server.
                raise RuntimeError(
                    f"Kubernetes secret file for {descriptor.name!r} could not be read as UTF-8"
                ) from None
        elif descriptor.kind == block_pb.TASK_INPUT_KIND_SECRET:
            if not isinstance(value, str):
                raise RuntimeError(f"Task secret {descriptor.name!r} must be a string")
            secrets[descriptor.name] = value
        else:
            destination[descriptor.name] = value
    return config, inputs, secrets


async def _publish_runtime_input(
    worker: BlockWorkerClient,
    task_id: str,
    call_key: str,
    input_name: str,
    value: Any,
) -> execution_pb.RuntimeInput:
    # The binding already encoded containers, control values, and references.
    # Only an opaque leaf reaches this attempt-owned upload transaction.
    payload, codec, media_type = encode_bulk_value(value)
    digest = hashlib.sha256(payload).digest()

    async def _upload_once() -> block_pb.PrepareRuntimeCallInputUploadResponse:
        prepared = await worker.prepare_runtime_call_input_upload(
            task_id=task_id,
            call_key=call_key,
            input_name=input_name,
            byte_length=len(payload),
            sha256=digest,
            media_type=media_type,
            codec=codec,
        )
        if prepared.HasField("committed_input"):
            if prepared.upload_required:
                raise RuntimeError(
                    "Runtime input prepare returned committed_input while requiring upload"
                )
            return prepared
        if not prepared.upload_required:
            raise RuntimeError("Runtime input prepare skipped upload without a committed input")
        await _write_upload_target(prepared, payload, media_type=media_type)
        return prepared

    prepared = await recover_operation(
        _upload_once,
        reconnect_grace_seconds=worker.reconnect_grace_seconds,
    )
    if prepared.HasField("committed_input"):
        return prepared.committed_input
    return await worker.commit_runtime_call_input_upload(
        task_id=task_id,
        call_key=call_key,
        input_name=input_name,
        input_upload_id=prepared.input_upload_id,
    )


async def _publish_output(
    worker: BlockWorkerClient,
    task_id: str,
    output_name: str,
    value: Any,
    *,
    reconnect_grace_seconds: int,
    budget: InlineBudget | None = None,
) -> block_pb.NamedBlockOutput:
    async def publish_leaf(path: str, item: Any) -> value_pb.Value:
        if isinstance(item, RegisteredArtifact):
            raise ValueError(
                "Blocks must return artifact.as_ref() or artifact.as_data(), not "
                "a bare RegisteredArtifact."
            )
        return await _publish_output_leaf(
            worker, task_id, path, item, reconnect_grace_seconds=reconnect_grace_seconds
        )

    tree = await encode_tree(
        value,
        path=path_segment(output_name),
        publish_leaf=publish_leaf,
        allow_output_refs=False,
        budget=budget,
    )
    return block_pb.NamedBlockOutput(name=output_name, value=concrete_tree(tree))


async def _publish_output_leaf(
    worker: BlockWorkerClient,
    task_id: str,
    output_path: str,
    value: Any,
    *,
    reconnect_grace_seconds: int,
) -> value_pb.Value:
    """Publish one opaque payload; the preparation owns its provenance."""
    source_artifact_id: str | None = None
    codec: str
    if isinstance(value, ArtifactData):
        artifact = value.artifact
        wire = artifact._wire
        if (
            wire is None
            or not wire.HasField("artifact")
            or not wire.artifact.HasField("content")
            or artifact.format is None
        ):
            raise ValueError("Artifact data delivery omitted managed content metadata")
        content = wire.artifact.content
        source_artifact_id = str(artifact.artifact_id)
        payload = b""
        codec = artifact.format
        media_type = artifact.mime_type
        byte_length = content.size_bytes
        try:
            digest = bytes.fromhex(content.content_digest)
        except ValueError as error:
            raise ValueError("Artifact data delivery has an invalid content digest") from error
    else:
        payload, codec, media_type = encode_bulk_value(value)
        byte_length = len(payload)
        digest = hashlib.sha256(payload).digest()

    async def publish() -> value_pb.Value:
        prepared = await worker.prepare_output(
            task_id=task_id,
            output_name=output_path,
            kind=block_pb.OUTPUT_KIND_VALUE,
            byte_length=byte_length,
            sha256=digest,
            media_type=media_type,
            codec=codec,
            source_artifact_id=source_artifact_id,
        )
        if source_artifact_id is not None:
            if prepared.upload_required:
                raise RuntimeError(
                    "Managed artifact output unexpectedly requested a duplicate upload"
                )
        elif prepared.upload_required:
            await _write_upload_target(prepared, payload, media_type=media_type)
        else:
            # Content-addressed upload deduplication is valid; CommitOutput remains
            # the exact attempt/output occurrence transition.
            pass
        committed = await worker.commit_output(
            task_id=task_id,
            output_upload_id=prepared.output_upload_id,
            byte_length=byte_length,
            sha256=digest,
        )
        if committed.WhichOneof("published") != "value":
            raise RuntimeError("Value output commit returned an ArtifactRef")
        return committed.value

    return await recover_operation(publish, reconnect_grace_seconds=reconnect_grace_seconds)


async def _execute_task(
    worker: BlockWorkerClient,
    task: block_pb.BlockTaskDescriptor,
    data_client: httpx.AsyncClient,
) -> block_pb.BlockCompletion:
    if not task.HasField("runner_reconnect_grace_seconds"):
        raise ValueError("Worker task omitted its reconnect-grace policy")
    reconnect_grace_seconds = task.runner_reconnect_grace_seconds
    if not task.task_id or not task.run_id or not task.node_id:
        raise RuntimeError("Block task identity is incomplete")
    config, inputs, secrets = await _read_task_inputs(worker, task, data_client)
    entrypoint = _load_entrypoint(task.file_path, task.entrypoint)
    block_spec = get_block_spec(entrypoint)
    if block_spec is None:
        raise RuntimeError(f"Entrypoint '{task.entrypoint}' is not an Athena block")

    task_lab_id = UUID(task.lab_id) if task.HasField("lab_id") and task.lab_id.strip() else None
    async with (
        _attempt_athena_client(task, data_client) as athena_client,
        BlockContext(
            run_id=UUID(task.run_id),
            node_id=task.node_id,
            lab_id=task_lab_id,
            inputs=inputs,
            config=config,
            secrets=secrets,
            worker=worker,
            task_id=task.task_id,
            data_client=data_client,
            athena=athena_client,
        ) as context,
    ):

        async def publish_runtime_input(
            call_key: str,
            input_name: str,
            value: Any,
        ) -> execution_pb.RuntimeInput:
            return await _publish_runtime_input(
                worker,
                task.task_id,
                call_key,
                input_name,
                value,
            )

        async def hydrate_runtime_output(output: _RuntimeCallOutput) -> Any:
            async def acquire(
                blob_id: str, value_path: tuple[str, ...]
            ) -> artifact_pb.TransferCapability:
                return await worker.acquire_input_download(
                    task_id=task.task_id,
                    blob_id=blob_id,
                    value_path=value_path,
                )

            async def read_page(value_path: tuple[str, ...], item_index: int) -> value_pb.ListPage:
                return await worker.read_input_list_page(
                    task_id=task.task_id, value_path=value_path, item_index=item_index
                )

            async def hydrate() -> Any:
                return await hydrate_value(
                    output.value,
                    field_name=(f"runtime output {output.execution_output_id}"),
                    acquire=acquire,
                    data_client=data_client,
                    read_list_page=read_page,
                    value_path=(str(output.execution_output_id),),
                )

            return await recover_operation(hydrate, reconnect_grace_seconds=reconnect_grace_seconds)

        async def serialize_expansion_value(value: Any) -> value_pb.Value:
            try:
                identity_bytes = encode_value(
                    value,
                    path="adaptive expansion value",
                ).SerializeToString(deterministic=True)
            except (TypeError, ValueError):
                payload, codec, media_type = encode_bulk_value(value)
                identity_bytes = value_pb.Value(
                    encoded_value=value_pb.EncodedValue(
                        codec=codec,
                        media_type=media_type,
                        inline_bytes=payload,
                    )
                ).SerializeToString(deterministic=True)
            digest = hashlib.sha256(identity_bytes).hexdigest()[:24]
            published = await _publish_output(
                worker,
                task.task_id,
                f"__athena_expansion_{digest}",
                value,
                reconnect_grace_seconds=reconnect_grace_seconds,
            )
            return published.value

        runtime_context = BlockRuntimeContext(
            worker=worker,
            task_id=task.task_id,
            publish_input=publish_runtime_input,
            hydrate_output=hydrate_runtime_output,
            serialize_expansion_value=serialize_expansion_value,
            workspace_path=Path.cwd(),
            athena=athena_client,
        )
        try:
            with activate_block_runtime_context(runtime_context):
                result = block_target(entrypoint)(context, **inputs)
                if inspect.isawaitable(result):
                    result = await result
            outputs = normalize_block_result(result, spec=block_spec)
            expansion = await runtime_context.completion_for(outputs)
            if expansion is not None:
                return block_pb.BlockCompletion(expansion=expansion)
        except BaseException:
            await runtime_context.abort()
            raise

    budget = InlineBudget()
    published = [
        await _publish_output(
            worker,
            task.task_id,
            name,
            value,
            reconnect_grace_seconds=reconnect_grace_seconds,
            budget=budget,
        )
        for name, value in outputs.items()
    ]
    completion = block_pb.BlockCompletion(outputs=block_pb.BlockOutputs(outputs=published))
    validate_message_size(completion)
    return completion


async def _finish_attempt(
    worker: BlockWorkerClient,
    task: block_pb.BlockTaskDescriptor,
    outcome: block_pb.BlockCompletion | block_pb.BlockFailure | block_pb.BlockCancelled,
) -> int:
    # The client owns bounded replay of this exact outcome. The harness captures
    # user execution once and never starts a second reporting recovery budget.
    if isinstance(outcome, block_pb.BlockCompletion):
        return await worker.finish_attempt(task_id=task.task_id, completed=outcome)
    if isinstance(outcome, block_pb.BlockFailure):
        return await worker.finish_attempt(task_id=task.task_id, failed=outcome)
    return await worker.finish_attempt(task_id=task.task_id, cancelled=outcome)


async def _execute_and_finish(
    worker: BlockWorkerClient,
    task: block_pb.BlockTaskDescriptor,
    data_client: httpx.AsyncClient,
) -> None:
    outcome: block_pb.BlockCompletion | block_pb.BlockFailure
    try:
        outcome = await _execute_task(worker, task, data_client)
    except asyncio.CancelledError:
        raise
    except BaseException as error:
        logger.exception("Block task %s failed", task.task_id)
        outcome = block_pb.BlockFailure(
            failure=error.failure
            if isinstance(error, FailureError)
            else errors_pb.Failure(
                kind=errors_pb.FAILURE_KIND_INTERNAL,
                code=type(error).__name__,
                message=str(error).strip() or type(error).__name__,
                retryable=False,
                certainty=errors_pb.FAILURE_CERTAINTY_KNOWN,
            ),
            traceback="".join(
                traceback.format_exception(
                    type(error),
                    error,
                    error.__traceback__,
                )
            ),
        )
        # This is a terminal block outcome, not a request to repeat the failed
        # inner operation. Only the execution supervisor owns system redispatch.
        outcome.failure.retryable = False
    try:
        disposition = await _finish_attempt(worker, task, outcome)
    except ValueSizeError as error:
        # A preflight rejection occurs before any completion RPC is sent.
        # Report it through the existing terminal failure path.
        disposition = await _finish_attempt(
            worker,
            task,
            block_pb.BlockFailure(
                failure=errors_pb.Failure(
                    kind=errors_pb.FAILURE_KIND_INTERNAL,
                    code="execution_value_too_large",
                    message=str(error),
                    retryable=False,
                    certainty=errors_pb.FAILURE_CERTAINTY_KNOWN,
                )
            ),
        )
    if disposition == block_pb.FINISH_DISPOSITION_STALE_REJECTED:
        raise RuntimeError("Block outcome was rejected by the attempt fence")


async def _read_control(
    control: Any,
    queue: asyncio.Queue[Any],
) -> None:
    try:
        async for response in control:
            await queue.put(response)
    except BaseException as error:
        await queue.put(error)
    finally:
        await queue.put(None)


async def _cancel_active(
    worker: BlockWorkerClient,
    task: block_pb.BlockTaskDescriptor,
    execution: asyncio.Task[None],
    reason: str,
    *,
    best_effort_finish: bool = False,
) -> None:
    execution.cancel()
    await asyncio.gather(execution, return_exceptions=True)
    if best_effort_finish:
        try:
            disposition = await asyncio.wait_for(
                _finish_attempt(
                    worker,
                    task,
                    block_pb.BlockCancelled(reason=reason),
                ),
                timeout=5.0,
            )
        except Exception as error:  # noqa: BLE001 - control transport is already lost
            logger.warning(
                "Best-effort cancellation finish for task %s failed after transport loss: %s",
                task.task_id,
                error,
            )
            return
    else:
        disposition = await _finish_attempt(
            worker,
            task,
            block_pb.BlockCancelled(reason=reason),
        )
    if disposition == block_pb.FINISH_DISPOSITION_STALE_REJECTED:
        logger.info("Cancellation for stale task %s was fenced", task.task_id)


async def _run_worker() -> None:
    worker = await connect_block_worker_from_environment()
    queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=_CONTROL_QUEUE_CAPACITY)
    active_descriptor: block_pb.BlockTaskDescriptor | None = None
    execution: asyncio.Task[None] | None = None
    reader: asyncio.Task[None] | None = None
    control = None
    data_client = httpx.AsyncClient(timeout=30.0)
    try:
        control = await worker.open_assignment_control()
        reader = asyncio.create_task(_read_control(control, queue))
        while True:
            queue_wait = asyncio.create_task(queue.get())
            waiters: set[asyncio.Task[Any]] = {queue_wait}
            if execution is not None:
                waiters.add(execution)
            done, _ = await asyncio.wait(
                waiters,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if execution is not None and execution in done:
                if queue_wait not in done:
                    queue_wait.cancel()
                    await asyncio.gather(queue_wait, return_exceptions=True)
                await execution
                break

            message = queue_wait.result()
            if message is None:
                if execution is not None and active_descriptor is not None:
                    await _cancel_active(
                        worker,
                        active_descriptor,
                        execution,
                        "assignment_control_closed",
                        best_effort_finish=True,
                    )
                raise RuntimeError("Block worker AssignmentControl stream closed")
            if isinstance(message, BaseException):
                if execution is not None and active_descriptor is not None:
                    await _cancel_active(
                        worker,
                        active_descriptor,
                        execution,
                        "worker_transport_failed",
                        best_effort_finish=True,
                    )
                raise message

            body = message.WhichOneof("body")
            if body == "assign_task":
                task = message.assign_task.task
                if execution is not None:
                    raise RuntimeError("Worker received an assignment while already busy")
                active_descriptor = block_pb.BlockTaskDescriptor()
                active_descriptor.CopyFrom(task)
                execution = asyncio.create_task(
                    _execute_and_finish(worker, active_descriptor, data_client)
                )
                continue
            if body == "cancel_task":
                if (
                    execution is not None
                    and active_descriptor is not None
                    and message.cancel_task.task_id == active_descriptor.task_id
                ):
                    await _cancel_active(
                        worker,
                        active_descriptor,
                        execution,
                        message.cancel_task.reason or "cancelled",
                    )
                    break
                continue
            if body == "drain":
                if execution is None:
                    break
                grace = message.drain.grace_seconds
                try:
                    await asyncio.wait_for(
                        asyncio.shield(execution),
                        timeout=float(grace),
                    )
                except TimeoutError:
                    assert active_descriptor is not None
                    await _cancel_active(
                        worker,
                        active_descriptor,
                        execution,
                        "worker_draining",
                    )
                break
            raise RuntimeError("AssignmentControl returned an unknown frame")
    finally:
        if execution is not None and not execution.done():
            execution.cancel()
            await asyncio.gather(execution, return_exceptions=True)
        if reader is not None:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
        if control is not None:
            with suppress(Exception):
                await control.close()
        try:
            await data_client.aclose()
        finally:
            await worker.close()


def _configure_worker_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def main() -> None:
    _configure_worker_logging()
    if len(sys.argv) != 1:
        print("Usage: python -m athena.harness", file=sys.stderr)
        raise SystemExit(2)
    try:
        asyncio.run(_run_worker())
    except (BlockWorkerClientError, FailureError, grpc.RpcError, RuntimeError) as error:
        logger.error("Athena Block worker failed: %s", error)
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
