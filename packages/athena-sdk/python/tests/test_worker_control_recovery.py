from __future__ import annotations

import asyncio

import grpc
import pytest

from athena._failure import FailureError
from athena._proto.runtime.block.v1 import block_worker_pb2 as pb
from athena.block_worker_client import BlockWorkerClientError, BlockWorkerControl


class Stream:
    def __init__(self, *items):
        self.items = iter(items)
        self.cancelled = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        item = next(self.items, None)
        if item is None:
            raise StopAsyncIteration
        if isinstance(item, BaseException):
            raise item
        return item

    def cancel(self):
        self.cancelled = True


def assignment(task_id="attempt", grace=3600):
    return pb.AssignmentControlResponse(
        assign_task=pb.AssignBlockTask(
            task=pb.BlockTaskDescriptor(
                task_id=task_id,
                runner_reconnect_grace_seconds=grace,
            )
        )
    )


def unavailable():
    return grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, details="Hosted offline")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status", [None, grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.INTERNAL, grpc.StatusCode.UNKNOWN]
)
async def test_remote_reconnect_readmits_same_task_without_reexecution(monkeypatch, status):
    def interruption():
        return grpc.aio.AioRpcError(
            status or grpc.StatusCode.UNAVAILABLE,
            details="Stream removed (RST_STREAM (Received RST_STREAM with error code 2))",
        )

    first = Stream(assignment(), *([interruption()] if status else []))
    rejected = Stream(interruption())
    cancellation = pb.AssignmentControlResponse(cancel_task=pb.CancelBlockTask(task_id="attempt"))
    restored = Stream(assignment(), cancellation)
    streams = iter([rejected, restored])
    delays = []

    async def wait(delay):
        delays.append(delay)

    monkeypatch.setattr("athena._retry._sleep", wait)
    control = BlockWorkerControl(first, reconnect=lambda: next(streams))
    responses = control.__aiter__()
    assert (await anext(responses)).WhichOneof("body") == "assign_task"
    assert await anext(responses) == cancellation
    assert delays == [1.0, 2.0]
    assert first.cancelled
    await control.close()
    assert restored.cancelled


@pytest.mark.asyncio
async def test_remote_reconnect_rejects_changed_attempt():
    replacement = Stream(assignment("replacement"))
    control = BlockWorkerControl(Stream(assignment(), unavailable()), reconnect=lambda: replacement)
    responses = control.__aiter__()
    await anext(responses)
    with pytest.raises(BlockWorkerClientError, match="changed the active task"):
        await anext(responses)
    assert replacement.cancelled


@pytest.mark.asyncio
async def test_remote_reconnect_stops_at_stale_fence():
    stale = Stream(grpc.aio.AioRpcError(grpc.StatusCode.FAILED_PRECONDITION, details="stale"))
    control = BlockWorkerControl(Stream(assignment(), unavailable()), reconnect=lambda: stale)
    responses = control.__aiter__()
    await anext(responses)
    with pytest.raises(FailureError) as raised:
        await anext(responses)
    assert not raised.value.retryable


@pytest.mark.asyncio
async def test_local_control_loss_does_not_adopt_a_restarted_endpoint():
    control = BlockWorkerControl(Stream(assignment(), unavailable()))
    responses = control.__aiter__()
    await anext(responses)
    with pytest.raises(FailureError):
        await anext(responses)


@pytest.mark.asyncio
async def test_remote_control_recovery_is_cancellable(monkeypatch):
    waiting = asyncio.Event()

    async def wait(_delay):
        waiting.set()
        await asyncio.Future()

    monkeypatch.setattr("athena._retry._sleep", wait)
    control = BlockWorkerControl(
        Stream(assignment(), unavailable()), reconnect=lambda: Stream(unavailable())
    )
    responses = control.__aiter__()
    await anext(responses)
    pending = asyncio.create_task(anext(responses))
    await waiting.wait()
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    await control.close()


@pytest.mark.parametrize("resumable", [False, True])
@pytest.mark.parametrize("structured", [False, True])
def test_stream_policy_preserves_server_failures_and_unary_policy(resumable, structured):
    from google.protobuf.any_pb2 import Any
    from google.rpc.status_pb2 import Status

    from athena._failure import failure_value
    from athena._grpc_errors import grpc_failure_value

    metadata = grpc.aio.Metadata()
    if structured:
        detail = Any()
        detail.Pack(
            failure_value(
                kind="internal",
                certainty="known",
                code="worker_failed",
                message="server rejected execution",
                retryable=False,
            )
        )
        status = Status(code=13, message="server rejected execution", details=[detail])
        metadata = grpc.aio.Metadata(("grpc-status-details-bin", status.SerializeToString()))
    error = grpc.aio.AioRpcError(
        grpc.StatusCode.INTERNAL,
        trailing_metadata=metadata,
        details="stream reset",
    )
    failure = grpc_failure_value(error, operation="test", resumable_stream=resumable)
    assert failure.retryable == (resumable and not structured)
    assert grpc_failure_value(
        error, operation="PublishEvents", resumable_stream=True
    ).retryable == (not structured)


@pytest.mark.asyncio
async def test_worker_execution_survives_control_reset_without_reexecution(monkeypatch):
    from athena.harness import _run_worker

    started = asyncio.Event()
    restored = asyncio.Event()
    executions = []

    class Initial(Stream):
        async def __aiter_responses(self):
            yield assignment(grace=60)
            await started.wait()
            raise grpc.aio.AioRpcError(grpc.StatusCode.INTERNAL, details="RST_STREAM error code 2")

        def __aiter__(self):
            return self.__aiter_responses()

    class Restored:
        def __aiter__(self):
            return self.responses()

        async def responses(self):
            yield assignment(grace=60)
            restored.set()
            await asyncio.Future()

        def cancel(self):
            pass

    control = BlockWorkerControl(Initial(), reconnect=Restored)

    class Worker:
        async def open_assignment_control(self):
            return control

        async def close(self):
            await control.close()

    async def connect():
        return Worker()

    async def execute(_worker, task, _data_client):
        executions.append(task.task_id)
        started.set()
        await restored.wait()
        executions.append("completed")

    monkeypatch.setattr("athena.harness.connect_block_worker_from_environment", connect)
    monkeypatch.setattr("athena.harness._execute_and_finish", execute)
    await asyncio.wait_for(_run_worker(), timeout=2)
    assert executions == ["attempt", "completed"]


@pytest.mark.asyncio
@pytest.mark.parametrize("clean_eof", [False, True])
async def test_first_reconnect_is_bounded_by_grace_and_cancels_pending_stream(
    clean_eof, monkeypatch
):
    monkeypatch.setattr("athena._retry.random.uniform", lambda low, _high: low)

    class Hanging(Stream):
        async def __anext__(self):
            await asyncio.Future()

    pending = Hanging()
    control = BlockWorkerControl(
        Stream(assignment(grace=1), *([] if clean_eof else [unavailable()])),
        reconnect=lambda: pending,
    )
    responses = control.__aiter__()
    await anext(responses)
    with pytest.raises(FailureError):
        await asyncio.wait_for(anext(responses), timeout=3)
    assert pending.cancelled
    await control.close()


@pytest.fixture(autouse=True)
def deterministic_retry_jitter(monkeypatch):
    monkeypatch.setattr("athena._retry.random.uniform", lambda _low, high: high)
