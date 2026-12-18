from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import grpc
import httpx
import pytest

from athena import harness
from athena._failure import FailureError, failure_value
from athena._proto.runtime.block.v1 import block_worker_pb2 as pb
from athena._retry import WorkerRecoveryExhausted, recover_operation

from .test_block_worker_client import _client, _remote_environment, _Stub, _Unary


@pytest.mark.asyncio
async def test_assignment_captures_an_immutable_recovery_budget():
    from athena.block_worker_client import BlockWorkerControl

    from .test_worker_control_recovery import Stream, assignment

    worker, _ = _client(_remote_environment(), _Stub())
    frame = assignment(task_id="task-a", grace=7)
    control = BlockWorkerControl(Stream(frame), on_assignment=worker._capture_task)
    await anext(control.__aiter__())
    frame.assign_task.task.runner_reconnect_grace_seconds = 0
    assert worker.reconnect_grace_seconds == 7
    await worker.close()


@pytest.mark.asyncio
async def test_exhausted_poll_reports_terminal_failure_without_reentering_training(monkeypatch):
    stub = _Stub()
    stub.GetRuntimeCall = _Unary([grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE)])
    worker, _ = _client(_remote_environment(), stub)
    task = pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=0)
    worker._capture_task(task)
    await worker.open()
    entries = []

    async def train(*_args):
        entries.append(True)
        await worker.get_runtime_call(task_id="task-a", call_key="evaluation:0")
        pytest.fail("poll must fail after its captured zero recovery budget")

    monkeypatch.setattr(harness, "_execute_task", train)
    async with httpx.AsyncClient() as data:
        await harness._execute_and_finish(worker, task, data)
    assert entries == [True]
    assert len(stub.GetRuntimeCall.requests) == 1
    outcome = stub.FinishAttempt.requests[0].failed
    assert outcome.failure.code == "rpc_unavailable"
    assert not outcome.failure.retryable
    assert "WorkerRecoveryExhausted" in outcome.traceback
    await worker.close()


@pytest.mark.asyncio
async def test_wait_recovery_leaves_healthy_pause_outside_reconnect_budget(monkeypatch):
    stub = _Stub()
    response = pb.GetTaskReadinessResponse(run_id="run-a", node_id="node-a", runnable={})
    observations = 0

    async def observe(*_args, **_kwargs):
        nonlocal observations
        observations += 1
        if observations == 1:
            raise grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE)
        if observations == 2:
            # The first response after reconnecting proves the server is healthy.
            # Its cooperative wait outlasts the entire reconnect grace.
            return pb.GetTaskReadinessResponse(
                run_id="run-a", node_id="node-a", waiting={"poll_after_ms": 1100}
            )
        return response

    stub.GetTaskReadiness = AsyncMock(side_effect=observe)
    retry = AsyncMock()
    monkeypatch.setattr("athena._retry._sleep", retry)
    worker, _ = _client(_remote_environment(), stub)
    worker._capture_task(pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=1))
    await worker.open()
    try:
        assert await worker.wait_until_runnable(task_id="task-a") == response
        assert observations == 3
        retry.assert_awaited_once_with(pytest.approx(1.0, abs=0.01))
    finally:
        await worker.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED])
async def test_wait_sustained_transport_failure_exhausts_reconnect_budget(monkeypatch, status):
    stub = _Stub()

    async def unavailable(*_args, **_kwargs):
        await asyncio.sleep(0.05)
        raise grpc.aio.AioRpcError(status)

    stub.GetTaskReadiness = AsyncMock(side_effect=unavailable)
    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    worker, _ = _client(_remote_environment(), stub)
    worker._capture_task(pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=1))
    await worker.open()
    try:
        with pytest.raises(WorkerRecoveryExhausted) as caught:
            await worker.wait_until_runnable(task_id="task-a")
        assert not caught.value.retryable
        assert caught.value.transport_status == status.name.lower()
        assert stub.GetTaskReadiness.await_count > 1
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_wait_does_not_hide_permanent_failure_behind_deadline_status():
    from google.protobuf.any_pb2 import Any
    from google.rpc.status_pb2 import Status

    failure = failure_value(
        kind="failed_precondition",
        code="stale_fence",
        message="stale",
        retryable=False,
        certainty="known",
    )
    detail = Any()
    detail.Pack(failure)
    status = Status(code=4, message="stale", details=[detail])
    stub = _Stub()
    stub.GetTaskReadiness = _Unary(
        [
            grpc.aio.AioRpcError(
                grpc.StatusCode.DEADLINE_EXCEEDED,
                details="stale",
                trailing_metadata=grpc.aio.Metadata(
                    ("grpc-status-details-bin", status.SerializeToString())
                ),
            )
        ]
    )
    worker, _ = _client(_remote_environment(), stub)
    await worker.open()
    with pytest.raises(FailureError) as caught:
        await worker.wait_until_runnable(task_id="task-a")
    assert caught.value.failure.code == "stale_fence"
    assert len(stub.GetTaskReadiness.requests) == 1
    await worker.close()


@pytest.mark.asyncio
async def test_evaluation_poll_recovers_without_reentering_training(monkeypatch):
    stub = _Stub()
    unavailable = grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, details="upstream reset")
    snapshot = pb.RuntimeCallSnapshot(
        call_key="evaluation:0", state=pb.RUNTIME_CALL_STATE_SUCCEEDED
    )
    stub.GetRuntimeCall = _Unary([unavailable] * 4 + [snapshot])
    worker, _ = _client(_remote_environment(), stub)
    await worker.open()
    training_entries = []
    delays = []

    async def wait(delay):
        delays.append(delay)

    async def train(*_args):
        training_entries.append("100k updates completed")
        assert await worker.get_runtime_call(task_id="task-a", call_key="evaluation:0") == snapshot
        return pb.BlockCompletion(outputs=pb.BlockOutputs())

    monkeypatch.setattr("athena._retry._sleep", wait)
    monkeypatch.setattr(harness, "_execute_task", train)
    task = pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=60)
    async with httpx.AsyncClient() as data:
        await harness._execute_and_finish(worker, task, data)
    assert training_entries == ["100k updates completed"]
    assert delays == [1, 2, 4, 8]
    requests = stub.GetRuntimeCall.requests
    assert len(requests) == 5
    assert all(request is requests[0] for request in requests)
    assert all(
        options["metadata"] == stub.GetRuntimeCall.kwargs[0]["metadata"]
        for options in stub.GetRuntimeCall.kwargs
    )
    assert stub.FinishAttempt.requests[0].WhichOneof("outcome") == "completed"
    await worker.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status", [grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.FAILED_PRECONDITION]
)
async def test_permanent_or_stale_poll_fails_once_without_replay(status):
    stub = _Stub()
    stub.GetRuntimeCall = _Unary([grpc.aio.AioRpcError(status, details="rejected")])
    worker, _ = _client(_remote_environment(), stub)
    await worker.open()
    with pytest.raises(FailureError) as caught:
        await worker.get_runtime_call(task_id="task-a", call_key="evaluation:0")
    assert not caught.value.retryable
    assert len(stub.GetRuntimeCall.requests) == 1
    await worker.close()


@pytest.mark.asyncio
async def test_poll_recovery_is_cancelled_without_another_request(monkeypatch):
    stub = _Stub()
    stub.GetRuntimeCall = _Unary([grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE)])
    worker, _ = _client(_remote_environment(), stub)
    await worker.open()
    waiting = asyncio.Event()

    async def wait(_delay):
        waiting.set()
        await asyncio.Future()

    monkeypatch.setattr("athena._retry._sleep", wait)
    poll = asyncio.create_task(worker.get_runtime_call(task_id="task-a", call_key="evaluation:0"))
    await waiting.wait()
    poll.cancel()
    with pytest.raises(asyncio.CancelledError):
        await poll
    assert len(stub.GetRuntimeCall.requests) == 1
    assert not stub.FinishAttempt.requests
    await worker.close()


@pytest.mark.asyncio
async def test_exhaustion_cannot_renew_an_outer_recovery_budget(monkeypatch):
    calls = []
    interrupted = FailureError(
        failure_value(
            kind="unavailable",
            code="rpc_unavailable",
            message="reset",
            retryable=True,
            certainty="unknown",
        )
    )

    async def operation():
        calls.append(True)
        raise interrupted

    async def outer():
        return await recover_operation(operation, reconnect_grace_seconds=0)

    async def no_wait(_delay):
        pytest.fail("an exhausted inner operation must not get another budget")

    monkeypatch.setattr("athena._retry._sleep", no_wait)
    with pytest.raises(WorkerRecoveryExhausted) as caught:
        await recover_operation(outer, reconnect_grace_seconds=3600)
    assert calls == [True]
    assert not caught.value.retryable
    assert caught.value.__cause__ is interrupted


@pytest.mark.asyncio
async def test_recovery_deadline_cancels_inflight_operation():
    interrupted = FailureError(
        failure_value(
            kind="unavailable",
            code="rpc_unavailable",
            message="reset",
            retryable=True,
            certainty="unknown",
        )
    )
    cancelled = asyncio.Event()

    async def reconnect():
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    with pytest.raises(WorkerRecoveryExhausted):
        await recover_operation(reconnect, reconnect_grace_seconds=2, interruption=interrupted)
    assert cancelled.is_set()


@pytest.mark.asyncio
async def test_readiness_blackholed_retry_exhausts_reconnect_budget(monkeypatch):
    stub = _Stub()
    calls = 0
    cancelled = asyncio.Event()

    async def observe(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE)
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    stub.GetTaskReadiness = AsyncMock(side_effect=observe)
    monkeypatch.setattr("athena._retry._sleep", AsyncMock())
    worker, _ = _client(_remote_environment(), stub)
    worker._capture_task(pb.BlockTaskDescriptor(task_id="task-a", runner_reconnect_grace_seconds=1))
    await worker.open()
    try:
        with pytest.raises(WorkerRecoveryExhausted):
            await worker.wait_until_runnable(task_id="task-a")
        assert calls == 2
        assert cancelled.is_set()
    finally:
        await worker.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "readiness", [pb.GetTaskReadinessResponse(), pb.GetTaskReadinessResponse(waiting={})]
)
async def test_readiness_requires_explicit_valid_state(readiness):
    from athena.block_worker_client import BlockWorkerClientError

    stub = _Stub()
    stub.GetTaskReadiness = _Unary([readiness])
    worker, _ = _client(_remote_environment(), stub)
    await worker.open()
    try:
        with pytest.raises(BlockWorkerClientError, match="readiness"):
            await worker.wait_until_runnable(task_id="task-a")
        assert len(stub.GetTaskReadiness.requests) == 1
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_cancel_healthy_pause_does_not_poll_again():
    observed = asyncio.Event()
    stub = _Stub()

    async def observe(*_args, **_kwargs):
        observed.set()
        return pb.GetTaskReadinessResponse(waiting={"poll_after_ms": 5000})

    stub.GetTaskReadiness = AsyncMock(side_effect=observe)
    worker, _ = _client(_remote_environment(), stub)
    await worker.open()
    task = asyncio.create_task(worker.wait_until_runnable(task_id="task-a"))
    try:
        await observed.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stub.GetTaskReadiness.await_count == 1
    finally:
        await worker.close()


@pytest.fixture(autouse=True)
def deterministic_retry_jitter(monkeypatch):
    monkeypatch.setattr("athena._retry.random.uniform", lambda _low, high: high)
