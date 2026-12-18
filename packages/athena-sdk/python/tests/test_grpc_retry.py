"""Focused contract tests for explicit unary replay mechanics."""

from __future__ import annotations

import asyncio
from typing import Any

import grpc
import pytest

from athena._retry import invoke_unary


def _rpc_error(
    code: grpc.StatusCode,
    *,
    metadata: tuple[str, str] | None = None,
) -> grpc.aio.AioRpcError:
    return grpc.aio.AioRpcError(
        code,
        initial_metadata=None if metadata is None else grpc.aio.Metadata(metadata),
        details=code.name,
    )


@pytest.mark.asyncio
async def test_single_attempt_never_replays_even_a_transient_failure() -> None:
    attempts = 0

    async def send(_remaining: float) -> str:
        nonlocal attempts
        attempts += 1
        raise _rpc_error(grpc.StatusCode.UNAVAILABLE)

    with pytest.raises(grpc.aio.AioRpcError):
        await invoke_unary(send, replay=False, deadline_s=1)

    assert attempts == 1


@pytest.mark.asyncio
async def test_replay_is_bounded_and_uses_one_decreasing_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timeouts: list[float] = []
    sleeps: list[float] = []

    async def send(remaining: float) -> str:
        timeouts.append(remaining)
        raise _rpc_error(grpc.StatusCode.UNAVAILABLE)

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr("athena._retry._sleep", record_sleep)
    monkeypatch.setattr("athena._retry.random.uniform", lambda low, _high: low)

    with pytest.raises(grpc.aio.AioRpcError):
        await invoke_unary(send, replay=True, deadline_s=1, max_attempts=3)

    assert len(timeouts) == 3
    assert timeouts[0] == pytest.approx(1, abs=0.001)
    assert timeouts[0] > timeouts[1] > timeouts[2] > 0
    assert sleeps == [pytest.approx(0.05), pytest.approx(0.1)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "expected_attempts"),
    [
        (_rpc_error(grpc.StatusCode.DEADLINE_EXCEEDED), 2),
        (_rpc_error(grpc.StatusCode.ABORTED), 1),
        (_rpc_error(grpc.StatusCode.RESOURCE_EXHAUSTED), 1),
        (
            _rpc_error(
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                metadata=("retry-after", "0"),
            ),
            2,
        ),
        (
            _rpc_error(
                grpc.StatusCode.UNAVAILABLE,
                metadata=("grpc-retry-pushback-ms", "-1"),
            ),
            1,
        ),
    ],
)
async def test_replay_classification_is_narrow(
    monkeypatch: pytest.MonkeyPatch,
    error: grpc.aio.AioRpcError,
    expected_attempts: int,
) -> None:
    attempts = 0

    async def send(_remaining: float) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise error
        return "ok"

    async def no_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr("athena._retry._sleep", no_sleep)
    if expected_attempts == 1:
        with pytest.raises(grpc.aio.AioRpcError):
            await invoke_unary(send, replay=True, deadline_s=1)
    else:
        assert await invoke_unary(send, replay=True, deadline_s=1) == "ok"
    assert attempts == expected_attempts


@pytest.mark.asyncio
async def test_total_deadline_cancels_a_stuck_attempt() -> None:
    async def send(_remaining: float) -> str:
        await asyncio.Event().wait()
        return "unreachable"

    with pytest.raises(grpc.aio.AioRpcError) as captured:
        await invoke_unary(send, replay=True, deadline_s=0.01)

    assert captured.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED


@pytest.mark.asyncio
async def test_caller_cancellation_interrupts_retry_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeping = asyncio.Event()

    async def send(_remaining: float) -> str:
        raise _rpc_error(grpc.StatusCode.UNAVAILABLE)

    async def blocked_sleep(_delay: float) -> None:
        sleeping.set()
        await asyncio.Event().wait()

    monkeypatch.setattr("athena._retry._sleep", blocked_sleep)
    task = asyncio.create_task(invoke_unary(send, replay=True, deadline_s=1))
    await sleeping.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.parametrize("value", [True, 0, -1, float("inf"), "1"])
def test_deadline_must_be_finite_and_positive(value: Any) -> None:
    async def send(_remaining: float) -> None:
        return None

    async def invoke() -> None:
        await invoke_unary(send, replay=True, deadline_s=value)  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        asyncio.run(invoke())


@pytest.mark.asyncio
@pytest.mark.parametrize("upper", [False, True])
async def test_run_budget_owns_recovery_and_jitter_never_exceeds_thirty_seconds(
    monkeypatch, caplog, upper
):
    import logging

    delays = []
    attempts = 0
    error = _rpc_error(grpc.StatusCode.UNAVAILABLE)
    loop = asyncio.get_running_loop()
    original_time = loop.time
    elapsed = 0.0

    async def send(_remaining):
        nonlocal attempts
        attempts += 1
        if attempts <= 9:
            raise error
        return "recovered"

    async def sleep(delay):
        nonlocal elapsed
        delays.append(delay)
        elapsed += delay

    monkeypatch.setattr(loop, "time", lambda: original_time() + elapsed)
    monkeypatch.setattr("athena._retry._sleep", sleep)
    monkeypatch.setattr("athena._retry.random.uniform", lambda low, high: high if upper else low)
    with caplog.at_level(logging.INFO, logger="athena.sdk.retry"):
        assert (
            await invoke_unary(
                send,
                replay=True,
                deadline_s=60,
                reconnect_grace_seconds=3600,
                operation_name="register artifact",
            )
            == "recovered"
        )
    # Run recovery must outlive the standalone three-attempt allowance.
    assert attempts == 10
    ceilings = [1, 2, 4, 8, 16, 30, 30, 30, 30]
    assert delays == [value if upper else value / 2 for value in ceilings]
    assert all(0 < delay <= 30 for delay in delays)
    assert "SDK recovery started" in caplog.text
    assert "SDK recovery succeeded" in caplog.text
    assert "SDK recovery retrying" in caplog.text
    assert "operation=register artifact" in caplog.text
    assert "attempts=10" in caplog.text
    assert "code=rpc_unavailable" in caplog.text
    progress = [
        record.getMessage()
        for record in caplog.records
        if "recovery retrying" in record.getMessage()
    ]
    assert 1 <= len(progress) <= 4
    assert ("next_delay=1.000s" if upper else "next_delay=0.500s") in caplog.text


@pytest.mark.asyncio
async def test_zero_run_budget_preserves_cause_and_stops_nested_recovery(caplog):
    from athena._retry import WorkerRecoveryExhausted, recover_operation

    calls = 0
    error = _rpc_error(grpc.StatusCode.UNAVAILABLE)

    async def send(_remaining):
        nonlocal calls
        calls += 1
        raise error

    async def outer():
        return await invoke_unary(
            send,
            replay=True,
            deadline_s=60,
            reconnect_grace_seconds=0,
            operation_name="register artifact",
        )

    with pytest.raises(WorkerRecoveryExhausted) as raised:
        await recover_operation(outer, reconnect_grace_seconds=3600)
    assert calls == 1
    assert raised.value.__cause__ is error
    assert raised.value.failure.code == "rpc_unavailable"
    assert not raised.value.retryable
    assert "SDK recovery exhausted" in caplog.text


@pytest.mark.asyncio
async def test_server_veto_and_structured_permanent_failure_override_transport_status(monkeypatch):
    from unittest.mock import AsyncMock

    from google.protobuf.any_pb2 import Any
    from google.rpc.status_pb2 import Status

    from athena._failure import failure_value

    detail = Any()
    detail.Pack(
        failure_value(
            kind="failed_precondition",
            code="lost_ownership",
            message="attempt no longer owns execution",
            retryable=False,
            certainty="known",
        )
    )
    status = Status(code=14, message="attempt no longer owns execution", details=[detail])
    error = grpc.aio.AioRpcError(
        grpc.StatusCode.UNAVAILABLE,
        trailing_metadata=grpc.aio.Metadata(
            ("grpc-status-details-bin", status.SerializeToString())
        ),
    )
    send = AsyncMock(side_effect=error)
    with pytest.raises(grpc.aio.AioRpcError):
        await invoke_unary(send, replay=True, deadline_s=60, reconnect_grace_seconds=3600)
    assert send.await_count == 1
