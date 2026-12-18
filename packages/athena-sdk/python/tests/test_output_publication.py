from __future__ import annotations

import asyncio

import pytest

from athena._failure import FailureError, failure_value
from athena._retry import WorkerRecoveryExhausted, recover_operation


def failure(*, retryable: bool = True) -> FailureError:
    return FailureError(
        failure_value(
            kind="unavailable" if retryable else "failed_precondition",
            code="offline" if retryable else "stale_attempt",
            message="publication rejected",
            retryable=retryable,
            certainty="known",
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("grace,retryable", [(0, True), (3600, False)])
async def test_no_retry_without_grace_or_for_permanent_failure(grace, retryable):
    error = failure(retryable=retryable)
    calls = 0

    async def publish():
        nonlocal calls
        calls += 1
        raise error

    with pytest.raises(FailureError) as raised:
        await recover_operation(publish, reconnect_grace_seconds=grace)
    if retryable:
        assert_exhausted_failure(raised.value, error)
    else:
        assert raised.value is error
    assert calls == 1


def assert_exhausted_failure(exhausted: FailureError, original: FailureError) -> None:
    assert isinstance(exhausted, WorkerRecoveryExhausted)
    assert exhausted.__cause__ is original
    expected = type(original.failure)()
    expected.CopyFrom(original.failure)
    expected.retryable = False
    assert exhausted.failure == expected
    assert exhausted.transport_status == original.transport_status
    assert original.retryable


@pytest.mark.asyncio
async def test_grace_expiry_preserves_classified_failure(monkeypatch):
    error = failure()
    calls = 0

    async def publish():
        nonlocal calls
        calls += 1
        raise error

    # Expire the real timeout at the first backoff, without sleeping an hour.

    async def expire(_delay):
        await asyncio.Future()

    monkeypatch.setattr("athena._retry._sleep", expire)
    with pytest.raises(FailureError) as raised:
        await recover_operation(publish, reconnect_grace_seconds=1)
    assert_exhausted_failure(raised.value, error)
    assert calls == 1


@pytest.mark.asyncio
async def test_cancellation_interrupts_recovery(monkeypatch):
    waiting = asyncio.Event()

    async def publish():
        raise failure()

    async def wait(_delay):
        waiting.set()
        await asyncio.Future()

    monkeypatch.setattr("athena._retry._sleep", wait)
    task = asyncio.create_task(recover_operation(publish, reconnect_grace_seconds=3600))
    await waiting.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_stale_attempt_stops_recovery(monkeypatch):
    errors = [failure(), failure(retryable=False)]

    async def publish():
        raise errors.pop(0)

    async def wait(_delay):
        pass

    monkeypatch.setattr("athena._retry._sleep", wait)
    with pytest.raises(FailureError, match="publication rejected"):
        await recover_operation(publish, reconnect_grace_seconds=3600)
    assert not errors
