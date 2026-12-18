"""One bounded recovery owner for SDK requests, transfers, and resumable streams."""

from __future__ import annotations

import asyncio
import logging
import math
import random
from collections.abc import Awaitable, Callable, Sequence
from typing import TypeVar, cast

import grpc

from ._failure import FailureError
from ._grpc_errors import grpc_failure_value, grpc_service_failure

DEFAULT_UNARY_DEADLINE_S = 60.0
DEFAULT_UNARY_MAX_ATTEMPTS = 3
_MAX_DELAY_S = 30.0
_T = TypeVar("_T")
_logger = logging.getLogger("athena.sdk.retry")


class WorkerRecoveryExhausted(FailureError):
    """The captured recovery budget is spent; enclosing operations cannot renew it."""

    def __init__(self, interruption: FailureError) -> None:
        super().__init__(interruption.failure, transport_status=interruption.transport_status)
        self.failure.retryable = False


async def invoke_unary(
    send: Callable[[float], Awaitable[_T]],
    *,
    replay: bool,
    deadline_s: float,
    max_attempts: int = DEFAULT_UNARY_MAX_ATTEMPTS,
    reconnect_grace_seconds: int | None = None,
    operation_name: str = "unary RPC",
) -> _T:
    """Replay the same prepared request under its caller's captured policy.

    Standalone requests share one deadline across their attempts. Run requests
    retain a per-call deadline and start their recovery grace on interruption.
    Replay permission is an operation contract, independent of either budget.
    """
    deadline_s = _positive_finite(deadline_s, "deadline_s")
    if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts <= 0:
        raise ValueError("max_attempts must be a positive integer")

    async def call(remaining: float | None) -> _T:
        timeout = deadline_s if remaining is None else min(deadline_s, remaining)
        try:
            async with asyncio.timeout(timeout):
                return await send(timeout)
        except TimeoutError:
            raise _deadline_exceeded() from None

    return await _recover(
        call,
        reconnect_grace_seconds=reconnect_grace_seconds,
        deadline_s=deadline_s,
        max_attempts=(None if reconnect_grace_seconds is not None else max_attempts)
        if replay
        else 1,
        operation_name=operation_name,
    )


async def recover_operation(
    operation: Callable[[], Awaitable[_T]],
    *,
    reconnect_grace_seconds: int | None,
    deadline_s: float = DEFAULT_UNARY_DEADLINE_S,
    interruption: FailureError | None = None,
    operation_name: str | None = None,
) -> _T:
    """Recover a replay-safe transfer or stream without rerunning its block."""
    return await _recover(
        lambda _remaining: operation(),
        reconnect_grace_seconds=reconnect_grace_seconds,
        deadline_s=deadline_s,
        max_attempts=None if reconnect_grace_seconds is not None else DEFAULT_UNARY_MAX_ATTEMPTS,
        operation_name=operation_name or operation.__name__,
        interruption=interruption,
    )


async def _recover(
    send: Callable[[float | None], Awaitable[_T]],
    *,
    reconnect_grace_seconds: int | None,
    deadline_s: float,
    max_attempts: int | None,
    operation_name: str,
    interruption: FailureError | None = None,
) -> _T:
    deadline_s = _positive_finite(deadline_s, "deadline_s")
    if reconnect_grace_seconds is not None and (
        isinstance(reconnect_grace_seconds, bool)
        or not isinstance(reconnect_grace_seconds, int)
        or reconnect_grace_seconds < 0
    ):
        raise ValueError("reconnect_grace_seconds must be a nonnegative integer")
    loop = asyncio.get_running_loop()
    started = loop.time()
    run_scoped = reconnect_grace_seconds is not None
    deadline = None if run_scoped else started + deadline_s
    recovery_started: float | None = None
    last_report = started
    attempts = int(interruption is not None)
    last_error: FailureError | grpc.aio.AioRpcError | None = interruption
    ceiling = 1.0 if run_scoped else 0.1

    def diagnostic(event: str, failure: FailureError, delay: float = 0.0) -> None:
        _logger.log(
            logging.INFO if event == "succeeded" else logging.WARNING,
            "SDK recovery %s: operation=%s attempts=%d elapsed=%.3fs next_delay=%.3fs "
            "category=%s code=%s cause=%s",
            event,
            operation_name,
            attempts,
            loop.time() - started,
            delay,
            failure.kind,
            failure.failure.code,
            failure,
        )

    def exhausted(error: FailureError | grpc.aio.AioRpcError) -> None:
        failure = _failure(error, operation_name)
        diagnostic("exhausted", failure)
        if run_scoped:
            raise WorkerRecoveryExhausted(failure) from error
        raise error

    while True:
        if last_error is not None:
            failure = _failure(last_error, operation_name)
            hint_seen, hinted_delay = _delay_hint(last_error)
            if not failure.retryable or hint_seen and hinted_delay is None:
                raise last_error
            if max_attempts is not None and attempts >= max_attempts:
                if max_attempts == 1:
                    raise last_error
                exhausted(last_error)
            beginning_recovery = recovery_started is None
            if beginning_recovery:
                recovery_started = loop.time()
                if run_scoped:
                    deadline = recovery_started + cast(int, reconnect_grace_seconds)
            assert deadline is not None
            recovery_remaining = deadline - loop.time()
            if recovery_remaining <= 0 or hinted_delay is not None and hinted_delay > _MAX_DELAY_S:
                if beginning_recovery:
                    diagnostic("started", failure)
                exhausted(last_error)
            delay = random.uniform(ceiling / 2, ceiling)
            delay = min(max(delay, hinted_delay or 0.0), recovery_remaining)
            if beginning_recovery:
                diagnostic("started", failure, delay)
                last_report = loop.time()
            elif loop.time() - last_report >= 30:
                diagnostic("retrying", failure, delay)
                last_report = loop.time()
            if delay:
                wait = asyncio.timeout_at(deadline)
                try:
                    async with wait:
                        await _sleep(delay)
                except TimeoutError:
                    if not wait.expired():
                        raise
                    exhausted(last_error)
            ceiling = min(ceiling * 2, _MAX_DELAY_S)

        remaining = None if deadline is None else deadline - loop.time()
        if remaining is not None and remaining <= 0:
            if last_error is not None:
                exhausted(last_error)
            raise _deadline_exceeded()
        attempts += 1
        timeout = asyncio.timeout_at(deadline)
        try:
            async with timeout:
                result = await send(deadline_s if not run_scoped and attempts == 1 else remaining)
        except TimeoutError:
            if not timeout.expired():
                raise
            if last_error is not None:
                exhausted(last_error)
            raise _deadline_exceeded() from None
        except (FailureError, grpc.aio.AioRpcError) as error:
            last_error = error
        else:
            if last_error is not None:
                diagnostic("succeeded", _failure(last_error, operation_name))
            return result


def _failure(error: FailureError | grpc.aio.AioRpcError, operation: str) -> FailureError:
    if isinstance(error, FailureError):
        return error
    failure = grpc_failure_value(error, operation=operation)
    # Resource exhaustion requires affirmative server pushback; a structured
    # permanent failure still wins over the transport status or a delay hint.
    detail = grpc_service_failure(error, operation=operation)
    _, delay = _server_delay_hint(error)
    if detail.error_code is None and error.code() == grpc.StatusCode.RESOURCE_EXHAUSTED:
        failure.retryable = delay is not None
    return FailureError(failure, transport_status=error.code().name.lower())


def _delay_hint(error: FailureError | grpc.aio.AioRpcError) -> tuple[bool, float | None]:
    if isinstance(error, grpc.aio.AioRpcError):
        return _server_delay_hint(error)
    if isinstance(error.__cause__, grpc.aio.AioRpcError):
        return _server_delay_hint(error.__cause__)
    return False, None


def _server_delay_hint(error: grpc.aio.AioRpcError) -> tuple[bool, float | None]:
    entries: list[tuple[str, str | bytes]] = []
    for metadata in (error.initial_metadata(), error.trailing_metadata()):
        if metadata is not None:
            entries.extend(cast(Sequence[tuple[str, str | bytes]], metadata))

    for key, raw_value in entries:
        if key.lower() != "grpc-retry-pushback-ms":
            continue
        value = _metadata_text(raw_value)
        try:
            milliseconds = int(value)
        except ValueError:
            return True, None
        if milliseconds < 0:
            return True, None
        return True, milliseconds / 1000

    for key, raw_value in entries:
        if key.lower() != "retry-after":
            continue
        value = _metadata_text(raw_value)
        try:
            seconds = float(value)
        except ValueError:
            return True, None
        if not math.isfinite(seconds) or seconds < 0:
            return True, None
        return True, seconds
    return False, None


def _metadata_text(value: str | bytes) -> str:
    if isinstance(value, bytes):
        try:
            return value.decode("ascii")
        except UnicodeDecodeError:
            return ""
    return value


async def _sleep(delay: float) -> None:
    await asyncio.sleep(delay)


def _positive_finite(value: float, field: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or value <= 0
    ):
        raise ValueError(f"{field} must be a finite positive number")
    return float(value)


def _deadline_exceeded() -> grpc.aio.AioRpcError:
    return grpc.aio.AioRpcError(
        grpc.StatusCode.DEADLINE_EXCEEDED,
        initial_metadata=grpc.aio.Metadata(),
        trailing_metadata=grpc.aio.Metadata(),
        details="unary RPC deadline exceeded",
    )
