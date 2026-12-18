from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from athena_runtime_worker.credentials import (
    GOOGLE_CLOUD_PLATFORM_SCOPE,
    BearerTokenError,
    GoogleAdcBearerToken,
    StaticBearerToken,
)


class FakeCredentials:
    def __init__(
        self,
        *,
        clock: Callable[[], datetime],
        tokens: list[str],
        lifetime: timedelta = timedelta(hours=1),
        entered: threading.Event | None = None,
        release: threading.Event | None = None,
        failure: Exception | None = None,
    ) -> None:
        self._clock = clock
        self._tokens = iter(tokens)
        self._lifetime = lifetime
        self._entered = entered
        self._release = release
        self._failure = failure
        self.refresh_count = 0
        self.token: str | None = None
        self.expiry: datetime | None = None

    def refresh(self, request: Any) -> None:
        del request
        self.refresh_count += 1
        if self._entered is not None:
            self._entered.set()
        if self._release is not None:
            assert self._release.wait(timeout=2)
        if self._failure is not None:
            raise self._failure
        self.token = next(self._tokens)
        self.expiry = self._clock() + self._lifetime


def _source(
    credentials: FakeCredentials,
    *,
    clock: Callable[[], datetime],
) -> GoogleAdcBearerToken:
    def loader(*, scopes: tuple[str, ...]) -> tuple[FakeCredentials, str]:
        assert scopes == (GOOGLE_CLOUD_PLATFORM_SCOPE,)
        return credentials, "test-project"

    return GoogleAdcBearerToken(
        _loader=loader,
        _request_factory=object,
        _clock=clock,
    )


@pytest.mark.asyncio
async def test_static_bearer_token_is_nonempty_and_secret_safe() -> None:
    source = StaticBearerToken("provider-secret")

    assert await source.get_token() == "provider-secret"
    assert "provider-secret" not in repr(source)
    with pytest.raises(ValueError, match="nonempty"):
        StaticBearerToken("  ")


@pytest.mark.asyncio
async def test_adc_reuses_cached_token() -> None:
    now = datetime(2026, 8, 6, tzinfo=UTC)
    credentials = FakeCredentials(clock=lambda: now, tokens=["token-one"])
    source = _source(credentials, clock=lambda: now)

    assert await source.get_token() == "token-one"
    assert await source.get_token() == "token-one"
    assert credentials.refresh_count == 1


@pytest.mark.asyncio
async def test_adc_refreshes_before_expiry() -> None:
    current = [datetime(2026, 8, 6, tzinfo=UTC)]
    credentials = FakeCredentials(
        clock=lambda: current[0],
        tokens=["token-one", "token-two"],
        lifetime=timedelta(minutes=10),
    )
    source = _source(credentials, clock=lambda: current[0])

    assert await source.get_token() == "token-one"
    current[0] += timedelta(minutes=6)
    assert await source.get_token() == "token-two"
    assert credentials.refresh_count == 2


@pytest.mark.asyncio
async def test_adc_coalesces_concurrent_refreshes() -> None:
    now = datetime(2026, 8, 6, tzinfo=UTC)
    entered = threading.Event()
    release = threading.Event()
    credentials = FakeCredentials(
        clock=lambda: now,
        tokens=["shared-token"],
        entered=entered,
        release=release,
    )
    source = _source(credentials, clock=lambda: now)

    requests = [asyncio.create_task(source.get_token()) for _ in range(12)]
    assert await asyncio.to_thread(entered.wait, 2)
    release.set()

    assert await asyncio.gather(*requests) == ["shared-token"] * 12
    assert credentials.refresh_count == 1


@pytest.mark.asyncio
async def test_cancelled_sole_waiter_does_not_pin_completed_refresh_task() -> None:
    current = [datetime(2026, 8, 6, tzinfo=UTC)]
    entered = threading.Event()
    release = threading.Event()
    credentials = FakeCredentials(
        clock=lambda: current[0],
        tokens=["cancelled-wait-token", "renewed-token"],
        lifetime=timedelta(minutes=10),
        entered=entered,
        release=release,
    )
    source = _source(credentials, clock=lambda: current[0])

    waiter = asyncio.create_task(source.get_token())
    assert await asyncio.to_thread(entered.wait, 2)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    release.set()
    while source._refresh_task is not None and not source._refresh_task.done():
        await asyncio.sleep(0)

    current[0] += timedelta(minutes=6)
    assert await source.get_token() == "renewed-token"
    assert credentials.refresh_count == 2


@pytest.mark.asyncio
async def test_adc_failure_is_redacted_and_retryable() -> None:
    secret = "ya29.provider-secret"
    now = datetime(2026, 8, 6, tzinfo=UTC)
    credentials = FakeCredentials(
        clock=lambda: now,
        tokens=[],
        failure=RuntimeError(f"Authorization: Bearer {secret}"),
    )
    source = _source(credentials, clock=lambda: now)

    with pytest.raises(BearerTokenError) as caught:
        await source.get_token()

    assert secret not in str(caught.value)
    assert secret not in repr(caught.value)
    assert secret not in repr(source)
    assert "Application Default Credentials" in str(caught.value)

    with pytest.raises(BearerTokenError):
        await source.get_token()
    assert credentials.refresh_count == 2
