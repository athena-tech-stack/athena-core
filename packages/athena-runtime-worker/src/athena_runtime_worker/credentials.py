"""Bearer-token sources for standalone transport diagnostics.

Credential discovery and refresh live behind this small interface so provider
adapters do not own installation-specific authentication. Production worker
assignments receive a Rust-resolved ephemeral credential in ``InferenceTarget``;
the ADC source here is used only to mint that equivalent value for live smoke
tests. Tokens remain in memory and are never included in object representations
or error messages.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

GOOGLE_CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
_DEFAULT_REFRESH_MARGIN = timedelta(minutes=5)
_ADC_FAILURE_MESSAGE = "Google Application Default Credentials token acquisition failed"


class BearerTokenError(RuntimeError):
    """A sanitized failure to acquire a bearer token."""


class BearerTokenSource(Protocol):
    """Provider-neutral source of renewable bearer tokens."""

    async def get_token(self) -> str:
        """Return a currently usable bearer token."""


class StaticBearerToken:
    """An in-memory bearer token supplied directly by the caller."""

    __slots__ = ("_token",)

    def __init__(self, token: str) -> None:
        if not isinstance(token, str) or not token.strip():
            raise ValueError("bearer token must be a nonempty string")
        self._token = token

    async def get_token(self) -> str:
        return self._token

    def __repr__(self) -> str:
        return "StaticBearerToken(token=[REDACTED])"


class GoogleAdcBearerToken:
    """Renewable Google bearer tokens sourced from ambient ADC for diagnostics.

    Google credential loading and HTTP refresh are synchronous APIs, so they
    run outside the event loop. One in-flight task is shared by concurrent
    callers. The private injection points keep authentication tests hermetic;
    live smoke callers use the zero-argument constructor.
    """

    __slots__ = (
        "_cached_expiry",
        "_cached_token",
        "_clock",
        "_credentials",
        "_loader",
        "_lock",
        "_refresh_margin",
        "_refresh_task",
        "_request_factory",
    )

    def __init__(
        self,
        *,
        _loader: Callable[..., tuple[Any, str | None]] | None = None,
        _request_factory: Callable[[], Any] | None = None,
        _clock: Callable[[], datetime] | None = None,
        _refresh_margin: timedelta = _DEFAULT_REFRESH_MARGIN,
    ) -> None:
        if _refresh_margin < timedelta(0):
            raise ValueError("refresh margin cannot be negative")
        self._loader = _loader or _google_auth_default
        self._request_factory = _request_factory or _google_auth_request
        self._clock = _clock or _utc_now
        self._refresh_margin = _refresh_margin
        self._credentials: Any | None = None
        self._cached_token: str | None = None
        self._cached_expiry: datetime | None = None
        self._lock = asyncio.Lock()
        self._refresh_task: asyncio.Task[str] | None = None

    async def get_token(self) -> str:
        if self._cache_is_fresh():
            # The predicate guarantees the value is present.
            return self._cached_token or ""

        async with self._lock:
            if self._cache_is_fresh():
                return self._cached_token or ""
            task = self._refresh_task
            if task is not None and task.done():
                # A prior sole waiter may have been cancelled while the
                # shielded refresh completed. Never reuse that completed task
                # after its cached token later reaches the refresh margin.
                self._refresh_task = None
                task = None
            if task is None:
                task = asyncio.create_task(self._refresh())
                task.add_done_callback(
                    lambda completed: (completed.exception() if not completed.cancelled() else None)
                )
                self._refresh_task = task

        try:
            # A cancelled request must not cancel the shared credential refresh
            # that other provider requests are awaiting.
            return await asyncio.shield(task)
        finally:
            if task.done():
                async with self._lock:
                    if self._refresh_task is task:
                        self._refresh_task = None

    def __repr__(self) -> str:
        return "GoogleAdcBearerToken(scope='cloud-platform')"

    def _cache_is_fresh(self) -> bool:
        if self._cached_token is None or self._cached_expiry is None:
            return False
        return _as_utc(self._clock()) + self._refresh_margin < _as_utc(self._cached_expiry)

    async def _refresh(self) -> str:
        try:
            token, expiry = await asyncio.to_thread(self._refresh_sync)
        except Exception:
            # ADC failures may contain credential paths, response bodies, or
            # tokens. Do not propagate or chain the provider exception.
            raise BearerTokenError(_ADC_FAILURE_MESSAGE) from None
        self._cached_token = token
        self._cached_expiry = expiry
        return token

    def _refresh_sync(self) -> tuple[str, datetime | None]:
        if self._credentials is None:
            credentials, _project_id = self._loader(scopes=(GOOGLE_CLOUD_PLATFORM_SCOPE,))
            if credentials is None:
                raise RuntimeError("ADC returned no credentials")
            self._credentials = credentials

        self._credentials.refresh(self._request_factory())
        token = getattr(self._credentials, "token", None)
        if not isinstance(token, str) or not token.strip():
            raise RuntimeError("ADC refresh returned no token")
        expiry = getattr(self._credentials, "expiry", None)
        if expiry is not None and not isinstance(expiry, datetime):
            raise RuntimeError("ADC refresh returned an invalid expiry")
        return token, expiry


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _as_utc(value: datetime) -> datetime:
    # google-auth historically returned naive UTC datetimes. Treat them as UTC
    # explicitly rather than allowing the host's local timezone to influence
    # refresh behavior.
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _google_auth_default(*, scopes: tuple[str, ...]) -> tuple[Any, str | None]:
    import google.auth

    return google.auth.default(scopes=scopes)


def _google_auth_request() -> Any:
    from google.auth.transport.requests import Request

    return Request()
