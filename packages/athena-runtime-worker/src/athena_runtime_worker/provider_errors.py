"""Canonical provider HTTP/SSE failure enrichment for the runtime worker."""

from __future__ import annotations

import re
from contextlib import suppress
from typing import Any

import httpx

_DETAIL_LIMIT = 2_048
_FIELD_LIMIT = 256
_AUTH_ERROR_TYPES = frozenset(
    {
        "authentication_error",
        "invalid_api_key",
        "permission_error",
    }
)
_RETRYABLE_ERROR_TYPES = frozenset(
    {
        "api_error",
        "internal_server_error",
        "overloaded_error",
        "rate_limit_error",
        "rate_limit_exceeded",
        "server_error",
    }
)
_BEARER_SECRET_RE = re.compile(r"(?i)\bbearer\s+[^\s,;]+")
_PROVIDER_KEY_RE = re.compile(r"\bsk-[A-Za-z0-9_-]{8,}\b")
_NAMED_SECRET_RE = re.compile(
    r"(?i)\b(api[_-]?key|authorization|access[_-]?token|token|key)\s*[:=]\s*[^\s,;]+"
)


class ProviderHttpError(RuntimeError):
    """A provider HTTP/SSE failure with bounded metadata for the worker contract."""

    def __init__(
        self,
        *,
        provider: str,
        detail: str,
        status_code: int | None = None,
        request_id: str | None = None,
        error_type: str | None = None,
        error_code: str | None = None,
    ) -> None:
        self.provider = _safe_field(provider) or "provider"
        self.status_code = status_code if status_code and 100 <= status_code <= 599 else None
        self.request_id = _safe_field(request_id)
        self.error_type = _safe_field(error_type)
        self.error_code = _safe_field(error_code)
        self.detail = _safe_detail(detail) or "Provider request failed"
        self.is_context_limit = _is_context_limit(
            self.error_type,
            self.error_code,
            self.detail,
        )
        self.is_auth_error, self.retryable = _classify(
            self.status_code,
            self.error_type,
            self.error_code,
        )
        super().__init__(self._message())

    def _message(self) -> str:
        status = f" HTTP {self.status_code}" if self.status_code is not None else ""
        request_id = f" (request_id: {self.request_id})" if self.request_id else ""
        return f"{self.provider} provider{status} failed: {self.detail}{request_id}"


def _is_context_limit(
    error_type: str | None,
    error_code: str | None,
    detail: str,
) -> bool:
    canonical = " ".join(value.lower() for value in (error_type, error_code, detail) if value)
    return any(
        marker in canonical
        for marker in (
            "context_length_exceeded",
            "context window",
            "prompt is too long",
            "input is too long",
            "maximum context length",
        )
    )


async def provider_error_from_response(
    *,
    provider: str,
    response: httpx.Response,
) -> ProviderHttpError:
    """Read a non-success response and retain only bounded diagnostic facts."""
    with suppress(Exception):
        await response.aread()
    payload = _response_json(response)
    error_payload = _error_payload(payload)
    return ProviderHttpError(
        provider=provider,
        status_code=response.status_code,
        detail=_response_detail(response, error_payload),
        request_id=provider_request_id(response, payload, error_payload),
        error_type=_error_value(error_payload, "type"),
        error_code=_error_value(error_payload, "code"),
    )


def provider_error_from_stream(
    *,
    provider: str,
    payload: dict[str, Any],
    response: httpx.Response,
) -> ProviderHttpError:
    """Normalize a provider error event from an otherwise successful SSE response."""
    error_payload = _error_payload(payload)
    return ProviderHttpError(
        provider=provider,
        status_code=_stream_status(payload, error_payload),
        detail=_stream_detail(payload, error_payload),
        request_id=provider_request_id(response, payload, error_payload),
        error_type=_error_value(error_payload, "type"),
        error_code=_error_value(error_payload, "code"),
    )


def _response_json(response: httpx.Response) -> dict[str, Any] | None:
    try:
        payload = response.json()
    except Exception:
        return None
    return payload if isinstance(payload, dict) else None


def _error_payload(payload: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    error = payload.get("error")
    if isinstance(error, dict):
        return error
    response = payload.get("response")
    if isinstance(response, dict) and isinstance(response.get("error"), dict):
        return response["error"]
    if "message" in payload or "code" in payload:
        return payload
    return None


def _error_value(payload: dict[str, Any] | None, key: str) -> str | None:
    if not isinstance(payload, dict):
        return None
    return _safe_field(payload.get(key))


def _response_detail(
    response: httpx.Response,
    error_payload: dict[str, Any] | None,
) -> str:
    message = _safe_detail(
        error_payload.get("message") if isinstance(error_payload, dict) else None
    )
    if message:
        return message

    # Plain-text provider errors can be diagnostic, but malformed JSON/HTML is
    # not copied into logs. It may contain request echoes or proxy internals.
    content_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    if content_type == "text/plain":
        with suppress(Exception):
            if detail := _safe_detail(response.text):
                return detail
    return f"Provider request failed with HTTP {response.status_code}"


def provider_request_id(
    response: httpx.Response,
    payload: dict[str, Any] | None,
    error_payload: dict[str, Any] | None,
) -> str | None:
    for candidate in (
        _error_value(error_payload, "request_id"),
        _error_value(payload, "request_id"),
        response.headers.get("request-id"),
        response.headers.get("x-request-id"),
        response.headers.get("x-goog-request-id"),
    ):
        if request_id := _safe_field(candidate):
            return request_id
    return None


def _stream_status(
    payload: dict[str, Any],
    error_payload: dict[str, Any] | None,
) -> int | None:
    for source in (error_payload, payload):
        if not isinstance(source, dict):
            continue
        for key in ("status_code", "status"):
            value = source.get(key)
            if isinstance(value, int) and not isinstance(value, bool) and 100 <= value <= 599:
                return value
    return None


def _stream_detail(
    payload: dict[str, Any],
    error_payload: dict[str, Any] | None,
) -> str:
    if message := _safe_detail(
        error_payload.get("message") if isinstance(error_payload, dict) else None
    ):
        return message
    error = payload.get("error")
    if isinstance(error, str) and (message := _safe_detail(error)):
        return message
    if message := _safe_detail(payload.get("message")):
        return message
    return "Provider stream failed"


def _safe_detail(value: Any) -> str:
    return _bounded_text(value, _DETAIL_LIMIT)


def _safe_field(value: Any) -> str | None:
    bounded = _bounded_text(value, _FIELD_LIMIT)
    return bounded or None


def safe_diagnostic_message(value: Any) -> str:
    """Return one redacted, wire-bounded diagnostic message."""
    return _safe_detail(value)


def safe_diagnostic_field(value: Any) -> str:
    """Return one redacted, wire-bounded diagnostic metadata field."""
    return _safe_field(value) or ""


def _bounded_text(value: Any, limit: int) -> str:
    if value is None:
        return ""
    text = " ".join(str(value).split())
    text = _BEARER_SECRET_RE.sub("Bearer [REDACTED]", text)
    text = _PROVIDER_KEY_RE.sub("[REDACTED]", text)
    text = _NAMED_SECRET_RE.sub(lambda match: f"{match.group(1)}=[REDACTED]", text)
    if len(text) <= limit:
        return text
    return f"{text[: limit - 1]}…"


def _classify(
    status_code: int | None,
    error_type: str | None,
    error_code: str | None,
) -> tuple[bool, bool]:
    if status_code in {401, 403}:
        return True, False
    if status_code == 429 or (status_code is not None and status_code >= 500):
        return False, True

    classifications = {
        value.strip().lower().replace("-", "_").replace(" ", "_")
        for value in (error_type, error_code)
        if value
    }
    if classifications & _AUTH_ERROR_TYPES:
        return True, False
    return False, bool(classifications & _RETRYABLE_ERROR_TYPES)
