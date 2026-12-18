"""One failure projection for Athena's upload and download operations."""

from __future__ import annotations

import errno
from collections.abc import Iterator
from contextlib import contextmanager

import httpx

from athena._failure import FailureError, failure_value


@contextmanager
def transfer_failures() -> Iterator[None]:
    # The caller owns the request, retry permission and timeout. This boundary
    # only classifies a failure once that operation has stopped trying.
    try:
        yield
    except httpx.HTTPStatusError as error:
        status = error.response.status_code
        retryable = status in {408, 425, 429, 500, 502, 503, 504}
        kind = {
            401: "unauthenticated",
            403: "permission_denied",
            404: "not_found",
            409: "conflict",
            413: "resource_exhausted",
            429: "resource_exhausted",
        }.get(status, "unavailable" if retryable else "failed_precondition")
        raise FailureError(
            failure_value(
                kind=kind,
                code=f"blob_transfer_http_{status}",
                message=f"Blob transfer failed with HTTP {status}",
                retryable=retryable,
                certainty="unknown",
            )
        ) from error
    except httpx.TransportError as error:
        retryable = isinstance(
            error, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)
        )
        raise FailureError(
            failure_value(
                kind="unavailable" if retryable else "failed_precondition",
                code="blob_transfer_transport",
                message="Blob transfer transport failed",
                retryable=retryable,
                certainty="unknown",
            )
        ) from error
    except OSError as error:
        exhausted = error.errno in {
            errno.ENOSPC,
            errno.EDQUOT,
            errno.ENOMEM,
            errno.EMFILE,
            errno.ENFILE,
        }
        retryable = exhausted or error.errno in {
            errno.EAGAIN,
            errno.EIO,
            errno.ESTALE,
            errno.ETIMEDOUT,
        }
        kind = (
            "resource_exhausted"
            if exhausted
            else "unavailable"
            if retryable
            else "failed_precondition"
        )
        raise FailureError(
            failure_value(
                kind=kind,
                code="blob_transfer_io",
                message=str(error).strip() or "Blob transfer I/O failed",
                retryable=retryable,
                certainty="unknown",
            )
        ) from error
