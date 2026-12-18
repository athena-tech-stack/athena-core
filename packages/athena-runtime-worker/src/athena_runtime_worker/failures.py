"""Canonical runtime-worker failure construction."""

from __future__ import annotations

from ._pb import failure_pb, pb


def error_info(
    *,
    kind: int,
    code: str,
    message: str,
    certainty: int,
    retryable: bool = False,
    provider_status: int = 0,
    provider: str = "",
    provider_request_id: str = "",
    provider_error_type: str = "",
    provider_error_code: str = "",
) -> pb.ErrorInfo:
    return pb.ErrorInfo(
        failure=failure_pb.Failure(
            kind=kind,
            code=code,
            message=message,
            retryable=retryable,
            certainty=certainty,
        ),
        provider_status=provider_status,
        provider=provider,
        provider_request_id=provider_request_id,
        provider_error_type=provider_error_type,
        provider_error_code=provider_error_code,
    )


__all__ = ["error_info", "failure_pb"]
