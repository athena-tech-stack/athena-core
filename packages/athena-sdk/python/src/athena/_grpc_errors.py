"""Shared decoding for canonical ``google.rpc.Status`` service failures."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import cast

import grpc
from google.protobuf.descriptor import Descriptor
from google.rpc import error_details_pb2, status_pb2

from athena._failure import failure_value
from athena._proto.common.v1 import errors_pb2


@dataclass(frozen=True, slots=True)
class GrpcFieldViolation:
    field: str
    description: str


@dataclass(frozen=True, slots=True)
class GrpcServiceFailure:
    kind: str
    certainty: str
    message: str
    retryable: bool
    transport_status: str
    error_code: str | None
    field_violations: tuple[GrpcFieldViolation, ...]


def grpc_service_failure(
    exc: grpc.aio.AioRpcError,
    *,
    operation: str,
    resumable_stream: bool = False,
) -> GrpcServiceFailure:
    """Decode server failures; classify transport loss for the caller's recovery contract.

    Only resumable streams may recover ambiguous transport INTERNAL/UNKNOWN
    outcomes. Their callers must preserve identity and bound recovery; this is
    not permission to replay an arbitrary RPC. Structured server policy wins.
    """

    detail = _structured_error_details(exc)
    message = str(exc.details() or "").strip()
    if detail is not None:
        structured_message, _error_code, _retryable, _kind, _certainty, _violations = detail
        message = structured_message or message
    if not message:
        message = f"{operation} failed"
    return GrpcServiceFailure(
        kind=detail[3] if detail is not None else _transport_failure_kind(exc.code()),
        certainty=detail[4] if detail is not None else "unknown",
        message=message,
        retryable=detail[2]
        if detail is not None
        else (
            exc.code() in {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED}
            or resumable_stream
            and exc.code()
            in {
                grpc.StatusCode.CANCELLED,
                # A previous stream can still be draining during re-admission.
                grpc.StatusCode.ALREADY_EXISTS,
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                grpc.StatusCode.INTERNAL,
                grpc.StatusCode.UNKNOWN,
            }
        ),
        transport_status=exc.code().name.lower(),
        error_code=detail[1] if detail is not None else None,
        field_violations=detail[5] if detail is not None else (),
    )


def grpc_failure_value(
    exc: grpc.aio.AioRpcError,
    *,
    operation: str,
    resumable_stream: bool = False,
) -> errors_pb2.Failure:
    failure = grpc_service_failure(exc, operation=operation, resumable_stream=resumable_stream)
    return failure_value(
        kind=failure.kind,
        certainty=failure.certainty,
        code=failure.error_code or f"rpc_{failure.transport_status}",
        message=failure.message,
        retryable=failure.retryable,
    )


def _transport_failure_kind(status: grpc.StatusCode) -> str:
    return {
        grpc.StatusCode.INVALID_ARGUMENT: "invalid_argument",
        grpc.StatusCode.UNAUTHENTICATED: "unauthenticated",
        grpc.StatusCode.PERMISSION_DENIED: "permission_denied",
        grpc.StatusCode.NOT_FOUND: "not_found",
        grpc.StatusCode.ABORTED: "conflict",
        grpc.StatusCode.FAILED_PRECONDITION: "failed_precondition",
        grpc.StatusCode.RESOURCE_EXHAUSTED: "resource_exhausted",
        grpc.StatusCode.UNAVAILABLE: "unavailable",
        grpc.StatusCode.DEADLINE_EXCEEDED: "unavailable",
    }.get(status, "internal")


def _structured_error_details(
    exc: grpc.aio.AioRpcError,
) -> (
    tuple[
        str,
        str,
        bool,
        str,
        str,
        tuple[GrpcFieldViolation, ...],
    ]
    | None
):
    metadata = exc.trailing_metadata()
    if metadata is None:
        return None
    entries = cast(Sequence[tuple[str, str | bytes]], metadata)
    for key, value in entries:
        if key != "grpc-status-details-bin" or not isinstance(value, bytes):
            continue
        status = status_pb2.Status()
        try:
            status.ParseFromString(value)
        except Exception:  # noqa: BLE001 - malformed remote metadata is ignored safely
            continue
        if status.code != exc.code().value[0]:
            return None
        failure: errors_pb2.Failure | None = None
        violations: list[GrpcFieldViolation] = []
        for detail in status.details:
            if detail.Is(cast(Descriptor, errors_pb2.Failure.DESCRIPTOR)):
                if failure is not None:
                    return None
                decoded_failure = errors_pb2.Failure()
                if detail.Unpack(decoded_failure):
                    failure = decoded_failure
            elif detail.Is(cast(Descriptor, error_details_pb2.BadRequest.DESCRIPTOR)):
                bad_request = error_details_pb2.BadRequest()
                if detail.Unpack(bad_request):
                    violations.extend(
                        GrpcFieldViolation(
                            field=violation.field,
                            description=violation.description,
                        )
                        for violation in bad_request.field_violations
                    )
        if failure is None:
            return None
        kind = failure_kind_name(failure.kind)
        certainty = failure_certainty_name(failure.certainty)
        if (
            kind is None
            or certainty is None
            or not failure.code.strip()
            or failure.code != failure.code.strip()
            or not failure.message.strip()
            or failure.message != failure.message.strip()
            or failure.message != status.message
        ):
            return None
        return (
            failure.message,
            failure.code,
            failure.retryable,
            kind,
            certainty,
            tuple(violations),
        )
    return None


def failure_kind_name(value: int) -> str | None:
    names: dict[int, str] = {
        errors_pb2.FAILURE_KIND_INVALID_ARGUMENT: "invalid_argument",
        errors_pb2.FAILURE_KIND_UNAUTHENTICATED: "unauthenticated",
        errors_pb2.FAILURE_KIND_PERMISSION_DENIED: "permission_denied",
        errors_pb2.FAILURE_KIND_NOT_FOUND: "not_found",
        errors_pb2.FAILURE_KIND_CONFLICT: "conflict",
        errors_pb2.FAILURE_KIND_FAILED_PRECONDITION: "failed_precondition",
        errors_pb2.FAILURE_KIND_RESOURCE_EXHAUSTED: "resource_exhausted",
        errors_pb2.FAILURE_KIND_UNAVAILABLE: "unavailable",
        errors_pb2.FAILURE_KIND_INTERNAL: "internal",
    }
    return names.get(value)


def failure_certainty_name(value: int) -> str | None:
    names: dict[int, str] = {
        errors_pb2.FAILURE_CERTAINTY_KNOWN: "known",
        errors_pb2.FAILURE_CERTAINTY_UNKNOWN: "unknown",
    }
    return names.get(value)


__all__ = [
    "GrpcFieldViolation",
    "GrpcServiceFailure",
    "failure_certainty_name",
    "failure_kind_name",
    "grpc_service_failure",
]
