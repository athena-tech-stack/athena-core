"""Canonical failures raised only by Athena-owned operation boundaries."""

from __future__ import annotations

from athena._proto.common.v1 import errors_pb2 as pb


def failure_value(
    *,
    kind: str,
    code: str,
    message: str,
    retryable: bool,
    certainty: str,
) -> pb.Failure:
    return pb.Failure(
        kind=f"FAILURE_KIND_{kind.upper()}",
        code=code,
        message=message.strip(),
        retryable=retryable,
        certainty=f"FAILURE_CERTAINTY_{certainty.upper()}",
    )


class FailureError(Exception):
    """Carry a producer-classified Failure without reinterpreting it in the harness."""

    def __init__(self, failure: pb.Failure, *, transport_status: str | None = None) -> None:
        super().__init__(failure.message)
        self.failure = pb.Failure()
        self.failure.CopyFrom(failure)
        self.transport_status = transport_status

    @property
    def kind(self) -> str:
        return pb.FailureKind.Name(self.failure.kind).removeprefix("FAILURE_KIND_").lower()

    @property
    def certainty(self) -> str:
        return (
            pb.FailureCertainty.Name(self.failure.certainty)
            .removeprefix("FAILURE_CERTAINTY_")
            .lower()
        )

    @property
    def retryable(self) -> bool:
        return self.failure.retryable
