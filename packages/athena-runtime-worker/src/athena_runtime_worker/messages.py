"""Pure builders for the worker side of the runtime gateway contract.

Everything here is a plain function over protobuf messages with no channel or
I/O, so worker framing and the transport health probe can be unit-tested
without a live gateway.
"""

from __future__ import annotations

from collections.abc import Sequence

from ._pb import pb
from .failures import error_info, failure_pb

# Shared-secret metadata header the gateway checks against ATHENA_WORKER_TOKEN.
WORKER_TOKEN_HEADER = "x-athena-worker-token"

# Transport health probe: this reserved route identity produces an end-to-end
# streamed response without making a provider call. Product routes use UUIDs,
# so an upstream model that happens to share the sentinel remains an ordinary
# provider request.
ECHO_ROUTE_ID = "__echo__"
ECHO_MODEL = "__echo__"
ECHO_TEXT = "echo"

INVALID_ASSIGNMENT_MESSAGE = "assignment is missing a supported task spec"


def build_hello(
    *,
    worker_id: str,
    version: str,
    adapters: Sequence[int],
    tool_catalog_hash: str = "",
) -> pb.WorkerSessionRequest:
    """The first frame on a fresh stream, advertising the worker's capabilities."""
    return pb.WorkerSessionRequest(
        hello=pb.Hello(
            worker_id=worker_id,
            version=version,
            adapters=list(adapters),
            tool_catalog_hash=tool_catalog_hash,
            protocol_revision=pb.RUNTIME_WORKER_PROTOCOL_REVISION_ORDERED_CONTEXT,
        )
    )


def build_heartbeat(
    *,
    draining: bool,
) -> pb.WorkerSessionRequest:
    """A periodic liveness and admission-state report."""
    return pb.WorkerSessionRequest(
        heartbeat=pb.Heartbeat(
            drain_state=pb.DRAIN_STATE_DRAINING if draining else pb.DRAIN_STATE_ACTIVE,
        )
    )


def build_going_away(*, grace_seconds: int) -> pb.WorkerSessionRequest:
    return pb.WorkerSessionRequest(going_away=pb.GoingAway(grace_seconds=grace_seconds))


def _text_block(text: str) -> pb.ModelContentBlock:
    return pb.ModelContentBlock(text=pb.ModelTextBlock(text=text))


def is_echo_probe(assign: pb.AssignTask) -> bool:
    return (
        assign.WhichOneof("spec") == "model_turn"
        and assign.model_turn.HasField("inference_target")
        and assign.model_turn.inference_target.route_id == ECHO_ROUTE_ID
        and assign.model_turn.inference_target.model_key == ECHO_MODEL
    )


def plan_probe_or_reject_assignment(
    assign: pb.AssignTask, *, seq_start: int = 1
) -> list[pb.WorkerSessionRequest]:
    """Build the echo-probe response or reject a malformed assignment.

    Every supported real task kind is dispatched by ``RuntimeWorker`` before
    this function is reached. The only valid remaining assignment is the
    reserved ``__echo__`` transport probe; an unset or future unknown oneof is
    rejected explicitly rather than masquerading as an unimplemented runtime.
    """
    task_id = assign.task_id
    messages: list[pb.WorkerSessionRequest] = []

    if is_echo_probe(assign):
        messages.append(
            pb.WorkerSessionRequest(
                task_event=pb.TaskEvent(
                    task_id=task_id,
                    seq=seq_start,
                    text_delta=pb.TextDelta(stream_key="assistant", delta=ECHO_TEXT),
                )
            )
        )
        messages.append(
            pb.WorkerSessionRequest(
                task_completed=pb.TaskCompleted(
                    task_id=task_id,
                    model_turn=pb.ModelTurnResult(
                        content_blocks=[_text_block(ECHO_TEXT)],
                        usage=pb.TokenUsage(),
                    ),
                )
            )
        )
        return messages

    messages.append(
        pb.WorkerSessionRequest(
            task_failed=pb.TaskFailed(
                task_id=task_id,
                error=error_info(
                    certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
                    kind=failure_pb.FAILURE_KIND_INTERNAL,
                    code="worker_internal",
                    message=INVALID_ASSIGNMENT_MESSAGE,
                ),
            )
        )
    )
    return messages


def build_task_cancelled(task_id: str) -> pb.WorkerSessionRequest:
    return pb.WorkerSessionRequest(task_cancelled=pb.TaskCancelled(task_id=task_id))
