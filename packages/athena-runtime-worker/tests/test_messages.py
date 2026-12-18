"""Unit tests for the worker's pure framing/task-planning logic."""

from __future__ import annotations

from athena_runtime_worker import messages
from athena_runtime_worker._pb import failure_pb, pb
from athena_runtime_worker.failures import error_info


def test_error_info_preserves_explicit_certainty_on_the_wire() -> None:
    for certainty in [failure_pb.FAILURE_CERTAINTY_KNOWN, failure_pb.FAILURE_CERTAINTY_UNKNOWN]:
        for retryable in [False, True]:
            error = error_info(
                kind=failure_pb.FAILURE_KIND_INTERNAL,
                code="worker_failed",
                message="exact diagnostic",
                certainty=certainty,
                retryable=retryable,
            )
            decoded = pb.ErrorInfo.FromString(error.SerializeToString())
            assert decoded.failure.certainty == certainty
            assert decoded.failure.retryable is retryable
            assert decoded.failure.message == "exact diagnostic"


def _target(model: str, *, route_id: str = "route-test") -> pb.InferenceTarget:
    return pb.InferenceTarget(
        route_id=route_id,
        adapter=pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
        endpoint_url="http://127.0.0.1/test",
        model_key=model,
        auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
    )


def _echo_assignment(task_id: str = "task-1") -> pb.AssignTask:
    return pb.AssignTask(
        task_id=task_id,
        model_turn=pb.ModelTurnSpec(
            inference_target=_target(
                messages.ECHO_MODEL,
                route_id=messages.ECHO_ROUTE_ID,
            ),
        ),
    )


def test_build_hello_advertises_capabilities() -> None:
    hello = messages.build_hello(
        worker_id="worker-1",
        version="9.9.9",
        adapters=[
            pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
            pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
        ],
        tool_catalog_hash="catalog-v1",
    )
    assert hello.WhichOneof("body") == "hello"
    assert hello.hello.worker_id == "worker-1"
    assert list(hello.hello.adapters) == [
        pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
        pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
    ]
    assert hello.hello.tool_catalog_hash == "catalog-v1"
    assert hello.hello.protocol_revision == pb.RUNTIME_WORKER_PROTOCOL_REVISION_ORDERED_CONTEXT


def test_heartbeat_reports_drain_state() -> None:
    active = messages.build_heartbeat(draining=False)
    assert active.heartbeat.drain_state == pb.DRAIN_STATE_ACTIVE

    draining = messages.build_heartbeat(draining=True)
    assert draining.heartbeat.drain_state == pb.DRAIN_STATE_DRAINING


def test_echo_assignment_streams_delta_then_completes() -> None:
    plan = messages.plan_probe_or_reject_assignment(_echo_assignment("task-echo"))
    kinds = [message.WhichOneof("body") for message in plan]
    assert kinds == ["task_event", "task_completed"]

    event, completed = plan

    assert event.task_event.task_id == "task-echo"
    assert event.task_event.WhichOneof("event") == "text_delta"
    assert event.task_event.text_delta.delta == messages.ECHO_TEXT

    assert completed.task_completed.task_id == "task-echo"
    assert completed.task_completed.WhichOneof("result") == "model_turn"
    blocks = completed.task_completed.model_turn.content_blocks
    assert len(blocks) == 1
    assert blocks[0].WhichOneof("kind") == "text"
    assert blocks[0].text.text == messages.ECHO_TEXT


def test_non_echo_model_turn_fails_closed() -> None:
    assign = pb.AssignTask(
        task_id="task-real",
        model_turn=pb.ModelTurnSpec(
            inference_target=_target("claude-fable-5"),
        ),
    )
    plan = messages.plan_probe_or_reject_assignment(assign)
    kinds = [message.WhichOneof("body") for message in plan]
    assert kinds == ["task_failed"]
    failure = plan[-1].task_failed
    assert failure.task_id == "task-real"
    assert failure.error.failure.kind == failure_pb.FAILURE_KIND_INTERNAL
    assert failure.error.failure.code == "worker_internal"
    assert failure.error.failure.retryable is False
    assert failure.error.failure.message == messages.INVALID_ASSIGNMENT_MESSAGE


def test_upstream_echo_name_is_not_a_transport_probe_for_a_product_route() -> None:
    assign = pb.AssignTask(
        task_id="task-real-echo-name",
        model_turn=pb.ModelTurnSpec(
            inference_target=_target(messages.ECHO_MODEL),
        ),
    )

    assert messages.is_echo_probe(assign) is False
