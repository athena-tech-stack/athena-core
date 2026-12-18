"""Tests for RuntimeWorker control-frame handling without a live channel."""

from __future__ import annotations

import asyncio

import grpc
import pytest

from athena_runtime_worker import messages
from athena_runtime_worker._pb import pb, pb_grpc
from athena_runtime_worker.json_objects import encode_json_object
from athena_runtime_worker.worker import (
    RUNTIME_WORKER_MAX_MESSAGE_BYTES,
    RuntimeWorker,
    WorkerConfig,
)


def _worker() -> RuntimeWorker:
    return RuntimeWorker(WorkerConfig(worker_id="worker-test"))


@pytest.mark.parametrize("value", ["", " ", "-1", "nan", "inf", "-inf", "invalid"])
def test_worker_rejects_invalid_shutdown_configuration(value: str) -> None:
    with pytest.raises(ValueError):
        WorkerConfig.from_env({"ATHENA_WORKER_SHUTDOWN_GRACE_SECONDS": value})


def test_worker_allows_an_explicit_zero_shutdown_grace() -> None:
    assert (
        WorkerConfig.from_env({"ATHENA_WORKER_SHUTDOWN_GRACE_SECONDS": "0"}).shutdown_grace_seconds
        == 0
    )


def test_worker_uses_only_declared_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    from athena_runtime_worker import worker

    monkeypatch.setattr(
        worker,
        "_CONFIGURATION_DEFAULTS",
        {
            "ATHENA_WORKER_GRPC_BIND_ADDR": "127.0.0.1:60061",
            "ATHENA_WORKER_SHUTDOWN_GRACE_SECONDS": "3.5",
        },
    )
    config = WorkerConfig.from_env({})
    assert config.control_api_url == "127.0.0.1:60061"
    assert config.shutdown_grace_seconds == 3.5
    with pytest.raises(ValueError, match="ATHENA_WORKER_GRPC_BIND_ADDR"):
        WorkerConfig.from_env({"ATHENA_WORKER_GRPC_BIND_ADDR": ""})
    monkeypatch.setattr(worker, "_CONFIGURATION_DEFAULTS", {})
    with pytest.raises(ValueError, match="ATHENA_WORKER_GRPC_BIND_ADDR"):
        WorkerConfig.from_env({})


def _target(
    model: str,
    *,
    adapter: int = pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
    route_id: str = "route-test",
) -> pb.InferenceTarget:
    return pb.InferenceTarget(
        route_id=route_id,
        adapter=adapter,
        endpoint_url=(
            "https://example.test/v1/messages"
            if adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES
            else "https://example.test/v1/responses"
        ),
        model_key=model,
        auth_scheme=pb.INFERENCE_AUTH_SCHEME_BEARER,
        ephemeral_credential="test-key",
    )


class _FirstControlCall:
    def __init__(self, control: pb.WorkerSessionResponse) -> None:
        self._control = control

    async def read(self) -> pb.WorkerSessionResponse:
        return self._control


class _BlockedStreamCall:
    """Bidi-call double whose second outbound write never completes."""

    def __init__(self) -> None:
        self.writes: list[pb.WorkerSessionRequest] = []
        self.cancelled = False
        self._blocked_read = asyncio.Event()
        self._hello_read = False

    async def read(self) -> pb.WorkerSessionResponse:
        if not self._hello_read:
            self._hello_read = True
            return pb.WorkerSessionResponse(
                hello_ack=pb.HelloAck(
                    worker_session_id="fence-test",
                    protocol_revision=pb.RUNTIME_WORKER_PROTOCOL_REVISION_ORDERED_CONTEXT,
                )
            )
        await self._blocked_read.wait()
        return grpc.aio.EOF

    def __aiter__(self):
        return self

    async def __anext__(self):
        await self._blocked_read.wait()
        raise StopAsyncIteration

    async def write(self, message: pb.WorkerSessionRequest) -> None:
        self.writes.append(message)
        if len(self.writes) >= 2:
            await asyncio.Event().wait()

    async def done_writing(self) -> None:
        return None

    def cancel(self) -> None:
        self.cancelled = True
        self._blocked_read.set()


class _ClosedStreamCall:
    """Bidi-call double whose inbound stream closes immediately."""

    def __init__(self) -> None:
        self.writes: list[pb.WorkerSessionRequest] = []
        self._hello_read = False

    async def read(self):
        if not self._hello_read:
            self._hello_read = True
            return pb.WorkerSessionResponse(
                hello_ack=pb.HelloAck(
                    worker_session_id="fence-closed",
                    protocol_revision=pb.RUNTIME_WORKER_PROTOCOL_REVISION_ORDERED_CONTEXT,
                )
            )
        return grpc.aio.EOF

    def __aiter__(self):
        return self

    async def __anext__(self):
        raise StopAsyncIteration

    async def write(self, message: pb.WorkerSessionRequest) -> None:
        self.writes.append(message)

    async def done_writing(self) -> None:
        return None

    def cancel(self) -> None:
        return None


async def _drain(outbound: asyncio.Queue) -> list[pb.WorkerSessionRequest]:
    collected: list[pb.WorkerSessionRequest] = []
    while not outbound.empty():
        collected.append(outbound.get_nowait())
    return collected


def test_config_from_env_reads_local_overrides() -> None:
    config = WorkerConfig.from_env(
        {
            "ATHENA_WORKER_GRPC_BIND_ADDR": "127.0.0.1:6000",
            "ATHENA_WORKER_ID": "replica-7",
            "ATHENA_WORKER_TOKEN": "  secret  ",
            "ATHENA_WORKER_SHUTDOWN_GRACE_SECONDS": "7.5",
        }
    )
    assert config.control_api_url == "127.0.0.1:6000"
    assert config.worker_id == "replica-7"
    assert config.worker_token == "secret"
    assert config.shutdown_grace_seconds == 7.5
    assert config.adapters == (
        pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
        pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
        pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
    )


@pytest.mark.parametrize(
    ("target", "canonical"),
    [
        ("127.0.0.1:50061", "127.0.0.1:50061"),
        ("127.42.0.7:6000", "127.42.0.7:6000"),
        ("[::1]:50061", "[::1]:50061"),
    ],
)
def test_config_accepts_only_local_targets(target: str, canonical: str) -> None:
    assert WorkerConfig(control_api_url=target).control_api_url == canonical


@pytest.mark.parametrize(
    "target",
    [
        "0.0.0.0:50061",
        "[::]:50061",
        "10.0.0.5:6000",
        "192.0.2.5:50061",
        "[2001:db8::5]:50061",
        "control.internal:50061",
        "dns:///localhost:50061",
        "xds:///localhost:50061",
        "ipv4:127.0.0.1:50061",
        "unix:///tmp/athena-worker.sock",
        "::1:50061",
        "user@localhost:50061",
        "localhost:0",
        "localhost:65536",
    ],
)
def test_config_rejects_nonlocal_or_unsupported_targets(target: str) -> None:
    with pytest.raises(ValueError, match="control_api_url"):
        WorkerConfig(control_api_url=target)


def test_channel_disables_http_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, object] = {}
    sentinel = object()

    def insecure_channel(target: str, **kwargs: object):
        captured["target"] = target
        captured.update(kwargs)
        return sentinel

    monkeypatch.setattr(grpc.aio, "insecure_channel", insecure_channel)
    channel = RuntimeWorker(WorkerConfig())._channel()
    assert channel is sentinel
    assert captured == {
        "target": "127.0.0.1:50061",
        "options": (
            ("grpc.enable_http_proxy", 0),
            ("grpc.max_receive_message_length", RUNTIME_WORKER_MAX_MESSAGE_BYTES),
            ("grpc.max_send_message_length", RUNTIME_WORKER_MAX_MESSAGE_BYTES),
        ),
    }


async def test_duplicate_hello_ack_is_rejected_after_registration() -> None:
    worker = _worker()
    with pytest.raises(RuntimeError, match="duplicate HelloAck"):
        await worker._handle_control(
            pb.WorkerSessionResponse(hello_ack=pb.HelloAck(worker_session_id="fence-123")),
            asyncio.Queue(),
        )


async def test_exact_hello_ack_is_required_before_assignment_admission() -> None:
    worker = _worker()
    await worker._await_hello_ack(
        _FirstControlCall(
            pb.WorkerSessionResponse(
                hello_ack=pb.HelloAck(
                    worker_session_id="fence-123",
                    protocol_revision=pb.RUNTIME_WORKER_PROTOCOL_REVISION_ORDERED_CONTEXT,
                )
            )
        )
    )
    assert worker.worker_session_id == "fence-123"

    with pytest.raises(RuntimeError, match="protocol revision"):
        await _worker()._await_hello_ack(
            _FirstControlCall(
                pb.WorkerSessionResponse(hello_ack=pb.HelloAck(worker_session_id="fence-123"))
            )
        )


async def test_control_loop_uses_explicit_read_api(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = _worker()
    controls = [pb.WorkerSessionResponse(), grpc.aio.EOF]
    handled: list[pb.WorkerSessionResponse] = []

    class ReadOnlyCall:
        async def read(self):
            return controls.pop(0)

        def __aiter__(self):
            raise AssertionError("stream iterator API must not be mixed with write()")

    async def handle(
        control: pb.WorkerSessionResponse,
        _outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
    ) -> None:
        handled.append(control)

    monkeypatch.setattr(worker, "_handle_control", handle)
    await worker._control_loop(ReadOnlyCall(), asyncio.Queue())

    assert len(handled) == 1


async def test_assign_task_echo_round_trip_enqueues_responses() -> None:
    worker = _worker()
    outbound: asyncio.Queue = asyncio.Queue()
    assign = pb.AssignTask(
        task_id="task-1",
        model_turn=pb.ModelTurnSpec(
            inference_target=_target(
                messages.ECHO_MODEL,
                route_id=messages.ECHO_ROUTE_ID,
            ),
        ),
    )
    await worker._handle_control(pb.WorkerSessionResponse(assign_task=assign), outbound)
    # The assignment runs on its own task; let it complete.
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    produced = await _drain(outbound)
    kinds = [message.WhichOneof("body") for message in produced]
    assert kinds == ["task_event", "task_completed"]


def _real_model_turn(task_id: str = "task-real") -> pb.AssignTask:
    context_inputs = pb.TurnContextInputs(
        context_generation=1,
    )
    context_inputs.transcript_items.add(
        seq=1,
        role="user",
        kind="user_message",
    ).payload.CopyFrom(encode_json_object({"content": "hello"}))
    return pb.AssignTask(
        task_id=task_id,
        model_turn=pb.ModelTurnSpec(
            inference_target=_target("claude-fable-5"),
            directive_kind="user_message",
            context_inputs=context_inputs,
            prompt_cache_key="athena:test:1",
        ),
    )


async def test_real_model_turn_streams_delta_then_completes(monkeypatch) -> None:
    worker = _worker()
    outbound: asyncio.Queue = asyncio.Queue()

    async def fake_run(spec, target, compiled, provider_state, on_text_delta):
        assert target.adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES
        assert compiled.messages[0]["content"] == "hello"
        assert provider_state is None
        await on_text_delta("anthropic:text:0", "hi")
        return pb.ModelTurnResult(content_blocks=[])

    monkeypatch.setattr("athena_runtime_worker.worker.turns.run_model_turn", fake_run)
    await worker._execute_assignment(_real_model_turn(), outbound)

    produced = await _drain(outbound)
    kinds = [message.WhichOneof("body") for message in produced]
    assert kinds == ["task_event", "task_completed"]
    assert produced[0].task_event.text_delta.delta == "hi"


async def test_real_model_turn_failure_reports_task_failed(monkeypatch) -> None:
    worker = _worker()
    outbound: asyncio.Queue = asyncio.Queue()

    async def fake_run(spec, target, compiled, provider_state, on_text_delta):
        raise RuntimeError("provider exploded")

    monkeypatch.setattr("athena_runtime_worker.worker.turns.run_model_turn", fake_run)
    await worker._execute_assignment(_real_model_turn(), outbound)

    produced = await _drain(outbound)
    kinds = [message.WhichOneof("body") for message in produced]
    assert kinds == ["task_failed"]
    assert produced[0].task_failed.error.failure.code == "provider_error"
    assert produced[0].task_failed.error.failure.message == "provider exploded"


async def test_provider_assignments_have_no_independent_worker_capacity_gate(monkeypatch) -> None:
    worker = _worker()
    outbound: asyncio.Queue = asyncio.Queue()
    started = 0
    all_started = asyncio.Event()
    release = asyncio.Event()

    async def fake_run(spec, target, compiled, provider_state, on_text_delta):
        nonlocal started
        started += 1
        if started == 20:
            all_started.set()
        await release.wait()
        return pb.ModelTurnResult()

    monkeypatch.setattr("athena_runtime_worker.worker.turns.run_model_turn", fake_run)
    assignments = [
        asyncio.create_task(worker._execute_assignment(_real_model_turn(f"task-{index}"), outbound))
        for index in range(20)
    ]

    await asyncio.wait_for(all_started.wait(), timeout=1)
    release.set()
    await asyncio.gather(*assignments)


async def test_context_compile_restores_latest_provider_continuation_state() -> None:
    worker = _worker()
    inputs = pb.TurnContextInputs(context_generation=1)
    inputs.provider_state.CopyFrom(
        encode_json_object({"previous_response_id": "resp_latest", "context_generation": 1})
    )
    spec = pb.ModelTurnSpec(
        inference_target=_target(
            "gpt-5.1",
            adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
        ),
        directive_kind="tool_results",
        context_inputs=inputs,
        prompt_cache_key="athena:test:1",
    )
    _, provider_state, target = worker._compile_assignment_context(spec)
    assert target.adapter == pb.INFERENCE_ADAPTER_OPENAI_RESPONSES
    assert provider_state == {
        "previous_response_id": "resp_latest",
        "context_generation": 1,
    }


def test_model_assignment_contract_rejects_missing_context_generation() -> None:
    worker = _worker()
    spec = pb.ModelTurnSpec(
        inference_target=_target("claude-fable-5"),
        directive_kind="user_message",
        context_inputs=pb.TurnContextInputs(
            context_generation=0,
        ),
    )

    with pytest.raises(ValueError, match="context generation"):
        worker._compile_assignment_context(spec)


async def test_drain_control_sets_draining_flag() -> None:
    worker = _worker()
    outbound: asyncio.Queue = asyncio.Queue()
    await worker._handle_control(
        pb.WorkerSessionResponse(drain=pb.Drain(grace_seconds=5)),
        outbound,
    )
    assert worker._draining is True
    assert worker._drain_requested.is_set()


async def test_draining_worker_cancels_queued_assignment() -> None:
    worker = _worker()
    worker._request_drain(1)
    outbound: asyncio.Queue = asyncio.Queue()
    await worker._handle_control(
        pb.WorkerSessionResponse(assign_task=_real_model_turn("after-drain")), outbound
    )
    produced = await _drain(outbound)
    assert [message.WhichOneof("body") for message in produced] == ["task_cancelled"]


async def test_signal_during_blocked_stream_cancels_inflight_and_finishes_bounded() -> None:
    worker = RuntimeWorker(
        WorkerConfig(
            worker_id="worker-signal",
            heartbeat_interval_seconds=60,
            shutdown_grace_seconds=0.01,
            stream_close_timeout_seconds=0.01,
        )
    )
    started = asyncio.Event()

    async def in_flight() -> None:
        started.set()
        await asyncio.Event().wait()

    assignment = asyncio.create_task(in_flight())
    worker._assignment_tasks["blocked-task"] = assignment
    assignment.add_done_callback(
        lambda completed: worker._assignment_done("blocked-task", completed)
    )
    await started.wait()

    call = _BlockedStreamCall()
    outbound: asyncio.Queue = asyncio.Queue()
    stop_event = asyncio.Event()
    serving = asyncio.create_task(worker._serve_call(call, outbound, stop_event))
    await asyncio.sleep(0)
    stop_event.set()
    await asyncio.wait_for(serving, timeout=0.25)

    assert assignment.cancelled()
    assert call.cancelled is True
    assert [message.WhichOneof("body") for message in call.writes] == [
        "going_away",
        "task_cancelled",
    ]
    assert call.writes[0].going_away.grace_seconds == 1


async def test_drain_preserves_task_that_completes_inside_grace() -> None:
    worker = RuntimeWorker(
        WorkerConfig(
            worker_id="worker-graceful",
            shutdown_grace_seconds=0.2,
            stream_close_timeout_seconds=0.01,
        )
    )
    outbound: asyncio.Queue = asyncio.Queue()
    release = asyncio.Event()

    async def finishing() -> None:
        await release.wait()
        await outbound.put(
            pb.WorkerSessionRequest(
                task_completed=pb.TaskCompleted(
                    task_id="finishing-task", model_turn=pb.ModelTurnResult()
                )
            )
        )

    assignment = asyncio.create_task(finishing())
    worker._assignment_tasks["finishing-task"] = assignment
    assignment.add_done_callback(
        lambda completed: worker._assignment_done("finishing-task", completed)
    )
    draining = asyncio.create_task(worker._drain_owned_assignments(outbound, 0.2))
    going_away = await outbound.get()
    assert going_away.WhichOneof("body") == "going_away"
    release.set()
    await draining

    produced = await _drain(outbound)
    assert [message.WhichOneof("body") for message in produced] == ["task_completed"]
    assert assignment.cancelled() is False


async def test_cancel_task_emits_cancelled() -> None:
    worker = _worker()
    outbound: asyncio.Queue = asyncio.Queue()
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def in_flight() -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.create_task(in_flight())
    worker._assignment_tasks["task-9"] = task
    await started.wait()
    await worker._handle_control(
        pb.WorkerSessionResponse(cancel_task=pb.CancelTask(task_id="task-9", reason="user")),
        outbound,
    )
    produced = await _drain(outbound)
    assert task.cancelled()
    assert cancelled.is_set()
    assert [message.WhichOneof("body") for message in produced] == ["task_cancelled"]
    assert produced[0].task_cancelled.task_id == "task-9"


async def test_cancellation_resistant_task_drains_without_false_acknowledgement() -> None:
    worker = RuntimeWorker(
        WorkerConfig(
            worker_id="worker-resistant-cancel",
            task_cancel_grace_seconds=0.01,
        )
    )
    outbound: asyncio.Queue = asyncio.Queue()
    started = asyncio.Event()
    release = asyncio.Event()

    async def resistant() -> None:
        started.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue

    task = asyncio.create_task(resistant())
    worker._assignment_tasks["task-resistant"] = task
    await started.wait()
    await asyncio.wait_for(
        worker._handle_control(
            pb.WorkerSessionResponse(
                cancel_task=pb.CancelTask(task_id="task-resistant", reason="user")
            ),
            outbound,
        ),
        timeout=0.1,
    )

    assert worker._draining is True
    assert outbound.empty()
    assert task.done() is False
    release.set()
    await asyncio.wait_for(task, timeout=0.1)


async def test_resistant_assignment_drain_fences_stream_without_false_acknowledgement() -> None:
    worker = RuntimeWorker(
        WorkerConfig(
            worker_id="worker-resistant-drain",
            stream_close_timeout_seconds=0.01,
        )
    )
    started = asyncio.Event()
    release = asyncio.Event()

    async def resistant() -> None:
        started.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue

    assignment = asyncio.create_task(resistant())
    worker._assignment_tasks["task-resistant-drain"] = assignment
    await started.wait()

    call = _BlockedStreamCall()
    outbound: asyncio.Queue = asyncio.Queue()
    stop_event = asyncio.Event()
    serving = asyncio.create_task(worker._serve_call(call, outbound, stop_event))
    await asyncio.sleep(0)
    worker._request_drain(0)
    await asyncio.wait_for(serving, timeout=0.25)

    assert worker.retirement_requested is True
    assert assignment.done() is False
    assert [message.WhichOneof("body") for message in call.writes] == ["going_away"]

    release.set()
    await asyncio.wait_for(assignment, timeout=0.1)


async def test_transport_loss_with_resistant_assignment_requests_retirement() -> None:
    worker = RuntimeWorker(
        WorkerConfig(
            worker_id="worker-resistant-transport-loss",
            task_cancel_grace_seconds=0.01,
        )
    )
    started = asyncio.Event()
    release = asyncio.Event()

    async def resistant() -> None:
        started.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue

    assignment = asyncio.create_task(resistant())
    worker._assignment_tasks["task-resistant-transport-loss"] = assignment
    await started.wait()

    await asyncio.wait_for(
        worker._serve_call(_ClosedStreamCall(), asyncio.Queue(), asyncio.Event()),
        timeout=0.25,
    )

    assert worker.retirement_requested is True
    assert assignment.done() is False

    release.set()
    await asyncio.wait_for(assignment, timeout=0.1)


async def test_runtime_worker_force_retires_after_fenced_drain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = _worker()

    async def retired_session(_stop_event: asyncio.Event) -> None:
        worker._retirement_requested = True

    class Retired(RuntimeError):
        pass

    def force_retire() -> None:
        raise Retired

    monkeypatch.setattr(worker, "_run_session", retired_session)
    monkeypatch.setattr(worker, "_force_retire_process", force_retire)

    with pytest.raises(Retired):
        await worker.run()


async def test_worker_session_sends_authenticated_hello_before_serving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = RuntimeWorker(WorkerConfig(worker_id="worker-session", worker_token="worker-secret"))
    observed: dict[str, object] = {}

    class Channel:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

    class Stub:
        def __init__(self, channel):
            assert isinstance(channel, Channel)

        def WorkerSession(self, *, metadata):
            observed["metadata"] = metadata
            return object()

    async def serve(call, outbound, stop_event):
        observed["call"] = call
        observed["hello"] = await outbound.get()
        observed["stop_event"] = stop_event

    monkeypatch.setattr(worker, "_channel", lambda: Channel())
    monkeypatch.setattr(pb_grpc, "RuntimeWorkerGatewayServiceStub", Stub)
    monkeypatch.setattr(worker, "_serve_call", serve)
    stop_event = asyncio.Event()

    await worker._run_session(stop_event)

    hello = observed["hello"]
    assert hello.hello.worker_id == "worker-session"
    assert hello.hello.tool_catalog_hash
    assert observed["metadata"] == ((messages.WORKER_TOKEN_HEADER, "worker-secret"),)
    assert observed["stop_event"] is stop_event


async def test_reconnect_loop_recovers_from_unexpected_session_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = _worker()
    stop_event = asyncio.Event()
    attempts = 0
    backoffs: list[float] = []

    async def run_session(_stop_event):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("temporary failure")
        stop_event.set()

    async def sleep_or_stop(seconds, _stop_event):
        backoffs.append(seconds)

    monkeypatch.setattr(worker, "_run_session", run_session)
    monkeypatch.setattr("athena_runtime_worker.worker._sleep_or_stop", sleep_or_stop)

    await worker.run(stop_event=stop_event)

    assert attempts == 2
    assert backoffs == [worker._config.initial_backoff_seconds]
    assert worker.worker_session_id is None


async def test_retirement_path_returns_after_forcing_process_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = _worker()
    worker._retirement_requested = True
    forced: list[bool] = []

    async def run_session(_stop_event):
        return None

    monkeypatch.setattr(worker, "_run_session", run_session)
    monkeypatch.setattr(worker, "_force_retire_process", lambda: forced.append(True))

    await worker.run()

    assert forced == [True]


async def test_compaction_assignment_reports_success_and_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = _worker()
    outbound: asyncio.Queue = asyncio.Queue()
    assign = pb.AssignTask(task_id="compact-1", compaction=pb.CompactionSpec())

    async def succeed(_spec):
        return pb.CompactionResult(covers_through_seq=7)

    monkeypatch.setattr("athena_runtime_worker.worker.compaction.run_compaction", succeed)
    await worker._execute_assignment(assign, outbound)
    produced = await _drain(outbound)
    assert [message.WhichOneof("body") for message in produced] == [
        "task_completed",
    ]
    assert produced[-1].task_completed.compaction.covers_through_seq == 7

    async def fail(_spec):
        raise RuntimeError("cannot compact")

    monkeypatch.setattr("athena_runtime_worker.worker.compaction.run_compaction", fail)
    await worker._execute_assignment(assign, outbound)
    produced = await _drain(outbound)
    assert [message.WhichOneof("body") for message in produced] == [
        "task_failed",
    ]
    assert produced[-1].task_failed.error.failure.message == "cannot compact"


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda spec: spec.ClearField("context_inputs"), "missing context_inputs"),
        (
            lambda spec: spec.context_inputs.transcript_items.add(
                seq=1,
                role="user",
                kind="user_message",
            ),
            "strictly ordered",
        ),
        (
            lambda spec: spec.context_inputs.transcript_items.add(
                seq=2,
                role="user",
                kind="",
            ),
            "transcript item is incomplete",
        ),
        (
            lambda spec: spec.context_inputs.transcript_items.add(
                seq=2,
                role="user",
                kind="session_context",
            ),
            "transcript item is incomplete",
        ),
        (lambda spec: setattr(spec, "directive_kind", ""), "directive kind"),
    ],
)
def test_context_assignment_rejects_malformed_canonical_snapshots(mutate, message) -> None:
    worker = _worker()
    spec = _real_model_turn().model_turn
    if "strictly ordered" in message:
        spec.context_inputs.transcript_items.add(
            seq=1,
            role="user",
            kind="user_message",
            payload=encode_json_object({"content": "duplicate"}),
        )
    mutate(spec)

    with pytest.raises(ValueError, match=message):
        worker._compile_assignment_context(spec)


def test_context_assignment_accepts_session_context_change_without_payload() -> None:
    worker = _worker()
    spec = _real_model_turn().model_turn
    spec.context_inputs.transcript_items.add(
        seq=2,
        role="user",
        kind="session_context",
        session_context_change=pb.SessionContextChange(
            initial=encode_json_object({"permissions": "skip"}),
        ),
    )

    compiled, _, _ = worker._compile_assignment_context(spec)
    assert any(
        isinstance(message.get("content"), str) and "<session_context>" in message["content"]
        for message in compiled.messages
    )


async def test_sleep_or_stop_returns_on_timeout_and_early_stop() -> None:
    from athena_runtime_worker.worker import _sleep_or_stop

    unset = asyncio.Event()
    await _sleep_or_stop(0, unset)

    already_set = asyncio.Event()
    already_set.set()
    await _sleep_or_stop(10, already_set)
