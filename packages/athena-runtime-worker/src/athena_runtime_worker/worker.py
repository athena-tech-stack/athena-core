"""Stateless runtime worker that dials the Rust control-api gRPC gateway.

Topology: the worker is the gRPC *client*. It opens one long-lived
``WorkerSession`` bidirectional stream, says Hello, then serves AssignTask
frames the gateway pushes down. Crash recovery is "reconnect + Hello"; the
gateway mints a fresh fencing token each time.

Model turns run for real: a non-``__echo__`` model turn is executed against the
provider backend, streaming text deltas as they arrive and completing with a
ModelTurnResult. The ``__echo__`` model and the deterministic stub tasks remain
available for isolated gateway and worker smoke coverage.
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import itertools
import json
import logging
import math
import os
import socket
from dataclasses import dataclass, field
from importlib.resources import files

import grpc

from . import compaction, messages, provider_tool_catalog, turns
from . import context as context_mod
from ._pb import pb, pb_grpc
from .inference_targets import SUPPORTED_ADAPTERS, ResolvedInferenceTarget, target_from_spec
from .json_objects import decode_json_object

logger = logging.getLogger("athena_runtime_worker")

_DEFAULT_ADAPTERS = SUPPORTED_ADAPTERS
_CONFIGURATION_DEFAULTS = json.loads(
    files("athena_runtime_worker").joinpath("_configuration_defaults.json").read_text()
)
_DEFAULT_STREAM_CLOSE_TIMEOUT_SECONDS = 2.0
_DEFAULT_TASK_CANCEL_GRACE_SECONDS = 2.0
# Keep this transport allowance aligned with
# athena_proto::transport::RUNTIME_WORKER_MAX_MESSAGE_BYTES.
RUNTIME_WORKER_MAX_MESSAGE_BYTES = 72 * 1024 * 1024


def _configuration_value(values: dict[str, str], name: str) -> str:
    raw = values[name] if name in values else _CONFIGURATION_DEFAULTS.get(name)
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{name} is required and must not be blank")
    return raw.strip()


def _canonical_local_control_api_url(value: str) -> str:
    target = value.strip()
    host: str
    raw_port: str
    if target.startswith("["):
        closing = target.find("]")
        if closing <= 1 or target[closing + 1 : closing + 2] != ":":
            raise ValueError("control_api_url must be a local TCP address")
        host = target[1:closing]
        raw_port = target[closing + 2 :]
    else:
        if target.count(":") != 1:
            raise ValueError("control_api_url must be a local TCP address")
        host, raw_port = target.rsplit(":", 1)

    try:
        port = int(raw_port)
    except ValueError as exc:
        raise ValueError("control_api_url must be a local TCP address") from exc
    if not 1 <= port <= 65535:
        raise ValueError("control_api_url must use a port between 1 and 65535")

    try:
        address = ipaddress.ip_address(host)
    except ValueError as exc:
        raise ValueError("control_api_url must use a numeric loopback address") from exc
    if not address.is_loopback:
        raise ValueError("control_api_url must use an IPv4 or IPv6 loopback address")
    if isinstance(address, ipaddress.IPv6Address):
        return f"[{address.compressed}]:{port}"
    return f"{address.compressed}:{port}"


@dataclass
class WorkerConfig:
    control_api_url: str = field(
        default_factory=lambda: _configuration_value({}, "ATHENA_WORKER_GRPC_BIND_ADDR")
    )
    worker_id: str = field(default_factory=socket.gethostname)
    version: str = "0.1.0"
    adapters: tuple[int, ...] = _DEFAULT_ADAPTERS
    worker_token: str | None = None
    heartbeat_interval_seconds: float = 10.0
    initial_backoff_seconds: float = 0.5
    max_backoff_seconds: float = 15.0
    shutdown_grace_seconds: float = field(
        default_factory=lambda: float(
            _configuration_value({}, "ATHENA_WORKER_SHUTDOWN_GRACE_SECONDS")
        )
    )
    stream_close_timeout_seconds: float = _DEFAULT_STREAM_CLOSE_TIMEOUT_SECONDS
    task_cancel_grace_seconds: float = _DEFAULT_TASK_CANCEL_GRACE_SECONDS

    def __post_init__(self) -> None:
        self.control_api_url = _canonical_local_control_api_url(self.control_api_url)
        if not self.worker_id.strip():
            raise ValueError("ATHENA_WORKER_ID must not be blank")
        if not math.isfinite(self.shutdown_grace_seconds) or self.shutdown_grace_seconds < 0:
            raise ValueError(
                "ATHENA_WORKER_SHUTDOWN_GRACE_SECONDS must be a non-negative finite number"
            )
        if not math.isfinite(self.task_cancel_grace_seconds) or self.task_cancel_grace_seconds <= 0:
            raise ValueError("task_cancel_grace_seconds must be a positive finite number")

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> WorkerConfig:
        env = env if env is not None else dict(os.environ)
        token = (env.get("ATHENA_WORKER_TOKEN") or "").strip() or None
        return cls(
            control_api_url=_configuration_value(env, "ATHENA_WORKER_GRPC_BIND_ADDR"),
            worker_id=env.get("ATHENA_WORKER_ID", socket.gethostname()),
            worker_token=token,
            shutdown_grace_seconds=float(
                _configuration_value(env, "ATHENA_WORKER_SHUTDOWN_GRACE_SECONDS")
            ),
        )


class RuntimeWorker:
    """Owns the reconnect loop and one live gateway session at a time."""

    def __init__(self, config: WorkerConfig) -> None:
        self._config = config
        self._draining = False
        self._worker_session_id: str | None = None
        self._assignment_tasks: dict[str, asyncio.Task[None]] = {}
        self._drain_requested = asyncio.Event()
        self._requested_grace_seconds: float | None = None
        self._retirement_requested = False

    @property
    def worker_session_id(self) -> str | None:
        """The fencing token from the most recent HelloAck, if connected."""
        return self._worker_session_id

    @property
    def retirement_requested(self) -> bool:
        """Whether a non-cooperative assignment requires process retirement."""
        return self._retirement_requested

    async def run(self, *, stop_event: asyncio.Event | None = None) -> None:
        """Connect, serve, and reconnect with backoff until ``stop_event`` is set."""
        stop_event = stop_event or asyncio.Event()
        backoff = self._config.initial_backoff_seconds
        while not stop_event.is_set():
            try:
                await self._run_session(stop_event)
                backoff = self._config.initial_backoff_seconds
            except grpc.aio.AioRpcError as exc:
                logger.warning("gateway session dropped: %s", exc.code())
            except Exception:  # noqa: BLE001 - keep the reconnect loop alive
                logger.exception("unexpected error in gateway session")
            finally:
                self._worker_session_id = None
            if self._retirement_requested:
                self._force_retire_process()
                return
            if stop_event.is_set() or self._draining:
                break
            await _sleep_or_stop(backoff, stop_event)
            backoff = min(backoff * 2, self._config.max_backoff_seconds)

    async def _run_session(self, stop_event: asyncio.Event) -> None:
        metadata = None
        if self._config.worker_token:
            metadata = ((messages.WORKER_TOKEN_HEADER, self._config.worker_token),)

        async with self._channel() as channel:
            stub = pb_grpc.RuntimeWorkerGatewayServiceStub(channel)
            outbound: asyncio.Queue[pb.WorkerSessionRequest | None] = asyncio.Queue()
            call = stub.WorkerSession(metadata=metadata)

            await outbound.put(
                messages.build_hello(
                    worker_id=self._config.worker_id,
                    version=self._config.version,
                    adapters=self._config.adapters,
                    tool_catalog_hash=provider_tool_catalog.tool_catalog_hash(),
                )
            )
            await self._serve_call(call, outbound, stop_event)

    def _channel(self) -> grpc.aio.Channel:
        return grpc.aio.insecure_channel(
            self._config.control_api_url,
            options=(
                ("grpc.enable_http_proxy", 0),
                ("grpc.max_receive_message_length", RUNTIME_WORKER_MAX_MESSAGE_BYTES),
                ("grpc.max_send_message_length", RUNTIME_WORKER_MAX_MESSAGE_BYTES),
            ),
        )

    async def _serve_call(
        self,
        call: grpc.aio.StreamStreamCall,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
        stop_event: asyncio.Event,
    ) -> None:
        """Serve one stream until transport loss or the single drain path wins."""
        writer = asyncio.create_task(self._writer_loop(call, outbound))
        heartbeat: asyncio.Task[None] | None = None
        reader: asyncio.Task[None] | None = None
        stop_wait = asyncio.create_task(stop_event.wait())
        drain_wait = asyncio.create_task(self._drain_requested.wait())
        graceful = False
        try:
            hello_ack_task = asyncio.create_task(self._await_hello_ack(call))
            try:
                done, _ = await asyncio.wait(
                    {hello_ack_task, writer, stop_wait, drain_wait},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not hello_ack_task.done():
                    hello_ack_task.cancel()
                    await asyncio.gather(hello_ack_task, return_exceptions=True)
            if stop_wait in done or drain_wait in done:
                if stop_wait in done:
                    self._request_drain(self._config.shutdown_grace_seconds)
                graceful = True
                grace_seconds = self._requested_grace_seconds or 0.0
                await self._drain_owned_assignments(outbound, grace_seconds)
                await self._close_outbound(call, outbound, writer)
                return
            if writer in done:
                await writer
            if hello_ack_task in done:
                await hello_ack_task
            heartbeat = asyncio.create_task(self._heartbeat_loop(outbound, stop_event))
            reader = asyncio.create_task(self._control_loop(call, outbound))
            done, _ = await asyncio.wait(
                {writer, reader, stop_wait, drain_wait},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_wait in done or drain_wait in done:
                if stop_wait in done:
                    self._request_drain(self._config.shutdown_grace_seconds)
                graceful = True
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)
                grace_seconds = self._requested_grace_seconds or 0.0
                await self._drain_owned_assignments(outbound, grace_seconds)
                await self._close_outbound(call, outbound, writer)
                return
            if writer in done:
                await writer
            if reader in done:
                await reader
        finally:
            for task in (heartbeat, reader, stop_wait, drain_wait):
                if task is not None and not task.done():
                    task.cancel()
            await asyncio.gather(
                *(task for task in (heartbeat, reader, stop_wait, drain_wait) if task is not None),
                return_exceptions=True,
            )
            if not writer.done():
                await outbound.put(None)
                try:
                    await asyncio.wait_for(
                        writer, timeout=self._config.stream_close_timeout_seconds
                    )
                except Exception:  # noqa: BLE001 - bound cleanup after transport loss
                    if not writer.done():
                        writer.cancel()
                    await asyncio.gather(writer, return_exceptions=True)
            if not graceful:
                await self._cancel_owned_assignments()

    async def _await_hello_ack(self, call: grpc.aio.StreamStreamCall) -> None:
        """Require the exact edge revision before this worker admits any task."""
        control = await call.read()
        if control is grpc.aio.EOF or control.WhichOneof("body") != "hello_ack":
            raise RuntimeError("first gateway control frame must be HelloAck")
        hello_ack = control.hello_ack
        if (
            hello_ack.protocol_revision != pb.RUNTIME_WORKER_PROTOCOL_REVISION_ORDERED_CONTEXT
            or not hello_ack.worker_session_id.strip()
        ):
            raise RuntimeError("gateway runtime-worker protocol revision does not match")
        self._worker_session_id = hello_ack.worker_session_id
        logger.info("registered with gateway; session=%s", self._worker_session_id)

    async def _control_loop(
        self,
        call: grpc.aio.StreamStreamCall,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
    ) -> None:
        while True:
            control = await call.read()
            if control is grpc.aio.EOF:
                return
            await self._handle_control(control, outbound)

    def _request_drain(self, grace_seconds: float) -> None:
        grace_seconds = max(0.0, grace_seconds)
        self._draining = True
        if self._requested_grace_seconds is None:
            self._requested_grace_seconds = grace_seconds
        else:
            self._requested_grace_seconds = min(self._requested_grace_seconds, grace_seconds)
        self._drain_requested.set()

    async def _drain_owned_assignments(
        self,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
        grace_seconds: float,
    ) -> None:
        await outbound.put(
            messages.build_going_away(grace_seconds=min(math.ceil(grace_seconds), (2**32) - 1))
        )
        assignments = dict(self._assignment_tasks)
        pending: set[asyncio.Task[None]] = set()
        if assignments:
            completion_grace = max(
                0.0,
                grace_seconds - self._config.stream_close_timeout_seconds,
            )
            _, pending = await asyncio.wait(set(assignments.values()), timeout=completion_grace)
        if pending:
            for task in pending:
                task.cancel()
            # Let cooperative provider coroutines observe cancellation within
            # the configured cancellation grace window. A task that keeps
            # running after this point cannot truthfully be acknowledged as
            # cancelled: the gateway must fence it as Lost.
            await asyncio.wait(
                pending,
                timeout=min(
                    self._config.task_cancel_grace_seconds,
                    self._config.stream_close_timeout_seconds,
                ),
            )
            for task_id, task in assignments.items():
                if task in pending and task.cancelled():
                    await outbound.put(messages.build_task_cancelled(task_id))
            still_running = [task for task in pending if not task.done()]
            if still_running:
                self._retirement_requested = True
                logger.error(
                    "worker retirement required; assignments ignored cancellation grace: %s",
                    len(still_running),
                )
        logger.info(
            "worker drain complete; completed=%d cancelled=%d retirement=%s",
            sum(task.done() and not task.cancelled() for task in assignments.values()),
            sum(task.cancelled() for task in assignments.values()),
            self._retirement_requested,
        )

    def _force_retire_process(self) -> None:
        """Terminate before asyncio shutdown can wait forever on a live task."""
        logger.critical("retiring worker process after non-cooperative cancellation")
        os._exit(1)

    async def _cancel_owned_assignments(self) -> None:
        tasks = [task for task in self._assignment_tasks.values() if not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            _, pending = await asyncio.wait(
                tasks,
                timeout=self._config.task_cancel_grace_seconds,
            )
            if pending:
                # The stream has already failed, so there is no terminal
                # acknowledgement to send. Do not let a task that swallowed
                # cancellation prevent reconnect or outlive this process.
                self._retirement_requested = True
                logger.error(
                    "worker retirement required after transport loss; assignments ignored "
                    "cancellation grace: %s",
                    len(pending),
                )

    async def _close_outbound(
        self,
        call: grpc.aio.StreamStreamCall,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
        writer: asyncio.Task[None],
    ) -> None:
        await outbound.put(None)
        deadline = asyncio.get_running_loop().time() + self._config.stream_close_timeout_seconds
        try:
            await asyncio.wait_for(
                asyncio.shield(writer),
                timeout=max(0.0, deadline - asyncio.get_running_loop().time()),
            )
            await asyncio.wait_for(
                call.done_writing(),
                timeout=max(0.0, deadline - asyncio.get_running_loop().time()),
            )
        except Exception:  # noqa: BLE001 - bound and terminate a wedged stream
            if not writer.done():
                writer.cancel()
            await asyncio.gather(writer, return_exceptions=True)
            call.cancel()

    async def _writer_loop(
        self,
        call: grpc.aio.StreamStreamCall,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
    ) -> None:
        while True:
            message = await outbound.get()
            if message is None:
                break
            await call.write(message)

    async def _heartbeat_loop(
        self,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
        stop_event: asyncio.Event,
    ) -> None:
        while not stop_event.is_set():
            await asyncio.sleep(self._config.heartbeat_interval_seconds)
            await outbound.put(
                messages.build_heartbeat(
                    draining=self._draining,
                )
            )

    async def _handle_control(
        self,
        control: pb.WorkerSessionResponse,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
    ) -> None:
        kind = control.WhichOneof("body")
        if kind == "hello_ack":
            raise RuntimeError("gateway sent a duplicate HelloAck")
        elif kind == "assign_task":
            task_id = control.assign_task.task_id
            if self._draining:
                await outbound.put(messages.build_task_cancelled(task_id))
                return
            existing = self._assignment_tasks.get(task_id)
            if existing is not None and not existing.done():
                logger.warning("ignoring duplicate live assignment %s", task_id)
                return
            task = asyncio.create_task(self._execute_assignment(control.assign_task, outbound))
            self._assignment_tasks[task_id] = task
            task.add_done_callback(
                lambda completed, assigned_task_id=task_id: self._assignment_done(
                    assigned_task_id, completed
                )
            )
        elif kind == "cancel_task":
            cancel_task_id = control.cancel_task.task_id
            task = self._assignment_tasks.get(cancel_task_id)
            if task is not None and not task.done():
                task.cancel()
                await self._finish_task_cancellation(cancel_task_id, task, outbound)
                return
            await outbound.put(messages.build_task_cancelled(cancel_task_id))
        elif kind == "drain":
            self._request_drain(float(control.drain.grace_seconds))
            logger.info("gateway requested drain; grace=%ss", control.drain.grace_seconds)

    async def _finish_task_cancellation(
        self,
        task_id: str,
        task: asyncio.Task[None],
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
    ) -> None:
        _, pending = await asyncio.wait(
            {task},
            timeout=self._config.task_cancel_grace_seconds,
        )
        if pending:
            logger.error(
                "assignment %s ignored cancellation grace; draining worker session",
                task_id,
            )
            # Do not claim TaskCancelled while execution may still be
            # live. The gateway's matching grace retires this session
            # and fences every late terminal message.
            self._request_drain(0.0)
            return
        if not task.cancelled():
            # The assignment suppressed cancellation and completed
            # normally (or failed) inside the grace period. Its own terminal
            # frame is authoritative; do not emit a contradictory ack.
            return
        await outbound.put(messages.build_task_cancelled(task_id))

    def _assignment_done(self, task_id: str, task: asyncio.Task[None]) -> None:
        if self._assignment_tasks.get(task_id) is task:
            self._assignment_tasks.pop(task_id, None)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.error("assignment %s crashed", task_id, exc_info=error)

    async def _execute_assignment(
        self,
        assign: pb.AssignTask,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
    ) -> None:
        if _is_real_model_turn(assign):
            await self._run_model_turn(assign, outbound)
        elif assign.WhichOneof("spec") == "compaction":
            await self._run_compaction(assign, outbound)
        else:
            for message in messages.plan_probe_or_reject_assignment(assign):
                await outbound.put(message)

    def _compile_assignment_context(
        self, spec: pb.ModelTurnSpec
    ) -> tuple[context_mod.CompiledContext, dict | None, ResolvedInferenceTarget]:
        """Compile the sole Rust-supplied context snapshot into local provider input."""
        if not spec.HasField("context_inputs"):
            raise ValueError("model-turn assignment is missing context_inputs")
        inputs = spec.context_inputs
        if inputs.context_generation < 1:
            raise ValueError("model-turn assignment has no valid context generation")
        previous_seq = 0
        for item in inputs.transcript_items:
            if item.seq <= previous_seq:
                raise ValueError("model-turn transcript items are not strictly ordered")
            kind = item.kind.strip()
            has_body = (
                item.HasField("session_context_change")
                if kind == "session_context"
                else item.HasField("payload")
            )
            if not kind or not has_body:
                raise ValueError("model-turn transcript item is incomplete")
            previous_seq = item.seq
        target = target_from_spec(spec, assignment="model-turn")
        if not spec.directive_kind.strip():
            raise ValueError("model-turn assignment has no directive kind")
        pack = context_mod.compile_minimal_context(
            inputs,
            model=target.model_key,
        )
        provider_state = (
            decode_json_object(inputs.provider_state) if inputs.HasField("provider_state") else None
        )
        return pack, provider_state, target

    async def _run_compaction(
        self,
        assign: pb.AssignTask,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
    ) -> None:
        task_id = assign.task_id
        try:
            result = await compaction.run_compaction(assign.compaction)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - typed task failure at the boundary
            await outbound.put(
                pb.WorkerSessionRequest(
                    task_failed=pb.TaskFailed(
                        task_id=task_id,
                        error=turns.classify_provider_error(exc),
                    )
                )
            )
            return
        await outbound.put(
            pb.WorkerSessionRequest(
                task_completed=pb.TaskCompleted(task_id=task_id, compaction=result)
            )
        )

    async def _run_model_turn(
        self,
        assign: pb.AssignTask,
        outbound: asyncio.Queue[pb.WorkerSessionRequest | None],
    ) -> None:
        task_id = assign.task_id
        try:
            compiled, provider_state, target = self._compile_assignment_context(assign.model_turn)
        except Exception as exc:  # noqa: BLE001 — surfaced as a task failure below
            await outbound.put(
                pb.WorkerSessionRequest(
                    task_failed=pb.TaskFailed(
                        task_id=task_id,
                        error=turns.context_compile_error(exc),
                    )
                )
            )
            return

        sequence = itertools.count(1)

        async def _on_text_delta(stream_key: str, delta: str) -> None:
            await outbound.put(
                pb.WorkerSessionRequest(
                    task_event=pb.TaskEvent(
                        task_id=task_id,
                        seq=next(sequence),
                        text_delta=pb.TextDelta(stream_key=stream_key, delta=delta),
                    )
                )
            )

        try:
            result = await turns.run_model_turn(
                assign.model_turn,
                target,
                compiled,
                provider_state,
                _on_text_delta,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - reported to the gateway as a typed failure
            error = turns.classify_provider_error(exc)
            logger.warning("model turn %s failed: %s", task_id, error.failure.message)
            await outbound.put(
                pb.WorkerSessionRequest(
                    task_failed=pb.TaskFailed(
                        task_id=task_id,
                        error=error,
                    )
                )
            )
            return

        await outbound.put(
            pb.WorkerSessionRequest(
                task_completed=pb.TaskCompleted(task_id=task_id, model_turn=result)
            )
        )


def _is_real_model_turn(assign: pb.AssignTask) -> bool:
    return assign.WhichOneof("spec") == "model_turn" and not messages.is_echo_probe(assign)


async def _sleep_or_stop(seconds: float, stop_event: asyncio.Event) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop_event.wait(), timeout=seconds)
