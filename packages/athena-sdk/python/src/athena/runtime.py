"""Adaptive block runtime calls for the Python SDK.

The objects in this module are binding-local.  Only generated runtime-call
requests/projections and tagged block completions cross the wire.
"""

from __future__ import annotations

import asyncio
import inspect
import weakref
from collections.abc import Awaitable, Callable, Generator, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any
from uuid import UUID

from athena._async import gather_or_cancel as _gather_or_cancel
from athena._proto.execution.v1 import output_pb2 as execution_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena._replay_identity import ReplayIdentityAllocator
from athena._structured_values import InlineBudget
from athena._value_codec import encode_value, is_value_leaf
from athena._value_tree import (
    ExecutionOutputReference,
    OutputReference,
    encode_tree,
    snapshot_input,
)
from athena.block_worker_client import BlockWorkerClient
from athena.output_handle import OutputHandle
from athena.value_types import ArtifactRef, BlobRef, EncodedValue, InlineBytes
from athena.value_wire import PreparedBulkValue, encode_bulk_value

if TYPE_CHECKING:
    from athena.client import AthenaClient

PublishRuntimeInput = Callable[
    [str, str, Any],
    Awaitable[execution_pb.RuntimeInput],
]
SerializeExpansionValue = Callable[[Any], Awaitable[value_pb.Value]]


@dataclass(frozen=True)
class _RuntimeCallOutput:
    execution_output_id: UUID
    value: value_pb.Value


HydrateRuntimeOutput = Callable[[_RuntimeCallOutput], Awaitable[Any]]


@dataclass(frozen=True)
class CallFailure:
    """Durable error details reported by a failed or killed block call."""

    code: str
    message: str


@dataclass(frozen=True)
class CallSnapshot:
    """Terminal block-call observation returned by ``await call.wait()``.

    ``status`` is ``succeeded``, ``failed``, or ``killed``. Output payloads are
    not loaded by waiting for this observation.
    """

    id: UUID
    status: str
    failure: CallFailure | None


@dataclass(frozen=True)
class _RuntimeCallProjection:
    id: UUID
    call_key: str
    state: str
    version: int
    source: dict[str, str]
    error: CallFailure | None
    result_consumed: bool


def _contains_output_reference(value: Any, seen: set[int]) -> bool:
    if isinstance(value, OutputReference):
        return True
    if isinstance(value, OutputHandle) and value._format is None:
        if id(value) in seen:
            return False
        seen.add(id(value))
        return _contains_output_reference(value.get_data(), seen)
    if isinstance(value, (Mapping, list, tuple)):
        if id(value) in seen:
            return False
        seen.add(id(value))
        items = value.values() if isinstance(value, Mapping) else value
        return any(_contains_output_reference(item, seen) for item in items)
    return False


class AdaptiveRuntimeError(RuntimeError):
    """Base error for adaptive block binding failures."""


class RuntimeCallProtocolError(AdaptiveRuntimeError):
    """The action-scoped runtime-call API returned an invalid response."""


class RuntimeCallConflict(AdaptiveRuntimeError):
    """A call key was replayed with a different canonical request."""

    def __init__(self, call_key: str, message: str) -> None:
        super().__init__(f"Runtime call '{call_key}' conflicts with its first request: {message}")
        self._call_key = call_key


class RuntimeCallFailed(AdaptiveRuntimeError):
    """A materialized same-Run child failed."""

    def __init__(self, call_key: str, code: str, message: str) -> None:
        super().__init__(f"Runtime call '{call_key}' failed ({code}): {message}")
        self._call_key = call_key
        self.code = code
        self.message = message


class RuntimeCallKilled(AdaptiveRuntimeError):
    """A materialized same-Run child was killed."""

    def __init__(self, call_key: str, code: str, message: str) -> None:
        super().__init__(f"Runtime call '{call_key}' was killed ({code}): {message}")
        self._call_key = call_key
        self.code = code
        self.message = message


class IncompleteRuntimeCalls(AdaptiveRuntimeError):
    """A block tried to finish while child materialization was still active."""


class UnresolvedCallOutput(TypeError):
    """Python code tried to use a symbolic child output as a concrete value."""


class CallOutputs(Mapping[str, Any]):
    """Immutable mapping returned by awaiting a same-Run child call.

    Read loaded values by key, for example ``outputs["result"]``.
    """

    __slots__ = ("_raw_outputs", "_values")

    def __init__(
        self,
        values: Mapping[str, Any],
        raw_outputs: Mapping[str, _RuntimeCallOutput] | None = None,
    ) -> None:
        self._values = MappingProxyType(dict(values))
        self._raw_outputs = MappingProxyType(dict(raw_outputs or {}))

    def __getitem__(self, name: str) -> Any:
        return self._values[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    def __repr__(self) -> str:
        return f"CallOutputs({dict(self._values)!r})"

    def _raw_output(self, name: str) -> _RuntimeCallOutput:
        return self._raw_outputs[name]

    def _raw_output_for_identity(self, value: Any) -> _RuntimeCallOutput | None:
        # Only managed artifact references carry a meaningful author-visible
        # identity after hydration. Plain Python values may be mutable or
        # interned, so object identity is not a safe lineage capability for
        # them.
        if not isinstance(value, ArtifactRef):
            return None
        matches = [
            self._raw_outputs[name]
            for name, concrete in self._values.items()
            if concrete is value and name in self._raw_outputs
        ]
        return matches[0] if len(matches) == 1 else None


class CallOutputRef(OutputReference):
    """Symbolic named block output, usable in dynamic block or Run inputs.

    Forwarding the reference waits for readiness without hydrating it. Awaiting
    the reference loads only this named output; awaiting its handle loads all
    named outputs.
    """

    __slots__ = ("_handle", "_name")
    __hash__ = object.__hash__

    def __init__(self, handle: CallHandle, name: str) -> None:
        self._handle = handle
        self._name = name

    @property
    def output_name(self) -> str:
        return self._name

    def _replay_identity(self) -> tuple[str, ...]:
        return ("call", self._handle._call_key, self._name)

    async def _resolve_id(self) -> UUID:
        return (await self._handle._wait_output(self._name)).execution_output_id

    async def _load(self) -> Any:
        return await self._handle._wait_value(self._name)

    def _unresolved(self) -> UnresolvedCallOutput:
        return UnresolvedCallOutput(
            f"Output '{self._name}' from a deferred runtime call is symbolic. "
            f"Await this reference to load it, or use `(await handle).{self._name}`."
        )

    def __getattr__(self, _name: str) -> Any:
        raise self._unresolved()

    def __getitem__(self, _key: Any) -> Any:
        raise self._unresolved()

    def __bool__(self) -> bool:
        raise self._unresolved()

    def __iter__(self) -> Iterator[Any]:
        raise self._unresolved()

    def __len__(self) -> int:
        raise self._unresolved()

    def __int__(self) -> int:
        raise self._unresolved()

    def __float__(self) -> float:
        raise self._unresolved()

    def __index__(self) -> int:
        raise self._unresolved()

    def __eq__(self, _other: object) -> bool:
        raise self._unresolved()

    def __ne__(self, _other: object) -> bool:
        raise self._unresolved()

    def __lt__(self, _other: Any) -> bool:
        raise self._unresolved()

    def __le__(self, _other: Any) -> bool:
        raise self._unresolved()

    def __gt__(self, _other: Any) -> bool:
        raise self._unresolved()

    def __ge__(self, _other: Any) -> bool:
        raise self._unresolved()

    def __add__(self, _other: Any) -> Any:
        raise self._unresolved()

    def __radd__(self, _other: Any) -> Any:
        raise self._unresolved()

    def __sub__(self, _other: Any) -> Any:
        raise self._unresolved()

    def __rsub__(self, _other: Any) -> Any:
        raise self._unresolved()

    def __mul__(self, _other: Any) -> Any:
        raise self._unresolved()

    def __rmul__(self, _other: Any) -> Any:
        raise self._unresolved()

    def __truediv__(self, _other: Any) -> Any:
        raise self._unresolved()

    def __rtruediv__(self, _other: Any) -> Any:
        raise self._unresolved()

    def __format__(self, _format_spec: str) -> str:
        raise self._unresolved()

    def __str__(self) -> str:
        raise self._unresolved()

    def __repr__(self) -> str:
        return f"CallOutputRef(output_name={self._name!r})"


class CallHandle(Awaitable[CallOutputs]):
    """Lazy same-Run child call.

    Construction is synchronous. Completion and value hydration use shared
    shielded tasks, so cancellation of one waiter never implicitly cancels the
    durable child. A chained output reference needs completion, not hydration.
    ``await call.wait()`` observes terminal status without loading values;
    ``await call`` waits for success and hydrates all named outputs.
    """

    __slots__ = (
        "_call_key",
        "_code_selector",
        "_context",
        "_execution_error",
        "_hydration_error",
        "_inputs",
        "_label",
        "_output_names",
        "_projection",
        "_failure_receipts",
        "_result",
        "_source",
        "_task",
        "_values_task",
        "_output_tasks",
        "_outputs",
        "_claimed",
    )

    def __init__(
        self,
        *,
        context: BlockRuntimeContext,
        call_key: str,
        source: dict[str, Any],
        code_selector: dict[str, Any] | None,
        inputs: dict[str, Any],
        label: str,
        output_names: tuple[str, ...] | None,
    ) -> None:
        self._context = context
        self._call_key = call_key
        self._source = source
        self._code_selector = code_selector
        self._inputs = inputs
        self._label = label
        self._output_names = output_names
        self._task: asyncio.Task[_RuntimeCallProjection] | None = None
        self._values_task: asyncio.Task[CallOutputs] | None = None
        self._output_tasks: dict[str, asyncio.Task[Any]] = {}
        self._outputs: dict[str, _RuntimeCallOutput] = {}
        self._projection: _RuntimeCallProjection | None = None
        self._failure_receipts: list[
            tuple[BaseException, weakref.ReferenceType[asyncio.Task[Any]]]
        ] = []
        self._result: CallOutputs | None = None
        self._execution_error: BaseException | None = None
        self._hydration_error: BaseException | None = None
        self._claimed = False

    @property
    def _failure(self) -> BaseException | None:
        return self._execution_error or self._hydration_error

    @property
    def _failures(self) -> tuple[BaseException, ...]:
        failures = [
            error for error in (self._execution_error, self._hydration_error) if error is not None
        ]
        for task in self._output_tasks.values():
            if task.done() and not task.cancelled():
                error = task.exception()
                if error is not None and all(error is not previous for previous in failures):
                    failures.append(error)
        return tuple(failures)

    def output(self, name: str) -> CallOutputRef:
        """Select a named output for forwarding, or await it to load that value."""

        if not isinstance(name, str) or not name:
            raise TypeError("Runtime call output name must be a non-empty string")
        if self._output_names is not None and name not in self._output_names:
            raise AttributeError(
                f"Runtime call '{self._call_key}' does not declare output '{name}'. "
                f"Declared outputs: {list(self._output_names)}"
            )
        return CallOutputRef(self, name)

    def __bool__(self) -> bool:
        raise UnresolvedCallOutput(
            f"Runtime call '{self._call_key}' is deferred. Await it before using its outputs."
        )

    def __iter__(self) -> Iterator[Any]:
        raise UnresolvedCallOutput(
            f"Runtime call '{self._call_key}' is deferred. Await it before using its outputs."
        )

    def _ensure_task(self) -> asyncio.Task[_RuntimeCallProjection]:
        if self._task is None:
            self._task = asyncio.create_task(
                self._materialize(),
                name=f"athena-runtime-call:{self._call_key}",
            )
        return self._task

    async def _materialize(self) -> _RuntimeCallProjection:
        self._context._claim_dependency_closure(self)
        try:
            projection = await self._context._materialize(self)
        except BaseException as exc:
            self._execution_error = exc
            raise
        if projection.state in {"failed", "killed"}:
            assert projection.error is not None
            error_type = RuntimeCallFailed if projection.state == "failed" else RuntimeCallKilled
            self._execution_error = error_type(
                self._call_key, projection.error.code, projection.error.message
            )
        return projection

    def _ensure_values_task(self) -> asyncio.Task[CallOutputs]:
        if self._values_task is None:
            self._values_task = asyncio.create_task(
                self._hydrate(),
                name=f"athena-runtime-call-values:{self._call_key}",
            )
        return self._values_task

    async def _hydrate(self) -> CallOutputs:
        try:
            await self._context._acknowledge(self)
            outputs = await self._context._read_outputs(self)
            self._outputs.update(outputs)
            names = list(outputs)
            values = await _gather_or_cancel(self._wait_value(name) for name in names)
            result = CallOutputs(dict(zip(names, values, strict=True)), outputs)
        except BaseException as exc:
            self._hydration_error = exc
            raise
        self._result = result
        return result

    async def _wait_projection(self) -> _RuntimeCallProjection:
        try:
            return await asyncio.shield(self._ensure_task())
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._record_failure(exc)
            raise

    async def wait(self) -> CallSnapshot:
        """Wait for terminal status without hydrating outputs.

        Failed and killed calls return their status and failure details. Errors
        submitting or observing a call still raise. Cancelling this waiter does
        not cancel the durable call; use ``cancel()`` for that.
        """

        projection = await self._wait_projection()
        if self._execution_error is not None:
            self._record_failure(self._execution_error)
        await self._context._acknowledge(self)
        return CallSnapshot(projection.id, projection.state, projection.error)

    async def _wait_for_success(self) -> _RuntimeCallProjection:
        projection = await self._wait_projection()
        if self._execution_error is not None:
            self._record_failure(self._execution_error)
            raise self._execution_error
        return projection

    def _record_failure(self, exc: BaseException) -> None:
        task = asyncio.current_task()
        if task is not None and not any(
            error is exc and task_ref() is task for error, task_ref in self._failure_receipts
        ):
            self._failure_receipts.append((exc, weakref.ref(task)))

    async def _load(self) -> CallOutputs:
        await self._wait_for_success()
        try:
            result = await asyncio.shield(self._ensure_values_task())
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._record_failure(exc)
            raise
        await self._context._acknowledge(self)
        return result

    async def _wait_output(self, name: str) -> _RuntimeCallOutput:
        await self._wait_for_success()
        await self._context._acknowledge(self)
        return await self._context._read_output(self, name)

    async def _hydrate_one(self, output: _RuntimeCallOutput) -> Any:
        try:
            return await self._context._hydrate_output(output)
        except BaseException as exc:
            self._hydration_error = exc
            raise

    async def _wait_value(self, name: str) -> Any:
        output = await self._wait_output(name)
        if name not in self._output_tasks:
            self._output_tasks[name] = asyncio.create_task(
                self._hydrate_one(output),
                name=f"athena-output:{self._call_key}:{name}",
            )
        try:
            return await asyncio.shield(self._output_tasks[name])
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._record_failure(exc)
            raise

    def __await__(self) -> Generator[Any, None, CallOutputs]:
        return self._load().__await__()

    async def cancel(self) -> None:
        """Request durable cancellation of this call.

        This differs from cancelling a task that happens to await the handle;
        waiter cancellation is local and leaves materialization running.
        """

        self._context._claim_dependency_closure(self)
        task = self._ensure_task()
        await self._context._wait_until_submitted_or_done(self, task)
        if not task.done():
            await self._context._cancel(self)
        snapshot = await self.wait()
        if snapshot.status == "failed":
            assert self._execution_error is not None
            raise self._execution_error


_ACTIVE_BLOCK_RUNTIME_CONTEXT: ContextVar[BlockRuntimeContext | None] = ContextVar(
    "athena_block_runtime_context",
    default=None,
)


def active_block_runtime_context() -> BlockRuntimeContext | None:
    """Return the active executable-block context, if any."""

    return _ACTIVE_BLOCK_RUNTIME_CONTEXT.get()


@contextmanager
def activate_block_runtime_context(
    context: BlockRuntimeContext,
) -> Generator[BlockRuntimeContext, None, None]:
    """Activate one binding-local runtime context for root block invocation."""

    token = _ACTIVE_BLOCK_RUNTIME_CONTEXT.set(context)
    try:
        yield context
    finally:
        _ACTIVE_BLOCK_RUNTIME_CONTEXT.reset(token)


class BlockRuntimeContext:
    """Binding-local registry and materializer for calls made by one block."""

    def __init__(
        self,
        *,
        worker: BlockWorkerClient,
        task_id: str,
        publish_input: PublishRuntimeInput,
        hydrate_output: HydrateRuntimeOutput,
        serialize_expansion_value: SerializeExpansionValue | None = None,
        workspace_path: Path,
        poll_interval_s: float = 1.0,
        athena: AthenaClient | None = None,
    ) -> None:
        if not task_id.strip():
            raise ValueError("BlockRuntimeContext task_id is required")
        self._worker = worker
        self._task_id = task_id
        self._publish_input = publish_input
        self._hydrate_output = hydrate_output
        self._serialize_expansion_value = serialize_expansion_value
        self._workspace_path = workspace_path.resolve()
        self._poll_interval_s = poll_interval_s
        self._athena = athena
        self._handles: list[CallHandle] = []
        self._handles_by_key: dict[str, CallHandle] = {}
        self._replay_identities = ReplayIdentityAllocator()
        self._submitted: dict[str, asyncio.Event] = {}

    @property
    def athena(self) -> AthenaClient:
        """Return the runtime-injected Athena resource root."""

        if self._athena is None:
            from athena.session_resources import AthenaClientUnavailable

            raise AthenaClientUnavailable(
                "Athena client access is unavailable in this block runtime. "
                "The runtime must inject canonical transports."
            )
        return self._athena

    def _register_call(
        self,
        *,
        source: dict[str, Any],
        code_selector: dict[str, Any] | None,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        label: str,
        output_names: tuple[str, ...] | None = None,
    ) -> CallHandle:
        if args:
            raise TypeError(f"Runtime call '{label}' accepts keyword arguments only")
        normalized_source = _normalized_source(source)
        normalized_selector = _normalized_selector(code_selector)
        inputs = self._prepare_inputs(kwargs)
        key = self._replay_identities.allocate(
            kind="call",
            operation="runtime.call",
            location=self._source_location(),
            request={
                "source": normalized_source,
                "selector": normalized_selector,
                "inputs": inputs,
            },
        )
        if key in self._handles_by_key:
            raise RuntimeCallConflict(key, "the key was allocated more than once in this block")
        handle = CallHandle(
            context=self,
            call_key=key,
            source=normalized_source,
            code_selector=normalized_selector,
            inputs=inputs,
            label=label,
            output_names=output_names,
        )
        self._handles.append(handle)
        self._handles_by_key[key] = handle
        self._submitted[key] = asyncio.Event()
        return handle

    def _allocate_logical_mutation_key(self, operation: str, request: Any) -> str:
        return self._replay_identities.allocate(
            kind="mutation", operation=operation, location=self._source_location(), request=request
        )

    def _prepare_inputs(self, inputs: Mapping[str, Any]) -> dict[str, Any]:
        budget = InlineBudget()
        return {
            name: self._prepare_input(budget.plan(snapshot_input(inputs[name]), path=name))
            for name in sorted(inputs)
        }

    def _prepare_input(self, value: Any) -> Any:
        if isinstance(value, CallHandle):
            raise TypeError(
                "Select a named output of a deferred child call before passing it as input"
            )
        if isinstance(value, OutputReference):
            return value
        raw = self._raw_output_for_concrete(value)
        if raw is not None:
            return ExecutionOutputReference(raw.execution_output_id)
        if isinstance(value, dict):
            return {name: self._prepare_input(item) for name, item in value.items()}
        if isinstance(value, list):
            return [self._prepare_input(item) for item in value]
        if is_value_leaf(value):
            return value
        return PreparedBulkValue(*encode_bulk_value(value))

    def relative_source_path(self, raw_path: str | Path | None) -> str:
        if raw_path is None:
            raise AdaptiveRuntimeError(
                "Selector-free runtime calls require a concrete source file in the current "
                "workspace. Use an explicit Block(...) or Workflow(...) reference otherwise."
            )
        path = Path(raw_path)
        resolved = path.resolve() if path.is_absolute() else (self._workspace_path / path).resolve()
        try:
            relative = resolved.relative_to(self._workspace_path)
        except ValueError as exc:
            raise AdaptiveRuntimeError(
                "Selector-free runtime calls must resolve inside the current workspace. "
                "Use an explicit Block(...) or Workflow(...) reference for external code."
            ) from exc
        if not resolved.is_file():
            raise AdaptiveRuntimeError(
                f"Selector-free runtime call source does not exist: {relative}"
            )
        return str(relative).replace("\\", "/")

    async def completion_for(
        self,
        outputs: Mapping[str, Any],
    ) -> block_pb.BlockExpansion | None:
        """Freeze every still-deferred handle into one canonical expansion."""

        inflight = [
            handle._call_key
            for handle in self._handles
            if (handle._task is not None and not handle._task.done())
            or (handle._values_task is not None and not handle._values_task.done())
            or any(not task.done() for task in handle._output_tasks.values())
        ]
        if inflight:
            raise IncompleteRuntimeCalls(
                "Block cannot finish while runtime calls are still materializing: "
                f"{sorted(inflight)}. Await their tasks or explicitly cancel the handles."
            )

        completion_task = asyncio.current_task()
        observed_failure_handles = self._observed_failure_handles(completion_task)
        abandoned_failures = [
            handle
            for handle in self._handles
            if handle._claimed
            and handle._failure is not None
            and handle not in observed_failure_handles
        ]
        if abandoned_failures:
            # Retrieve failures from detached internal materialization tasks
            # before rejecting completion, so asyncio does not later report a
            # misleading "Task exception was never retrieved" warning.
            for handle in abandoned_failures:
                for task in (handle._task, handle._values_task, *handle._output_tasks.values()):
                    if task is not None and task.done() and not task.cancelled():
                        task.exception()
            call_keys = sorted(handle._call_key for handle in abandoned_failures)
            error = abandoned_failures[0]._failure
            assert error is not None
            raise IncompleteRuntimeCalls(
                "Block cannot finish with runtime-call failures observed only by "
                f"background or abandoned tasks: {call_keys}. Re-await each handle "
                "in the completing block task to acknowledge the failure."
            ) from error

        for handle in self._handles:
            if handle in observed_failure_handles:
                await self._acknowledge(handle)

        expansion_handles = [handle for handle in self._handles if not handle._claimed]
        unconsumed = [
            handle._call_key
            for handle in self._handles
            if handle._claimed
            and handle._projection is not None
            and handle._projection.state in {"succeeded", "failed", "killed"}
            and not handle._projection.result_consumed
        ]
        if unconsumed:
            raise IncompleteRuntimeCalls(
                "Block cannot finish with unacknowledged runtime-call results: "
                f"{sorted(unconsumed)}. Await the handles or explicitly cancel them."
            )
        if not expansion_handles and not _contains_output_reference(outputs, set()):
            return None
        expansion_keys = {handle._call_key for handle in expansion_handles}
        budget = InlineBudget()
        nodes: list[workflow_pb.WorkflowNode] = []
        for handle in expansion_handles:
            input_names = list(handle._inputs)
            input_exprs = await _gather_or_cancel(
                self._expansion_expr(
                    budget.plan(handle._inputs[name], path=f"{handle._call_key}/{name}"),
                    expansion_keys,
                )
                for name in input_names
            )
            call = workflow_pb.CallNode(source=_source_to_wire(handle._source))
            if handle._code_selector is not None:
                call.code_selector.CopyFrom(_selector_to_wire(handle._code_selector))
            nodes.append(
                workflow_pb.WorkflowNode(
                    id=handle._call_key,
                    label=handle._label,
                    call=call,
                    inputs=[
                        workflow_pb.NamedValueExpression(name=name, value=expression)
                        for name, expression in zip(
                            input_names,
                            input_exprs,
                            strict=True,
                        )
                    ],
                )
            )
        output_names = list(outputs)
        output_exprs = await _gather_or_cancel(
            self._expansion_expr(budget.plan(outputs[name], path=name), expansion_keys)
            for name in output_names
        )
        return block_pb.BlockExpansion(
            ir=workflow_pb.WorkflowIr(
                nodes=nodes,
                outputs=[
                    workflow_pb.NamedValueExpression(name=name, value=expression)
                    for name, expression in zip(
                        output_names,
                        output_exprs,
                        strict=True,
                    )
                ],
            ),
        )

    async def abort(self) -> None:
        """Stop binding-local pollers after root block failure.

        Durable parent-attempt failure remains the server-owned cancellation
        fence for already admitted children.
        """

        active: list[asyncio.Task[Any]] = [
            task
            for handle in self._handles
            for task in (handle._task, handle._values_task, *handle._output_tasks.values())
            if task is not None and not task.done()
        ]
        for task in active:
            task.cancel()
        if active:
            await asyncio.gather(*active, return_exceptions=True)

    async def _materialize(self, handle: CallHandle) -> _RuntimeCallProjection:
        input_names = list(handle._inputs)
        budget = InlineBudget()
        resolved_inputs = await _gather_or_cancel(
            self._runtime_call_input(
                handle._call_key,
                name.replace("~", "~0").replace("/", "~1"),
                handle._inputs[name],
                budget=budget,
            )
            for name in input_names
        )
        named_inputs = [
            execution_pb.NamedRuntimeInput(name=name, value=value)
            for name, value in zip(input_names, resolved_inputs, strict=True)
        ]
        try:
            projection = await self._projection_call(
                handle._call_key,
                lambda: self._worker.create_runtime_call(
                    task_id=self._task_id,
                    call_key=handle._call_key,
                    source=_source_to_wire(handle._source),
                    code_selector=(
                        None
                        if handle._code_selector is None
                        else _selector_to_wire(handle._code_selector)
                    ),
                    inputs=named_inputs,
                ),
            )
        finally:
            self._submitted[handle._call_key].set()
        handle._projection = projection
        projection = await self._poll_terminal(handle, projection)
        handle._projection = projection

        if projection.state == "succeeded":
            return projection

        error = projection.error
        if error is None:
            raise RuntimeCallProtocolError(
                f"Runtime call '{handle._call_key}' reached '{projection.state}' without an error"
            )
        if projection.state in {"failed", "killed"}:
            return projection
        raise RuntimeCallProtocolError(
            f"Runtime call '{handle._call_key}' returned unknown terminal state "
            f"'{projection.state}'"
        )

    def _runtime_call_input(
        self,
        call_key: str,
        input_name: str,
        value: Any,
        *,
        budget: InlineBudget | None = None,
    ) -> Awaitable[execution_pb.RuntimeInput]:
        async def publish_leaf(path: str, item: Any) -> value_pb.Value:
            if isinstance(item, CallHandle):
                raise TypeError(
                    "Select a named output of a deferred child call before passing it as input"
                )
            published = await self._publish_input(call_key, path, item)
            if published.WhichOneof("source") != "new_value":
                raise RuntimeCallProtocolError("Input publication must return a concrete value")
            return published.new_value

        def existing(item: Any) -> str | None:
            raw = self._raw_output_for_concrete(item)
            return str(raw.execution_output_id) if raw is not None else None

        return encode_tree(
            value,
            path=input_name,
            publish_leaf=publish_leaf,
            resolve_existing=existing,
            budget=budget,
        )

    def _claim_dependency_closure(
        self,
        handle: CallHandle,
        seen: set[str] | None = None,
    ) -> None:
        visited = seen if seen is not None else set()
        if handle._call_key in visited:
            raise AdaptiveRuntimeError(
                f"Runtime call dependency cycle includes '{handle._call_key}'"
            )
        visited.add(handle._call_key)
        handle._claimed = True
        for dependency in self._dependencies(handle._inputs):
            self._claim_dependency_closure(dependency, visited)
        visited.remove(handle._call_key)

    def _dependencies(self, value: Any) -> Iterator[CallHandle]:
        if isinstance(value, CallOutputRef):
            yield value._handle
            return
        if isinstance(value, CallHandle):
            raise TypeError(
                "A deferred child call cannot be used as a call input. Select a named output first."
            )
        if isinstance(value, (list, tuple)):
            for item in value:
                yield from self._dependencies(item)
            return
        if isinstance(value, dict):
            for item in value.values():
                yield from self._dependencies(item)

    def _observed_failure_handles(
        self,
        completion_task: asyncio.Task[Any] | None,
    ) -> set[CallHandle]:
        """Return failures acknowledged by the task completing this block.

        Receipts are handle-scoped. Exception identity is used only while
        walking that handle's dependency closure, because a dependency failure
        is re-raised through its sink. Unrelated handles may legitimately
        contain the same exception instance and must remain unobserved.
        """

        if completion_task is None:
            return set()
        observed: dict[CallHandle, set[int]] = {}
        for handle in self._handles:
            for error in handle._failures:
                if any(
                    receipt_error is error and task_ref() is completion_task
                    for receipt_error, task_ref in handle._failure_receipts
                ):
                    self._collect_observed_failure_closure(handle, error, observed)
        return {
            handle
            for handle, errors in observed.items()
            if all(id(error) in errors for error in handle._failures)
        }

    def _collect_observed_failure_closure(
        self,
        handle: CallHandle,
        error: BaseException,
        observed: dict[CallHandle, set[int]],
    ) -> None:
        if id(error) in observed.get(handle, set()) or not any(
            failure is error for failure in handle._failures
        ):
            return
        observed.setdefault(handle, set()).add(id(error))
        for dependency in self._dependencies(handle._inputs):
            self._collect_observed_failure_closure(dependency, error, observed)

    async def _poll_terminal(
        self,
        handle: CallHandle,
        projection: _RuntimeCallProjection,
    ) -> _RuntimeCallProjection:
        last_version = projection.version
        while projection.state in {"pending", "running"}:
            projection = await self._projection_call(
                handle._call_key,
                lambda: self._worker.get_runtime_call(
                    task_id=self._task_id,
                    call_key=handle._call_key,
                ),
            )
            if projection.version < last_version:
                raise RuntimeCallProtocolError(
                    f"Runtime call '{handle._call_key}' projection version regressed "
                    f"from {last_version} to {projection.version}"
                )
            last_version = projection.version
            handle._projection = projection
            if projection.state in {"pending", "running"} and self._poll_interval_s:
                await asyncio.sleep(self._poll_interval_s)
        return projection

    async def _consume(self, handle: CallHandle) -> _RuntimeCallProjection:
        projection = await self._projection_call(
            handle._call_key,
            lambda: self._worker.consume_runtime_call(
                task_id=self._task_id,
                call_key=handle._call_key,
            ),
        )
        handle._projection = projection
        return projection

    async def _acknowledge(self, handle: CallHandle) -> None:
        projection = handle._projection
        # A downstream handle can fail before it is submitted when one of its
        # dependencies fails. The dependency's own wait acknowledges that
        # durable result; there is no downstream RuntimeCall to consume.
        if projection is None:
            return
        if projection.result_consumed:
            return
        await self._consume(handle)

    async def _cancel(self, handle: CallHandle) -> None:
        handle._projection = await self._projection_call(
            handle._call_key,
            lambda: self._worker.cancel_runtime_call(
                task_id=self._task_id,
                call_key=handle._call_key,
            ),
        )

    async def _wait_until_submitted_or_done(
        self,
        handle: CallHandle,
        task: asyncio.Task[_RuntimeCallProjection],
    ) -> None:
        submitted = self._submitted[handle._call_key]
        if submitted.is_set() or task.done():
            return
        waiter = asyncio.create_task(submitted.wait())
        try:
            await asyncio.wait({waiter, task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            if not waiter.done():
                waiter.cancel()
                await asyncio.gather(waiter, return_exceptions=True)

    async def _projection_call(
        self,
        call_key: str,
        operation: Callable[[], Awaitable[block_pb.RuntimeCallSnapshot]],
    ) -> _RuntimeCallProjection:
        return self._validated_projection(await operation(), call_key=call_key)

    def _validated_projection(
        self,
        snapshot: block_pb.RuntimeCallSnapshot,
        *,
        call_key: str,
    ) -> _RuntimeCallProjection:
        projection = _projection_from_wire(snapshot)
        if projection.call_key != call_key:
            raise RuntimeCallProtocolError(
                f"Runtime call projection key '{projection.call_key}' does not match "
                f"requested key '{call_key}'"
            )
        handle = self._handles_by_key.get(call_key)
        if handle is None:
            raise RuntimeCallProtocolError(
                f"Runtime call projection references unknown key '{call_key}'"
            )
        if projection.source != handle._source:
            raise RuntimeCallProtocolError(
                f"Runtime call '{call_key}' projection source {projection.source} "
                f"does not match requested source {handle._source}"
            )
        previous = handle._projection
        if previous is not None:
            if projection.id != previous.id:
                raise RuntimeCallProtocolError(
                    f"Runtime call '{call_key}' projection identity changed from "
                    f"'{previous.id}' to '{projection.id}'"
                )
            if projection.version < previous.version:
                raise RuntimeCallProtocolError(
                    f"Runtime call '{call_key}' projection version regressed "
                    f"from {previous.version} to {projection.version}"
                )
        return projection

    async def _expansion_expr(
        self,
        value: Any,
        expansion_keys: set[str],
        ancestors: frozenset[int] = frozenset(),
    ) -> workflow_pb.ValueExpression:
        if isinstance(value, CallOutputRef):
            handle = value._handle
            if handle._call_key in expansion_keys:
                return workflow_pb.ValueExpression(
                    output=workflow_pb.OutputReference(
                        node_id=handle._call_key,
                        output_name=value.output_name,
                    )
                )
            if handle._execution_error is not None:
                raise AdaptiveRuntimeError(
                    f"Expansion depends on failed runtime call '{handle._call_key}'"
                ) from handle._execution_error
            raw = await handle._wait_output(value.output_name)
            return workflow_pb.ValueExpression(
                execution_output=workflow_pb.ExecutionOutputReference(
                    execution_output_id=str(raw.execution_output_id)
                )
            )
        if isinstance(value, OutputReference):
            return workflow_pb.ValueExpression(
                execution_output=workflow_pb.ExecutionOutputReference(
                    execution_output_id=str(await value._resolve_id()),
                ),
            )
        if isinstance(value, CallHandle):
            raise TypeError(
                "A block expansion cannot return a deferred child call directly. "
                "Select a named output first."
            )
        if isinstance(value, (InlineBytes, EncodedValue)):
            raise TypeError(
                "Adaptive expansion byte-backed values must be published as a durable "
                "block output before they can be referenced"
            )
        concrete_raw = self._raw_output_for_concrete(value)
        if concrete_raw is not None:
            return workflow_pb.ValueExpression(
                execution_output=workflow_pb.ExecutionOutputReference(
                    execution_output_id=str(concrete_raw.execution_output_id)
                )
            )
        if isinstance(value, (list, tuple, dict)):
            if id(value) in ancestors:
                raise TypeError("Block expansion values cannot contain cyclic containers")
            ancestors = ancestors | {id(value)}
        if isinstance(value, (list, tuple)):
            items = await _gather_or_cancel(
                self._expansion_expr(item, expansion_keys, ancestors) for item in value
            )
            return workflow_pb.ValueExpression(list=workflow_pb.ExpressionList(items=items))
        if isinstance(value, dict):
            names = list(value)
            if any(not isinstance(name, str) or not name or name.strip() != name for name in names):
                raise TypeError("Block expansion object keys must be non-empty, trimmed strings")
            items = await _gather_or_cancel(
                self._expansion_expr(value[name], expansion_keys, ancestors) for name in names
            )
            return workflow_pb.ValueExpression(
                object=workflow_pb.ExpressionObject(
                    fields=[
                        workflow_pb.NamedValueExpression(
                            name=name,
                            value=expression,
                        )
                        for name, expression in zip(
                            names,
                            items,
                            strict=True,
                        )
                    ]
                )
            )
        if value is None or isinstance(value, (bool, int, float, str, ArtifactRef, BlobRef)):
            return workflow_pb.ValueExpression(
                literal=encode_value(value, path="block expansion literal")
            )
        return await self._serialized_expansion_literal(value)

    async def _serialized_expansion_literal(
        self,
        value: Any,
    ) -> workflow_pb.ValueExpression:
        if self._serialize_expansion_value is None:
            raise TypeError(
                "Block expansion literal requires a durable value serializer; "
                f"none is configured for {type(value).__name__}"
            )
        serialized = await self._serialize_expansion_value(value)
        if serialized.WhichOneof("kind") != "blob_ref":
            raise TypeError(
                "The adaptive expansion durable serializer must return one BlobRef Value"
            )
        return workflow_pb.ValueExpression(literal=serialized)

    async def _read_output(self, handle: CallHandle, name: str) -> _RuntimeCallOutput:
        if name not in handle._outputs:
            output = await self._worker.get_runtime_call_output(
                task_id=self._task_id,
                call_key=handle._call_key,
                name=name,
            )
            if output.name != name:
                raise RuntimeCallProtocolError("GetRuntimeCallOutput returned a different output")
            handle._outputs[name] = _decode_runtime_output(output)
        return handle._outputs[name]

    async def _read_outputs(self, handle: CallHandle) -> dict[str, _RuntimeCallOutput]:
        outputs: dict[str, _RuntimeCallOutput] = {}
        seen_tokens: set[str] = set()
        token: str | None = None
        while True:
            page = await self._worker.list_runtime_call_outputs(
                task_id=self._task_id,
                call_key=handle._call_key,
                page_token=token,
            )
            for output in page.outputs:
                if output.name in outputs:
                    raise RuntimeCallProtocolError(
                        "ListRuntimeCallOutputs returned duplicate names"
                    )
                outputs[output.name] = _decode_runtime_output(output)
            if not page.HasField("next_page_token"):
                break
            token = page.next_page_token
            if not token or token in seen_tokens or not page.outputs:
                raise RuntimeCallProtocolError("Runtime call output pagination did not advance")
            seen_tokens.add(token)
        if handle._output_names is not None and set(outputs) != set(handle._output_names):
            raise RuntimeCallProtocolError(
                f"Runtime call '{handle._call_key}' published outputs {list(outputs)}, expected {list(handle._output_names)}"
            )
        return outputs

    def _raw_output_for_concrete(
        self,
        value: Any,
    ) -> _RuntimeCallOutput | None:
        matches = [
            raw
            for handle in self._handles
            if handle._result is not None
            if (raw := handle._result._raw_output_for_identity(value)) is not None
        ]
        return matches[0] if len(matches) == 1 else None

    @staticmethod
    def _runtime_input_from_output(
        raw: _RuntimeCallOutput,
    ) -> execution_pb.RuntimeInput:
        return execution_pb.RuntimeInput(
            execution_output_id=str(raw.execution_output_id),
        )

    def _source_location(self) -> str:
        frame = inspect.currentframe()
        sdk_root = Path(__file__).resolve().parent
        try:
            while frame is not None:
                code_path = Path(frame.f_code.co_filename)
                try:
                    resolved = code_path.resolve()
                except OSError:
                    resolved = code_path
                try:
                    resolved.relative_to(sdk_root)
                except ValueError:
                    try:
                        display_path = str(resolved.relative_to(self._workspace_path))
                    except ValueError:
                        display_path = code_path.name
                    return (
                        f"{display_path.replace(chr(92), '/')}:{frame.f_code.co_qualname}:"
                        f"{frame.f_lineno}"
                    )
                frame = frame.f_back
        finally:
            del frame
        raise AdaptiveRuntimeError("Could not determine a stable authored source location")


_RUNTIME_STATE_BY_WIRE = {
    block_pb.RUNTIME_CALL_STATE_PENDING: "pending",
    block_pb.RUNTIME_CALL_STATE_RUNNING: "running",
    block_pb.RUNTIME_CALL_STATE_SUCCEEDED: "succeeded",
    block_pb.RUNTIME_CALL_STATE_FAILED: "failed",
    block_pb.RUNTIME_CALL_STATE_KILLED: "killed",
}


def _normalized_source(source: Mapping[str, Any]) -> dict[str, str]:
    kind = source.get("kind")
    if kind == "block":
        identity_key = "block_key"
    elif kind == "graph_static":
        identity_key = "workflow_key"
    else:
        raise TypeError("runtime call source kind must be 'block' or 'graph_static'")
    if set(source) != {"kind", identity_key}:
        raise TypeError(
            f"runtime call source {kind!r} must contain exactly 'kind' and {identity_key!r}"
        )
    identity = source[identity_key]
    if (
        not isinstance(identity, str)
        or len(identity) < 3
        or ":" not in identity
        or identity.startswith(":")
        or identity.endswith(":")
    ):
        raise ValueError(f"runtime call source {identity_key} must be a canonical code key")
    return {"kind": kind, identity_key: identity}


def _normalized_selector(
    selector: Mapping[str, Any] | None,
) -> dict[str, str] | None:
    if selector is None:
        return None
    if "branch_name" in selector:
        revision_key = "branch_name"
    elif "commit_sha" in selector:
        revision_key = "commit_sha"
    else:
        raise TypeError("runtime call CodeSelector requires branch_name or commit_sha")
    if set(selector) != {"repo_url", revision_key}:
        raise TypeError(
            f"runtime call CodeSelector must contain exactly repo_url and {revision_key}"
        )
    repo_url = selector["repo_url"]
    revision = selector[revision_key]
    if not isinstance(repo_url, str) or not repo_url or repo_url.isspace():
        raise ValueError("runtime call CodeSelector repo_url must be a non-empty string")
    if not isinstance(revision, str) or not revision or revision.isspace():
        raise ValueError(f"runtime call CodeSelector {revision_key} must be a non-empty string")
    return {"repo_url": repo_url, revision_key: revision}


def _source_to_wire(source: Mapping[str, Any]) -> workflow_pb.CallSource:
    kind = source.get("kind")
    if kind == "block":
        return workflow_pb.CallSource(block_key=str(source["block_key"]))
    if kind == "graph_static":
        return workflow_pb.CallSource(workflow_key=str(source["workflow_key"]))
    raise RuntimeCallProtocolError(f"unsupported runtime call source {source!r}")


def _source_from_wire(source: workflow_pb.CallSource) -> dict[str, str]:
    kind = source.WhichOneof("source")
    if kind == "block_key" and source.block_key:
        return {"kind": "block", "block_key": source.block_key}
    if kind == "workflow_key" and source.workflow_key:
        return {"kind": "graph_static", "workflow_key": source.workflow_key}
    raise RuntimeCallProtocolError("RuntimeCallSnapshot omitted CallSource")


def _selector_to_wire(
    selector: Mapping[str, Any],
) -> workflow_pb.CodeSelector:
    repo_url = str(selector.get("repo_url") or "")
    if not repo_url:
        raise RuntimeCallProtocolError("runtime call CodeSelector omitted repo_url")
    if selector.get("branch_name") is not None:
        return workflow_pb.CodeSelector(
            repo_url=repo_url,
            branch_name=str(selector["branch_name"]),
        )
    if selector.get("commit_sha") is not None:
        return workflow_pb.CodeSelector(
            repo_url=repo_url,
            commit_sha=str(selector["commit_sha"]),
        )
    raise RuntimeCallProtocolError("runtime call CodeSelector omitted branch_name/commit_sha")


def _projection_from_wire(
    snapshot: block_pb.RuntimeCallSnapshot,
) -> _RuntimeCallProjection:
    try:
        runtime_call_id = UUID(snapshot.runtime_call_id)
    except (TypeError, ValueError) as error:
        raise RuntimeCallProtocolError(
            "RuntimeCallSnapshot contained an invalid runtime_call_id"
        ) from error
    if not snapshot.call_key:
        raise RuntimeCallProtocolError("RuntimeCallSnapshot omitted call_key")
    if snapshot.version < 1:
        raise RuntimeCallProtocolError("RuntimeCallSnapshot version must be positive")
    try:
        state = _RUNTIME_STATE_BY_WIRE[snapshot.state]
    except KeyError as error:
        raise RuntimeCallProtocolError(
            f"RuntimeCallSnapshot returned unknown state {snapshot.state}"
        ) from error
    if not snapshot.HasField("source"):
        raise RuntimeCallProtocolError("RuntimeCallSnapshot omitted source")
    if not snapshot.HasField("exact_code_ref"):
        raise RuntimeCallProtocolError("RuntimeCallSnapshot omitted exact_code_ref")
    if not snapshot.exact_code_ref.repo_url or not snapshot.exact_code_ref.commit_sha:
        raise RuntimeCallProtocolError("RuntimeCallSnapshot exact_code_ref is incomplete")

    failure = None
    if snapshot.HasField("error"):
        if not snapshot.error.code or not snapshot.error.message:
            raise RuntimeCallProtocolError("RuntimeCallSnapshot error is incomplete")
        failure = CallFailure(
            code=snapshot.error.code,
            message=snapshot.error.message,
        )
    if state in {"failed", "killed"} and failure is None:
        raise RuntimeCallProtocolError(f"{state} RuntimeCallSnapshot omitted error")

    return _RuntimeCallProjection(
        id=runtime_call_id,
        call_key=snapshot.call_key,
        state=state,
        version=int(snapshot.version),
        source=_source_from_wire(snapshot.source),
        error=failure,
        result_consumed=snapshot.HasField("result_consumed_at"),
    )


def _decode_runtime_output(named: execution_pb.NamedExecutionOutput) -> _RuntimeCallOutput:
    if not named.name or not named.HasField("output") or named.output.output_name != named.name:
        raise RuntimeCallProtocolError("Runtime call output descriptor has invalid names")
    output = named.output
    try:
        output_id = UUID(output.execution_output_id)
    except (TypeError, ValueError) as error:
        raise RuntimeCallProtocolError(
            "Runtime call output has invalid execution_output_id"
        ) from error
    if str(output_id) != output.execution_output_id or not output.HasField("value"):
        raise RuntimeCallProtocolError(
            "Runtime call output omitted its canonical identity or Value"
        )
    value = value_pb.Value()
    value.CopyFrom(output.value)
    return _RuntimeCallOutput(output_id, value)
