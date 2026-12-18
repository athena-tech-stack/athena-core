"""Focused tests for the typed adaptive Python block binding."""

from __future__ import annotations

import asyncio
import operator
from collections import deque
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from athena import Block, Workflow, block, workflow
from athena._failure import FailureError, failure_value
from athena._proto.execution.v1 import output_pb2 as execution_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena.output_handle import OutputHandle
from athena.runtime import (
    AdaptiveRuntimeError,
    BlockRuntimeContext,
    CallOutputRef,
    CallOutputs,
    CallSnapshot,
    IncompleteRuntimeCalls,
    RuntimeCallConflict,
    RuntimeCallFailed,
    RuntimeCallKilled,
    RuntimeCallProtocolError,
    UnresolvedCallOutput,
    _decode_runtime_output,
    _gather_or_cancel,
    _normalized_selector,
    _normalized_source,
    _projection_from_wire,
    _RuntimeCallOutput,
    _selector_to_wire,
    _source_from_wire,
    _source_to_wire,
    activate_block_runtime_context,
)
from athena.session_resources import AthenaClientUnavailable
from athena.value_types import ArtifactRef, EncodedValue, InlineBytes
from athena.value_wire import decode_value, encode_value
from athena.workflows import WorkflowCompileError

_SOURCE = {"kind": "block", "block_key": "blocks/child.py:child"}


@dataclass
class _CallFixture:
    snapshot: block_pb.RuntimeCallSnapshot
    outputs: list[execution_pb.NamedExecutionOutput]


def _call(
    call_key: str,
    *,
    state: int = block_pb.RUNTIME_CALL_STATE_SUCCEEDED,
    version: int = 1,
    outputs: dict[str, Any] | None = None,
    source: workflow_pb.CallSource | None = None,
) -> _CallFixture:
    snapshot = block_pb.RuntimeCallSnapshot(
        runtime_call_id=str(uuid5(NAMESPACE_URL, f"athena:{call_key}")),
        call_key=call_key,
        state=state,
        version=version,
        source=source or workflow_pb.CallSource(block_key=_SOURCE["block_key"]),
        exact_code_ref=workflow_pb.CodeRef(
            repo_url="https://example.test/repo.git",
            commit_sha="a" * 40,
        ),
    )
    descriptors = [
        execution_pb.NamedExecutionOutput(
            name=name,
            output=execution_pb.ExecutionOutput(
                output_name=name,
                execution_output_id=str(uuid5(NAMESPACE_URL, f"athena:{call_key}:{name}")),
                value=encode_value(value, path=f"output {name}"),
            ),
        )
        for name, value in (outputs or {}).items()
    ]
    if state == block_pb.RUNTIME_CALL_STATE_FAILED:
        snapshot.error.CopyFrom(
            block_pb.RuntimeCallError(code="child_failed", message="child failed")
        )
    if state == block_pb.RUNTIME_CALL_STATE_KILLED:
        snapshot.error.CopyFrom(
            block_pb.RuntimeCallError(code="cancelled", message="call was cancelled")
        )
    return _CallFixture(snapshot, descriptors)


class _Worker:
    def __init__(self, snapshots: dict[str, list[_CallFixture]] | None = None):
        self._remaining = {
            call_key: deque(deepcopy(values)) for call_key, values in (snapshots or {}).items()
        }
        self._current: dict[str, block_pb.RuntimeCallSnapshot] = {}
        self.outputs: dict[str, list[execution_pb.NamedExecutionOutput]] = {}
        self.output_reads: list[tuple[str, str | None]] = []
        self.created: list[dict[str, Any]] = []
        self.consumed: list[str] = []
        self.cancelled: list[str] = []

    def bind(self, snapshot_key: str, runtime_key: str) -> None:
        remaining = self._remaining.pop(snapshot_key, None)
        if remaining is None:
            return
        for fixture in remaining:
            fixture.snapshot.call_key = runtime_key
        self._remaining[runtime_key] = remaining

    def _next(self, call_key: str) -> block_pb.RuntimeCallSnapshot:
        remaining = self._remaining[call_key]
        if remaining:
            fixture = remaining.popleft()
            self._current[call_key] = fixture.snapshot
            self.outputs[call_key] = fixture.outputs
        return deepcopy(self._current[call_key])

    async def create_runtime_call(self, **kwargs: Any) -> block_pb.RuntimeCallSnapshot:
        self.created.append(kwargs)
        return self._next(kwargs["call_key"])

    async def get_runtime_call(self, **kwargs: Any) -> block_pb.RuntimeCallSnapshot:
        await asyncio.sleep(0)
        return self._next(kwargs["call_key"])

    async def consume_runtime_call(self, **kwargs: Any) -> block_pb.RuntimeCallSnapshot:
        call_key = kwargs["call_key"]
        self.consumed.append(call_key)
        snapshot = deepcopy(self._current[call_key])
        snapshot.version += 1
        now = Timestamp()
        now.GetCurrentTime()
        snapshot.result_consumed_at.CopyFrom(now)
        self._current[call_key] = snapshot
        return deepcopy(snapshot)

    async def get_runtime_call_output(self, **kwargs: Any) -> execution_pb.NamedExecutionOutput:
        key, name = kwargs["call_key"], kwargs["name"]
        assert key in self.consumed
        self.output_reads.append((key, name))
        return deepcopy(next(output for output in self.outputs[key] if output.name == name))

    async def list_runtime_call_outputs(self, **kwargs: Any) -> execution_pb.ExecutionOutputPage:
        key = kwargs["call_key"]
        assert key in self.consumed
        self.output_reads.append((key, None))
        offset = int(kwargs.get("page_token") or 0)
        outputs = self.outputs[key][offset : offset + 1]
        end = offset + len(outputs)
        return execution_pb.ExecutionOutputPage(
            outputs=outputs,
            next_page_token=str(end) if end < len(self.outputs[key]) else None,
        )

    async def cancel_runtime_call(self, **kwargs: Any) -> block_pb.RuntimeCallSnapshot:
        call_key = kwargs["call_key"]
        self.cancelled.append(call_key)
        current = self._current[call_key]
        snapshot = _call(
            call_key,
            state=block_pb.RUNTIME_CALL_STATE_KILLED,
            version=current.version + 1,
            source=current.source,
        )
        snapshot = snapshot.snapshot
        snapshot.runtime_call_id = current.runtime_call_id
        self._remaining[call_key].clear()
        self._current[call_key] = snapshot
        return deepcopy(snapshot)


async def _publish_input(
    _call_key: str,
    _input_name: str,
    value: Any,
) -> execution_pb.RuntimeInput:
    return execution_pb.RuntimeInput(new_value=encode_value(value, path="runtime input"))


async def _hydrate_output(output: _RuntimeCallOutput) -> Any:
    return decode_value(output.value, field_name="runtime output")


def _context(
    worker: _Worker,
    *,
    serialize_expansion_value=None,
) -> BlockRuntimeContext:
    return BlockRuntimeContext(
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=_hydrate_output,
        serialize_expansion_value=serialize_expansion_value,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )


def _register(
    context: BlockRuntimeContext,
    *,
    snapshot_key: str | None = None,
    inputs: dict[str, Any] | None = None,
):
    handle = context._register_call(
        source=_SOURCE,
        code_selector=None,
        args=(),
        kwargs=inputs or {},
        label="Child",
        output_names=("value",),
    )
    if snapshot_key is not None:
        context._worker.bind(snapshot_key, handle._call_key)  # type: ignore[attr-defined]
    return handle


def test_decorated_workflow_requires_an_athena_context() -> None:
    @workflow
    def standalone(value: int):
        return {"value": value}

    with pytest.raises(WorkflowCompileError, match=r"\.run\(\)"):
        standalone(value=1)


@pytest.mark.asyncio
async def test_rpc_resource_exhaustion_is_not_interpreted_as_placement_capacity() -> None:
    context = _context(_Worker())

    async def exhausted() -> block_pb.RuntimeCallSnapshot:
        raise FailureError(
            failure_value(
                kind="resource_exhausted",
                code="runtime_call_limit",
                message="runtime-call limit reached",
                retryable=False,
                certainty="known",
            )
        )

    with pytest.raises(FailureError, match="runtime-call limit"):
        await context._projection_call("call-a", exhausted)


@pytest.mark.asyncio
async def test_deferred_calls_freeze_to_typed_expansion_with_stable_keys() -> None:
    first_context = _context(_Worker())
    replay_context = _context(_Worker())

    @block(outputs=["value"])
    def child(ctx, *, item: int):  # noqa: ARG001
        return {"value": item}

    def build(context: BlockRuntimeContext):
        with activate_block_runtime_context(context):
            handles = [child(item=item) for item in (1, 2)]
        return handles

    first = build(first_context)
    replay = build(replay_context)
    completion = await first_context.completion_for({"value": first[0].output("value")})
    replay_completion = await replay_context.completion_for({"value": replay[0].output("value")})
    call_keys = [node.id for node in completion.ir.nodes]
    replay_call_keys = [node.id for node in replay_completion.ir.nodes]

    assert call_keys == replay_call_keys
    assert len(set(call_keys)) == 2
    assert all(call_key.startswith("call-") for call_key in call_keys)
    assert call_keys[0].rsplit("-", 1)[-1] == "1"
    assert call_keys[1].rsplit("-", 1)[-1] == "1"
    expression = completion.ir.outputs[0]
    assert expression.name == "value"
    assert expression.value.WhichOneof("expression") == "output"
    assert expression.value.output == workflow_pb.OutputReference(
        node_id=call_keys[0],
        output_name="value",
    )
    assert not hasattr(child, "call")
    assert not hasattr(first[0], "call_key")


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["block", "workflow", "block_resource", "workflow_resource"])
@pytest.mark.parametrize("name", ["result", "output", "wait", "cancel"])
async def test_output_selection_preserves_deferred_block_and_workflow_expansion(
    kind: str, name: str
) -> None:
    worker = _Worker()
    context = _context(worker)

    @block(outputs=[name])
    def child_block(ctx):  # noqa: ARG001
        raise AssertionError("Selecting an output must not execute the child")

    @workflow
    def child_workflow():
        raise AssertionError("Selecting an output must not execute the workflow")

    target = {
        "block": child_block,
        "workflow": child_workflow,
        "block_resource": Block("blocks.py:child", repo_url="repo", branch_name="main"),
        "workflow_resource": Workflow("flows.py:child", repo_url="repo", branch_name="main"),
    }[kind]
    with activate_block_runtime_context(context):
        call = target()
    output = call.output(name)

    assert isinstance(output, CallOutputRef)
    assert output.output_name == name
    with pytest.raises(AttributeError):
        _ = call.result
    with pytest.raises(TypeError):
        _ = call[name]

    expansion = await context.completion_for({name: output})

    assert expansion is not None
    assert len(expansion.ir.nodes) == 1
    node = expansion.ir.nodes[0]
    assert node.call.source.WhichOneof("source") == (
        "block_key" if kind.startswith("block") else "workflow_key"
    )
    assert expansion.ir.outputs[0].name == name
    assert expansion.ir.outputs[0].value.output == workflow_pb.OutputReference(
        node_id=node.id, output_name=name
    )
    assert worker.created == []
    assert worker.output_reads == []


@pytest.mark.asyncio
@pytest.mark.parametrize("container", ["named", "list", "object", "nested"])
async def test_independent_input_producers_start_concurrently(container) -> None:
    both_started = asyncio.Event()
    release = asyncio.Event()
    started: set[str] = set()

    class Worker(_Worker):
        async def create_runtime_call(self, **kwargs):
            key = kwargs["call_key"]
            if key in producer_keys:
                started.add(key)
                if started == producer_keys:
                    both_started.set()
                await release.wait()
            return await super().create_runtime_call(**kwargs)

    worker = Worker({name: [_call(name, outputs={"value": 1})] for name in ("a", "b", "join")})
    context = _context(worker)
    a = _register(context, snapshot_key="a")
    b = _register(context, snapshot_key="b")
    producer_keys = {a._call_key, b._call_key}
    inputs = {"left": a.output("value"), "right": b.output("value")}
    if container == "list":
        inputs = {"items": list(inputs.values())}
    elif container == "object":
        inputs = {"items": inputs}
    elif container == "nested":
        inputs = {"items": [{"left": a.output("value")}, {"right": [b.output("value")]}]}
    join = _register(context, snapshot_key="join", inputs=inputs)

    async def wait_join():
        return await join

    pending = asyncio.create_task(wait_join())
    try:
        await asyncio.wait_for(both_started.wait(), timeout=2)
        assert not pending.done()
        assert worker.created == []
        release.set()
        outputs = await asyncio.wait_for(pending, timeout=2)
        assert outputs["value"] == 1
        assert [call["call_key"] for call in worker.created][-1] == join._call_key
        assert await context.completion_for({"value": outputs["value"]}) is None
    finally:
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
        await context.abort()


@pytest.mark.asyncio
async def test_await_materializes_named_typed_inputs_outputs_and_consumes_result() -> None:
    worker = _Worker({"call-a": [_call("call-a", outputs={"value": 42})]})
    context = _context(worker)
    handle = _register(context, snapshot_key="call-a", inputs={"candidate": {"id": 7}})

    outputs = await handle

    assert isinstance(outputs, CallOutputs)
    assert outputs["value"] == 42
    assert worker.consumed == [worker.created[0]["call_key"]]
    assert await context.completion_for({"value": outputs["value"]}) is None
    request = worker.created[0]
    assert request["task_id"] == "task-a"
    assert request["source"] == workflow_pb.CallSource(block_key=_SOURCE["block_key"])
    assert request["inputs"] == [
        execution_pb.NamedRuntimeInput(
            name="candidate",
            value=execution_pb.RuntimeInput(
                object=execution_pb.RuntimeInputObject(
                    fields=[
                        execution_pb.NamedRuntimeInput(
                            name="id",
                            value=execution_pb.RuntimeInput(
                                new_value=value_pb.Value(integer_decimal="7")
                            ),
                        ),
                    ]
                )
            ),
        )
    ]


@pytest.mark.asyncio
async def test_chained_call_uses_output_id_without_hydrating_upstream() -> None:
    worker = _Worker(
        {
            "upstream": [_call("upstream", outputs={"value": 42})],
            "downstream": [_call("downstream", outputs={"value": 84})],
        }
    )
    hydrated: list[UUID] = []

    async def hydrate(output: _RuntimeCallOutput) -> Any:
        hydrated.append(output.execution_output_id)
        return await _hydrate_output(output)

    context = BlockRuntimeContext(
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=hydrate,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )
    upstream = _register(context, snapshot_key="upstream")
    downstream = _register(
        context,
        snapshot_key="downstream",
        inputs={"candidate": upstream.output("value")},
    )

    assert (await downstream)["value"] == 84
    upstream_id = uuid5(NAMESPACE_URL, "athena:upstream:value")
    downstream_id = uuid5(NAMESPACE_URL, "athena:downstream:value")
    assert hydrated == [downstream_id]
    assert [request["call_key"] for request in worker.created] == [
        upstream._call_key,
        downstream._call_key,
    ]
    chained_input = worker.created[1]["inputs"][0]
    assert chained_input.value.execution_output_id == str(upstream_id)
    assert worker.consumed == [upstream._call_key, downstream._call_key]

    deferred = _register(context, inputs={"candidate": upstream.output("value")})
    expansion = await context.completion_for({"value": deferred.output("value")})
    assert expansion is not None
    source = expansion.ir.nodes[0].inputs[0].value.execution_output
    assert source.execution_output_id == str(upstream_id)
    assert hydrated == [downstream_id]

    assert (await upstream)["value"] == 42
    assert hydrated == [downstream_id, upstream_id]


@pytest.mark.asyncio
async def test_hydration_failure_does_not_invalidate_completed_output_references() -> None:
    worker = _Worker(
        {
            "upstream": [_call("upstream", outputs={"value": 42})],
            "downstream": [_call("downstream", outputs={"value": 84})],
        }
    )
    upstream_id = uuid5(NAMESPACE_URL, "athena:upstream:value")

    async def hydrate(output: _RuntimeCallOutput) -> Any:
        if output.execution_output_id == upstream_id:
            raise ValueError("cannot decode upstream value")
        return await _hydrate_output(output)

    context = BlockRuntimeContext(
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=hydrate,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )
    upstream = _register(context, snapshot_key="upstream")

    with pytest.raises(ValueError, match="cannot decode upstream value"):
        await upstream

    downstream = _register(
        context,
        snapshot_key="downstream",
        inputs={"candidate": upstream.output("value")},
    )
    assert (await downstream)["value"] == 84
    assert worker.created[1]["inputs"][0].value.execution_output_id == str(upstream_id)

    deferred = _register(context, inputs={"candidate": upstream.output("value")})
    expansion = await context.completion_for(
        {"upstream": upstream.output("value"), "deferred": deferred.output("value")}
    )
    assert expansion is not None
    assert expansion.ir.nodes[0].inputs[0].value.execution_output.execution_output_id == str(
        upstream_id
    )
    assert expansion.ir.outputs[0].value.execution_output.execution_output_id == str(upstream_id)
    assert worker.consumed == [upstream._call_key, downstream._call_key]


@pytest.mark.asyncio
async def test_unobserved_hydration_failure_still_requires_parent_acknowledgment() -> None:
    worker = _Worker({"call-a": [_call("call-a", outputs={"value": 42})]})

    async def fail_hydration(_output: _RuntimeCallOutput) -> Any:
        raise ValueError("cannot decode value")

    context = BlockRuntimeContext(
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=fail_hydration,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )
    handle = _register(context, snapshot_key="call-a")

    async def background_wait() -> None:
        with pytest.raises(ValueError, match="cannot decode value"):
            await handle

    observer = asyncio.create_task(background_wait())
    await observer

    with pytest.raises(IncompleteRuntimeCalls, match="background or abandoned tasks"):
        await context.completion_for({})
    with pytest.raises(ValueError, match="cannot decode value"):
        await handle
    assert await context.completion_for({}) is None
    assert worker.consumed == [handle._call_key]


@pytest.mark.asyncio
async def test_abandoned_hydration_failure_still_blocks_completion() -> None:
    worker = _Worker({"call-a": [_call("call-a", outputs={"value": 42})]})
    hydration_started = asyncio.Event()
    release_hydration = asyncio.Event()

    async def fail_hydration(_output: _RuntimeCallOutput) -> Any:
        hydration_started.set()
        await release_hydration.wait()
        raise ValueError("cannot decode value")

    context = BlockRuntimeContext(
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=fail_hydration,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )
    handle = _register(context, snapshot_key="call-a")
    waiter = asyncio.ensure_future(handle)
    await hydration_started.wait()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    release_hydration.set()
    assert handle._values_task is not None
    await asyncio.wait({handle._values_task})
    with pytest.raises(IncompleteRuntimeCalls, match="background or abandoned tasks") as exc:
        await context.completion_for({})
    assert isinstance(exc.value.__cause__, ValueError)


@pytest.mark.asyncio
async def test_chained_call_preserves_failed_dependency_acknowledgment() -> None:
    worker = _Worker({"upstream": [_call("upstream", state=block_pb.RUNTIME_CALL_STATE_FAILED)]})
    context = _context(worker)
    upstream = _register(context, snapshot_key="upstream")
    downstream = _register(context, inputs={"candidate": upstream.output("value")})

    with pytest.raises(RuntimeCallFailed, match="child_failed"):
        await downstream
    assert [request["call_key"] for request in worker.created] == [upstream._call_key]
    assert await context.completion_for({}) is None
    assert worker.consumed == [upstream._call_key]


@pytest.mark.asyncio
async def test_expansion_rejects_failed_execution_output() -> None:
    worker = _Worker({"upstream": [_call("upstream", state=block_pb.RUNTIME_CALL_STATE_FAILED)]})
    context = _context(worker)
    upstream = _register(context, snapshot_key="upstream")

    with pytest.raises(RuntimeCallFailed, match="child_failed"):
        await upstream

    deferred = _register(context, inputs={"candidate": upstream.output("value")})
    with pytest.raises(
        AdaptiveRuntimeError, match="Expansion depends on failed runtime call"
    ) as exc:
        await context.completion_for({"value": deferred.output("value")})
    assert isinstance(exc.value.__cause__, RuntimeCallFailed)


@pytest.mark.asyncio
async def test_running_projection_polls_to_terminal_without_losing_identity() -> None:
    worker = _Worker(
        {
            "call-a": [
                _call(
                    "call-a",
                    state=block_pb.RUNTIME_CALL_STATE_RUNNING,
                    version=1,
                ),
                _call("call-a", version=2, outputs={"value": "done"}),
            ]
        }
    )
    context = _context(worker)

    assert (await _register(context, snapshot_key="call-a"))["value"] == "done"


@pytest.mark.asyncio
async def test_failed_call_is_typed_and_must_be_acknowledged_by_completion() -> None:
    worker = _Worker(
        {
            "call-a": [
                _call(
                    "call-a",
                    state=block_pb.RUNTIME_CALL_STATE_FAILED,
                )
            ]
        }
    )
    context = _context(worker)
    handle = _register(context, snapshot_key="call-a")

    with pytest.raises(RuntimeCallFailed, match="child_failed"):
        await handle
    assert await context.completion_for({}) is None
    assert worker.consumed == [worker.created[0]["call_key"]]


@pytest.mark.asyncio
async def test_cancel_uses_typed_runtime_call_cancellation() -> None:
    running = _call(
        "call-a",
        state=block_pb.RUNTIME_CALL_STATE_RUNNING,
    )
    worker = _Worker({"call-a": [running]})
    context = _context(worker)
    handle = _register(context, snapshot_key="call-a")

    await handle.cancel()

    assert worker.cancelled == [worker.created[0]["call_key"]]
    assert await context.completion_for({}) is None
    assert worker.consumed == [worker.created[0]["call_key"]]


@pytest.mark.asyncio
async def test_expansion_preserves_materialized_execution_output_lineage() -> None:
    worker = _Worker({"ready": [_call("ready", outputs={"value": 7})]})
    context = _context(worker)
    ready = _register(context, snapshot_key="ready")
    await ready
    deferred = _register(
        context,
        inputs={"upstream": ready.output("value")},
    )

    completion = await context.completion_for(
        {
            "materialized": ready.output("value"),
            "deferred": deferred.output("value"),
        }
    )

    materialized_id = str(uuid5(NAMESPACE_URL, "athena:ready:value"))
    node_input = completion.ir.nodes[0].inputs[0].value
    assert node_input.WhichOneof("expression") == "execution_output"
    assert node_input.execution_output.execution_output_id == materialized_id
    assert completion.ir.outputs[0].value.execution_output.execution_output_id == materialized_id
    assert completion.ir.outputs[1].value.output == workflow_pb.OutputReference(
        node_id=completion.ir.nodes[0].id,
        output_name="value",
    )


@pytest.mark.asyncio
async def test_custom_expansion_literal_uses_typed_value_serializer() -> None:
    serialized: list[Any] = []
    blob_id = str(uuid5(NAMESPACE_URL, "athena:adaptive-upload"))

    async def serialize(value: Any) -> value_pb.Value:
        serialized.append(value)
        return value_pb.Value(
            blob_ref=artifact_pb.BlobRef(
                blob_id=blob_id,
                content_digest="a" * 64,
                size_bytes=1,
                codec="pickle",
            )
        )

    context = _context(_Worker(), serialize_expansion_value=serialize)
    handle = _register(context)
    opaque = object()

    completion = await context.completion_for(
        {
            "direct": opaque,
            "nested": [opaque],
            "object": {"item": opaque},
            "future": handle.output("value"),
        }
    )

    assert serialized == [opaque, opaque, opaque]
    assert completion.ir.outputs[0].value.literal.blob_ref.blob_id == blob_id
    assert completion.ir.outputs[1].value.list.items[0].literal.blob_ref.blob_id == blob_id
    assert completion.ir.outputs[2].value.object.fields[0].value.literal.blob_ref.blob_id == blob_id


@pytest.mark.asyncio
async def test_custom_expansion_serializer_must_return_a_durable_blob_ref() -> None:
    async def serialize(_value: Any) -> value_pb.Value:
        return value_pb.Value(
            encoded_value=value_pb.EncodedValue(codec="custom", inline_bytes=b"x")
        )

    context = _context(_Worker(), serialize_expansion_value=serialize)
    _register(context)

    with pytest.raises(TypeError, match="must return one BlobRef"):
        await context.completion_for({"opaque": object()})


@pytest.mark.asyncio
async def test_cancelling_status_waiter_does_not_cancel_call_or_hydrate() -> None:
    submitted = asyncio.Event()
    release = asyncio.Event()

    class Worker(_Worker):
        async def create_runtime_call(self, **kwargs):
            submitted.set()
            await release.wait()
            return await super().create_runtime_call(**kwargs)

    worker = Worker({"call-a": [_call("call-a", outputs={"value": 42})]})
    context = _context(worker)
    call = _register(context, snapshot_key="call-a")
    waiter = asyncio.create_task(call.wait())
    await submitted.wait()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert worker.cancelled == []
    release.set()
    assert (await call.wait()).status == "succeeded"
    assert call._values_task is None
    assert call._output_tasks == {}
    assert worker.output_reads == []
    assert len(worker.created) == 1
    assert await context.completion_for({}) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value",
    [
        InlineBytes(data=b"x", media_type="application/octet-stream"),
        EncodedValue(codec="custom", body=b"x"),
    ],
)
async def test_byte_backed_expansion_literals_are_rejected_before_finish(value: Any) -> None:
    serializer_called = False

    async def serialize(_value: Any) -> value_pb.Value:
        nonlocal serializer_called
        serializer_called = True
        raise AssertionError("explicit byte semantics must not be silently reserialized")

    context = _context(_Worker(), serialize_expansion_value=serialize)
    _register(context)

    with pytest.raises(TypeError, match="must be published as a durable block output"):
        await context.completion_for({"value": value})
    assert not serializer_called


@pytest.mark.asyncio
async def test_projection_source_drift_is_rejected() -> None:
    worker = _Worker(
        {
            "call-a": [
                _call(
                    "call-a",
                    outputs={"value": 1},
                    source=workflow_pb.CallSource(block_key="blocks/other.py:child"),
                )
            ]
        }
    )
    context = _context(worker)

    with pytest.raises(RuntimeCallProtocolError, match="does not match requested source"):
        await _register(context, snapshot_key="call-a")


def test_symbolic_output_cannot_be_used_as_a_concrete_value() -> None:
    context = _context(_Worker())
    handle = _register(context)

    with pytest.raises(UnresolvedCallOutput, match="symbolic"):
        bool(handle.output("value"))


@pytest.mark.parametrize(
    "operation",
    [
        lambda value: value.attribute,
        lambda value: value["key"],
        bool,
        iter,
        len,
        int,
        float,
        operator.index,
        lambda value: value == 1,
        lambda value: value != 1,
        lambda value: value < 1,
        lambda value: value <= 1,
        lambda value: value > 1,
        lambda value: value >= 1,
        lambda value: value + 1,
        lambda value: 1 + value,
        lambda value: value - 1,
        lambda value: 1 - value,
        lambda value: value * 2,
        lambda value: 2 * value,
        lambda value: value / 2,
        lambda value: 2 / value,
        lambda value: f"{value:>10}",
        str,
    ],
)
def test_every_symbolic_output_operation_requires_materialization(operation) -> None:
    handle = _register(_context(_Worker()))
    output = handle.output("value")

    with pytest.raises(UnresolvedCallOutput, match="Await this reference"):
        operation(output)

    assert repr(output).startswith("CallOutputRef(output_name='value'")


def test_call_outputs_are_immutable_named_results_with_artifact_lineage() -> None:
    artifact = ArtifactRef(artifact_id=UUID("11111111-2222-4333-8444-555555555555"))
    raw = _RuntimeCallOutput(
        execution_output_id=UUID("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
        value=encode_value("wire", path="output"),
    )
    outputs = CallOutputs({"artifact": artifact, "score": 0.9}, {"artifact": raw})

    assert list(outputs) == ["artifact", "score"]
    assert len(outputs) == 2
    assert outputs["score"] == 0.9
    assert outputs["artifact"] is artifact
    assert outputs._raw_output_for_identity(artifact) is raw
    assert outputs._raw_output_for_identity(ArtifactRef(artifact_id=artifact.artifact_id)) is None
    assert outputs._raw_output_for_identity(0.9) is None
    assert "score" in repr(outputs)
    with pytest.raises(KeyError):
        _ = outputs["missing"]
    with pytest.raises(AttributeError):
        _ = outputs.artifact
    with pytest.raises(AttributeError):
        _ = outputs._private


def test_call_handle_rejects_undeclared_outputs_and_concrete_use() -> None:
    handle = _register(_context(_Worker()))

    with pytest.raises(TypeError, match="non-empty string"):
        handle.output("")
    with pytest.raises(AttributeError, match="does not declare output"):
        handle.output("missing")
    with pytest.raises(AttributeError):
        _ = handle.call_key
    with pytest.raises(UnresolvedCallOutput, match="deferred"):
        bool(handle)
    with pytest.raises(UnresolvedCallOutput, match="deferred"):
        iter(handle)


@pytest.mark.asyncio
async def test_gather_cancels_sibling_work_after_first_failure() -> None:
    sibling_cancelled = asyncio.Event()

    async def wait_forever() -> None:
        try:
            await asyncio.Future()
        finally:
            sibling_cancelled.set()

    async def fail() -> None:
        await asyncio.sleep(0)
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await _gather_or_cancel(iter((wait_forever(), fail())))

    assert sibling_cancelled.is_set()


@pytest.mark.asyncio
async def test_gather_cancels_siblings_when_input_planning_fails() -> None:
    started = []

    async def work():
        started.append(True)

    def planned_inputs():
        yield work()
        raise ValueError("invalid input")

    with pytest.raises(ValueError, match="invalid input"):
        await _gather_or_cancel(planned_inputs())
    await asyncio.sleep(0)
    assert started == []


def test_runtime_context_requires_task_and_injected_athena_client() -> None:
    with pytest.raises(ValueError, match="task_id is required"):
        BlockRuntimeContext(
            worker=_Worker(),  # type: ignore[arg-type]
            task_id=" ",
            publish_input=_publish_input,
            hydrate_output=_hydrate_output,
            workspace_path=Path.cwd(),
        )

    with pytest.raises(AthenaClientUnavailable, match="must inject canonical transports"):
        _ = _context(_Worker()).athena


def test_runtime_registration_and_source_path_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    context = BlockRuntimeContext(
        worker=_Worker(),  # type: ignore[arg-type]
        task_id="task",
        publish_input=_publish_input,
        hydrate_output=_hydrate_output,
        workspace_path=tmp_path,
    )
    source_file = tmp_path / "blocks" / "child.py"
    source_file.parent.mkdir()
    source_file.write_text("pass\n")

    assert context.relative_source_path(source_file) == "blocks/child.py"
    assert context.relative_source_path("blocks/child.py") == "blocks/child.py"
    with pytest.raises(AdaptiveRuntimeError, match="concrete source file"):
        context.relative_source_path(None)
    with pytest.raises(AdaptiveRuntimeError, match="inside the current workspace"):
        context.relative_source_path(tmp_path.parent / "external.py")
    with pytest.raises(AdaptiveRuntimeError, match="does not exist"):
        context.relative_source_path("missing.py")
    with pytest.raises(TypeError, match="keyword arguments only"):
        context._register_call(
            source=_SOURCE,
            code_selector=None,
            args=(1,),
            kwargs={},
            label="Child",
        )
    with pytest.raises(TypeError, match="non-empty string"):
        context._allocate_logical_mutation_key("", {})

    monkeypatch.setattr(context._replay_identities, "allocate", lambda **kwargs: "same-key")
    context._register_call(
        source=_SOURCE,
        code_selector=None,
        args=(),
        kwargs={},
        label="Child",
    )
    with pytest.raises(RuntimeCallConflict, match="allocated more than once"):
        context._register_call(
            source=_SOURCE,
            code_selector=None,
            args=(),
            kwargs={},
            label="Child",
        )


def test_runtime_source_and_selector_contracts_round_trip() -> None:
    block_source = {"kind": "block", "block_key": "blocks.py:train"}
    workflow_source = {"kind": "graph_static", "workflow_key": "flows.py:train"}
    branch = {"repo_url": "https://example.test/repo.git", "branch_name": "main"}
    commit = {"repo_url": "https://example.test/repo.git", "commit_sha": "a" * 40}

    assert _normalized_source(block_source) == block_source
    assert _normalized_source(workflow_source) == workflow_source
    assert _source_from_wire(_source_to_wire(block_source)) == block_source
    assert _source_from_wire(_source_to_wire(workflow_source)) == workflow_source
    assert _normalized_selector(None) is None
    assert _normalized_selector(branch) == branch
    assert _normalized_selector(commit) == commit
    assert _selector_to_wire(branch).branch_name == "main"
    assert _selector_to_wire(commit).commit_sha == "a" * 40


@pytest.mark.parametrize(
    ("operation", "message"),
    [
        (lambda: _normalized_source({"kind": "dynamic", "block_key": "x:y"}), "kind must be"),
        (
            lambda: _normalized_source({"kind": "block", "block_key": "invalid"}),
            "canonical code key",
        ),
        (
            lambda: _normalized_source({"kind": "block", "block_key": "x:y", "extra": "z"}),
            "contain exactly",
        ),
        (lambda: _normalized_selector({"repo_url": "x"}), "requires branch_name or commit_sha"),
        (lambda: _normalized_selector({"repo_url": "", "branch_name": "main"}), "repo_url"),
        (lambda: _normalized_selector({"repo_url": "x", "commit_sha": " "}), "commit_sha"),
        (lambda: _source_to_wire({"kind": "unknown"}), "unsupported runtime call source"),
        (lambda: _source_from_wire(workflow_pb.CallSource()), "omitted CallSource"),
        (lambda: _selector_to_wire({"branch_name": "main"}), "omitted repo_url"),
        (lambda: _selector_to_wire({"repo_url": "x"}), "omitted branch_name/commit_sha"),
    ],
)
def test_runtime_source_and_selector_contracts_reject_ambiguous_identity(
    operation,
    message: str,
) -> None:
    with pytest.raises((TypeError, ValueError, RuntimeCallProtocolError), match=message):
        operation()


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda snapshot: setattr(snapshot, "runtime_call_id", "bad"), "invalid runtime_call_id"),
        (lambda snapshot: setattr(snapshot, "call_key", ""), "omitted call_key"),
        (lambda snapshot: setattr(snapshot, "version", 0), "version must be positive"),
        (lambda snapshot: setattr(snapshot, "state", 0), "unknown state"),
        (lambda snapshot: snapshot.ClearField("source"), "omitted source"),
        (lambda snapshot: snapshot.ClearField("exact_code_ref"), "omitted exact_code_ref"),
        (
            lambda snapshot: setattr(snapshot.exact_code_ref, "commit_sha", ""),
            "exact_code_ref is incomplete",
        ),
    ],
)
def test_runtime_snapshot_projection_rejects_corrupt_identity(
    mutate,
    message: str,
) -> None:
    snapshot = _call("call-a").snapshot
    mutate(snapshot)

    with pytest.raises(RuntimeCallProtocolError, match=message):
        _projection_from_wire(snapshot)


@pytest.mark.parametrize(
    ("state", "error", "message"),
    [
        (block_pb.RUNTIME_CALL_STATE_FAILED, None, "failed RuntimeCallSnapshot omitted error"),
        (block_pb.RUNTIME_CALL_STATE_KILLED, None, "killed RuntimeCallSnapshot omitted error"),
        (
            block_pb.RUNTIME_CALL_STATE_FAILED,
            block_pb.RuntimeCallError(code="", message="broken"),
            "error is incomplete",
        ),
    ],
)
def test_terminal_runtime_snapshot_requires_complete_failure(
    state: int,
    error: block_pb.RuntimeCallError | None,
    message: str,
) -> None:
    snapshot = _call("call-a", state=state).snapshot
    snapshot.ClearField("error")
    if error is not None:
        snapshot.error.CopyFrom(error)

    with pytest.raises(RuntimeCallProtocolError, match=message):
        _projection_from_wire(snapshot)


@pytest.mark.asyncio
async def test_projection_preserves_classified_failures_without_runtime_retry() -> None:
    context = _context(_Worker())
    handle = _register(context)
    attempts = 0

    async def exhausted_transport() -> block_pb.RuntimeCallSnapshot:
        nonlocal attempts
        attempts += 1
        raise FailureError(
            failure_value(
                kind="unavailable",
                code="rpc_unavailable",
                message="restart",
                retryable=True,
                certainty="unknown",
            )
        )

    with pytest.raises(FailureError, match="restart") as captured:
        await context._projection_call(handle._call_key, exhausted_transport)
    assert attempts == 1
    assert captured.value.retryable

    async def conflict() -> block_pb.RuntimeCallSnapshot:
        raise FailureError(
            failure_value(
                kind="conflict",
                code="idempotency_conflict",
                message="different inputs",
                retryable=False,
                certainty="known",
            )
        )

    with pytest.raises(FailureError, match="different inputs") as captured:
        await context._projection_call(handle._call_key, conflict)
    assert not captured.value.retryable


@pytest.mark.asyncio
async def test_nested_repeated_output_references_forward_without_hydration_or_upload() -> None:
    worker = _Worker(
        {
            "upstream": [_call("upstream", outputs={"value": {"opaque": "payload"}})],
            "downstream": [_call("downstream", outputs={"value": 84})],
        }
    )
    upstream_id = uuid5(NAMESPACE_URL, "athena:upstream:value")
    hydrated: list[UUID] = []

    async def hydrate(output: _RuntimeCallOutput) -> Any:
        hydrated.append(output.execution_output_id)
        if output.execution_output_id == upstream_id:
            raise AssertionError("Forwarding a nested reference must not download its payload")
        return await _hydrate_output(output)

    async def publish(*_args: Any) -> execution_pb.RuntimeInput:
        raise AssertionError("A container of references and literals must not become a blob")

    context = BlockRuntimeContext(
        worker=worker,
        task_id="task-a",
        publish_input=publish,
        hydrate_output=hydrate,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )
    upstream = _register(context, snapshot_key="upstream")
    artifact = ArtifactRef(artifact_id=uuid5(NAMESPACE_URL, "nested-artifact"))
    downstream = _register(
        context,
        snapshot_key="downstream",
        inputs={
            "batch": {
                "items": [upstream.output("value"), {"again": upstream.output("value")}],
                "literal": 7,
                "artifact": artifact,
            },
        },
    )
    assert (await downstream)["value"] == 84
    assert hydrated == [uuid5(NAMESPACE_URL, "athena:downstream:value")]
    fields = {item.name: item.value for item in worker.created[1]["inputs"][0].value.object.fields}
    assert fields["items"].list.items[0].execution_output_id == str(upstream_id)
    assert fields["items"].list.items[1].object.fields[0].value.execution_output_id == str(
        upstream_id
    )
    assert fields["literal"].new_value.integer_decimal == "7"
    assert fields["artifact"].new_value.artifact_ref.artifact_id == str(artifact.artifact_id)
    assert worker.consumed == [upstream._call_key, downstream._call_key]


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [{1: "x"}, {"": "x"}, {" untrimmed": "x"}, float("nan")])
async def test_expansion_never_serializes_invalid_structural_values(value: Any) -> None:
    async def serialize(_value: Any) -> value_pb.Value:
        raise AssertionError("invalid structure must not become an opaque blob")

    context = _context(_Worker(), serialize_expansion_value=serialize)
    _register(context)
    with pytest.raises((TypeError, ValueError), match="keys must|NaN or infinity"):
        await context.completion_for({"value": [value]})


@pytest.mark.asyncio
async def test_expansion_rejects_cycles_but_preserves_repeated_containers() -> None:
    context = _context(_Worker())
    handle = _register(context)
    cycle: list[Any] = []
    cycle.append(cycle)
    with pytest.raises(ValueError, match="cyclic containers"):
        await context.completion_for({"value": cycle})

    repeated = {"ref": handle.output("value")}
    completion = await context.completion_for({"value": [repeated, repeated]})
    items = completion.ir.outputs[0].value.list.items
    assert items[0] == items[1]
    assert items[0].object.fields[0].value.output.node_id == completion.ir.nodes[0].id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("state", "status", "error_type"),
    [
        (block_pb.RUNTIME_CALL_STATE_SUCCEEDED, "succeeded", None),
        (block_pb.RUNTIME_CALL_STATE_FAILED, "failed", RuntimeCallFailed),
        (block_pb.RUNTIME_CALL_STATE_KILLED, "killed", RuntimeCallKilled),
    ],
)
async def test_call_wait_reports_terminal_status_without_loading_values(
    state, status, error_type
) -> None:
    worker = _Worker({"call-a": [_call("call-a", state=state, outputs={"value": 42})]})
    loaded = []

    async def hydrate(output):
        loaded.append(output.execution_output_id)
        return await _hydrate_output(output)

    context = BlockRuntimeContext(
        worker=worker,
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=hydrate,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )
    call = _register(context, snapshot_key="call-a")
    snapshot = await call.wait()
    assert isinstance(snapshot, CallSnapshot)
    assert snapshot.status == status
    assert (snapshot.failure is None) == (error_type is None)
    assert loaded == []
    assert worker.consumed == [call._call_key]
    assert await context.completion_for({"value": 1}) is None
    assert await call.wait() == snapshot
    assert len(worker.created) == 1
    if error_type is not None:
        with pytest.raises(error_type):
            await call
        with pytest.raises(error_type):
            await call.output("value")
        assert loaded == []
    else:
        assert (await call)["value"] == 42
        assert len(loaded) == 1


@pytest.mark.asyncio
async def test_await_selected_output_hydrates_only_that_output_and_shares_work() -> None:
    worker = _Worker({"call-a": [_call("call-a", outputs={"value": 42, "other": 99})]})
    hydrated = []

    async def hydrate(output):
        hydrated.append(output.execution_output_id)
        return await _hydrate_output(output)

    context = BlockRuntimeContext(
        worker=worker,
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=hydrate,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )
    call = _register(context, snapshot_key="call-a")
    call._output_names = ("value", "other")
    assert await asyncio.gather(call.output("value"), call.output("value")) == [42, 42]
    assert hydrated == [uuid5(NAMESPACE_URL, "athena:call-a:value")]
    assert all(name == "value" for _, name in worker.output_reads)
    assert (await call)["other"] == 99
    assert [name for _, name in worker.output_reads].count(None) == 2
    assert hydrated == [
        uuid5(NAMESPACE_URL, "athena:call-a:value"),
        uuid5(NAMESPACE_URL, "athena:call-a:other"),
    ]
    assert await context.completion_for({"value": 42}) is None


@pytest.mark.asyncio
async def test_selected_output_failures_must_each_be_observed_by_completing_task() -> None:
    worker = _Worker({"call-a": [_call("call-a", outputs={"value": 42, "other": 99})]})

    async def hydrate(output):
        raise ValueError(f"load failed: {output.execution_output_id}")

    context = BlockRuntimeContext(
        worker=worker,
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=hydrate,
        workspace_path=Path.cwd(),
        poll_interval_s=0,
    )
    call = _register(context, snapshot_key="call-a")
    call._output_names = ("value", "other")

    async def background():
        with pytest.raises(ValueError):
            await call.output("value")

    await asyncio.create_task(background())
    with pytest.raises(ValueError):
        await call.output("other")
    with pytest.raises(IncompleteRuntimeCalls, match="background or abandoned"):
        await context.completion_for({"value": 1})
    with pytest.raises(ValueError):
        await call.output("value")
    assert await context.completion_for({"value": 1}) is None


@pytest.mark.asyncio
async def test_run_output_reference_flows_into_call_and_returned_expansion_without_hydration() -> (
    None
):
    from types import SimpleNamespace

    from athena.runs import RunOutputRef

    output_id = uuid5(NAMESPACE_URL, "independent-output")
    waits = []

    async def wait(timeout):
        waits.append(timeout)

    async def resolve(run_id, name):
        assert name == "value"
        return output_id

    run = SimpleNamespace(
        id=uuid5(NAMESPACE_URL, "independent-run"),
        _wait_for_success=wait,
        _manager=SimpleNamespace(_transport=SimpleNamespace(get_run_output_id=resolve)),
    )
    ref = RunOutputRef(run, "value")
    context = _context(_Worker())
    encoded = await context._runtime_call_input("consumer", "batch", {"items": [ref]})
    assert encoded.object.fields[0].value.list.items[0].execution_output_id == str(output_id)
    completion = await context.completion_for({"result": ref})
    assert completion is not None
    assert not completion.ir.nodes
    assert completion.ir.outputs[0].value.execution_output.execution_output_id == str(output_id)

    wrapped = OutputHandle.from_data({"items": [ref]})
    nested = await context.completion_for({"result": wrapped})
    assert nested is not None
    assert not nested.ir.nodes
    nested_ref = nested.ir.outputs[0].value.object.fields[0].value.list.items[0]
    assert nested_ref.execution_output.execution_output_id == str(output_id)
    assert waits == [None, None, None]


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda named: setattr(named, "name", ""), "invalid names"),
        (lambda named: setattr(named.output, "output_name", "different"), "invalid names"),
        (
            lambda named: setattr(named.output, "execution_output_id", "bad"),
            "invalid execution_output_id",
        ),
        (lambda named: named.output.ClearField("value"), "omitted its canonical identity or Value"),
    ],
)
def test_runtime_output_descriptor_rejects_corrupt_identity(mutate, message) -> None:
    named = _call("call-a", outputs={"value": 1}).outputs[0]
    mutate(named)
    with pytest.raises(RuntimeCallProtocolError, match=message):
        _decode_runtime_output(named)


@pytest.mark.asyncio
async def test_default_observation_cadence_waits_without_delaying_terminal_result(
    monkeypatch,
) -> None:
    worker = _Worker(
        {
            "child": [
                _call("child", state=block_pb.RUNTIME_CALL_STATE_PENDING),
                _call("child", state=block_pb.RUNTIME_CALL_STATE_RUNNING, version=2),
                _call("child", version=3, outputs={"value": 42}),
            ]
        }
    )
    context = BlockRuntimeContext(
        worker=worker,
        task_id="task-a",
        publish_input=_publish_input,
        hydrate_output=_hydrate_output,
        workspace_path=Path.cwd(),
    )
    pauses = []
    original_sleep = asyncio.sleep

    async def clock_step(delay):
        if delay:
            pauses.append(delay)
        await original_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", clock_step)
    handle = _register(context, snapshot_key="child")
    outputs = await handle
    assert outputs["value"] == 42
    assert pauses == [1.0]
    assert worker.consumed == [handle._call_key]
