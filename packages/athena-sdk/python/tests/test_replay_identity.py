"""Replay identities survive concurrent reordering without collapsing repeated work."""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import replace
from types import MappingProxyType, SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

from athena import RepoSelection, Workflow, block
from athena._proto.execution.v1 import output_pb2 as execution_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._replay_identity import ReplayIdentityAllocator
from athena._structured_values import INLINE_BYTES
from athena.output_handle import OutputHandle
from athena.runs import RunOutputRef
from athena.runtime import RuntimeCallFailed, activate_block_runtime_context
from athena.session_resources import AthenaTransportError
from athena.value_types import ArtifactRef
from athena.value_wire import encode_bulk_value

from .test_adaptive_runtime import _call, _context, _Worker
from .test_runs import DEFAULT_SOURCE, LAB_ID, FakeRunTransport, RunManager, _runtime_context
from .test_session_resources import (
    FakeSessionTransport,
    _agent_snapshot,
    _client,
    _identity_context,
    _session_snapshot,
)


@pytest.mark.parametrize(
    "operation", ["create", "set_model", "set_approval_mode", "send", "stop", "close", "resume"]
)
def test_agent_mutations_preserve_pre_cutover_replay_identity(monkeypatch, operation):
    from athena._replay_identity import mutation_command

    allocator = ReplayIdentityAllocator()
    context = SimpleNamespace(
        _allocate_logical_mutation_key=lambda operation, request: allocator.allocate(
            kind="mutation", operation=operation, location="candidate:42", request=request
        )
    )
    monkeypatch.setattr("athena.runtime.active_block_runtime_context", lambda: context)
    agent_id = uuid5(NAMESPACE_URL, "existing-agent")
    request = {"session_id": agent_id} if operation == "create" else {"agent_id": agent_id}
    expected_request = {"session_id": agent_id} if operation == "create" else {"chat_id": agent_id}
    expected = ReplayIdentityAllocator().allocate(
        kind="mutation",
        operation=f"chat.{operation}",
        location="candidate:42",
        request=expected_request,
    )
    command = mutation_command(f"agent.{operation}", dict, **request)
    assert command == {**request, "idempotency_key": expected}


def test_profile_replay_uses_canonical_messages_without_rewriting_user_config():
    from athena import (
        GateDefinition,
        RunProfileSpec,
        RunStatusPredicate,
        WakeGateAction,
        WakeGateActionParams,
    )
    from athena._replay_identity import request_identity
    from athena._value_codec import decode_value

    config = {"agent_mode": "user configuration", "nested": {"b": 2, "a": 1}}
    params = {"context": "Keep transcript_mode in this user text", "agent_mode": "new_once"}
    document = {
        "config": {"overrides": [{"node": "worker", "values": config}]},
        "gate_policy": {
            "gates": [
                {
                    "name": "inspect",
                    "predicate": {"type": "run_status", "status": "failed"},
                    "actions": [{"action": "wake", "action_params": params}],
                }
            ]
        },
    }
    authored = RunProfileSpec(document)
    typed = RunProfileSpec(
        {
            "config": {
                "overrides": [
                    {
                        "node": "worker",
                        "values": {"nested": {"a": 1, "b": 2}, "agent_mode": "user configuration"},
                    }
                ]
            },
            "gate_policy": {
                "gates": [
                    GateDefinition(
                        name="inspect",
                        predicate=RunStatusPredicate(status="failed"),
                        actions=[WakeGateAction(action_params=WakeGateActionParams(**params))],
                    )
                ]
            },
        }
    )
    assert request_identity(authored) == request_identity(typed)
    assert decode_value(authored.message.config_overrides[0].values, field_name="config") == config
    assert list(config["nested"]) == ["b", "a"]
    assert params == {"context": "Keep transcript_mode in this user text", "agent_mode": "new_once"}
    changed = RunProfileSpec(
        {
            "config": {
                "overrides": [{"node": "worker", "values": {**config, "agent_mode": "different"}}]
            }
        }
    )
    assert request_identity(changed) != request_identity(authored)


def test_profile_replay_preserves_rule_order_and_presence():
    from athena import RunProfileSpec
    from athena._replay_identity import request_identity

    first = {"node": "train", "placement": {"priority": 1}}
    second = {"node": ".*", "placement": {"priority": 2}}

    def identity(overrides):
        return request_identity(RunProfileSpec({"execution": {"overrides": overrides}}))

    assert identity([first, second]) != identity([second, first])
    assert identity([{"node": "train"}]) != identity(
        [{"node": "train", "placement": {"max_execution_s": None}}]
    )


class ReplayTransport(FakeSessionTransport):
    def __init__(self):
        super().__init__()
        self.sessions = {}
        self.agents = {}
        self.lose_agent_response = False

    async def create_session(self, command):
        self.create_session_calls.append(command)
        self.sessions.setdefault(
            command.idempotency_key,
            replace(_session_snapshot(), id=uuid5(NAMESPACE_URL, command.idempotency_key)),
        )
        return self.sessions[command.idempotency_key]

    async def create_agent(self, command):
        self.create_agent_calls.append(command)
        self.agents.setdefault(
            (command.session_id, command.idempotency_key),
            replace(
                _agent_snapshot(),
                id=uuid5(command.session_id, command.idempotency_key),
                session_id=command.session_id,
            ),
        )
        if self.lose_agent_response:
            self.lose_agent_response = False
            raise AthenaTransportError("response lost after commit", retryable=True)
        return self.agents[command.session_id, command.idempotency_key]


@pytest.mark.asyncio
async def test_candidate_agents_replay_after_reversed_async_arrival():
    transport = ReplayTransport()
    client = _client(transport)

    async def attempt(order):
        gates = {candidate: asyncio.Event() for candidate in order}
        sessions_ready = {candidate: asyncio.Event() for candidate in order}

        async def candidate(identifier):
            session = await client.sessions.create(title=identifier, repos=[])
            sessions_ready[identifier].set()
            await gates[identifier].wait()
            agent = await session.agents.create(model_key="model")
            await agent.send("evaluate")
            return session.id, agent.id

        with activate_block_runtime_context(_identity_context("dispatch")):
            tasks = {
                identifier: asyncio.create_task(candidate(identifier))
                for identifier in sorted(order)
            }
            await asyncio.gather(*(event.wait() for event in sessions_ready.values()))
            for identifier in order:
                gates[identifier].set()
                await tasks[identifier]
            return {identifier: task.result() for identifier, task in tasks.items()}

    try:
        first = await attempt(["A", "B", "C"])
        replay = await attempt(["C", "A", "B"])
        assert first == replay
        assert len(transport.sessions) == len(transport.agents) == 3
        sends = transport.send_calls
        assert {c.agent_id: c.idempotency_key for c in sends[:3]} == {
            c.agent_id: c.idempotency_key for c in sends[3:]
        }
    finally:
        await client._aclose()


@pytest.mark.asyncio
async def test_lost_agent_response_reuses_committed_creation():
    transport = ReplayTransport()
    client = _client(transport)

    async def attempt():
        with activate_block_runtime_context(_identity_context("dispatch")):
            session = await client.sessions.create(repos=[])
            return await session.agents.create(model_key="model")

    try:
        transport.lose_agent_response = True
        with pytest.raises(AthenaTransportError, match="after commit"):
            await attempt()
        recovered = await attempt()
        assert len(transport.agents) == 1
        assert recovered.id == next(iter(transport.agents.values())).id
    finally:
        await client._aclose()


class ReplayWorker(_Worker):
    failed = False

    async def create_runtime_call(self, **kwargs):
        key = kwargs["call_key"]
        if key not in self._remaining:
            self._remaining[key] = deque(
                [
                    _call(
                        key,
                        outputs={"value": key},
                        source=kwargs["source"],
                        state=(
                            block_pb.RUNTIME_CALL_STATE_FAILED
                            if self.failed
                            else block_pb.RUNTIME_CALL_STATE_SUCCEEDED
                        ),
                    )
                ]
            )
        return await super().create_runtime_call(**kwargs)


@pytest.mark.asyncio
async def test_runtime_calls_replay_reordered_requests_and_preserve_identical_occurrences():
    worker = ReplayWorker()

    @block(outputs=["value"])
    def evaluate(ctx, *, candidate):
        return {"value": candidate}

    async def attempt(order):
        context = _context(worker)
        result = {}
        with activate_block_runtime_context(context):
            for candidate in order:
                output = await evaluate(candidate=candidate)
                result.setdefault(candidate, []).append(output["value"])
        return result

    first = await attempt(["A", "B", "A"])
    replay = await attempt(["B", "A", "A"])
    assert first == replay
    assert first["A"][0] != first["A"][1]
    assert len(worker._current) == 3


@pytest.mark.asyncio
async def test_revision_free_child_launch_keys_survive_controller_replay(monkeypatch):
    from athena import RunProfileSelection, RunProfileSpec
    from athena.runtime import BlockRuntimeContext

    # Keep the authored call site stable when this test moves. Changing a key
    # below requires draining replayable controllers before upgrading the SDK.
    monkeypatch.setattr(
        BlockRuntimeContext, "_source_location", lambda self: "controller.py:evaluate:42"
    )
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID, default_source=DEFAULT_SOURCE)
    workflow = Workflow(
        "workflows/evaluate.py:evaluate",
        repo_url=DEFAULT_SOURCE.repo_url,
        commit_sha=DEFAULT_SOURCE.commit_sha,
    )
    spec = RunProfileSpec({"execution": {"defaults": {"placement": {"priority": 3}}}})
    profiles = (RunProfileSpec({}), spec, RunProfileSelection.saved(UUID(int=7), overrides=spec))
    expected = [
        "mutation-95803f8723ca71ecc316f88fdaa4616d8298edcfe615a0eb9e161cda7fda15d5-1",
        "mutation-a685c81a3db983dd2a18cc71af6e282e216f601e2eaad359cc3b0bf27c359c9c-1",
        "mutation-164e32ab17a92f1abcf140ddaaba1964aeaff7eb43afa66558094fe6cb09908f-1",
    ]
    try:
        for attempt in ("first", "replacement"):
            with activate_block_runtime_context(_runtime_context(manager, task_id=attempt)):
                for profile in profiles:
                    await workflow.run(candidate=9, profile=profile)
        assert [call.idempotency_key for call in transport.launch_requests] == expected * 2
    finally:
        await manager._aclose()


@pytest.mark.asyncio
async def test_workflow_launch_replay_uses_target_inputs_and_profile():
    transport = FakeRunTransport()
    manager = RunManager(transport=transport, lab_id=LAB_ID, default_source=DEFAULT_SOURCE)
    workflow = Workflow(
        "workflows/evaluate.py:evaluate",
        repo_url=DEFAULT_SOURCE.repo_url,
        commit_sha=DEFAULT_SOURCE.commit_sha,
    )

    async def attempt(order):
        with activate_block_runtime_context(_runtime_context(manager)):
            for candidate, profile in order:
                await workflow.run(candidate=candidate, profile=profile)

    try:
        await attempt([("A", None), ("B", None), ("A", None)])
        await attempt([("B", None), ("A", None), ("A", None)])
        calls = transport.launch_requests
        assert [c.idempotency_key for c in calls[:3]] == [
            calls[i].idempotency_key for i in (4, 3, 5)
        ]
        assert len({c.idempotency_key for c in calls}) == 3
    finally:
        await manager._aclose()


def test_request_counters_separate_target_payload_and_call_site():
    requests = [
        {"session": "A", "model": "X"},
        {"session": "B", "model": "X"},
        {"session": "A", "model": "Y"},
    ]

    def allocate(allocator, request, location="site"):
        return allocator.allocate(
            kind="mutation", operation="agent.create", location=location, request=request
        )

    first, replay = ReplayIdentityAllocator(), ReplayIdentityAllocator()
    keys = [allocate(first, request) for request in requests]
    reversed_keys = [allocate(replay, request) for request in reversed(requests)]
    assert keys == list(reversed(reversed_keys))
    assert all(key.endswith("-1") for key in keys)
    assert allocate(first, requests[0]).endswith("-2")
    assert allocate(first, requests[0], "different-site") not in keys


def test_normalized_mapping_order_and_distinct_scalar_types():
    def key(request):
        return ReplayIdentityAllocator().allocate(
            kind="call", operation="runtime.call", location="site", request=request
        )

    assert key({"a": 1, "b": {"c": 2, "d": 3}}) == key({"b": {"d": 3, "c": 2}, "a": 1})
    assert len({key(value) for value in (True, 1, 1.0, "1", None)}) == 5
    assert key(RepoSelection(canonical_ref="repo", branch_name="main")) != key(
        RepoSelection(canonical_ref="repo", branch_name="other")
    )


@pytest.mark.asyncio
async def test_bulk_input_is_serialized_once_and_frozen_before_upload():
    serialized = []
    uploaded = []
    mutable = bytearray(b"original")

    def serializer(data):
        serialized.append(bytes(data))
        return bytes(data)

    value = OutputHandle.from_data(mutable, format="bytes", serializer=serializer)
    context = _context(ReplayWorker())

    async def publish(call_key, input_name, prepared):
        uploaded.append(encode_bulk_value(prepared))
        return execution_pb.RuntimeInput(new_value=value_pb.Value(string_value="uploaded"))

    context._publish_input = publish

    @block(outputs=["value"])
    def evaluate(ctx, *, payload):
        return {"value": payload}

    with activate_block_runtime_context(context):
        handle = evaluate(payload=value)
        mutable[:] = b"changed"
        await handle
    assert serialized == [b"original"]
    assert uploaded == [(b"original", "bytes", "application/octet-stream")]


def test_deferred_output_identity_does_not_materialize_producer():
    @block(outputs=["value"])
    def evaluate(ctx, *, payload):
        return {"value": payload}

    def build(order):
        context = _context(_Worker())
        with activate_block_runtime_context(context):
            producers = {value: evaluate(payload=value) for value in order}
            children = {
                value: evaluate(payload=producers[value].output("value")) for value in order
            }
        assert not context._worker.created
        return {value: child._call_key for value, child in children.items()}

    assert build(["A", "B"]) == build(["B", "A"])


@pytest.mark.asyncio
async def test_replayed_terminal_child_failure_does_not_create_new_evaluation():
    worker = ReplayWorker()
    worker.failed = True

    @block(outputs=["value"])
    def evaluate(ctx, *, candidate):
        return {"value": candidate}

    async def attempt():
        with (
            activate_block_runtime_context(_context(worker)),
            pytest.raises(RuntimeCallFailed, match="child_failed"),
        ):
            await evaluate(candidate="A")

    await attempt()
    await attempt()
    assert len(worker.created) == 2
    assert len(worker._current) == 1
    assert worker.created[0]["call_key"] == worker.created[1]["call_key"]


def test_bulk_mapping_order_and_output_handle_json_normalize_before_identity():
    @block(outputs=["value"])
    def evaluate(ctx, *, payload):
        return {"value": payload}

    def key(value):
        with activate_block_runtime_context(_context(_Worker())):
            return evaluate(payload=value)._call_key

    first = {"a": "x" * INLINE_BYTES, "b": 2}
    reverse = {"b": 2, "a": "x" * INLINE_BYTES}
    assert key(first) == key(MappingProxyType(reverse))
    assert key(first) == key(OutputHandle.from_data(reverse))


def test_runtime_target_and_code_selector_participate_in_identity():
    def key(source, selector):
        context = _context(_Worker())
        return context._register_call(
            source=source, code_selector=selector, args=(), kwargs={"item": 1}, label="test"
        )._call_key

    source = {"kind": "block", "block_key": "blocks/eval.py:eval"}
    selector = {"repo_url": "https://example.com/repo", "branch_name": "main"}
    keys = [
        key(source, None),
        key(source, selector),
        key(source, {**selector, "branch_name": "other"}),
        key({**source, "block_key": "blocks/other.py:other"}, selector),
    ]
    assert len(set(keys)) == 4


def test_reference_identity_preserves_type_and_producer_without_loading():
    def key(value):
        return ReplayIdentityAllocator().allocate(
            kind="call", operation="runtime.call", location="site", request=value
        )

    first_id = uuid5(NAMESPACE_URL, "first")
    second_id = uuid5(NAMESPACE_URL, "second")
    reference = RunOutputRef(SimpleNamespace(id=first_id), "score")
    assert key(reference) == key(RunOutputRef(SimpleNamespace(id=first_id), "score"))
    assert key(reference) != key(RunOutputRef(SimpleNamespace(id=second_id), "score"))
    assert key(reference) != key(RunOutputRef(SimpleNamespace(id=first_id), "other"))
    artifact = ArtifactRef(artifact_id=first_id)
    assert key(artifact) != key(artifact.model_dump(mode="python"))


@pytest.mark.asyncio
async def test_gate_replay_counters_are_per_definition():
    from athena._proto.run.v1 import profile_pb2 as profiles

    from .test_runs import RUN_ID

    class GateTransport(FakeRunTransport):
        async def create_gate(self, run_id, *, idempotency_key, definition):
            return idempotency_key

    async def attempt(order):
        manager = RunManager(transport=GateTransport(), lab_id=LAB_ID)
        run = await manager.get(RUN_ID)
        with activate_block_runtime_context(_runtime_context(manager)):
            return [
                await run.create_gate(profiles.GateDefinition(name="inspect", description=value))
                for value in order
            ]

    first, second, repeat = await attempt(["a", "b", "a"])
    assert len({first, second, repeat}) == 3
    assert await attempt(["b", "a", "a"]) == [second, first, repeat]


@pytest.mark.asyncio
async def test_note_wire_keys_survive_controller_replay():
    from athena._proto.run.v1 import run_service_pb2 as service
    from athena.run_transport import GrpcRunTransport

    note_id = uuid5(NAMESPACE_URL, "note")
    keys = []

    async def invoke(method, request, **kwargs):
        keys.append(request.idempotency_key)
        if isinstance(request, service.DeleteNoteRequest):
            return service.DeleteNoteResponse(note_id=request.note_id)
        note = service.NoteRecord(note_id=str(note_id), lab_id=str(LAB_ID), revision=1)
        note.created_at.FromSeconds(1)
        note.updated_at.FromSeconds(1)
        return note

    transport = SimpleNamespace(
        _unary=invoke, _run_stub=SimpleNamespace(SaveNote=object(), DeleteNote=object())
    )
    for _ in range(2):
        with activate_block_runtime_context(_runtime_context(None)):
            for body in ("a", "b", "a"):
                await GrpcRunTransport.save_note(transport, title="title", body=body)
            await GrpcRunTransport.delete_note(transport, note_id)
    assert all(keys)
    assert len(set(keys)) == 4
    assert keys[:4] == keys[4:]
