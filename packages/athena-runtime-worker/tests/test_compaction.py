from __future__ import annotations

import json

from tool_selection import sampled_tools

from athena_runtime_worker import compaction, context, provider_tool_catalog, providers
from athena_runtime_worker._pb import pb
from athena_runtime_worker.json_objects import decode_json_object, encode_json_object

_TEST_MODEL = "test-model"


def _payload(item: pb.TurnContextTranscriptItem, value: dict) -> None:
    item.payload.CopyFrom(encode_json_object(value))


def _add_text_round(
    inputs: pb.TurnContextInputs,
    seq: int,
    content: str,
    *,
    turn_id: str | None = None,
) -> int:
    user = inputs.transcript_items.add(seq=seq, role="user", kind="user_message")
    _payload(user, {"content": content})
    assistant = inputs.transcript_items.add(
        seq=seq + 1,
        role="assistant",
        kind="assistant_text",
        turn_id=turn_id or f"turn-{seq}",
    )
    _payload(assistant, {"text": f"completed {seq}"})
    return seq + 2


def _inputs() -> pb.TurnContextInputs:
    inputs = pb.TurnContextInputs(context_generation=1)
    active_tool = next(
        record
        for record in provider_tool_catalog.tool_records()
        if record["name"] == "athena_run_control"
    )
    inputs.latest_summary.CopyFrom(
        encode_json_object(
            {
                "summary": "existing checkpoint",
                "covers_through_seq": 10,
                # Old checkpoints may contain loaded skill bodies. They must
                # not be copied into the next compaction request.
                "loaded_skills": [
                    {
                        "skill_id": "athena:core-protocols",
                        "name": "Core Protocols",
                        "content": "Preserve durable ownership.",
                    }
                ],
                "active_tools": [
                    {
                        "tool_id": active_tool["tool_id"],
                        "name": active_tool["name"],
                        "revision": active_tool["revision"],
                    }
                ],
            }
        )
    )
    seq = 11
    for round_index in range(6):
        seq = _add_text_round(
            inputs,
            seq,
            f"message {round_index}:" + ("x" * 5_000),
        )
    return inputs


def _spec() -> pb.CompactionSpec:
    return pb.CompactionSpec(
        inference_target=pb.InferenceTarget(
            route_id="route-stub",
            adapter=pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
            endpoint_url="http://127.0.0.1/stub",
            model_key=_TEST_MODEL,
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
        ),
        max_output_tokens=4096,
        max_input_tokens=100_000,
        context_inputs=_inputs(),
    )


def _inputs_with_non_user_turn_updates() -> pb.TurnContextInputs:
    inputs = pb.TurnContextInputs(context_generation=1)

    def add(
        seq: int,
        *,
        role: str,
        kind: str,
        payload: dict,
        turn_id: str = "",
    ) -> None:
        item = inputs.transcript_items.add(
            seq=seq,
            role=role,
            kind=kind,
            turn_id=turn_id,
        )
        _payload(item, payload)

    add(1, role="user", kind="user_message", payload={"content": "first request"})
    add(
        2,
        role="assistant",
        kind="assistant_text",
        turn_id="turn-1",
        payload={"text": "working"},
    )
    add(
        3,
        role="system",
        kind="system_notice",
        payload={"content": "provider request recovered"},
    )
    add(
        4,
        role="user",
        kind="manual_response",
        payload={"content": "approved"},
    )
    add(5, role="user", kind="user_message", payload={"content": "second request"})
    add(
        6,
        role="user",
        kind="run_wake",
        payload={"summary": "run changed", "run_id": "run-2"},
    )
    add(
        7,
        role="user",
        kind="system_event",
        payload={
            "events": [
                {
                    "kind": "run_wake",
                    "payload": {"summary": "nested run changed", "run_id": "run-2"},
                }
            ]
        },
    )
    add(
        8,
        role="assistant",
        kind="assistant_text",
        turn_id="turn-2",
        payload={"text": "second complete"},
    )
    add(9, role="user", kind="user_message", payload={"content": "third request"})
    add(
        10,
        role="assistant",
        kind="assistant_text",
        turn_id="turn-3",
        payload={"text": "third complete"},
    )
    return inputs


def test_plan_compaction_keeps_largest_safe_raw_suffix_and_prior_checkpoint() -> None:
    plan = compaction.plan_compaction(_inputs(), _spec())

    assert plan is not None
    assert plan.covers_through_seq == 12
    assert plan.tail_message_count == 12
    assert plan.preserved_recent_message_count == 10
    assert "existing checkpoint" in plan.messages[0]["content"]
    assert "Preserve durable ownership" not in plan.messages[0]["content"]
    assert plan.messages[-1]["content"] == [{"type": "text", "text": "completed 11"}]


def test_compaction_assignment_does_not_reapply_a_row_count_trigger() -> None:
    assert compaction.plan_compaction(_inputs(), _spec()) is not None


def test_oversized_user_message_has_a_distinct_planning_failure() -> None:
    inputs = pb.TurnContextInputs(context_generation=1)
    item = inputs.transcript_items.add(
        seq=1,
        role="user",
        kind="user_message",
    )
    _payload(item, {"content": "begin\n" + ("x" * 40_000) + "\nend"})
    spec = pb.CompactionSpec(
        max_output_tokens=4096,
        max_input_tokens=4_000,
        context_inputs=inputs,
    )

    try:
        compaction.plan_compaction(inputs, spec)
    except compaction.OversizedUserMessageError:
        pass
    else:  # pragma: no cover - assertion branch
        raise AssertionError("oversized user message must be rejected explicitly")


def test_consecutive_user_requests_can_compact_at_their_durable_boundary() -> None:
    inputs = pb.TurnContextInputs(context_generation=1)
    first_content = "first:" + ("a" * 18_000)
    second_content = "second:" + ("b" * 18_000)
    for seq, content in enumerate((first_content, second_content), start=1):
        item = inputs.transcript_items.add(seq=seq, role="user", kind="user_message")
        _payload(item, {"content": content})
    projected = context.project_transcript_entries(inputs.transcript_items)
    byte_budget = compaction.RAW_TAIL_TOKEN_LIMIT * compaction.BYTES_PER_ESTIMATED_TOKEN
    assert all(
        compaction._serialized_message_bytes([entry.message]) <= byte_budget for entry in projected
    )
    assert (
        compaction._serialized_message_bytes([entry.message for entry in projected]) > byte_budget
    )

    plan = compaction.plan_compaction(
        inputs,
        pb.CompactionSpec(
            max_output_tokens=4096,
            max_input_tokens=100_000,
            context_inputs=inputs,
        ),
    )

    assert plan is not None
    assert plan.covers_through_seq == 1
    assert plan.messages == [{"role": "user", "content": first_content}]
    assert plan.preserved_recent_message_count == 1
    assert context.project_transcript_messages(inputs.transcript_items[1:]) == [
        {"role": "user", "content": second_content}
    ]


def test_compaction_never_drops_or_truncates_claimed_content_to_fit() -> None:
    messages = [
        {"role": "user", "content": "constraint"},
        {"role": "assistant", "content": [{"type": "text", "text": "x" * 20_000}]},
    ]

    assert compaction._bounded_compaction_messages(messages, 1_000) is None


def test_local_input_ceiling_defers_newest_completed_rounds() -> None:
    inputs = pb.TurnContextInputs(context_generation=1)
    content = "x" * 6_000
    seq = 1
    for round_index in range(5):
        seq = _add_text_round(inputs, seq, f"{round_index}:{content}")
    one_round = [
        {"role": "user", "content": f"0:{content}"},
        {"role": "assistant", "content": [{"type": "text", "text": "completed 1"}]},
    ]
    required_bytes = (
        len(compaction.SUMMARY_PROMPT.encode())
        + compaction.COMPACTION_INPUT_OVERHEAD_BYTES
        + compaction._serialized_message_bytes(one_round)
    )
    spec = pb.CompactionSpec(
        max_output_tokens=4096,
        max_input_tokens=(required_bytes + compaction.BYTES_PER_ESTIMATED_TOKEN - 1)
        // compaction.BYTES_PER_ESTIMATED_TOKEN,
        context_inputs=inputs,
    )

    plan = compaction.plan_compaction(inputs, spec)

    assert plan is not None
    assert plan.covers_through_seq == 2
    assert plan.preserved_recent_message_count == 8
    assert plan.messages == one_round
    assert plan.input_shrunk is False


def test_compaction_units_split_inside_one_user_turn_after_completed_rounds() -> None:
    messages = [
        {"role": "user", "content": "inspect"},
        {
            "role": "assistant",
            "content": [{"type": "tool_use", "id": "call-1", "name": "read", "input": {}}],
        },
        {
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": "call-1", "content": "done"}],
        },
        {"role": "assistant", "content": [{"type": "text", "text": "observed"}]},
        {"role": "user", "content": "change it"},
    ]

    projected = [
        context.ProjectedTranscriptMessage(
            message=message,
            starts_conversation_turn=index in {0, 4},
            completes_model_round=index in {2, 3},
        )
        for index, message in enumerate(messages)
    ]
    units = compaction._compaction_units(projected)

    assert [[entry.message for entry in unit] for unit in units] == [
        messages[:3],
        messages[3:4],
        messages[4:],
    ]


def test_plan_compaction_splits_one_user_turn_between_completed_tool_rounds() -> None:
    inputs = pb.TurnContextInputs(context_generation=1)

    def add(seq: int, role: str, kind: str, payload: dict, turn_id: str = "") -> None:
        item = inputs.transcript_items.add(
            seq=seq,
            role=role,
            kind=kind,
            turn_id=turn_id,
        )
        _payload(item, payload)

    add(1, "user", "user_message", {"content": "inspect and fix"})
    for round_index, seq in enumerate((2, 4, 6), start=1):
        call_id = f"call-{round_index}"
        add(
            seq,
            "assistant",
            "tool_call",
            {"tool_use_id": call_id, "name": "read", "input": {}},
            f"turn-{round_index}",
        )
        add(
            seq + 1,
            "user",
            "tool_result",
            {
                "tool_use_id": call_id,
                "name": "read",
                "content": f"round {round_index}:" + ("x" * 10_000),
            },
        )
    add(8, "user", "user_message", {"content": "keep going"})
    spec = pb.CompactionSpec(
        max_output_tokens=4096,
        max_input_tokens=100_000,
        context_inputs=inputs,
    )

    plan = compaction.plan_compaction(inputs, spec)

    assert plan is not None
    assert plan.covers_through_seq == 3
    assert plan.tail_message_count == 8
    assert plan.preserved_recent_message_count == 5
    assert plan.messages[1]["content"][0]["id"] == "call-1"
    assert plan.messages[2]["content"][0]["tool_use_id"] == "call-1"
    raw_tail = context.project_transcript_messages(inputs.transcript_items[3:])
    assert raw_tail[0]["content"][0]["id"] == "call-2"
    assert raw_tail[1]["content"][0]["tool_use_id"] == "call-2"


def test_provider_projection_replays_supplied_tool_result_exactly_as_one_round() -> None:
    inputs = pb.TurnContextInputs(context_generation=1)
    user = inputs.transcript_items.add(seq=1, role="user", kind="user_message")
    _payload(user, {"content": "inspect"})
    call = inputs.transcript_items.add(
        seq=2,
        role="assistant",
        kind="tool_call",
        turn_id="turn-1",
    )
    _payload(call, {"tool_use_id": "call-1", "name": "read", "input": {}})
    full_result = "begin\n" + ("x" * 30_000) + "\nend"
    result = inputs.transcript_items.add(seq=3, role="user", kind="tool_result")
    _payload(
        result,
        {
            "tool_use_id": "call-1",
            "name": "read",
            "content": full_result,
        },
    )
    pending = inputs.transcript_items.add(seq=4, role="user", kind="user_message")
    _payload(pending, {"content": "continue"})

    projected = context.project_transcript_entries(inputs.transcript_items)
    projected_result = projected[2].message["content"][0]["content"]
    assert projected_result == full_result
    assert decode_json_object(result.payload)["content"] == full_result

    plan = compaction.plan_compaction(
        inputs,
        pb.CompactionSpec(
            max_output_tokens=4096,
            max_input_tokens=100_000,
            context_inputs=inputs,
        ),
    )
    assert plan is not None
    assert plan.covers_through_seq == 3
    assert plan.preserved_recent_message_count == 1


def test_projected_round_boundaries_follow_completed_assistant_responses() -> None:
    projected = context.project_transcript_entries(
        _inputs_with_non_user_turn_updates().transcript_items
    )

    units = compaction._compaction_units(projected)

    assert [entry.starts_conversation_turn for entry in projected] == [
        True,
        False,
        False,
        False,
        True,
        False,
        False,
        False,
        True,
        False,
    ]
    assert [entry.completes_model_round for entry in projected] == [
        False,
        True,
        False,
        False,
        False,
        False,
        False,
        True,
        False,
        True,
    ]
    assert [[entry.message for entry in unit] for unit in units] == [
        [entry.message for entry in projected[:2]],
        [entry.message for entry in projected[2:8]],
        [entry.message for entry in projected[8:]],
    ]


def test_compaction_cut_does_not_split_updates_from_their_completed_round() -> None:
    inputs = _inputs_with_non_user_turn_updates()
    spec = pb.CompactionSpec(
        max_output_tokens=4096,
        max_input_tokens=100_000,
        context_inputs=inputs,
    )

    plan = compaction.plan_compaction(inputs, spec)

    assert plan is not None
    assert plan.covers_through_seq == 2
    assert plan.tail_message_count == 10
    assert plan.preserved_recent_message_count == 8
    assert plan.messages[0] == {"role": "user", "content": "first request"}
    assert plan.messages[-1] == {
        "role": "assistant",
        "content": [{"type": "text", "text": "working"}],
    }
    assert all("starts_conversation_turn" not in message for message in plan.messages)


def test_context_rejection_defers_newest_completed_rounds() -> None:
    inputs = pb.TurnContextInputs(context_generation=1)
    seq = 1
    for round_index in range(7):
        seq = _add_text_round(
            inputs,
            seq,
            f"constraint {round_index}:" + ("x" * 7_000),
        )
    spec = pb.CompactionSpec(
        max_output_tokens=4096,
        max_input_tokens=100_000,
        context_inputs=inputs,
    )

    initial = compaction.plan_compaction(inputs, spec)
    spec.additional_history_units_to_defer = 1
    first_retry = compaction.plan_compaction(inputs, spec)
    spec.additional_history_units_to_defer = 2
    second_retry = compaction.plan_compaction(inputs, spec)
    spec.additional_history_units_to_defer = 3
    exhausted = compaction.plan_compaction(inputs, spec)

    assert initial is not None
    assert first_retry is not None
    assert second_retry is not None
    assert exhausted is None
    assert [
        initial.covers_through_seq,
        first_retry.covers_through_seq,
        second_retry.covers_through_seq,
    ] == [6, 4, 2]
    assert initial.messages[-1]["content"] == [{"type": "text", "text": "completed 5"}]
    assert first_retry.messages[-1]["content"] == [{"type": "text", "text": "completed 3"}]
    assert second_retry.messages[-1]["content"] == [{"type": "text", "text": "completed 1"}]
    assert [
        initial.preserved_recent_message_count,
        first_retry.preserved_recent_message_count,
        second_retry.preserved_recent_message_count,
    ] == [8, 10, 12]
    assert initial.input_shrunk is False
    assert first_retry.input_shrunk is True
    assert second_retry.input_shrunk is True


def test_repeated_checkpoints_reconstruct_from_prior_summary_and_exact_raw_tail() -> None:
    first_inputs = pb.TurnContextInputs(context_generation=1)
    seq = 1
    for round_index in range(6):
        seq = _add_text_round(first_inputs, seq, f"turn {round_index + 1}")
    first_spec = pb.CompactionSpec(
        max_output_tokens=4096,
        max_input_tokens=100_000,
        context_inputs=first_inputs,
    )

    first = compaction.plan_compaction(first_inputs, first_spec)

    assert first is not None
    assert first.covers_through_seq == 2
    assert first.messages == [
        {"role": "user", "content": "turn 1"},
        {"role": "assistant", "content": [{"type": "text", "text": "completed 1"}]},
    ]
    assert first.preserved_recent_message_count == 10

    second_inputs = pb.TurnContextInputs(context_generation=1)
    second_inputs.latest_summary.CopyFrom(
        encode_json_object(
            {
                "summary": "checkpoint one",
                "covers_through_seq": first.covers_through_seq,
            }
        )
    )
    seq = 3
    for round_index in range(2, 7):
        seq = _add_text_round(second_inputs, seq, f"turn {round_index}")
    second_spec = pb.CompactionSpec(
        max_output_tokens=4096,
        max_input_tokens=100_000,
        context_inputs=second_inputs,
    )

    second = compaction.plan_compaction(second_inputs, second_spec)

    assert second is not None
    assert second.covers_through_seq == 4
    assert second.messages == [
        {"role": "user", "content": "Session compaction summary:\ncheckpoint one"},
        {"role": "user", "content": "turn 2"},
        {"role": "assistant", "content": [{"type": "text", "text": "completed 3"}]},
    ]
    assert second.preserved_recent_message_count == 8

    resumed_inputs = pb.TurnContextInputs(context_generation=1)
    resumed_inputs.latest_summary.CopyFrom(
        encode_json_object(
            {
                "summary": "checkpoint two",
                "covers_through_seq": second.covers_through_seq,
            }
        )
    )
    seq = 5
    for round_index in range(3, 7):
        seq = _add_text_round(resumed_inputs, seq, f"turn {round_index}")

    resumed = context.compile_minimal_context(resumed_inputs, model="claude-fable-5")

    assert resumed.messages == [
        {"role": "user", "content": "Session compaction summary:\ncheckpoint two"},
        {"role": "user", "content": "turn 3"},
        {"role": "assistant", "content": [{"type": "text", "text": "completed 5"}]},
        {"role": "user", "content": "turn 4"},
        {"role": "assistant", "content": [{"type": "text", "text": "completed 7"}]},
        {"role": "user", "content": "turn 5"},
        {"role": "assistant", "content": [{"type": "text", "text": "completed 9"}]},
        {"role": "user", "content": "turn 6"},
        {"role": "assistant", "content": [{"type": "text", "text": "completed 11"}]},
    ]


def test_compaction_input_reduction_fails_closed_without_a_safe_fit() -> None:
    messages = [
        {
            "role": "user",
            "content": [{"type": "image", "source": "x" * 10_000}],
        }
    ]

    assert compaction._bounded_compaction_messages(messages, 1_000) is None


async def test_run_compaction_returns_a_checkpoint_proposal(monkeypatch) -> None:
    class Backend:
        async def run_turn(self, request: providers.SessionTurnRequest):
            assert request.system == compaction.SUMMARY_PROMPT
            assert request.tools == []
            return providers.SessionTurnResponse(
                content=[providers.TextContentBlock(text="continuation handoff")],
                usage={
                    "input_tokens": 123,
                    "output_tokens": 45,
                    "cache_read_tokens": 7,
                    "cache_write_tokens": 3,
                    "reasoning_output_tokens": 2,
                },
            )

    monkeypatch.setattr(providers, "get_session_backend", lambda provider: Backend())
    result = await compaction.run_compaction(_spec())

    assert result.compacted is True
    assert result.summary_text == "continuation handoff"
    assert result.covers_through_seq == 12
    assert result.usage.input_tokens == 123
    assert result.usage.cache_read_tokens == 7
    assert result.usage.cache_write_tokens == 3
    assert result.usage.reasoning_output_tokens == 2
    assert "active_tools" not in result.DESCRIPTOR.fields_by_name


async def test_large_tool_search_replays_as_content_and_visibility_comes_from_assignment(
    monkeypatch,
) -> None:
    inputs = pb.TurnContextInputs(context_generation=1)
    record = next(
        record
        for record in provider_tool_catalog.tool_records()
        if record["name"] == "athena_run_control"
    )
    activation = {field: record[field] for field in ("tool_id", "name", "revision")}
    query = "pause a run " + ("x" * 16_000)
    content = json.dumps(
        {
            "query": query,
            "activated_tools": [{**activation, "description": record["description"], "score": 1.0}],
            "activation_scope": "agent",
            "activation_effect": "next_model_sample",
        }
    )
    assert len(content.encode()) > 12_000
    _payload(
        inputs.transcript_items.add(seq=1, role="user", kind="user_message"),
        {"content": "Find run control tools."},
    )
    _payload(
        inputs.transcript_items.add(
            seq=2, role="assistant", kind="tool_call", turn_id="search-turn"
        ),
        {"tool_use_id": "search-1", "name": "tool_search", "input": {"query": query, "limit": 1}},
    )
    _payload(
        inputs.transcript_items.add(seq=3, role="user", kind="tool_result", turn_id="search-turn"),
        {"tool_use_id": "search-1", "name": "tool_search", "content": content, "is_error": False},
    )
    seq = 4
    for round_index in range(6):
        seq = _add_text_round(inputs, seq, f"follow-up {round_index}:" + ("y" * 5_000))

    inputs.selected_tools.extend(sampled_tools(record["tool_id"]))
    expected_tools = provider_tool_catalog.provider_tools(inputs.selected_tools)
    assert context.compile_minimal_context(inputs, model=_TEST_MODEL).tools == expected_tools

    class Backend:
        async def run_turn(self, request: providers.SessionTurnRequest):
            assert request.tools == []
            assert any(
                block.get("content") == content
                for message in request.messages
                if isinstance(message["content"], list)
                for block in message["content"]
                if block.get("type") == "tool_result"
            )
            return providers.SessionTurnResponse(
                content=[providers.TextContentBlock(text="Run control tools discovered.")],
                usage={"input_tokens": 123, "output_tokens": 45},
            )

    monkeypatch.setattr(providers, "get_session_backend", lambda provider: Backend())
    spec = _spec()
    spec.context_inputs.CopyFrom(inputs)
    result = await compaction.run_compaction(spec)

    assert result.compacted is True
    assert result.covers_through_seq >= 3
    assert "active_tools" not in result.DESCRIPTOR.fields_by_name

    resumed_inputs = pb.TurnContextInputs(context_generation=2)
    resumed_inputs.latest_summary.CopyFrom(
        encode_json_object(
            {
                "summary": result.summary_text,
                "covers_through_seq": result.covers_through_seq,
                "active_tools": [activation],
            }
        )
    )
    resumed_inputs.transcript_items.extend(
        item for item in inputs.transcript_items if item.seq > result.covers_through_seq
    )
    assert all(item.kind != "tool_result" for item in resumed_inputs.transcript_items)
    assert context.compile_minimal_context(resumed_inputs, model=_TEST_MODEL).tools == []
    resumed_inputs.selected_tools.extend(inputs.selected_tools)
    assert (
        context.compile_minimal_context(resumed_inputs, model=_TEST_MODEL).tools == expected_tools
    )


async def test_run_compaction_returns_explicit_oversized_user_message_strategy(
    monkeypatch,
) -> None:
    class Backend:
        async def run_turn(self, request):  # pragma: no cover - must not run
            raise AssertionError("provider must not receive an unsafe compaction request")

    inputs = pb.TurnContextInputs(context_generation=1)
    item = inputs.transcript_items.add(seq=1, role="user", kind="user_message")
    _payload(item, {"content": "x" * 40_000})
    spec = pb.CompactionSpec(
        inference_target=pb.InferenceTarget(
            route_id="route-stub",
            adapter=pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
            endpoint_url="http://127.0.0.1/stub",
            model_key=_TEST_MODEL,
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
        ),
        max_output_tokens=4096,
        max_input_tokens=100_000,
        context_inputs=inputs,
    )
    monkeypatch.setattr(providers, "get_session_backend", lambda provider: Backend())

    result = await compaction.run_compaction(spec)

    assert result.compacted is False
    assert result.strategy == "oversized_user_message"
