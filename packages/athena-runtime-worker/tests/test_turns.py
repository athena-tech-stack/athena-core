"""Tests for the model-turn mapping and provider execution (mocked transport)."""

from __future__ import annotations

import json
from copy import deepcopy

import httpx
import pytest
from tool_selection import sampled_tools

from athena_runtime_worker import (
    context,
    providers,
    turns,
)
from athena_runtime_worker import (
    provider_tool_catalog as tools,
)
from athena_runtime_worker._pb import failure_pb, pb
from athena_runtime_worker.inference_targets import ResolvedInferenceTarget
from athena_runtime_worker.provider_errors import ProviderHttpError


def _sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


def _anthropic_stream() -> bytes:
    body = (
        _sse(
            "message_start",
            {"type": "message_start", "message": {"id": "msg_1", "usage": {"input_tokens": 11}}},
        )
        + _sse(
            "content_block_start",
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            },
        )
        + _sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": "Hello"},
            },
        )
        + _sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": " world"},
            },
        )
        + _sse("content_block_stop", {"type": "content_block_stop", "index": 0})
        + _sse(
            "message_delta",
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {"output_tokens": 5},
            },
        )
        + _sse("message_stop", {"type": "message_stop"})
    )
    return body.encode()


def _openai_stream() -> bytes:
    body = (
        _sse(
            "response.created",
            {"type": "response.created", "response": {"id": "resp_1", "status": "in_progress"}},
        )
        + _sse(
            "response.output_text.delta",
            {
                "type": "response.output_text.delta",
                "item_id": "msg_1",
                "output_index": 0,
                "content_index": 0,
                "delta": "Hello from OpenAI",
            },
        )
        + _sse(
            "response.output_item.done",
            {
                "type": "response.output_item.done",
                "output_index": 0,
                "item": {
                    "id": "msg_1",
                    "type": "message",
                    "content": [{"type": "output_text", "text": "Hello from OpenAI"}],
                },
            },
        )
        + _sse(
            "response.output_item.done",
            {
                "type": "response.output_item.done",
                "output_index": 1,
                "item": {
                    "type": "function_call",
                    "call_id": "call_1",
                    "name": "athena_run_control",
                    "arguments": '{"limit": 3}',
                },
            },
        )
        + _sse(
            "response.completed",
            {
                "type": "response.completed",
                "response": {
                    "id": "resp_1",
                    "status": "completed",
                    "usage": {"input_tokens": 17, "output_tokens": 8},
                },
            },
        )
    )
    return body.encode()


def test_openai_tool_result_uses_canonical_model_tool_format() -> None:
    result = providers._openai_tool_result(
        {
            "tool_use_id": "call_1",
            "content": "generated image",
            "model_tool_format": "custom_text",
        }
    )

    assert result == {
        "type": "custom_tool_call_output",
        "call_id": "call_1",
        "output": "generated image",
    }


def test_plain_string_tool_results_reach_providers_without_json_quotes() -> None:
    content = "Applied patch to files:\nupdate src/lib.rs"
    result = providers._openai_tool_result({"tool_use_id": "call_patch", "content": content})
    assert result["output"] == content

    anthropic = providers._anthropic_message_content(
        [
            {
                "type": "tool_result",
                "tool_use_id": "call_patch",
                "content": content,
                "is_error": False,
            }
        ]
    )
    assert anthropic[0]["content"] == content


def _mock_anthropic(
    monkeypatch: pytest.MonkeyPatch,
    *,
    stream: bytes,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
) -> list[dict]:
    captured: list[dict] = []
    real_async_client = httpx.AsyncClient

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content.decode()))
        return httpx.Response(
            status_code,
            content=stream,
            headers={"content-type": "text/event-stream", **(headers or {})},
        )

    transport = httpx.MockTransport(handler)

    def factory(**kwargs):
        kwargs.pop("transport", None)
        return real_async_client(transport=transport, **kwargs)

    monkeypatch.setattr(providers.httpx, "AsyncClient", factory)
    return captured


def _inference_target(
    *,
    adapter: int = pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
    model: str = "claude-fable-5",
    thinking: str | int | None = None,
) -> pb.InferenceTarget:
    if adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES:
        endpoint_url = "https://anthropic.example.test/v1/messages"
        auth_scheme = pb.INFERENCE_AUTH_SCHEME_HEADER
        auth_header_name = "x-api-key"
    elif adapter == pb.INFERENCE_ADAPTER_OPENAI_RESPONSES:
        endpoint_url = "https://openai.example.test/v1/responses"
        auth_scheme = pb.INFERENCE_AUTH_SCHEME_BEARER
        auth_header_name = ""
    else:
        endpoint_url = "https://compatible.example.test/v1/chat/completions"
        auth_scheme = pb.INFERENCE_AUTH_SCHEME_BEARER
        auth_header_name = ""
    target = pb.InferenceTarget(
        route_id="route-test",
        adapter=adapter,
        endpoint_url=endpoint_url,
        model_key=model,
        auth_scheme=auth_scheme,
        ephemeral_credential="sk-test",
        auth_header_name=auth_header_name,
    )
    if isinstance(thinking, str):
        target.thinking.effort = thinking
    elif thinking is not None:
        target.thinking.budget_tokens = thinking
    return target


def _model_turn_spec(
    *,
    adapter: int = pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
    model: str = "claude-fable-5",
    thinking: str | int | None = None,
    **overrides,
) -> pb.ModelTurnSpec:
    context_inputs = pb.TurnContextInputs(context_generation=1)
    spec = pb.ModelTurnSpec(
        inference_target=_inference_target(adapter=adapter, model=model, thinking=thinking),
        context_inputs=context_inputs,
        prompt_cache_key="athena:test:1",
    )
    for key, value in overrides.items():
        setattr(spec, key, value)
    return spec


def _compiled_context(**overrides) -> context.CompiledContext:
    values = {
        "system_prompt": "you are helpful",
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [],
    }
    values.update(overrides)
    return context.CompiledContext(**values)


async def _run_model_turn(
    spec: pb.ModelTurnSpec | None = None,
    on_text_delta=None,
    *,
    compiled: context.CompiledContext | None = None,
    provider_state: dict | None = None,
) -> pb.ModelTurnResult:
    spec = spec or _model_turn_spec()
    return await turns.run_model_turn(
        spec,
        ResolvedInferenceTarget.from_proto(spec.inference_target),
        compiled or _compiled_context(),
        provider_state,
        on_text_delta,
    )


async def test_real_model_turn_streams_deltas_and_builds_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests = _mock_anthropic(monkeypatch, stream=_anthropic_stream())
    deltas: list[tuple[str, str]] = []

    async def on_delta(stream_key: str, delta: str) -> None:
        deltas.append((stream_key, delta))

    result = await _run_model_turn(on_text_delta=on_delta)

    # Deltas streamed in order under the anthropic text stream key.
    assert deltas == [("anthropic:text:0", "Hello"), ("anthropic:text:0", " world")]

    # One assembled text content block.
    assert len(result.content_blocks) == 1
    assert result.content_blocks[0].WhichOneof("kind") == "text"
    assert result.content_blocks[0].text.text == "Hello world"

    # Usage maps into the typed accounting contract.
    assert result.usage.input_tokens == 11
    assert result.usage.output_tokens == 5
    assert result.usage.reasoning_output_tokens == 0

    # The compiled request drove a real provider payload.
    assert requests[0]["model"] == "claude-fable-5"
    assert requests[0]["system"] == [
        {"type": "text", "text": "you are helpful", "cache_control": {"type": "ephemeral"}}
    ]
    assert "cache_control" not in requests[0]
    assert requests[0]["stream"] is True


@pytest.mark.parametrize(
    "adapter",
    [
        pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
        pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
    ],
)
async def test_provider_stream_without_terminal_event_fails_retryably(
    monkeypatch: pytest.MonkeyPatch,
    adapter: int,
) -> None:
    if adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES:
        stream = _anthropic_stream().decode().rsplit("event: message_stop", 1)[0].encode()
        model = "claude-fable-5"
    else:
        stream = (
            _sse(
                "response.created",
                {
                    "type": "response.created",
                    "response": {"id": "resp_partial", "status": "in_progress"},
                },
            )
            + _sse(
                "response.output_item.done",
                {
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "id": "msg_partial",
                        "type": "message",
                        "content": [{"type": "output_text", "text": "partial"}],
                    },
                },
            )
        ).encode()
        model = "gpt-5.4"
    _mock_anthropic(monkeypatch, stream=stream)

    with pytest.raises(providers.IncompleteProviderStreamError):
        await _run_model_turn(_model_turn_spec(adapter=adapter, model=model))

    classified = turns.classify_provider_error(
        providers.IncompleteProviderStreamError("terminal marker missing")
    )
    assert classified.failure.code == "provider_incomplete_stream"
    assert classified.failure.retryable is True


@pytest.mark.parametrize(
    ("adapter", "model", "event_type"),
    [
        (
            pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
            "claude-fable-5",
            "message_delta",
        ),
        (
            pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
            "gpt-5.4",
            "response.completed",
        ),
    ],
)
async def test_malformed_terminal_frame_is_an_incomplete_retryable_stream(
    monkeypatch: pytest.MonkeyPatch,
    adapter: int,
    model: str,
    event_type: str,
) -> None:
    stream = f'event: {event_type}\ndata: {{"type":\n\n'.encode()
    _mock_anthropic(monkeypatch, stream=stream)

    with pytest.raises(providers.IncompleteProviderStreamError):
        await _run_model_turn(_model_turn_spec(adapter=adapter, model=model))

    classified = turns.classify_provider_error(
        providers.IncompleteProviderStreamError("malformed terminal frame")
    )
    assert classified.failure.code == "provider_incomplete_stream"
    assert classified.failure.retryable is True


@pytest.mark.parametrize(
    "adapter",
    [
        pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
        pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
    ],
)
async def test_malformed_content_events_fail_the_provider_contract(
    monkeypatch: pytest.MonkeyPatch,
    adapter: int,
) -> None:
    if adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES:
        stream = _sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "delta": {"type": "text_delta", "text": "orphaned"},
            },
        ).encode()
        model = "claude-fable-5"
    else:
        stream = _sse(
            "response.output_item.done",
            {
                "type": "response.output_item.done",
                "item": {"type": "message", "content": []},
            },
        ).encode()
        model = "gpt-5.4"
    _mock_anthropic(monkeypatch, stream=stream)

    with pytest.raises(providers.ProviderProtocolError):
        await _run_model_turn(_model_turn_spec(adapter=adapter, model=model))

    classified = turns.classify_provider_error(
        providers.ProviderProtocolError("malformed provider content event")
    )
    assert classified.failure.code == "provider_protocol"
    assert classified.failure.retryable is False


@pytest.mark.parametrize(
    ("stop_reason", "expected_truncation_reason"),
    [
        ("max_tokens", pb.TRUNCATION_REASON_OUTPUT_LIMIT),
        ("model_context_window_exceeded", pb.TRUNCATION_REASON_CONTEXT_LIMIT),
    ],
)
async def test_anthropic_token_limits_preserve_truncated_disposition(
    monkeypatch: pytest.MonkeyPatch,
    stop_reason: str,
    expected_truncation_reason: int,
) -> None:
    stream = (
        _sse(
            "message_start",
            {
                "type": "message_start",
                "message": {"id": "msg_limit", "usage": {"input_tokens": 12}},
            },
        )
        + _sse(
            "content_block_start",
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            },
        )
        + _sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": "unfinished"},
            },
        )
        + _sse(
            "message_delta",
            {
                "type": "message_delta",
                "delta": {"stop_reason": stop_reason},
                "usage": {"output_tokens": 4096},
            },
        )
        + _sse("message_stop", {"type": "message_stop"})
    ).encode()
    _mock_anthropic(monkeypatch, stream=stream)

    result = await _run_model_turn()

    assert result.disposition == pb.MODEL_TURN_DISPOSITION_TRUNCATED
    assert result.truncation_reason == expected_truncation_reason


def _tool_definition(definitions: list[dict], name: str) -> dict:
    return next(definition for definition in definitions if definition["name"] == name)


def test_anthropic_tool_projection_flattens_only_root_combinators() -> None:
    canonical = tools.provider_tools(sampled_tools())
    snapshot = deepcopy(canonical)

    projected = providers._anthropic_tool_definitions(canonical)

    assert len(projected) == len(canonical)
    assert [tool["name"] for tool in projected] == [tool["name"] for tool in canonical]
    assert canonical == snapshot
    for tool in projected:
        schema = tool["input_schema"]
        assert not any(keyword in schema for keyword in ("allOf", "anyOf", "oneOf"))

    canonical_questions = _tool_definition(canonical, "request_user_input")
    projected_questions = _tool_definition(projected, "request_user_input")
    assert "anyOf" in json.dumps(canonical_questions["input_schema"])
    assert projected_questions["input_schema"] == canonical_questions["input_schema"]


def test_anthropic_tool_projection_merges_all_of_branch_properties() -> None:
    projected = providers._anthropic_tool_definitions(
        [
            {
                "name": "combined_tool",
                "description": "test allOf flattening",
                "input_schema": {
                    "type": "object",
                    "properties": {"base": {"type": "string"}},
                    "allOf": [
                        {
                            "properties": {"first": {"type": "string"}},
                            "required": ["first"],
                        },
                        {
                            "properties": {"second": {"type": "integer"}},
                            "required": ["second"],
                        },
                    ],
                },
            }
        ]
    )[0]

    schema = projected["input_schema"]
    assert set(schema["properties"]) == {"base", "first", "second"}
    assert schema["required"] == ["first", "second"]
    assert projected["description"].startswith("Provide all of these field groups: first; second.")


async def test_anthropic_turn_projects_the_full_catalog_without_mutating_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    canonical = tools.provider_tools(sampled_tools())
    snapshot = deepcopy(canonical)
    requests = _mock_anthropic(monkeypatch, stream=_anthropic_stream())

    result = await _run_model_turn(compiled=_compiled_context(tools=canonical))

    assert result.content_blocks[0].text.text == "Hello world"
    assert canonical == snapshot
    outbound = requests[0]["tools"]
    assert [tool["name"] for tool in outbound] == [tool["name"] for tool in canonical]
    assert all(
        not any(keyword in tool["input_schema"] for keyword in ("allOf", "anyOf", "oneOf"))
        for tool in outbound
    )


@pytest.mark.parametrize(
    "adapter,stream",
    [
        (pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES, _anthropic_stream),
        (pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, _openai_stream),
    ],
)
async def test_route_without_thinking_sends_no_control(monkeypatch, adapter, stream):
    requests = _mock_anthropic(monkeypatch, stream=stream())
    await _run_model_turn(_model_turn_spec(adapter=adapter))
    assert {"thinking", "output_config", "reasoning"}.isdisjoint(requests[0])


async def test_anthropic_manual_thinking_fits_a_bounded_compaction_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests = _mock_anthropic(monkeypatch, stream=_anthropic_stream())

    await providers.AnthropicSessionBackend().run_turn(
        providers.SessionTurnRequest(
            target=ResolvedInferenceTarget.from_proto(
                _inference_target(model="custom-budget-model", thinking=8_192)
            ),
            system="summarize",
            messages=[{"role": "user", "content": "history"}],
            tools=[],
            max_output_tokens=16_384,
        )
    )

    request = requests[0]
    assert request["max_tokens"] == 16_384
    assert request["thinking"] == {
        "type": "enabled",
        "budget_tokens": 8_192,
        "display": "omitted",
    }
    assert request["thinking"]["budget_tokens"] < request["max_tokens"]
    assert "output_config" not in request


async def test_openai_turn_keeps_the_full_canonical_tool_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    canonical = tools.provider_tools(sampled_tools())
    snapshot = deepcopy(canonical)
    requests = _mock_anthropic(monkeypatch, stream=_openai_stream())

    await _run_model_turn(
        _model_turn_spec(adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model="gpt-5.1"),
        compiled=_compiled_context(tools=canonical),
    )

    assert canonical == snapshot
    outbound_questions = _tool_definition(requests[0]["tools"], "request_user_input")
    assert "anyOf" in json.dumps(outbound_questions["parameters"])


async def test_anthropic_projection_conflict_fails_before_http(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tool = {
        "name": "conflicting_tool",
        "description": "conflicting test tool",
        "input_schema": {
            "type": "object",
            "properties": {"selector": {"type": "string"}},
            "oneOf": [
                {
                    "properties": {"selector": {"type": "integer"}},
                    "required": ["selector"],
                }
            ],
        },
    }

    def unexpected_client(**_kwargs):
        raise AssertionError("projection failure must happen before HTTP")

    monkeypatch.setattr(providers.httpx, "AsyncClient", unexpected_client)
    with pytest.raises(
        providers.AnthropicToolSchemaProjectionError, match="redefines property"
    ) as exc:
        await providers.AnthropicSessionBackend().run_turn(
            providers.SessionTurnRequest(
                target=ResolvedInferenceTarget.from_proto(_inference_target()),
                system="you are helpful",
                messages=[],
                tools=[tool],
            )
        )

    error = turns.classify_provider_error(exc.value)
    assert error.failure.code == "worker_internal"
    assert error.failure.retryable is False


async def test_openai_responses_stream_and_tool_call_are_normalized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests = _mock_anthropic(monkeypatch, stream=_openai_stream())
    deltas: list[tuple[str, str]] = []

    async def on_delta(stream_key: str, delta: str) -> None:
        deltas.append((stream_key, delta))

    result = await _run_model_turn(
        _model_turn_spec(
            adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model="gpt-5.1", thinking="low"
        ),
        on_delta,
    )
    assert deltas == [("openai:msg_1:content:0", "Hello from OpenAI")]
    assert result.content_blocks[0].text.text == "Hello from OpenAI"
    tool_call = next(
        block.tool_call
        for block in result.content_blocks
        if block.WhichOneof("kind") == "tool_call"
    )
    assert tool_call.tool_use_id == "call_1"
    assert tool_call.input_json_utf8 == b'{"limit": 3}'
    assert json.loads(tool_call.input_json_utf8) == {"limit": 3}
    assert result.usage.input_tokens == 17
    assert not result.HasField("provider_state")
    assert requests[0]["instructions"] == "you are helpful"
    assert requests[0]["input"] == [{"role": "user", "content": "hi"}]
    assert requests[0]["store"] is False
    assert requests[0]["reasoning"] == {
        "effort": "low",
        "summary": "auto",
        "context": "all_turns",
    }
    assert requests[0]["include"] == ["reasoning.encrypted_content"]
    assert requests[0]["prompt_cache_key"] == "athena:test:1"


async def test_openai_encrypted_reasoning_is_captured_and_replayed_without_provider_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reasoning_item = {
        "id": "rs_1",
        "type": "reasoning",
        "encrypted_content": "opaque-ciphertext",
        "summary": [{"type": "summary_text", "text": "checked the repository"}],
    }
    stream = (
        _sse(
            "response.created",
            {"type": "response.created", "response": {"id": "resp_reasoning"}},
        )
        + _sse(
            "response.output_item.done",
            {
                "type": "response.output_item.done",
                "output_index": 0,
                "item": reasoning_item,
            },
        )
        + _sse(
            "response.completed",
            {
                "type": "response.completed",
                "response": {
                    "id": "resp_reasoning",
                    "status": "completed",
                    "usage": {
                        "input_tokens": 8,
                        "output_tokens": 4,
                        "output_tokens_details": {"reasoning_tokens": 4},
                    },
                },
            },
        )
    ).encode()
    requests = _mock_anthropic(monkeypatch, stream=stream)

    captured = await _run_model_turn(
        _model_turn_spec(adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model="gpt-5.4")
    )

    replay = next(
        block.provider_replay
        for block in captured.content_blocks
        if block.WhichOneof("kind") == "provider_replay"
    )
    assert replay.adapter == pb.INFERENCE_ADAPTER_OPENAI_RESPONSES
    assert json.loads(replay.provider_payload_json_utf8) == reasoning_item
    assert not captured.HasField("provider_state")

    await _run_model_turn(
        _model_turn_spec(adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model="gpt-5.4"),
        compiled=_compiled_context(
            messages=[
                {
                    "role": "assistant",
                    "content": [
                        {
                            "type": "provider_replay",
                            "adapter": "openai_responses",
                            "provider_payload": reasoning_item,
                        }
                    ],
                },
                {"role": "user", "content": "continue"},
            ]
        ),
    )

    assert requests[-1]["input"] == [reasoning_item, {"role": "user", "content": "continue"}]
    assert "previous_response_id" not in requests[-1]
    assert requests[-1]["store"] is False


async def test_anthropic_signed_thinking_is_captured_and_replayed_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    thinking_block = {
        "type": "thinking",
        "thinking": "private working state",
        "signature": "opaque-signature",
    }
    stream = (
        _sse(
            "message_start",
            {"type": "message_start", "message": {"id": "msg_1", "usage": {"input_tokens": 7}}},
        )
        + _sse(
            "content_block_start",
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "thinking", "thinking": "", "signature": ""},
            },
        )
        + _sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "thinking_delta", "thinking": "private working state"},
            },
        )
        + _sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "signature_delta", "signature": "opaque-signature"},
            },
        )
        + _sse("content_block_stop", {"type": "content_block_stop", "index": 0})
        + _sse(
            "message_delta",
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {
                    "output_tokens": 4,
                    "output_tokens_details": {"thinking_tokens": 4},
                },
            },
        )
        + _sse("message_stop", {"type": "message_stop"})
    ).encode()
    requests = _mock_anthropic(monkeypatch, stream=stream)

    captured = await _run_model_turn(
        _model_turn_spec(
            adapter=pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
            model="claude-sonnet-4-6",
            thinking="medium",
        )
    )

    replay = next(
        block.provider_replay
        for block in captured.content_blocks
        if block.WhichOneof("kind") == "provider_replay"
    )
    assert replay.adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES
    assert json.loads(replay.provider_payload_json_utf8) == thinking_block
    assert not captured.HasField("provider_state")

    await _run_model_turn(
        _model_turn_spec(
            adapter=pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
            model="claude-sonnet-4-6",
            thinking="medium",
        ),
        compiled=_compiled_context(
            messages=[
                {
                    "role": "assistant",
                    "content": [
                        {
                            "type": "provider_replay",
                            "adapter": "anthropic_messages",
                            "provider_payload": thinking_block,
                        }
                    ],
                },
                {"role": "user", "content": "continue"},
            ]
        ),
    )

    assert requests[-1]["messages"] == [
        {"role": "assistant", "content": [thinking_block]},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "continue", "cache_control": {"type": "ephemeral"}}
            ],
        },
    ]
    assert requests[-1]["thinking"] == {"type": "adaptive", "display": "omitted"}
    assert requests[-1]["output_config"] == {"effort": "medium"}


@pytest.mark.parametrize(
    "adapter",
    [
        pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
        pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
        pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
    ],
)
async def test_context_history_stays_ordered_across_tool_continuation(monkeypatch, adapter) -> None:
    from athena_runtime_worker.json_objects import encode_json_object

    if adapter == pb.INFERENCE_ADAPTER_OPENAI_RESPONSES:
        stream = _openai_stream()
    elif adapter == pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS:
        stream = (
            b'data: {"choices":[{"index":0,"delta":{"content":"OK"},"finish_reason":"stop"}]}'
            b'\n\ndata: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1}}'
            b"\n\ndata: [DONE]\n\n"
        )
    else:
        stream = _anthropic_stream()
    requests = _mock_anthropic(monkeypatch, stream=stream)
    spec = _model_turn_spec(adapter=adapter)
    inputs = spec.context_inputs
    inputs.selected_tools.extend(sampled_tools())

    def append(role, kind, payload):
        if kind == "session_context":
            item = inputs.transcript_items.add(
                seq=len(inputs.transcript_items) + 1,
                role=role,
                kind=kind,
            )
            if "initial" in payload:
                item.session_context_change.initial.CopyFrom(encode_json_object(payload["initial"]))
            else:
                item.session_context_change.updated.CopyFrom(encode_json_object(payload["updated"]))
                item.session_context_change.removed.extend(payload.get("removed", []))
            return
        inputs.transcript_items.add(
            seq=len(inputs.transcript_items) + 1,
            role=role,
            kind=kind,
            payload=encode_json_object(payload),
        )

    async def sample():
        compiled = context.compile_minimal_context(inputs, model=spec.inference_target.model_key)
        await _run_model_turn(spec, compiled=compiled)
        key = "input" if adapter == pb.INFERENCE_ADAPTER_OPENAI_RESPONSES else "messages"
        return json.dumps([item for item in requests[-1][key] if item.get("role") != "system"])

    append("user", "user_message", {"content": "inspect this run"})
    initial = {
        "runs": [{"run_id": "recent-Z", "status": "running"}, {"run_id": "older-A"}],
        "attachments": [{"attachment_id": "first-Z"}, {"attachment_id": "second-A"}],
        "process/P": {"state": "running"},
    }
    append("user", "session_context", {"initial": initial})
    first = await sample()
    assert first.index("inspect this run") < first.index("<session_context>")
    assert first.index("first-Z") < first.index("second-A")
    assert first.index("recent-Z") < first.index("older-A")
    assert await sample() == first
    append(
        "assistant",
        "tool_call",
        {"name": "athena_run_control", "tool_use_id": "call_A", "input": {}},
    )
    append(
        "user",
        "tool_result",
        {"name": "athena_run_control", "tool_use_id": "call_A", "content": "tool result marker"},
    )
    append(
        "user",
        "session_context",
        {
            "updated": {"runs": [{"run_id": "recent-Z", "status": "succeeded"}]},
            "removed": ["process/P"],
        },
    )
    second = await sample()
    markers = [
        "inspect this run",
        "<session_context>",
        "call_A",
        "tool result marker",
        "<session_context_update>",
        "succeeded",
        "Removed: process/P",
    ]
    offsets = [second.index(marker) for marker in markers]
    assert offsets == sorted(offsets)
    assert second.count("<session_context>") == second.count("<session_context_update>") == 1


async def test_first_openai_request_after_compaction_replays_summary_without_old_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests = _mock_anthropic(monkeypatch, stream=_openai_stream())
    summary = "Session compaction summary:\nContinue from the installed checkpoint."
    compiled = _compiled_context(
        messages=[
            {"role": "user", "content": summary},
            {"role": "user", "content": "new causal input"},
        ],
    )

    result = await _run_model_turn(
        _model_turn_spec(adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model="gpt-5.1"),
        compiled=compiled,
        provider_state=None,
    )

    assert "previous_response_id" not in requests[0]
    assert requests[0]["input"] == [
        {"role": "user", "content": summary},
        {"role": "user", "content": "new causal input"},
    ]
    assert sum(item.get("content") == summary for item in requests[0]["input"]) == 1
    assert not result.HasField("provider_state")


async def test_openai_terminal_event_requires_response_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = _sse(
        "response.completed",
        {
            "type": "response.completed",
            "response": {
                "status": "completed",
                "usage": {"input_tokens": 1, "output_tokens": 1},
            },
        },
    ).encode()
    _mock_anthropic(monkeypatch, stream=stream)

    with pytest.raises(providers.ProviderProtocolError, match="response id"):
        await _run_model_turn(
            _model_turn_spec(adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model="gpt-5.1")
        )


async def test_openai_usage_normalizes_cache_reads_writes_and_reasoning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = _sse(
        "response.completed",
        {
            "type": "response.completed",
            "response": {
                "id": "resp_nested",
                "status": "completed",
                "usage": {
                    "input_tokens": 10,
                    "output_tokens": 7,
                    "input_tokens_details": {
                        "cached_tokens": 4,
                        "cache_write_tokens": 2,
                    },
                    "output_tokens_details": {"reasoning_tokens": 3},
                },
            },
        },
    ).encode()
    _mock_anthropic(monkeypatch, stream=stream)

    result = await _run_model_turn(
        _model_turn_spec(adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model="gpt-5.6")
    )

    assert result.usage.input_tokens == 4
    assert result.usage.cache_read_tokens == 4
    assert result.usage.cache_write_tokens == 2
    assert result.usage.output_tokens == 7
    assert result.usage.reasoning_output_tokens == 3


async def test_anthropic_nested_thinking_usage_is_normalized_without_double_counting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = (
        _sse(
            "message_start",
            {
                "type": "message_start",
                "message": {
                    "id": "msg_thinking",
                    "usage": {
                        "input_tokens": 6,
                        "cache_read_input_tokens": 4,
                    },
                },
            },
        )
        + _sse(
            "message_delta",
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {
                    "output_tokens": 7,
                    "output_tokens_details": {"thinking_tokens": 3},
                },
            },
        )
        + _sse("message_stop", {"type": "message_stop"})
    ).encode()
    _mock_anthropic(monkeypatch, stream=stream)

    result = await _run_model_turn()

    assert result.usage.input_tokens == 6
    assert result.usage.cache_read_tokens == 4
    assert result.usage.output_tokens == 7
    assert result.usage.reasoning_output_tokens == 3


def test_anthropic_does_not_treat_the_canonical_reasoning_name_as_a_wire_alias() -> None:
    usage = providers._normalize_anthropic_usage(
        {
            "input_tokens": 1,
            "output_tokens": 2,
            "reasoning_output_tokens": 1,
        }
    )

    assert usage["output_tokens"] == 2
    assert usage["reasoning_output_tokens"] == 0


def test_anthropic_non_object_output_token_details_fail_closed() -> None:
    with pytest.raises(providers.ProviderProtocolError, match="output token details"):
        providers._normalize_anthropic_usage(
            {
                "input_tokens": 1,
                "output_tokens": 2,
                "output_tokens_details": "invalid",
            }
        )


@pytest.mark.parametrize("thinking_tokens", [-1, True, 1.5])
def test_anthropic_invalid_thinking_token_count_fails_closed(thinking_tokens) -> None:
    with pytest.raises(providers.ProviderProtocolError, match="thinking_tokens"):
        providers._normalize_anthropic_usage(
            {
                "input_tokens": 1,
                "output_tokens": 2,
                "output_tokens_details": {"thinking_tokens": thinking_tokens},
            }
        )


def test_anthropic_thinking_tokens_cannot_exceed_total_output() -> None:
    with pytest.raises(providers.ProviderProtocolError, match="exceed"):
        providers._normalize_anthropic_usage(
            {
                "input_tokens": 1,
                "output_tokens": 2,
                "output_tokens_details": {"thinking_tokens": 3},
            }
        )


@pytest.mark.parametrize(
    "adapter",
    [
        pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
        pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
    ],
)
async def test_terminal_provider_usage_is_required_and_never_defaulted(
    monkeypatch: pytest.MonkeyPatch,
    adapter: int,
) -> None:
    if adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES:
        stream = (
            _sse(
                "message_start",
                {
                    "type": "message_start",
                    "message": {"id": "msg_missing_usage", "usage": {"input_tokens": 1}},
                },
            )
            + _sse(
                "message_delta",
                {"type": "message_delta", "delta": {"stop_reason": "end_turn"}},
            )
            + _sse("message_stop", {"type": "message_stop"})
        ).encode()
        model = "claude-fable-5"
    else:
        stream = _sse(
            "response.completed",
            {
                "type": "response.completed",
                "response": {
                    "id": "resp_missing_usage",
                    "status": "completed",
                    "usage": {"input_tokens": 1},
                },
            },
        ).encode()
        model = "gpt-5.4"
    _mock_anthropic(monkeypatch, stream=stream)

    with pytest.raises(providers.ProviderProtocolError, match="output_tokens"):
        await _run_model_turn(_model_turn_spec(adapter=adapter, model=model))


async def test_openai_inconsistent_cache_usage_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = _sse(
        "response.completed",
        {
            "type": "response.completed",
            "response": {
                "id": "resp_bad_cache",
                "status": "completed",
                "usage": {
                    "input_tokens": 2,
                    "output_tokens": 1,
                    "input_tokens_details": {"cached_tokens": 3},
                },
            },
        },
    ).encode()
    _mock_anthropic(monkeypatch, stream=stream)

    with pytest.raises(providers.ProviderProtocolError, match="exceed"):
        await _run_model_turn(
            _model_turn_spec(adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model="gpt-5.4")
        )


def test_build_session_turn_request_uses_the_local_compiled_context() -> None:
    spec = _model_turn_spec()
    target = ResolvedInferenceTarget.from_proto(spec.inference_target)
    request = turns.build_session_turn_request(
        spec,
        target,
        _compiled_context(),
        None,
        None,
    )
    assert request.target == target
    assert request.target.model_key == "claude-fable-5"
    assert request.system == "you are helpful"
    assert request.messages == [{"role": "user", "content": "hi"}]
    assert request.parallel_tool_calls is True


def test_provider_http_timeout_has_no_read_deadline() -> None:
    timeout = providers._session_http_timeout()

    assert timeout.connect == 10.0
    assert timeout.write == 30.0
    assert timeout.pool == 10.0
    assert timeout.read is None


def _tool_use(
    id_: str,
    name: str,
    input_: dict,
    **extra,
) -> providers.ToolCallContentBlock:
    raw_input = extra.pop("input_json_utf8", None)
    return providers.ToolCallContentBlock(
        tool_use_id=id_,
        tool_name=name,
        input_json_utf8=(
            raw_input
            if isinstance(raw_input, bytes)
            else json.dumps(input_, separators=(",", ":")).encode("utf-8")
        ),
        model_tool_format=str(extra.pop("model_tool_format", "")),
    )


def test_tool_calls_are_preserved_for_server_side_classification() -> None:
    response = providers.SessionTurnResponse(
        content=[
            providers.TextContentBlock(text="on it"),
            _tool_use("tu_1", "athena_run_control", {"scope": "session"}),
        ],
        usage={"input_tokens": 0, "output_tokens": 0},
    )
    result = turns.session_turn_response_to_proto(response)
    assert result.content_blocks[0].text.text == "on it"
    tool_call = result.content_blocks[1].tool_call
    assert tool_call.tool_use_id == "tu_1"
    assert tool_call.tool_name == "athena_run_control"
    assert json.loads(tool_call.input_json_utf8) == {"scope": "session"}


def test_tool_calls_preserve_the_model_tool_format() -> None:
    response = providers.SessionTurnResponse(
        content=[
            _tool_use(
                "tu_custom",
                "athena_run_control",
                {"scope": "session"},
                model_tool_format="custom_text",
            )
        ],
        usage={"input_tokens": 0, "output_tokens": 0},
    )

    result = turns.session_turn_response_to_proto(response)

    assert result.content_blocks[0].tool_call.model_tool_format == "custom_text"


def test_tool_call_order_is_preserved_among_content_blocks() -> None:
    response = providers.SessionTurnResponse(
        content=[
            _tool_use("tu_1", "athena_run_control", {}),
            providers.TextContentBlock(text="and also"),
            _tool_use("tu_2", "athena_compute", {}),
        ],
        usage={"input_tokens": 0, "output_tokens": 0},
    )
    result = turns.session_turn_response_to_proto(response)
    assert [block.WhichOneof("kind") for block in result.content_blocks] == [
        "tool_call",
        "text",
        "tool_call",
    ]
    assert [
        block.tool_call.tool_name
        for block in result.content_blocks
        if block.WhichOneof("kind") == "tool_call"
    ] == [
        "athena_run_control",
        "athena_compute",
    ]


def test_unknown_tool_is_forwarded_without_worker_policy() -> None:
    response = providers.SessionTurnResponse(
        content=[_tool_use("tu_x", "totally_made_up", {"a": 1})],
        usage={"input_tokens": 0, "output_tokens": 0},
    )
    result = turns.session_turn_response_to_proto(response)
    tool_call = result.content_blocks[0].tool_call
    assert tool_call.tool_use_id == "tu_x"
    assert tool_call.tool_name == "totally_made_up"
    assert json.loads(tool_call.input_json_utf8) == {"a": 1}


def test_malformed_tool_input_is_forwarded_raw_for_rust_validation() -> None:
    response = providers.SessionTurnResponse(
        content=[
            _tool_use(
                "tu_1",
                "athena_run_control",
                {},
                input_json_utf8=b"{bad json}",
            )
        ],
        usage={"input_tokens": 0, "output_tokens": 0},
    )
    result = turns.session_turn_response_to_proto(response)
    assert result.content_blocks[0].tool_call.input_json_utf8 == b"{bad json}"


def test_unsupported_adapter_raises() -> None:
    target = ResolvedInferenceTarget(
        route_id="route-unknown",
        adapter=99,
        endpoint_url="https://example.test/inference",
        model_key="unknown-model",
        auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
        ephemeral_credential="",
    )
    with pytest.raises(providers.InferenceAdapterNotSupportedError):
        providers.get_session_backend(target)


def test_chat_completions_dispatches_from_the_typed_adapter() -> None:
    from athena_runtime_worker.openai_chat_completions import OpenAIChatCompletionsTransport

    target = ResolvedInferenceTarget(
        route_id="route-agent",
        adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
        endpoint_url="https://gateway.example.test/custom/infer",
        model_key="served-model",
        auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
        ephemeral_credential="",
    )

    assert isinstance(providers.get_session_backend(target), OpenAIChatCompletionsTransport)


def test_backend_dispatch_ignores_the_model_key() -> None:
    target = ResolvedInferenceTarget(
        route_id="route-anthropic",
        adapter=pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
        endpoint_url="https://example.test/inference",
        model_key="__stub__",
        auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
        ephemeral_credential="",
    )

    assert isinstance(providers.get_session_backend(target), providers.AnthropicSessionBackend)


@pytest.mark.parametrize(
    ("status", "error_type", "expected_code", "retryable"),
    [
        (401, "authentication_error", "provider_auth", False),
        (403, "permission_error", "provider_auth", False),
        (429, "rate_limit_error", "provider_error", True),
        (503, "overloaded_error", "provider_error", True),
    ],
)
async def test_provider_http_error_metadata_survives_adapter_and_proto(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    error_type: str,
    expected_code: str,
    retryable: bool,
) -> None:
    secret = f"sk-provider-secret-{status}"
    _mock_anthropic(
        monkeypatch,
        status_code=status,
        stream=json.dumps(
            {
                "error": {
                    "type": error_type,
                    "code": f"provider_code_{status}",
                    "message": f"provider rejected {secret}",
                }
            }
        ).encode(),
        headers={
            "content-type": "application/json",
            "request-id": f"request-{status}",
        },
    )

    with pytest.raises(ProviderHttpError) as exc_info:
        await _run_model_turn()

    error = turns.classify_provider_error(exc_info.value)
    assert error.failure.code == expected_code
    assert error.failure.retryable is retryable
    assert error.provider_status == status
    assert error.provider == "anthropic"
    assert error.provider_request_id == f"request-{status}"
    assert error.provider_error_type == error_type
    assert error.provider_error_code == f"provider_code_{status}"
    assert "[REDACTED]" in error.failure.message
    assert secret not in error.failure.message


async def test_provider_http_error_rejects_malformed_body_as_diagnostic_detail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    malformed_body = b'{"error": Bearer sk-do-not-log-this-provider-key'
    _mock_anthropic(
        monkeypatch,
        status_code=502,
        stream=malformed_body,
        headers={
            "content-type": "application/json",
            "x-request-id": "request-malformed",
        },
    )

    with pytest.raises(ProviderHttpError) as exc_info:
        await _run_model_turn(_model_turn_spec(adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES))

    error = turns.classify_provider_error(exc_info.value)
    assert error.provider_status == 502
    assert error.failure.retryable is True
    assert error.provider == "openai"
    assert error.provider_request_id == "request-malformed"
    assert "Provider request failed with HTTP 502" in error.failure.message
    assert "do-not-log" not in error.failure.message
    assert error.provider_error_type == ""
    assert error.provider_error_code == ""


@pytest.mark.parametrize(
    (
        "adapter",
        "diagnostic_provider",
        "event_type",
        "payload",
        "expected_type",
        "expected_code",
        "expected_status",
    ),
    [
        (
            pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
            "anthropic",
            "error",
            {
                "type": "error",
                "request_id": "anthropic-stream-request",
                "error": {
                    "type": "overloaded_error",
                    "message": "provider overloaded",
                },
            },
            "overloaded_error",
            "",
            0,
        ),
        (
            pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
            "openai",
            "response.failed",
            {
                "type": "response.failed",
                "response": {
                    "error": {
                        "type": "server_error",
                        "code": "rate_limit_exceeded",
                        "message": "provider rate limited",
                        "request_id": "openai-stream-request",
                        "status_code": 429,
                    }
                },
            },
            "server_error",
            "rate_limit_exceeded",
            429,
        ),
    ],
)
async def test_streaming_provider_errors_use_the_typed_error_contract(
    monkeypatch: pytest.MonkeyPatch,
    adapter: int,
    diagnostic_provider: str,
    event_type: str,
    payload: dict,
    expected_type: str,
    expected_code: str,
    expected_status: int,
) -> None:
    _mock_anthropic(
        monkeypatch,
        stream=_sse(event_type, payload).encode(),
        headers={"x-request-id": "response-header-request"},
    )

    with pytest.raises(ProviderHttpError) as exc_info:
        await _run_model_turn(_model_turn_spec(adapter=adapter))

    error = turns.classify_provider_error(exc_info.value)
    assert error.failure.code == "provider_error"
    assert error.failure.retryable is True
    assert error.provider_status == expected_status
    assert error.provider == diagnostic_provider
    assert error.provider_error_type == expected_type
    assert error.provider_error_code == expected_code
    assert error.provider_request_id.endswith("stream-request")


def test_provider_error_metadata_is_bounded_and_redacted() -> None:
    error = ProviderHttpError(
        provider="openai",
        detail="Bearer provider-secret " + ("x" * 3_000),
        request_id="Bearer request-secret " + ("x" * 500),
        error_type="server_error",
    )

    assert "provider-secret" not in error.detail
    assert "[REDACTED]" in error.detail
    assert len(error.detail) == 2_048
    assert error.request_id is not None
    assert "request-secret" not in error.request_id
    assert "[REDACTED]" in error.request_id
    assert len(error.request_id) == 256


def test_classify_provider_error_maps_error_codes() -> None:
    timeout = turns.classify_provider_error(httpx.ConnectTimeout("slow"))
    assert timeout.failure.code == "provider_timeout"
    assert timeout.failure.retryable is True

    transport = turns.classify_provider_error(
        httpx.ConnectError("[SSL: SSLV3_ALERT_BAD_RECORD_MAC] ssl/tls alert bad record mac")
    )
    assert transport.failure.code == "provider_error"
    assert transport.failure.retryable is True

    request = httpx.Request("POST", "https://api.anthropic.com/v1/messages")
    unauthorized = turns.classify_provider_error(
        httpx.HTTPStatusError("401", request=request, response=httpx.Response(401, request=request))
    )
    assert unauthorized.failure.code == "provider_auth"
    assert unauthorized.provider_status == 401

    server_error = turns.classify_provider_error(
        httpx.HTTPStatusError("500", request=request, response=httpx.Response(500, request=request))
    )
    assert server_error.failure.code == "provider_error"
    assert server_error.failure.retryable is True

    not_supported = turns.classify_provider_error(
        providers.InferenceAdapterNotSupportedError("nope")
    )
    assert not_supported.failure.code == "worker_internal"
    assert not_supported.failure.retryable is False

    projection = turns.classify_provider_error(
        providers.AnthropicToolSchemaProjectionError("invalid tool schema")
    )
    assert projection.failure.code == "worker_internal"
    assert projection.failure.retryable is False

    generic = turns.classify_provider_error(RuntimeError("overloaded_error"))
    assert generic.failure.code == "provider_error"
    assert generic.failure.message == "overloaded_error"

    # A failed model turn has not dispatched its tool actions, even when the
    # provider stream or connection was interrupted.
    for classified in [
        timeout,
        transport,
        unauthorized,
        server_error,
        not_supported,
        projection,
        generic,
    ]:
        assert classified.failure.certainty == failure_pb.FAILURE_CERTAINTY_KNOWN


def test_classified_worker_diagnostics_are_bounded_and_redacted() -> None:
    classified = turns.classify_provider_error(
        RuntimeError(
            "Bearer worker-secret api_key=provider-secret token=session-secret " + ("x" * 3_000)
        )
    )

    assert len(classified.failure.message) == 2_048
    assert "worker-secret" not in classified.failure.message
    assert "provider-secret" not in classified.failure.message
    assert "session-secret" not in classified.failure.message
    assert "[REDACTED]" in classified.failure.message
