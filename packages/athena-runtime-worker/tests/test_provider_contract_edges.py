"""Behavioral coverage for provider protocol edges and replay projections."""

from __future__ import annotations

import json
from copy import deepcopy

import httpx
import pytest

from athena_runtime_worker import providers
from athena_runtime_worker._pb import pb
from athena_runtime_worker.inference_targets import (
    ADAPTER_STORAGE_NAMES,
    ResolvedInferenceTarget,
)


def _sse(event: str, payload: object) -> str:
    return f"event: {event}\ndata: {json.dumps(payload)}\n\n"


def _target(adapter: int, *, model: str = "model-test") -> ResolvedInferenceTarget:
    return ResolvedInferenceTarget(
        route_id="route-test",
        adapter=adapter,
        endpoint_url="https://provider.example.test/v1/turns",
        model_key=model,
        auth_scheme=pb.INFERENCE_AUTH_SCHEME_BEARER,
        ephemeral_credential="secret-token",
    )


def _mock_client(monkeypatch: pytest.MonkeyPatch, body: bytes) -> list[dict]:
    captured: list[dict] = []
    real_client = httpx.AsyncClient

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content))
        return httpx.Response(200, content=body, headers={"content-type": "text/event-stream"})

    transport = httpx.MockTransport(handler)

    def factory(**kwargs):
        kwargs.pop("transport", None)
        return real_client(transport=transport, **kwargs)

    monkeypatch.setattr(providers.httpx, "AsyncClient", factory)
    return captured


@pytest.mark.parametrize(
    ("stop_reason", "expected"),
    [
        ("pause_turn", ("continue", "none")),
        ("model_context_window_exceeded", ("truncated", "context_limit")),
        ("refusal", ("complete", "none")),
    ],
)
def test_anthropic_terminal_reasons_have_explicit_dispositions(
    stop_reason: str,
    expected: tuple[str, str],
) -> None:
    assert providers._anthropic_terminal_disposition(stop_reason) == expected


@pytest.mark.parametrize(
    "usage",
    [
        None,
        {"input_tokens": 1},
        {"input_tokens": True, "output_tokens": 1},
        {"input_tokens": 1, "output_tokens": -1},
    ],
)
def test_canonical_usage_rejects_missing_or_invalid_provider_counts(usage: object) -> None:
    with pytest.raises(providers.ProviderProtocolError):
        providers.canonical_token_usage(usage)


@pytest.mark.parametrize(
    "usage",
    [
        {"input_tokens": 2, "output_tokens": 1, "input_tokens_details": []},
        {"input_tokens": 2, "output_tokens": 1, "output_tokens_details": []},
        {
            "input_tokens": 2,
            "output_tokens": 1,
            "input_tokens_details": {"cached_tokens": 3},
        },
        {
            "input_tokens": 2,
            "output_tokens": 1,
            "output_tokens_details": {"reasoning_tokens": 2},
        },
    ],
)
def test_openai_usage_rejects_inconsistent_terminal_accounting(usage: dict) -> None:
    with pytest.raises(providers.ProviderProtocolError):
        providers._normalize_openai_usage(usage)


async def test_anthropic_stream_preserves_partial_tool_input_and_redacted_reasoning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    body = (
        _sse(
            "message_start",
            {"type": "message_start", "message": {"usage": {"input_tokens": 4}}},
        )
        + _sse(
            "content_block_start",
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {
                    "type": "tool_use",
                    "id": "tool-1",
                    "name": "lookup",
                    "input": {"ignored": True},
                },
            },
        )
        + _sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": '{"city":'},
            },
        )
        + _sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": '"Paris"}'},
            },
        )
        + _sse(
            "content_block_start",
            {
                "type": "content_block_start",
                "index": 1,
                "content_block": {"type": "redacted_thinking", "data": "opaque"},
            },
        )
        + _sse(
            "message_delta",
            {
                "type": "message_delta",
                "delta": {"stop_reason": "pause_turn"},
                "usage": {"output_tokens": 2},
            },
        )
        + _sse("message_stop", {"type": "message_stop"})
    ).encode()
    captured = _mock_client(monkeypatch, body)

    response = await providers.AnthropicSessionBackend().run_turn(
        providers.SessionTurnRequest(
            target=_target(pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES),
            system="system",
            messages=[{"role": "user", "content": "context"}],
            tools=[{"name": "lookup", "input_schema": {"type": "object"}}],
            parallel_tool_calls=False,
        )
    )

    assert response.disposition == "continue"
    assert response.active_context_tokens == 4
    assert response.content[0] == providers.ToolCallContentBlock(
        tool_use_id="tool-1",
        tool_name="lookup",
        input_json_utf8=b'{"city":"Paris"}',
    )
    assert isinstance(response.content[1], providers.ProviderReplayContentBlock)
    assert json.loads(response.content[1].provider_payload_json_utf8) == {
        "type": "redacted_thinking",
        "data": "opaque",
    }
    assert captured[0]["tool_choice"] == {
        "type": "auto",
        "disable_parallel_tool_use": True,
    }


async def test_openai_incomplete_response_is_a_terminal_truncated_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    body = (
        _sse(
            "response.created",
            {"type": "response.created", "response": {"id": "resp-1"}},
        )
        + _sse(
            "response.output_item.done",
            {
                "type": "response.output_item.done",
                "output_index": "0",
                "item": {
                    "type": "custom_tool_call",
                    "call_id": "call-1",
                    "name": "patch",
                    "input": "*** Begin Patch",
                },
            },
        )
        + _sse(
            "response.incomplete",
            {
                "type": "response.incomplete",
                "response": {
                    "id": "resp-1",
                    "usage": {"input_tokens": 5, "output_tokens": 3},
                    "incomplete_details": {"reason": "max_output_tokens"},
                },
            },
        )
    ).encode()
    captured = _mock_client(monkeypatch, body)

    response = await providers.OpenAISessionBackend().run_turn(
        providers.SessionTurnRequest(
            target=_target(pb.INFERENCE_ADAPTER_OPENAI_RESPONSES),
            system="system",
            messages=[{"role": "user", "content": "fresh context"}],
            tools=[
                {
                    "type": "custom",
                    "name": "patch",
                    "format": {"type": "text"},
                    "_athena_input_format": "custom_text",
                    "_athena_custom_text_input_field": "patch",
                }
            ],
            max_output_tokens=12,
        )
    )

    assert response.disposition == "truncated"
    assert response.truncation_reason == "output_limit"
    assert response.content == [
        providers.ToolCallContentBlock(
            tool_use_id="call-1",
            tool_name="patch",
            input_json_utf8=b'{"patch":"*** Begin Patch"}',
            model_tool_format="custom_text",
        )
    ]
    assert captured[0]["max_output_tokens"] == 12
    assert captured[0]["input"] == [{"role": "user", "content": "fresh context"}]


@pytest.mark.parametrize(
    ("model", "explicit_caching"),
    [
        ("gpt-5.6-sol", True),
        ("gpt-5.6-terra", True),
        ("gpt-6.2-astra", True),
        ("gpt-6.2-sol", True),
        ("gpt-6-luna", True),
        ("gpt-5.5", False),
    ],
)
async def test_openai_explicit_cache_wire_cutover_is_model_scoped(
    monkeypatch: pytest.MonkeyPatch,
    model: str,
    explicit_caching: bool,
) -> None:
    body = _sse(
        "response.completed",
        {
            "type": "response.completed",
            "response": {
                "id": "resp-cache",
                "status": "completed",
                "usage": {"input_tokens": 5, "output_tokens": 1},
            },
        },
    ).encode()
    captured = _mock_client(monkeypatch, body)

    await providers.OpenAISessionBackend().run_turn(
        providers.SessionTurnRequest(
            target=_target(pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, model=model),
            system="system",
            messages=[{"role": "user", "content": "durable history"}],
            tools=[],
        )
    )

    payload = captured[0]
    assert len(payload["input"]) == 1
    if explicit_caching:
        assert payload["prompt_cache_options"] == {"mode": "explicit"}
        assert payload["input"][0] == {
            "role": "user",
            "content": [
                {
                    "type": "input_text",
                    "text": "durable history",
                    "prompt_cache_breakpoint": {"mode": "explicit"},
                }
            ],
        }
    else:
        assert "prompt_cache_options" not in payload
        assert "prompt_cache_breakpoint" not in json.dumps(payload)
        assert payload["input"][0] == {
            "role": "user",
            "content": "durable history",
        }


@pytest.mark.parametrize(
    ("model_tool_format", "call_type", "output_type"),
    [
        ("function", "function_call", "function_call_output"),
        ("custom_text", "custom_tool_call", "custom_tool_call_output"),
    ],
)
def test_openai_explicit_cache_reemits_the_prior_tool_boundary(
    model_tool_format: str,
    call_type: str,
    output_type: str,
) -> None:
    def tool_round(call_id: str, result: str) -> list[dict]:
        return [
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "tool_use",
                        "id": call_id,
                        "name": "tool",
                        "input": {"value": call_id},
                        "model_tool_format": model_tool_format,
                    }
                ],
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": call_id,
                        "content": result,
                        "model_tool_format": model_tool_format,
                    }
                ],
            },
        ]

    first_history = [
        {"role": "user", "content": "initial request"},
        *tool_round("call-1", "first result"),
    ]
    extended_history = [*deepcopy(first_history), *tool_round("call-2", "second result")]
    original = deepcopy(extended_history)

    first = providers._openai_history(
        first_history,
        explicit_cache_breakpoints=True,
    )
    extended = providers._openai_history(
        extended_history,
        explicit_cache_breakpoints=True,
    )

    assert first[1]["type"] == call_type
    assert first[2]["type"] == output_type
    assert extended[3]["type"] == call_type
    assert extended[4]["type"] == output_type
    assert first[2] == extended[2]
    assert first[2]["output"] == [
        {
            "type": "input_text",
            "text": "first result",
            "prompt_cache_breakpoint": {"mode": "explicit"},
        }
    ]
    assert extended[4]["output"] == [
        {
            "type": "input_text",
            "text": "second result",
            "prompt_cache_breakpoint": {"mode": "explicit"},
        }
    ]
    assert "prompt_cache_breakpoint" not in json.dumps(extended[0])
    assert json.dumps(extended).count('"prompt_cache_breakpoint"') == 2
    assert extended_history == original

    with_update = providers._openai_history(
        [*extended_history, {"role": "user", "content": "context update"}],
        explicit_cache_breakpoints=True,
    )
    assert with_update[2] == first[2]
    assert with_update[4]["output"] == "second result"
    assert with_update[-1]["content"][0]["prompt_cache_breakpoint"] == {"mode": "explicit"}


def test_provider_history_projects_native_tool_and_reasoning_replay() -> None:
    openai_adapter = ADAPTER_STORAGE_NAMES[pb.INFERENCE_ADAPTER_OPENAI_RESPONSES]
    history = providers._openai_history(
        [
            {"role": "user", "content": "question"},
            {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "working"},
                    {
                        "type": "tool_use",
                        "id": "custom-1",
                        "name": "patch",
                        "model_tool_format": "custom_text",
                        "input": {"patch": "diff"},
                    },
                    {
                        "type": "tool_use",
                        "id": "function-1",
                        "name": "lookup",
                        "input": {"q": "value"},
                    },
                    {
                        "type": "provider_replay",
                        "adapter": openai_adapter,
                        "provider_payload": {"type": "reasoning", "encrypted_content": "opaque"},
                    },
                ],
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "custom-1",
                        "model_tool_format": "custom_text",
                        "content": "done",
                    }
                ],
            },
        ]
    )

    assert history == [
        {"role": "user", "content": "question"},
        {"role": "assistant", "content": "working"},
        {"type": "custom_tool_call", "call_id": "custom-1", "name": "patch", "input": "diff"},
        {
            "type": "function_call",
            "call_id": "function-1",
            "name": "lookup",
            "arguments": '{"q": "value"}',
        },
        {"type": "reasoning", "encrypted_content": "opaque"},
        {"type": "custom_tool_call_output", "call_id": "custom-1", "output": "done"},
    ]


def test_anthropic_history_projects_tool_results_and_signed_reasoning() -> None:
    adapter = ADAPTER_STORAGE_NAMES[pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES]
    projected = providers._normalize_anthropic_messages(
        [
            {"role": "user", "content": "first"},
            {"role": "user", "content": "second"},
            {
                "role": "assistant",
                "content": [
                    {"type": "tool_use", "id": "call-1", "name": "lookup", "input": {"x": 1}},
                    {
                        "type": "provider_replay",
                        "adapter": adapter,
                        "provider_payload": {
                            "type": "thinking",
                            "thinking": "private",
                            "signature": "signed",
                        },
                    },
                ],
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "call-1",
                        "content": "ok",
                        "is_error": False,
                    }
                ],
            },
        ]
    )

    assert projected[0] == {
        "role": "user",
        "content": [{"type": "text", "text": "first"}, {"type": "text", "text": "second"}],
    }
    assert projected[1]["content"][0]["type"] == "tool_use"
    assert projected[1]["content"][1]["signature"] == "signed"
    assert projected[2]["content"][0]["type"] == "tool_result"


async def test_sse_parser_supports_comments_multiline_data_and_final_unterminated_event() -> None:
    response = httpx.Response(
        200,
        content=(
            b": keepalive\r\n"
            b"event: update\r\n"
            b'data: {"type":\r\n'
            b'data: "message"}\r\n\r\n'
            b'data: {"type": "tail"}'
        ),
    )

    assert [event async for event in providers._iter_sse_json_events(response)] == [
        ("update", {"type": "message"}),
        ("tail", {"type": "tail"}),
    ]


@pytest.mark.parametrize("payload", ["not-json", "[]"])
async def test_sse_parser_rejects_noncanonical_events(payload: str) -> None:
    response = httpx.Response(200, content=f"data: {payload}\n\n".encode())
    with pytest.raises(providers.IncompleteProviderStreamError):
        _ = [event async for event in providers._iter_sse_json_events(response)]


def test_provider_content_block_validation_fails_closed() -> None:
    with pytest.raises(providers.ProviderProtocolError, match="content is not a list"):
        providers._openai_stream_content_blocks({0: {"type": "message", "content": {}}})
    with pytest.raises(providers.ProviderProtocolError, match="block is not an object"):
        providers._openai_stream_content_blocks({0: {"type": "message", "content": ["bad"]}})
    with pytest.raises(providers.ProviderProtocolError, match="unsupported OpenAI message"):
        providers._openai_stream_content_blocks(
            {0: {"type": "message", "content": [{"type": "image", "url": "bad"}]}}
        )
    with pytest.raises(providers.ProviderProtocolError, match="unsupported OpenAI output"):
        providers._openai_stream_content_blocks({0: {"type": "unknown"}})
    with pytest.raises(providers.ProviderProtocolError, match="replay payload"):
        providers._provider_object_json_bytes("bad")
