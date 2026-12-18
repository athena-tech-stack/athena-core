from __future__ import annotations

import asyncio
import json
from dataclasses import replace

import httpx
import pytest

from athena_runtime_worker._pb import pb
from athena_runtime_worker.inference_targets import ResolvedInferenceTarget
from athena_runtime_worker.openai_chat_completions import (
    OpenAIChatCompletionsTransport,
    _portable_function_schema,
    _request_payload,
)
from athena_runtime_worker.provider_errors import ProviderHttpError
from athena_runtime_worker.providers import (
    IncompleteProviderStreamError,
    ProviderProtocolError,
    ProviderReplayContentBlock,
    SessionTurnRequest,
    TextContentBlock,
    ToolCallContentBlock,
)
from athena_runtime_worker.turns import classify_provider_error


def _sse(payload: dict) -> bytes:
    return f"data: {json.dumps(payload)}\n\n".encode()


def _chat_chunk(delta: dict, *, finish_reason: str | None = None) -> bytes:
    return _sse({"choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}]})


def _request(**overrides) -> SessionTurnRequest:
    values = {
        "target": ResolvedInferenceTarget(
            route_id="route-chat",
            adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
            endpoint_url="https://example.test/v1/chat/completions",
            model_key="compatible-model",
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_BEARER,
            ephemeral_credential="secret-token",
        ),
        "system": "Be useful.",
        "messages": [{"role": "user", "content": "Hello"}],
        "tools": [],
    }
    values.update(overrides)
    return SessionTurnRequest(**values)


def _transport(handler) -> OpenAIChatCompletionsTransport:
    return OpenAIChatCompletionsTransport(http_transport=httpx.MockTransport(handler))


@pytest.mark.parametrize("thinking", [None, "low"])
async def test_streaming_text_uses_canonical_content_and_request_projection(thinking) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        body = b"".join(
            [
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"role": "assistant", "content": "Hello"},
                                "finish_reason": None,
                            }
                        ]
                    }
                ),
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"content": " world"},
                                "finish_reason": None,
                            }
                        ]
                    }
                ),
                _sse({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}),
                _sse(
                    {
                        "choices": [],
                        "usage": {"prompt_tokens": 9, "completion_tokens": 2},
                    }
                ),
                b"data: [DONE]\n\n",
            ]
        )
        return httpx.Response(200, content=body, headers={"content-type": "text/event-stream"})

    deltas: list[tuple[str, str]] = []

    async def on_delta(key: str, value: str) -> None:
        deltas.append((key, value))

    request = _request(on_text_delta=on_delta)
    result = await _transport(handler).run_turn(
        replace(request, target=replace(request.target, thinking=thinking))
    )

    assert result.content == [
        TextContentBlock(
            text="Hello world",
            stream_key="openai_chat_completions:text:0",
        )
    ]
    assert result.finish_reason == "stop"
    assert result.usage == {
        "input_tokens": 9,
        "output_tokens": 2,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
        "reasoning_output_tokens": 0,
    }
    assert deltas == [
        ("openai_chat_completions:text:0", "Hello"),
        ("openai_chat_completions:text:0", " world"),
    ]
    assert captured[0].url == "https://example.test/v1/chat/completions"
    assert captured[0].headers["authorization"] == "Bearer secret-token"
    payload = json.loads(captured[0].content)
    if thinking is None:
        assert "reasoning_effort" not in payload
    else:
        assert payload["reasoning_effort"] == thinking
    assert payload["model"] == "compatible-model"
    assert payload["messages"] == [
        {"role": "system", "content": "Be useful."},
        {"role": "user", "content": "Hello"},
    ]
    assert payload["stream_options"] == {"include_usage": True}


def test_request_projection_omits_nonstandard_prompt_cache_key() -> None:
    payload = _request_payload(_request(prompt_cache_key="athena:test:1"))

    assert "prompt_cache_key" not in payload


def test_request_projection_maps_canonical_output_limit() -> None:
    payload = _request_payload(_request(max_output_tokens=16_384))

    assert payload["max_completion_tokens"] == 16_384
    assert "max_tokens" not in payload


def test_function_schema_relaxes_only_required_recursive_edges() -> None:
    canonical = {
        "type": "object",
        "$defs": {
            "Predicate": {
                "oneOf": [
                    {"$ref": "#/$defs/Leaf"},
                    {"$ref": "#/$defs/Compound"},
                    {"$ref": "#/$defs/Negation"},
                ]
            },
            "Leaf": {
                "type": "object",
                "properties": {"values": {"type": "array", "minItems": 1}},
                "required": ["values"],
            },
            "Compound": {
                "type": "object",
                "properties": {
                    "predicates": {
                        "type": "array",
                        "items": {"$ref": "#/$defs/Predicate"},
                        "minItems": 1,
                    }
                },
                "required": ["predicates"],
            },
            "Negation": {
                "type": "object",
                "properties": {"when": {"$ref": "#/$defs/Predicate"}},
                "required": ["when"],
            },
        },
    }

    projected = _portable_function_schema(canonical)

    assert "minItems" not in projected["$defs"]["Compound"]["properties"]["predicates"]
    assert "when" not in projected["$defs"]["Negation"]["required"]
    assert projected["$defs"]["Leaf"]["properties"]["values"]["minItems"] == 1
    assert canonical["$defs"]["Compound"]["properties"]["predicates"]["minItems"] == 1


@pytest.mark.parametrize(
    ("auth_scheme", "credential", "header_name", "expected_header"),
    [
        (pb.INFERENCE_AUTH_SCHEME_NONE, "", "", None),
        (
            pb.INFERENCE_AUTH_SCHEME_HEADER,
            "custom-secret",
            "x-custom-auth",
            ("x-custom-auth", "custom-secret"),
        ),
    ],
)
async def test_exact_endpoint_supports_resolved_generic_auth_modes(
    auth_scheme: int,
    credential: str,
    header_name: str,
    expected_header: tuple[str, str] | None,
) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "done"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1},
            },
        )

    target = ResolvedInferenceTarget(
        route_id="route-generic",
        adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
        endpoint_url="https://gateway.example.test/custom/infer?deployment=blue",
        model_key="deployment-model",
        auth_scheme=auth_scheme,
        ephemeral_credential=credential,
        auth_header_name=header_name,
    )
    await _transport(handler).run_turn(_request(target=target, stream=False))

    assert str(captured[0].url) == ("https://gateway.example.test/custom/infer?deployment=blue")
    assert ("authorization" in captured[0].headers) is False
    if expected_header is not None:
        assert captured[0].headers[expected_header[0]] == expected_header[1]


async def test_fragmented_tool_arguments_are_assembled_by_index() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        body = b"".join(
            [
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": "call_1",
                                            "type": "function",
                                            "function": {
                                                "name": "lookup_weather",
                                                "arguments": '{"city":',
                                            },
                                        }
                                    ]
                                },
                                "finish_reason": None,
                            }
                        ]
                    }
                ),
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "function": {"arguments": '"Paris"}'},
                                        }
                                    ]
                                },
                                "finish_reason": None,
                            }
                        ]
                    }
                ),
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "tool_calls",
                            }
                        ],
                        "usage": {"prompt_tokens": 12, "completion_tokens": 5},
                    }
                ),
                b"data: [DONE]\n\n",
            ]
        )
        return httpx.Response(200, content=body)

    result = await _transport(handler).run_turn(_request())

    assert result.finish_reason == "tool_calls"
    assert result.content == [
        ToolCallContentBlock(
            tool_use_id="call_1",
            tool_name="lookup_weather",
            input_json_utf8=b'{"city":"Paris"}',
        )
    ]


async def test_tool_call_deltas_without_indexes_use_array_order() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        body = b"".join(
            [
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "id": "call_gemini",
                                            "type": "function",
                                            "function": {
                                                "name": "lookup_weather",
                                                "arguments": '{"city":"',
                                            },
                                        }
                                    ]
                                },
                                "finish_reason": None,
                            }
                        ]
                    }
                ),
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"tool_calls": [{"function": {"arguments": 'Paris"}'}}]},
                                "finish_reason": None,
                            }
                        ]
                    }
                ),
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "tool_calls",
                            }
                        ]
                    }
                ),
                b"data: [DONE]\n\n",
            ]
        )
        return httpx.Response(200, content=body)

    result = await _transport(handler).run_turn(_request())

    assert result.content == [
        ToolCallContentBlock(
            tool_use_id="call_gemini",
            tool_name="lookup_weather",
            input_json_utf8=b'{"city":"Paris"}',
        )
    ]


async def test_fragmented_tool_arguments_can_repeat_id_across_fragment_indexes() -> None:
    thought_signature = "opaque-vertex-thought-signature"

    def handler(_request: httpx.Request) -> httpx.Response:
        body = b"".join(
            [
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": fragment_index,
                                            "id": "call_vertex",
                                            "type": "function",
                                            **(
                                                {
                                                    "extra_content": {
                                                        "google": {
                                                            "thought_signature": thought_signature
                                                        }
                                                    }
                                                }
                                                if fragment_index == 0
                                                else {}
                                            ),
                                            "function": {
                                                "name": "lookup_weather",
                                                "arguments": fragment,
                                            },
                                        }
                                    ]
                                },
                                "finish_reason": None,
                            }
                        ]
                    }
                )
                for fragment_index, fragment in enumerate(
                    ['{"city":"Boston', '","unit":"celsius"}']
                )
            ]
            + [
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {},
                                "finish_reason": "tool_calls",
                            }
                        ]
                    }
                ),
                b"data: [DONE]\n\n",
            ]
        )
        return httpx.Response(200, content=body)

    result = await _transport(handler).run_turn(_request())

    assert result.content == [
        ToolCallContentBlock(
            tool_use_id="call_vertex",
            tool_name="lookup_weather",
            input_json_utf8=b'{"city":"Boston","unit":"celsius"}',
        ),
        ProviderReplayContentBlock(
            adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
            provider_payload_json_utf8=json.dumps(
                {
                    "type": "tool_call_extra_content",
                    "tool_call_id": "call_vertex",
                    "extra_content": {"google": {"thought_signature": thought_signature}},
                },
                separators=(",", ":"),
            ).encode(),
        ),
    ]

    payload = _request_payload(
        _request(
            messages=[
                {
                    "role": "assistant",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "call_vertex",
                            "name": "lookup_weather",
                            "input": {"city": "Boston", "unit": "celsius"},
                        },
                        {
                            "type": "provider_replay",
                            "adapter": "openai_chat_completions",
                            "provider_payload": json.loads(
                                result.content[1].provider_payload_json_utf8
                            ),
                        },
                    ],
                },
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "call_vertex",
                            "content": "18 C",
                        }
                    ],
                },
            ]
        )
    )
    assert payload["messages"] == [
        {
            "role": "system",
            "content": "Be useful.",
        },
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "call_vertex",
                    "type": "function",
                    "function": {
                        "name": "lookup_weather",
                        "arguments": '{"city":"Boston","unit":"celsius"}',
                    },
                    "extra_content": {"google": {"thought_signature": thought_signature}},
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_vertex",
            "content": "18 C",
        },
    ]


@pytest.mark.parametrize("fragmented", [False, True])
async def test_streaming_reasoning_details_round_trip_across_a_tool_call(fragmented: bool) -> None:
    details = [
        {
            "type": "reasoning.summary",
            "summary": "Need the current weather.",
            "id": "reasoning-1",
            "format": "anthropic-claude-v1",
            "index": 3,
        },
        {
            "type": "reasoning.encrypted",
            "data": "opaque-reasoning",
            "id": "reasoning-2",
            "format": "anthropic-claude-v1",
            "index": 1,
        },
        {
            "type": "reasoning.text",
            "text": "Let me check.",
            "signature": "signed-reasoning",
            "id": "reasoning-3",
            "format": "anthropic-claude-v1",
            "index": 0,
        },
    ]
    deltas = details
    if fragmented:
        deltas = [
            {**details[0], "summary": "Need "},
            {**details[1], "data": "opaque-"},
            {**details[2], "text": "Let me ", "signature": None, "id": None},
            {"index": 1, "data": "reasoning"},
            {"index": 3, "summary": "the current weather."},
            {"index": 0, "text": "check.", "signature": "signed-", "id": "reasoning-3"},
            {"index": 0, "signature": "reasoning", "id": None},
        ]

    def handler(_request: httpx.Request) -> httpx.Response:
        body = b"".join(
            [
                _chat_chunk(
                    {
                        "reasoning_details": [deltas[0]],
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call_weather",
                                "type": "function",
                                "function": {
                                    "name": "lookup_weather",
                                    "arguments": '{"city":"Paris"}',
                                },
                            }
                        ],
                    }
                ),
                *[_chat_chunk({"reasoning_details": [delta]}) for delta in deltas[1:]],
                _chat_chunk({}, finish_reason="tool_calls"),
                b"data: [DONE]\n\n",
            ]
        )
        return httpx.Response(200, content=body)

    result = await _transport(handler).run_turn(_request())

    assert result.content == [
        ToolCallContentBlock(
            tool_use_id="call_weather",
            tool_name="lookup_weather",
            input_json_utf8=b'{"city":"Paris"}',
        ),
        ProviderReplayContentBlock(
            adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
            provider_payload_json_utf8=json.dumps(
                {
                    "type": "reasoning_details",
                    "reasoning_details": details,
                },
                separators=(",", ":"),
            ).encode(),
        ),
    ]

    payload = _request_payload(
        _request(
            messages=[
                {
                    "role": "assistant",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "call_weather",
                            "name": "lookup_weather",
                            "input": {"city": "Paris"},
                        },
                        {
                            "type": "provider_replay",
                            "adapter": "openai_chat_completions",
                            "provider_payload": json.loads(
                                result.content[1].provider_payload_json_utf8
                            ),
                        },
                    ],
                },
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "call_weather",
                            "content": "18 C",
                        }
                    ],
                },
            ]
        )
    )
    assert payload["messages"][1] == {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "call_weather",
                "type": "function",
                "function": {
                    "name": "lookup_weather",
                    "arguments": '{"city":"Paris"}',
                },
            }
        ],
        "reasoning_details": details,
    }
    assert payload["messages"][2] == {
        "role": "tool",
        "tool_call_id": "call_weather",
        "content": "18 C",
    }


async def test_streaming_unindexed_reasoning_entries_remain_separate() -> None:
    details = [
        {"type": "reasoning.text", "text": "First.", "id": "shared-id"},
        {"type": "reasoning.text", "text": "Second.", "id": "shared-id"},
    ]

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"".join(
                [
                    *[_chat_chunk({"reasoning_details": [detail]}) for detail in details],
                    _chat_chunk({}, finish_reason="stop"),
                ]
            ),
        )

    result = await _transport(handler).run_turn(_request())
    replay = result.content[0]
    assert isinstance(replay, ProviderReplayContentBlock)
    assert json.loads(replay.provider_payload_json_utf8)["reasoning_details"] == details


@pytest.mark.parametrize(
    ("field", "first", "second"),
    [
        ("id", "reasoning-1", "reasoning-2"),
        ("type", "reasoning.text", "reasoning.encrypted"),
        ("format", "anthropic-claude-v1", "other-format"),
    ],
)
async def test_streaming_reasoning_rejects_conflicting_metadata(
    field: str, first: str, second: str
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"".join(
                [
                    _chat_chunk({"reasoning_details": [{"index": 0, field: first}]}),
                    _chat_chunk({"reasoning_details": [{"index": 0, field: second}]}),
                    _chat_chunk({}, finish_reason="stop"),
                ]
            ),
        )

    with pytest.raises(ProviderProtocolError, match=f"reasoning {field} changed"):
        await _transport(handler).run_turn(_request())


@pytest.mark.parametrize(
    ("detail", "error"),
    [
        ({"index": True}, "reasoning index was invalid"),
        ({"index": -1}, "reasoning index was invalid"),
        ({"index": "0"}, "reasoning index was invalid"),
        ({"index": 0, "text": 1}, "reasoning text fragment was not text"),
        ({"index": 0, "summary": []}, "reasoning summary fragment was not text"),
        ({"index": 0, "data": {}}, "reasoning data fragment was not text"),
        ({"index": 0, "signature": False}, "reasoning signature fragment was not text"),
    ],
)
async def test_streaming_reasoning_rejects_invalid_fragments(detail: dict, error: str) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=_chat_chunk({"reasoning_details": [detail]})
            + _chat_chunk({}, finish_reason="stop"),
        )

    with pytest.raises(ProviderProtocolError, match=error):
        await _transport(handler).run_turn(_request())


async def test_non_streaming_text_and_tool_call_are_normalized() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": "Checking.",
                            "tool_calls": [
                                {
                                    "id": "call_2",
                                    "type": "function",
                                    "function": {
                                        "name": "lookup_weather",
                                        "arguments": '{"city":"Tokyo"}',
                                    },
                                }
                            ],
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
                "usage": {"prompt_tokens": 8, "completion_tokens": 4},
            },
        )

    result = await _transport(handler).run_turn(_request(stream=False))

    assert result.content == [
        TextContentBlock(
            text="Checking.",
            stream_key="openai_chat_completions:text:0",
        ),
        ToolCallContentBlock(
            tool_use_id="call_2",
            tool_name="lookup_weather",
            input_json_utf8=b'{"city":"Tokyo"}',
        ),
    ]


async def test_non_streaming_reasoning_details_are_preserved() -> None:
    details = [
        {
            "type": "reasoning.text",
            "text": "I should use the lookup tool.",
            "signature": "signed-reasoning",
            "id": "reasoning-1",
            "format": "anthropic-claude-v1",
            "index": 0,
        }
    ]

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": "call_weather",
                                    "type": "function",
                                    "function": {
                                        "name": "lookup_weather",
                                        "arguments": '{"city":"Paris"}',
                                    },
                                }
                            ],
                            "reasoning_details": details,
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
                "usage": {"prompt_tokens": 8, "completion_tokens": 4},
            },
        )

    result = await _transport(handler).run_turn(_request(stream=False))

    assert result.content[-1] == ProviderReplayContentBlock(
        adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
        provider_payload_json_utf8=json.dumps(
            {
                "type": "reasoning_details",
                "reasoning_details": details,
            },
            separators=(",", ":"),
        ).encode(),
    )


@pytest.mark.parametrize("stream", [True, False])
@pytest.mark.parametrize(
    ("reason", "code"),
    [
        ("function_call_filter: MALFORMED_FUNCTION_CALL", "provider_malformed_tool_call"),
        ("MALFORMED_FUNCTION_CALL", "provider_malformed_tool_call"),
        ("tool_calls", "provider_malformed_tool_call"),
        ("unexpected_finish", "provider_protocol"),
    ],
)
async def test_bad_tool_turn_is_classified_without_replay(
    stream: bool, reason: str, code: str
) -> None:
    message = {
        "tool_calls": [
            {"id": "call-1", "type": "function", "function": {"name": "lookup", "arguments": "{"}}
        ]
    }

    def handler(_request: httpx.Request) -> httpx.Response:
        if stream:
            return httpx.Response(200, content=_chat_chunk(message, finish_reason=reason))
        choice = {"index": 0, "message": message, "finish_reason": reason}
        return httpx.Response(200, json={"choices": [choice]})

    with pytest.raises(ProviderProtocolError) as caught:
        await _transport(handler).run_turn(_request(stream=stream))
    failure = classify_provider_error(caught.value).failure
    assert failure.code == code
    assert not failure.retryable


async def test_malformed_sse_fails_as_incomplete_provider_stream() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b'data: {"choices":\n\n')

    with pytest.raises(IncompleteProviderStreamError, match="malformed JSON"):
        await _transport(handler).run_turn(_request())


async def test_usage_normalizes_cache_reads_writes_and_reasoning() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "done"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 100,
                    "completion_tokens": 20,
                    "prompt_tokens_details": {
                        "cached_tokens": 70,
                        "cache_write_tokens": 20,
                    },
                    "completion_tokens_details": {"reasoning_tokens": 5},
                },
            },
        )

    result = await _transport(handler).run_turn(_request(stream=False))

    assert result.usage == {
        "input_tokens": 10,
        "output_tokens": 20,
        "cache_read_tokens": 70,
        "cache_write_tokens": 20,
        "reasoning_output_tokens": 5,
    }
    assert result.active_context_tokens == 100


async def test_usage_adds_separately_reported_reasoning_to_canonical_output() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "done"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 27,
                    "completion_tokens": 45,
                    "completion_tokens_details": {"reasoning_tokens": 504},
                    "total_tokens": 576,
                },
            },
        )

    result = await _transport(handler).run_turn(_request(stream=False))

    assert result.usage["output_tokens"] == 549
    assert result.usage["reasoning_output_tokens"] == 504


@pytest.mark.parametrize(
    ("status", "auth", "retryable"),
    [
        (401, True, False),
        (403, True, False),
        (429, False, True),
        (500, False, True),
        (503, False, True),
    ],
)
async def test_provider_http_errors_are_canonical(
    status: int,
    auth: bool,
    retryable: bool,
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status,
            json={"error": {"message": "upstream failed", "type": "api_error"}},
            headers={"x-request-id": "request-1"},
        )

    with pytest.raises(ProviderHttpError) as caught:
        await _transport(handler).run_turn(_request())

    assert caught.value.status_code == status
    assert caught.value.is_auth_error is auth
    assert caught.value.retryable is retryable
    assert caught.value.request_id == "request-1"


async def test_cancellation_propagates_without_becoming_provider_failure() -> None:
    callback_started = asyncio.Event()
    never_release = asyncio.Event()

    def handler(_request: httpx.Request) -> httpx.Response:
        body = b"".join(
            [
                _sse(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"content": "partial"},
                                "finish_reason": None,
                            }
                        ]
                    }
                ),
                b"data: [DONE]\n\n",
            ]
        )
        return httpx.Response(200, content=body)

    async def on_delta(_key: str, _value: str) -> None:
        callback_started.set()
        await never_release.wait()

    task = asyncio.create_task(_transport(handler).run_turn(_request(on_text_delta=on_delta)))
    await asyncio.wait_for(callback_started.wait(), timeout=1)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


async def test_caller_timeout_is_optional_and_canonical() -> None:
    callback_started = asyncio.Event()
    never_release = asyncio.Event()

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=_sse(
                {
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"content": "partial"},
                            "finish_reason": None,
                        }
                    ]
                }
            ),
        )

    async def on_delta(_key: str, _value: str) -> None:
        callback_started.set()
        await never_release.wait()

    with pytest.raises(httpx.ReadTimeout, match="deadline exceeded"):
        await _transport(handler).run_turn(_request(on_text_delta=on_delta, timeout_seconds=0.01))
    assert callback_started.is_set()


async def test_callback_timeout_error_is_not_misclassified_as_provider_timeout() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"".join(
                [
                    _sse(
                        {
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {"content": "partial"},
                                    "finish_reason": None,
                                }
                            ]
                        }
                    ),
                    b"data: [DONE]\n\n",
                ]
            ),
        )

    async def on_delta(_key: str, _value: str) -> None:
        raise TimeoutError("consumer deadline")

    with pytest.raises(TimeoutError, match="consumer deadline"):
        await _transport(handler).run_turn(_request(on_text_delta=on_delta, timeout_seconds=1))


def test_transport_owned_fields_cannot_be_overridden() -> None:
    with pytest.raises(ValueError, match="transport-owned"):
        # Construction is ordinary; validation occurs before auth or I/O.
        _request_payload(_request(settings={"model": "wrong"}))

    for reserved_field in (
        "functions",
        "function_call",
        "max_completion_tokens",
        "max_tokens",
    ):
        with pytest.raises(ValueError, match="transport-owned"):
            _request_payload(_request(settings={reserved_field: []}))


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
async def test_legacy_function_call_response_fails_closed(stream: bool) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        if not stream:
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": None,
                                "function_call": {
                                    "name": "legacy_tool",
                                    "arguments": "{}",
                                },
                            },
                            "finish_reason": "stop",
                        }
                    ]
                },
            )
        return httpx.Response(
            200,
            content=b"".join(
                [
                    _sse(
                        {
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {
                                        "function_call": {
                                            "name": "legacy_tool",
                                            "arguments": "{}",
                                        }
                                    },
                                    "finish_reason": None,
                                }
                            ]
                        }
                    ),
                    _sse(
                        {
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {},
                                    "finish_reason": "stop",
                                }
                            ]
                        }
                    ),
                    b"data: [DONE]\n\n",
                ]
            ),
        )

    with pytest.raises(ProviderProtocolError, match="legacy.*function_call"):
        await _transport(handler).run_turn(_request(stream=stream))


def test_canonical_tools_and_tool_history_are_projected_without_new_transcript_types() -> None:
    payload = _request_payload(
        _request(
            tools=[
                {
                    "name": "lookup_weather",
                    "description": "Look up weather.",
                    "input_schema": {
                        "type": "object",
                        "properties": {"city": {"type": "string"}},
                        "required": ["city"],
                    },
                }
            ],
            messages=[
                {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": "Checking."},
                        {
                            "type": "tool_use",
                            "id": "call_1",
                            "name": "lookup_weather",
                            "input": {"city": "Paris"},
                        },
                    ],
                },
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "call_1",
                            "content": "sunny",
                        }
                    ],
                },
            ],
        )
    )

    assert payload["tools"][0]["function"]["name"] == "lookup_weather"
    assert payload["messages"][1] == {
        "role": "assistant",
        "content": "Checking.",
        "tool_calls": [
            {
                "id": "call_1",
                "type": "function",
                "function": {
                    "name": "lookup_weather",
                    "arguments": '{"city":"Paris"}',
                },
            }
        ],
    }
    assert payload["messages"][2] == {
        "role": "tool",
        "tool_call_id": "call_1",
        "content": "sunny",
    }
