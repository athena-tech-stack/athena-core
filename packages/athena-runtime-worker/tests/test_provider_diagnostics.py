from __future__ import annotations

import dataclasses
import json
import time

import httpx
import pytest

from athena_runtime_worker import providers, turns
from athena_runtime_worker._pb import pb
from athena_runtime_worker.inference_targets import ResolvedInferenceTarget
from athena_runtime_worker.openai_chat_completions import OpenAIChatCompletionsTransport
from athena_runtime_worker.provider_diagnostics import ModelTurnDiagnostics, component_sha256


def request(adapter: int, *, stream: bool = True) -> providers.SessionTurnRequest:
    return providers.SessionTurnRequest(
        target=ResolvedInferenceTarget(
            route_id="route",
            adapter=adapter,
            endpoint_url="https://provider.test/inference",
            model_key="requested-model",
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_BEARER,
            ephemeral_credential="private-credential",
        ),
        system="private system prompt",
        messages=[{"role": "user", "content": "private message"}],
        tools=[],
        stream=stream,
    )


def sse(payload: dict, event: str | None = None) -> str:
    return (f"event: {event}\n" if event else "") + f"data: {json.dumps(payload)}\n\n"


@pytest.mark.parametrize("cached", [None, 0, 7])
@pytest.mark.parametrize("stream", [False, True])
async def test_chat_diagnostics_distinguish_omitted_zero_and_positive_cache(cached, stream):
    captured = []
    usage = {"prompt_tokens": 10, "completion_tokens": 2}
    if cached is not None:
        usage["prompt_tokens_details"] = {"cached_tokens": cached}

    def handler(outbound):
        captured.append(json.loads(outbound.content))
        body = {"id": "response-1", "model": "returned-model", "usage": usage}
        body["choices"] = [
            {
                "index": 0,
                "finish_reason": "stop",
                "delta" if stream else "message": {"role": "assistant", "content": "ok"},
            }
        ]
        return httpx.Response(
            200,
            content=(sse(body) + "data: [DONE]\n\n").encode()
            if stream
            else json.dumps(body).encode(),
            headers={"x-request-id": "request-1"},
        )

    before = time.time_ns() // 1_000_000
    result = await OpenAIChatCompletionsTransport(
        http_transport=httpx.MockTransport(handler)
    ).run_turn(request(pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS, stream=stream))
    observed = result.diagnostics
    assert observed is not None
    assert before <= observed.request_started_at_unix_ms <= time.time_ns() // 1_000_000
    assert observed.usage_reported
    assert observed.cache_read_tokens_reported is (cached is not None)
    assert not observed.cache_write_tokens_reported
    assert result.usage["cache_read_tokens"] == (cached or 0)
    assert observed.request_model_key == "requested-model"
    assert observed.response_model_key == "returned-model"
    assert observed.provider_request_id == "request-1"
    assert observed.provider_response_id == "response-1"
    assert observed.system_prefix_sha256 == component_sha256(captured[0]["messages"][:1])
    assert observed.tool_schema_sha256 == component_sha256([])
    wire = turns.session_turn_response_to_proto(result)
    restored = pb.ModelTurnResult.FromString(wire.SerializeToString())
    assert restored.HasField("diagnostics")
    assert restored.diagnostics.cache_read_tokens_reported is (cached is not None)
    assert "private" not in str(restored.diagnostics)


@pytest.mark.parametrize("stream", [False, True])
async def test_absent_chat_usage_remains_explicitly_unreported(stream):
    def handler(_request):
        body = {
            "choices": [
                {
                    "index": 0,
                    "finish_reason": "stop",
                    "delta" if stream else "message": {"content": "ok"},
                }
            ]
        }
        return httpx.Response(
            200, content=sse(body).encode() if stream else json.dumps(body).encode()
        )

    result = await OpenAIChatCompletionsTransport(
        http_transport=httpx.MockTransport(handler)
    ).run_turn(request(pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS, stream=stream))
    assert not result.usage_reported
    assert result.diagnostics is not None
    assert not result.diagnostics.usage_reported
    assert not result.diagnostics.cache_read_tokens_reported


@pytest.mark.parametrize(
    "adapter", [pb.INFERENCE_ADAPTER_OPENAI_RESPONSES, pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES]
)
@pytest.mark.parametrize("cached", [None, 0, 7])
async def test_native_adapters_capture_projected_prefix_and_raw_usage(monkeypatch, adapter, cached):
    captured = []
    if adapter == pb.INFERENCE_ADAPTER_OPENAI_RESPONSES:
        usage = {"input_tokens": 10, "output_tokens": 2}
        if cached is not None:
            usage["input_tokens_details"] = {"cached_tokens": cached, "cache_write_tokens": 0}
        body = sse(
            {"response": {"id": "response-1", "model": "returned-model", "usage": usage}},
            "response.completed",
        )
        backend = providers.OpenAISessionBackend()
    else:
        usage = {"input_tokens": 10}
        if cached is not None:
            usage.update(cache_read_input_tokens=cached, cache_creation_input_tokens=0)
        body = sse(
            {"message": {"id": "response-1", "model": "returned-model", "usage": usage}},
            "message_start",
        )
        body += sse(
            {"delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 2}}, "message_delta"
        )
        body += sse({}, "message_stop")
        backend = providers.AnthropicSessionBackend()

    def handler(outbound):
        captured.append(json.loads(outbound.content))
        return httpx.Response(200, content=body.encode(), headers={"request-id": "request-1"})

    monkeypatch.setattr(
        providers,
        "inference_http_client",
        lambda timeout: httpx.AsyncClient(timeout=timeout, transport=httpx.MockTransport(handler)),
    )
    result = await backend.run_turn(request(adapter))
    observed = result.diagnostics
    assert observed is not None
    assert observed.usage_reported
    assert observed.cache_read_tokens_reported is (cached is not None)
    assert observed.cache_write_tokens_reported is (cached is not None)
    assert observed.provider_request_id == "request-1"
    assert observed.provider_response_id == "response-1"
    assert observed.response_model_key == "returned-model"
    prefix_key = "instructions" if adapter == pb.INFERENCE_ADAPTER_OPENAI_RESPONSES else "system"
    assert observed.system_prefix_sha256 == component_sha256(captured[0][prefix_key])
    assert observed.tool_schema_sha256 == component_sha256(captured[0]["tools"])
    assert result.usage["cache_read_tokens"] == (cached or 0)


def test_fingerprints_preserve_array_order_and_capture_schema_changes():
    first = {"name": "inspect", "description": "Read", "parameters": {"type": "object"}}
    second = {"name": "wait"}
    assert component_sha256(first) == component_sha256(dict(reversed(list(first.items()))))
    assert component_sha256([first, second]) != component_sha256([second, first])
    assert component_sha256(first) != component_sha256({**first, "description": "Changed"})
    diagnostic = ModelTurnDiagnostics.start(
        {"model": "model", "tools": [first]}, system_prefix="private prompt"
    )
    assert diagnostic.tool_count == 1
    assert "private prompt" not in json.dumps(dataclasses.asdict(diagnostic))
    diagnostic.observe_response(
        httpx.Response(200, headers={"x-goog-request-id": "Bearer secret-value"}),
        {"id": "response"},
    )
    assert "secret-value" not in diagnostic.provider_request_id
    assert "REDACTED" in diagnostic.provider_request_id


def test_missing_capture_is_absent_on_the_wire():
    result = providers.SessionTurnResponse(
        content=[], usage={"input_tokens": 0, "output_tokens": 0}
    )
    assert not turns.session_turn_response_to_proto(result).HasField("diagnostics")
