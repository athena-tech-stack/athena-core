"""Fail-closed behavior for malformed portable Chat Completions traffic."""

from __future__ import annotations

import httpx
import pytest

from athena_runtime_worker import openai_chat_completions as chat
from athena_runtime_worker._pb import pb
from athena_runtime_worker.inference_targets import ResolvedInferenceTarget
from athena_runtime_worker.providers import ProviderProtocolError, SessionTurnRequest


def _request(**overrides) -> SessionTurnRequest:
    values = {
        "target": ResolvedInferenceTarget(
            route_id="route-chat",
            adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
            endpoint_url="https://provider.example.test/chat",
            model_key="portable-model",
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
            ephemeral_credential="",
        ),
        "system": "system",
        "messages": [],
        "tools": [],
    }
    values.update(overrides)
    return SessionTurnRequest(**values)


def _provider_replay_message(
    provider_payload: object,
    *,
    role: str = "assistant",
    repeat: bool = False,
) -> dict:
    replay = {
        "type": "provider_replay",
        "adapter": "openai_chat_completions",
        "provider_payload": provider_payload,
    }
    return {"role": role, "content": [replay, replay] if repeat else [replay]}


@pytest.mark.parametrize("timeout", [True, 0, -1, "soon"])
async def test_transport_rejects_invalid_caller_deadlines(timeout: object) -> None:
    with pytest.raises(ValueError, match="timeout_seconds"):
        await chat.OpenAIChatCompletionsTransport().run_turn(_request(timeout_seconds=timeout))


async def test_transport_rejects_the_wrong_typed_adapter() -> None:
    target = _request().target
    target = ResolvedInferenceTarget(
        route_id=target.route_id,
        adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
        endpoint_url=target.endpoint_url,
        model_key=target.model_key,
        auth_scheme=target.auth_scheme,
        ephemeral_credential="",
    )
    with pytest.raises(ValueError, match="wrong inference adapter"):
        await chat.OpenAIChatCompletionsTransport().run_turn(_request(target=target))


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        (
            {
                "target": ResolvedInferenceTarget(
                    route_id="route",
                    adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
                    endpoint_url="https://provider.example.test/chat",
                    model_key=" ",
                    auth_scheme=pb.INFERENCE_AUTH_SCHEME_NONE,
                    ephemeral_credential="",
                )
            },
            "model_key",
        ),
        ({"settings": {"n": 2}}, "exactly one choice"),
        ({"settings": {"n": True}}, "exactly one choice"),
        ({"tools": [{"name": "", "input_schema": {"type": "object"}}]}, "omitted its name"),
        ({"tools": [{"name": "lookup", "input_schema": "bad"}]}, "input schema"),
    ],
)
def test_request_projection_rejects_nonportable_requests(overrides: dict, message: str) -> None:
    with pytest.raises((ValueError, ProviderProtocolError), match=message):
        chat._request_payload(_request(**overrides))


@pytest.mark.parametrize(
    ("message", "error"),
    [
        ({"role": "user", "content": 42}, "content was not text"),
        ({"role": "user", "content": ["bad"]}, "block was not an object"),
        (
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "call-1",
                        "name": "patch",
                        "model_tool_format": "custom_text",
                    }
                ],
            },
            "does not support custom-text",
        ),
        (
            {"role": "user", "content": [{"type": "image", "url": "bad"}]},
            "unsupported canonical message block",
        ),
        (
            _provider_replay_message({"type": "reasoning_details", "reasoning_details": {}}),
            "reasoning_details was not a list",
        ),
        (
            _provider_replay_message(
                {"type": "reasoning_details", "reasoning_details": []},
                repeat=True,
            ),
            "duplicate Chat Completions reasoning replay",
        ),
        (
            _provider_replay_message(
                {"type": "reasoning_details", "reasoning_details": []},
                role="user",
            ),
            "reasoning details must belong to an assistant message",
        ),
        (
            _provider_replay_message({"type": "unknown"}),
            "unsupported Chat Completions provider replay",
        ),
        (
            {
                "role": "user",
                "content": [{"type": "tool_use", "id": "call-1", "name": "lookup", "input": {}}],
            },
            "assistant message",
        ),
    ],
)
def test_message_projection_rejects_nonportable_history(message: dict, error: str) -> None:
    with pytest.raises(ProviderProtocolError, match=error):
        chat._request_payload(_request(messages=[message]))


@pytest.mark.parametrize(
    ("choices", "terminal", "message"),
    [
        (None, True, "response must contain one choice"),
        ([], False, "stream chunk must contain one choice"),
        ([{"index": 1}], True, "choice zero was malformed"),
        (["bad"], True, "choice zero was malformed"),
    ],
)
def test_choice_validation_rejects_ambiguous_provider_output(
    choices: object,
    terminal: bool,
    message: str,
) -> None:
    with pytest.raises(ProviderProtocolError, match=message):
        chat._single_choice(choices, terminal=terminal)


@pytest.mark.parametrize("reason", [None, "", "cancelled"])
def test_finish_reason_must_be_explicit_and_supported(reason: object) -> None:
    with pytest.raises(ProviderProtocolError, match="finish_reason|unsupported"):
        chat._finish_reason(reason)


def test_length_finish_reason_has_a_truncated_disposition() -> None:
    assert chat._terminal_disposition("length") == ("truncated", "output_limit")


@pytest.mark.parametrize(
    ("message", "error"),
    [
        ({"function_call": {}}, "legacy"),
        ({"content": {}}, "content was not text"),
        ({"tool_calls": {"unexpected": True}}, "tool_calls was not a list"),
        ({"tool_calls": ["bad"]}, "non-function tool call"),
        ({"tool_calls": [{"type": "function", "id": "call-1"}]}, "omitted its function"),
        ({"reasoning_details": {}}, "reasoning_details was not a list"),
        ({"reasoning_details": ["bad"]}, "reasoning detail was not an object"),
    ],
)
def test_terminal_message_validation_rejects_malformed_tool_output(
    message: dict,
    error: str,
) -> None:
    with pytest.raises(ProviderProtocolError, match=error):
        chat._message_content(message)


@pytest.mark.parametrize(
    ("body", "error"),
    [
        (b"not-json", "not valid JSON"),
        (b"[]", "not an object"),
        (b'{"choices":[{"index":0,"finish_reason":"stop"}]}', "omitted its message"),
    ],
)
async def test_nonstreaming_transport_rejects_malformed_provider_bodies(
    body: bytes,
    error: str,
) -> None:
    transport = httpx.MockTransport(lambda _request: httpx.Response(200, content=body))
    with pytest.raises(ProviderProtocolError, match=error):
        await chat.OpenAIChatCompletionsTransport(http_transport=transport).run_turn(
            _request(stream=False)
        )
