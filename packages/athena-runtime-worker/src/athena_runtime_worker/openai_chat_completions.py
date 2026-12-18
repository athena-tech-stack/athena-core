"""Provider-neutral OpenAI Chat Completions transport.

This module owns only the OpenAI-compatible HTTP/SSE dialect. Route selection,
credential policy, transcript persistence, and tool execution remain outside
the adapter. Its input is the resolved assignment-scoped target supplied by
the control plane, so the adapter never infers routing or authentication from
provider names, model names, or endpoint hostnames.
"""

from __future__ import annotations

import asyncio
import json
from copy import deepcopy
from typing import Any

import httpx

from ._pb import pb
from .inference_http import inference_http_client
from .inference_targets import ADAPTER_STORAGE_NAMES
from .provider_diagnostics import ModelTurnDiagnostics
from .provider_errors import provider_error_from_response, provider_error_from_stream
from .providers import (
    IncompleteProviderStreamError,
    MalformedToolCallError,
    ModelContentBlock,
    ProviderProtocolError,
    ProviderReplayContentBlock,
    SessionTextDeltaCallback,
    SessionTurnRequest,
    SessionTurnResponse,
    TextContentBlock,
    ToolCallContentBlock,
    canonical_token_usage,
)
from .providers import _iter_sse_json_events as _iter_sse_json_events

_DIAGNOSTIC_PROVIDER = "openai_chat_completions"
_ADAPTER_STORAGE_NAME = ADAPTER_STORAGE_NAMES[pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS]
_TEXT_STREAM_KEY = "openai_chat_completions:text:0"
_RESERVED_SETTINGS = frozenset(
    {
        "messages",
        "model",
        "function_call",
        "functions",
        "max_completion_tokens",
        "max_tokens",
        "prompt_cache_key",
        "stream",
        "stream_options",
        "reasoning_effort",
        "tools",
    }
)


class OpenAIChatCompletionsTransport:
    """Execute one request and normalize it into Athena's canonical turn output."""

    def __init__(self, *, http_transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._http_transport = http_transport

    async def run_turn(
        self,
        request: SessionTurnRequest,
    ) -> SessionTurnResponse:
        if request.target.adapter != pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS:
            raise ValueError("Chat Completions transport received the wrong inference adapter")
        payload = _request_payload(request)
        url = request.target.endpoint_url
        timeout = _http_timeout()
        timeout_seconds = request.timeout_seconds
        if timeout_seconds is not None and (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or timeout_seconds <= 0
        ):
            raise ValueError("timeout_seconds must be positive or None")

        async def execute() -> SessionTurnResponse:
            headers = request.target.request_headers()
            async with inference_http_client(
                timeout=timeout,
                transport=self._http_transport,
            ) as client:
                if request.stream:
                    return await self._stream(
                        client,
                        url=url,
                        headers=headers,
                        payload=payload,
                        on_text_delta=request.on_text_delta,
                    )
                return await self._non_streaming(
                    client,
                    url=url,
                    headers=headers,
                    payload=payload,
                )

        if timeout_seconds is None:
            return await execute()
        deadline = asyncio.timeout(float(timeout_seconds))
        try:
            async with deadline:
                return await execute()
        except TimeoutError as exc:
            if not deadline.expired():
                raise
            raise httpx.ReadTimeout("provider request deadline exceeded") from exc

    async def _non_streaming(
        self,
        client: httpx.AsyncClient,
        *,
        url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
    ) -> SessionTurnResponse:
        diagnostics = ModelTurnDiagnostics.start(
            payload, system_prefix=[m for m in payload["messages"] if m["role"] == "system"]
        )
        response = await client.post(url, headers=headers, json=payload)
        await _raise_for_status(response)
        try:
            body = response.json()
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise ProviderProtocolError("Chat Completions response was not valid JSON") from exc
        if not isinstance(body, dict):
            raise ProviderProtocolError("Chat Completions response was not an object")
        if "error" in body or body.get("type") == "error":
            raise provider_error_from_stream(
                provider=_DIAGNOSTIC_PROVIDER,
                payload=body,
                response=response,
            )
        choice = _single_choice(body.get("choices"), terminal=True)
        finish_reason = _finish_reason(choice.get("finish_reason"))
        message = choice.get("message")
        if not isinstance(message, dict):
            raise ProviderProtocolError("Chat Completions response omitted its message")
        raw_usage = body.get("usage")
        diagnostics.observe_response(response, body)
        diagnostics.observe_usage(
            raw_usage,
            details="prompt_tokens_details",
            read="cached_tokens",
            write="cache_write_tokens",
        )
        usage_reported = raw_usage is not None
        usage = _normalize_usage(raw_usage) if usage_reported else _empty_usage()
        disposition, truncation_reason = _terminal_disposition(finish_reason)
        return SessionTurnResponse(
            content=_message_content(message),
            usage=usage,
            disposition=disposition,
            truncation_reason=truncation_reason,
            active_context_tokens=_active_context_tokens(usage),
            usage_reported=usage_reported,
            finish_reason=finish_reason,
            diagnostics=diagnostics,
        )

    async def _stream(
        self,
        client: httpx.AsyncClient,
        *,
        url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
        on_text_delta: SessionTextDeltaCallback | None,
    ) -> SessionTurnResponse:
        text_parts: list[str] = []
        tool_calls: list[dict[str, Any]] = []
        tool_calls_by_id: dict[str, int] = {}
        tool_calls_by_index: dict[int, int] = {}
        reasoning_details: list[dict[str, Any]] = []
        reasoning_details_by_index: dict[int, int] = {}
        usage: dict[str, int] | None = None
        finish_reason = ""
        terminal_observed = False

        diagnostics = ModelTurnDiagnostics.start(
            payload, system_prefix=[m for m in payload["messages"] if m["role"] == "system"]
        )
        async with client.stream("POST", url, headers=headers, json=payload) as response:
            await _raise_for_status(response)
            diagnostics.observe_response(response)
            async for _event_type, event in _iter_sse_json_events(response):
                diagnostics.observe_response(response, event)
                if "error" in event or event.get("type") == "error":
                    raise provider_error_from_stream(
                        provider=_DIAGNOSTIC_PROVIDER,
                        payload=event,
                        response=response,
                    )
                if event.get("usage") is not None:
                    diagnostics.observe_usage(
                        event["usage"],
                        details="prompt_tokens_details",
                        read="cached_tokens",
                        write="cache_write_tokens",
                    )
                    usage = _normalize_usage(event.get("usage"))
                choices = event.get("choices")
                if choices == []:
                    continue
                choice = _single_choice(choices, terminal=False)
                delta = choice.get("delta")
                if delta is not None and not isinstance(delta, dict):
                    raise ProviderProtocolError("Chat Completions stream delta was not an object")
                if isinstance(delta, dict):
                    if delta.get("function_call") is not None:
                        raise ProviderProtocolError(
                            "legacy Chat Completions function_call is unsupported"
                        )
                    content = delta.get("content")
                    if content is not None and not isinstance(content, str):
                        raise ProviderProtocolError("Chat Completions text delta was not a string")
                    if content:
                        text_parts.append(content)
                        if on_text_delta is not None:
                            await on_text_delta(_TEXT_STREAM_KEY, content)
                    if "reasoning_details" in delta:
                        _assemble_reasoning_deltas(
                            reasoning_details,
                            reasoning_details_by_index,
                            delta["reasoning_details"],
                        )
                    _assemble_tool_call_deltas(
                        tool_calls,
                        tool_calls_by_id,
                        tool_calls_by_index,
                        delta.get("tool_calls"),
                    )
                if choice.get("finish_reason") is not None:
                    resolved = _finish_reason(choice.get("finish_reason"))
                    if finish_reason and resolved != finish_reason:
                        raise ProviderProtocolError(
                            "Chat Completions stream changed its finish reason"
                        )
                    finish_reason = resolved
                    terminal_observed = True

        if not terminal_observed:
            raise IncompleteProviderStreamError(
                "Chat Completions stream ended before a finish reason"
            )
        disposition, truncation_reason = _terminal_disposition(finish_reason)
        usage_reported = usage is not None
        canonical_usage = usage or _empty_usage()
        content: list[ModelContentBlock] = []
        if text_parts:
            content.append(TextContentBlock(text="".join(text_parts), stream_key=_TEXT_STREAM_KEY))
        content.extend(_assembled_tool_calls(tool_calls))
        content.extend(_reasoning_replay_content(reasoning_details))
        return SessionTurnResponse(
            content=content,
            usage=canonical_usage,
            disposition=disposition,
            truncation_reason=truncation_reason,
            active_context_tokens=_active_context_tokens(canonical_usage),
            usage_reported=usage_reported,
            finish_reason=finish_reason,
            diagnostics=diagnostics,
        )


def _request_payload(request: SessionTurnRequest) -> dict[str, Any]:
    model = request.target.model_key.strip()
    if not model:
        raise ValueError("model_key is required")
    conflicting = sorted(_RESERVED_SETTINGS.intersection(request.settings))
    if conflicting:
        raise ValueError(
            "settings cannot override transport-owned fields: " + ", ".join(conflicting)
        )
    choice_count = request.settings.get("n", 1)
    if isinstance(choice_count, bool) or choice_count != 1:
        raise ValueError("Athena Chat Completions requires exactly one choice")
    payload = deepcopy(request.settings)
    payload.update(
        {
            "model": model,
            "messages": _project_messages(
                system=request.system,
                messages=request.messages,
            ),
            "stream": request.stream,
        }
    )
    if request.target.thinking is not None:
        payload["reasoning_effort"] = request.target.thinking
    if request.max_output_tokens is not None:
        payload["max_completion_tokens"] = request.max_output_tokens
    if request.tools:
        payload["tools"] = [_project_tool(tool) for tool in request.tools]
    # `prompt_cache_key` is an OpenAI extension, not part of the portable Chat
    # Completions contract. Generic compatible endpoints (including Gemini)
    # reject it instead of ignoring it. Provider-native transports may still
    # use the canonical cache key when their protocol explicitly supports it.
    if request.stream and request.include_usage:
        payload["stream_options"] = {"include_usage": True}
    return payload


def _project_tool(tool: dict[str, Any]) -> dict[str, Any]:
    name = str(tool.get("name") or "").strip()
    schema = tool.get("input_schema")
    if not name or not isinstance(schema, dict):
        raise ProviderProtocolError("canonical tool omitted its name or input schema")
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": str(tool.get("description") or ""),
            "parameters": _portable_function_schema(schema),
        },
    }


def _portable_function_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Project recursive JSON Schema through the portable function-tool subset.

    Some compatible APIs accept local refs but reject a required ref cycle. A
    recursive array remains semantically useful when its model-facing minimum
    is relaxed to zero; a recursive scalar remains useful when optional. The
    server still validates tool input against the exact canonical schema.
    """
    projected = deepcopy(schema)
    definitions = projected.get("$defs")
    if not isinstance(definitions, dict):
        return projected

    references = {
        name: _local_definition_refs(definition)
        for name, definition in definitions.items()
        if isinstance(name, str) and isinstance(definition, dict)
    }

    def closes_cycle(source: str, targets: set[str]) -> bool:
        pending = list(targets)
        visited: set[str] = set()
        while pending:
            target = pending.pop()
            if target == source:
                return True
            if target in visited:
                continue
            visited.add(target)
            pending.extend(references.get(target, set()))
        return False

    for name, definition in definitions.items():
        if not isinstance(name, str) or not isinstance(definition, dict):
            continue
        properties = definition.get("properties")
        required = definition.get("required")
        if not isinstance(properties, dict) or not isinstance(required, list):
            continue
        for property_name, property_schema in properties.items():
            if property_name not in required or not isinstance(property_schema, dict):
                continue
            if not closes_cycle(name, _local_definition_refs(property_schema)):
                continue
            if property_schema.get("type") == "array":
                property_schema.pop("minItems", None)
            else:
                required.remove(property_name)
    return projected


def _local_definition_refs(value: Any) -> set[str]:
    if isinstance(value, dict):
        refs: set[str] = set()
        ref = value.get("$ref")
        prefix = "#/$defs/"
        if isinstance(ref, str) and ref.startswith(prefix):
            refs.add(ref[len(prefix) :])
        for nested in value.values():
            refs.update(_local_definition_refs(nested))
        return refs
    if isinstance(value, list):
        refs: set[str] = set()
        for nested in value:
            refs.update(_local_definition_refs(nested))
        return refs
    return set()


def _project_messages(
    *,
    system: str,
    messages: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    projected: list[dict[str, Any]] = []
    if system.strip():
        projected.append({"role": "system", "content": system})
    for message in messages:
        role = str(message.get("role") or "user")
        content = message.get("content")
        if isinstance(content, str):
            projected.append({"role": role, "content": content})
            continue
        if not isinstance(content, list):
            raise ProviderProtocolError("canonical message content was not text or a block list")
        text_parts: list[str] = []
        tool_calls: list[dict[str, Any]] = []
        reasoning_details: list[dict[str, Any]] | None = None

        for block in content:
            if not isinstance(block, dict):
                raise ProviderProtocolError("canonical message block was not an object")
            block_type = str(block.get("type") or "")
            if block_type == "text":
                text_parts.append(str(block.get("text") or ""))
            elif block_type == "tool_use":
                if str(block.get("model_tool_format") or "function") != "function":
                    raise ProviderProtocolError(
                        "Chat Completions does not support custom-text tool calls"
                    )
                tool_calls.append(
                    {
                        "id": str(block.get("id") or ""),
                        "type": "function",
                        "function": {
                            "name": str(block.get("name") or ""),
                            "arguments": json.dumps(
                                block.get("input") or {},
                                separators=(",", ":"),
                                ensure_ascii=False,
                            ),
                        },
                    }
                )
            elif block_type == "tool_result":
                _flush_projected_message(
                    projected,
                    role,
                    text_parts,
                    tool_calls,
                    reasoning_details,
                )
                reasoning_details = None
                projected.append(
                    {
                        "role": "tool",
                        "tool_call_id": str(block.get("tool_use_id") or ""),
                        "content": str(block.get("content") or ""),
                    }
                )
            elif block_type == "provider_replay":
                reasoning_details = _apply_provider_replay(
                    tool_calls,
                    reasoning_details,
                    block,
                )
            else:
                raise ProviderProtocolError(
                    f"unsupported canonical message block: {block_type or 'missing'}"
                )
        _flush_projected_message(
            projected,
            role,
            text_parts,
            tool_calls,
            reasoning_details,
        )
    return projected


def _flush_projected_message(
    projected: list[dict[str, Any]],
    role: str,
    text_parts: list[str],
    tool_calls: list[dict[str, Any]],
    reasoning_details: list[dict[str, Any]] | None,
) -> None:
    if not text_parts and not tool_calls and reasoning_details is None:
        return
    wire: dict[str, Any] = {
        "role": role,
        "content": "\n".join(text_parts) if text_parts else None,
    }
    if tool_calls:
        if role != "assistant":
            raise ProviderProtocolError("tool calls must belong to an assistant message")
        wire["tool_calls"] = deepcopy(tool_calls)
    if reasoning_details is not None:
        if role != "assistant":
            raise ProviderProtocolError("reasoning details must belong to an assistant message")
        wire["reasoning_details"] = deepcopy(reasoning_details)
    projected.append(wire)
    text_parts.clear()
    tool_calls.clear()


def _single_choice(raw_choices: Any, *, terminal: bool) -> dict[str, Any]:
    if not isinstance(raw_choices, list) or len(raw_choices) != 1:
        stage = "response" if terminal else "stream chunk"
        raise ProviderProtocolError(f"Chat Completions {stage} must contain one choice")
    choice = raw_choices[0]
    if not isinstance(choice, dict) or choice.get("index", 0) != 0:
        raise ProviderProtocolError("Chat Completions choice zero was malformed")
    return choice


def _finish_reason(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ProviderProtocolError("Chat Completions terminal choice omitted finish_reason")
    reason = value.strip()
    if reason in {"MALFORMED_FUNCTION_CALL", "function_call_filter: MALFORMED_FUNCTION_CALL"}:
        raise MalformedToolCallError("The provider reported a malformed function call")
    if reason not in {"stop", "tool_calls", "length", "content_filter"}:
        raise ProviderProtocolError(f"unsupported Chat Completions finish reason: {reason}")
    return reason


def _terminal_disposition(finish_reason: str) -> tuple[str, str]:
    if finish_reason == "length":
        return "truncated", "output_limit"
    return "complete", "none"


def _message_content(message: dict[str, Any]) -> list[ModelContentBlock]:
    if message.get("function_call") is not None:
        raise ProviderProtocolError("legacy Chat Completions function_call is unsupported")
    content: list[ModelContentBlock] = []
    text = message.get("content")
    if text is not None and not isinstance(text, str):
        raise ProviderProtocolError("Chat Completions message content was not text")
    if text:
        content.append(TextContentBlock(text=text, stream_key=_TEXT_STREAM_KEY))
    raw_tool_calls = message.get("tool_calls") or []
    if not isinstance(raw_tool_calls, list):
        raise ProviderProtocolError("Chat Completions message tool_calls was not a list")
    for raw_call in raw_tool_calls:
        if not isinstance(raw_call, dict) or raw_call.get("type") != "function":
            raise ProviderProtocolError("Chat Completions returned a non-function tool call")
        function = raw_call.get("function")
        if not isinstance(function, dict):
            raise MalformedToolCallError("Chat Completions tool call omitted its function")
        call_id = str(raw_call.get("id") or "")
        content.extend(
            _tool_call_content(
                call_id=call_id,
                name=str(function.get("name") or ""),
                arguments=function.get("arguments"),
                extra_content=_extra_content(raw_call),
            )
        )
    if "reasoning_details" in message:
        content.extend(_reasoning_replay_content(message["reasoning_details"]))
    return content


def _assemble_tool_call_deltas(
    tool_calls: list[dict[str, Any]],
    by_id: dict[str, int],
    by_index: dict[int, int],
    raw_deltas: Any,
) -> None:
    if raw_deltas is None:
        return
    if not isinstance(raw_deltas, list):
        raise ProviderProtocolError("Chat Completions tool-call delta was not a list")
    for position, raw_delta in enumerate(raw_deltas):
        if not isinstance(raw_delta, dict):
            raise ProviderProtocolError("Chat Completions tool-call delta was not an object")
        # Compatible endpoints may omit OpenAI's per-call index. The array
        # position is the only portable ordering signal in that case; stable
        # call IDs still take precedence when fragments are reconciled below.
        index = raw_delta.get("index", position)
        if isinstance(index, bool) or not isinstance(index, int) or index < 0:
            raise ProviderProtocolError("Chat Completions tool-call delta omitted its index")
        raw_id = raw_delta.get("id")
        if raw_id is not None and not isinstance(raw_id, str):
            raise ProviderProtocolError("Chat Completions tool id fragment was not text")
        call_id = raw_id or ""
        state_index = by_id.get(call_id) if call_id else None
        if state_index is None:
            indexed_state = by_index.get(index)
            if indexed_state is not None:
                existing_id = tool_calls[indexed_state]["id"]
                if not call_id or not existing_id or call_id == existing_id:
                    state_index = indexed_state
        if state_index is None:
            state_index = len(tool_calls)
            tool_calls.append(
                {
                    "id": "",
                    "name": "",
                    "arguments": "",
                    "type": "function",
                    "extra_content": None,
                }
            )
        state = tool_calls[state_index]
        by_index[index] = state_index
        if call_id:
            prior = by_id.get(call_id)
            if prior is not None and prior != state_index:
                raise ProviderProtocolError("Chat Completions tool id changed identity")
            by_id[call_id] = state_index
        call_type = raw_delta.get("type")
        if call_type is not None and call_type != "function":
            raise ProviderProtocolError("Chat Completions emitted a non-function tool call")
        if raw_delta.get("id") is not None:
            state["id"] = _assemble_identity(state["id"], raw_delta["id"], "id")
        extra_content = _extra_content(raw_delta)
        if extra_content is not None:
            existing_extra = state["extra_content"]
            if existing_extra is not None and existing_extra != extra_content:
                raise ProviderProtocolError(
                    "Chat Completions tool extra_content changed during streaming"
                )
            state["extra_content"] = extra_content
        function = raw_delta.get("function")
        if function is not None:
            if not isinstance(function, dict):
                raise ProviderProtocolError("Chat Completions tool function was not an object")
            if function.get("name") is not None:
                state["name"] = _assemble_identity(state["name"], function["name"], "name")
            arguments = function.get("arguments")
            if arguments is not None:
                if not isinstance(arguments, str):
                    raise ProviderProtocolError(
                        "Chat Completions tool arguments fragment was not text"
                    )
                state["arguments"] += arguments


def _assemble_identity(existing: str, fragment: Any, field: str) -> str:
    if not isinstance(fragment, str):
        raise ProviderProtocolError(f"Chat Completions tool {field} fragment was not text")
    if not existing:
        return fragment
    if fragment == existing:
        return existing
    return existing + fragment


def _assembled_tool_calls(tool_calls: list[dict[str, Any]]) -> list[ModelContentBlock]:
    content: list[ModelContentBlock] = []
    for call in tool_calls:
        if not call["id"] or not call["name"]:
            raise ProviderProtocolError("Chat Completions tool call was incomplete")
        content.extend(
            _tool_call_content(
                call_id=call["id"],
                name=call["name"],
                arguments=call["arguments"],
                extra_content=call["extra_content"],
            )
        )
    return content


def _tool_call_content(
    *,
    call_id: str,
    name: str,
    arguments: Any,
    extra_content: dict[str, Any] | None,
) -> list[ModelContentBlock]:
    if not call_id or not name:
        raise MalformedToolCallError("Chat Completions tool call was incomplete")
    content: list[ModelContentBlock] = [
        ToolCallContentBlock(
            tool_use_id=call_id,
            tool_name=name,
            input_json_utf8=_argument_bytes(arguments),
        )
    ]
    if extra_content is not None:
        content.append(
            ProviderReplayContentBlock(
                adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
                provider_payload_json_utf8=json.dumps(
                    {
                        "type": "tool_call_extra_content",
                        "tool_call_id": call_id,
                        "extra_content": extra_content,
                    },
                    separators=(",", ":"),
                    ensure_ascii=False,
                ).encode("utf-8"),
            )
        )
    return content


def _extra_content(raw_call: dict[str, Any]) -> dict[str, Any] | None:
    value = raw_call.get("extra_content")
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ProviderProtocolError("Chat Completions tool extra_content was not an object")
    return deepcopy(value)


def _assemble_reasoning_deltas(
    details: list[dict[str, Any]],
    by_index: dict[int, int],
    raw_deltas: Any,
) -> None:
    for delta in _reasoning_details(raw_deltas):
        index = delta.get("index")
        if index is None:
            # Without an explicit index, there is no identity to merge by.
            details.append(delta)
            continue
        if isinstance(index, bool) or not isinstance(index, int) or index < 0:
            raise ProviderProtocolError("Chat Completions reasoning index was invalid")
        if index not in by_index:
            by_index[index] = len(details)
            details.append({})
        state = details[by_index[index]]
        for field, value in delta.items():
            if value is None:
                state.setdefault(field, None)
            elif field in {"text", "summary", "data", "signature"}:
                if not isinstance(value, str):
                    raise ProviderProtocolError(
                        f"Chat Completions reasoning {field} fragment was not text"
                    )
                state[field] = (state.get(field) or "") + value
            else:
                if state.get(field) is not None and state[field] != value:
                    raise ProviderProtocolError(
                        f"Chat Completions reasoning {field} changed during streaming"
                    )
                state[field] = value


def _reasoning_details(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        raise ProviderProtocolError("Chat Completions reasoning_details was not a list")
    if any(not isinstance(detail, dict) for detail in value):
        raise ProviderProtocolError("Chat Completions reasoning detail was not an object")
    return deepcopy(value)


def _reasoning_replay_content(
    value: Any,
) -> list[ModelContentBlock]:
    reasoning_details = _reasoning_details(value)
    if not reasoning_details:
        return []
    return [
        ProviderReplayContentBlock(
            adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
            provider_payload_json_utf8=json.dumps(
                {
                    "type": "reasoning_details",
                    "reasoning_details": reasoning_details,
                },
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode("utf-8"),
        )
    ]


def _apply_provider_replay(
    tool_calls: list[dict[str, Any]],
    reasoning_details: list[dict[str, Any]] | None,
    block: dict[str, Any],
) -> list[dict[str, Any]] | None:
    if block.get("adapter") != _ADAPTER_STORAGE_NAME:
        return reasoning_details
    payload = block.get("provider_payload")
    if not isinstance(payload, dict):
        raise ProviderProtocolError("unsupported Chat Completions provider replay block")
    payload_type = payload.get("type")
    if payload_type == "reasoning_details":
        if reasoning_details is not None:
            raise ProviderProtocolError("duplicate Chat Completions reasoning replay block")
        return _reasoning_details(payload.get("reasoning_details"))
    if payload_type != "tool_call_extra_content":
        raise ProviderProtocolError("unsupported Chat Completions provider replay block")
    call_id = payload.get("tool_call_id")
    extra_content = payload.get("extra_content")
    if not isinstance(call_id, str) or not call_id or not isinstance(extra_content, dict):
        raise ProviderProtocolError("malformed Chat Completions tool replay block")
    matches = [call for call in tool_calls if call.get("id") == call_id]
    if len(matches) != 1:
        raise ProviderProtocolError(
            "Chat Completions tool replay did not match exactly one tool call"
        )
    if matches[0].get("extra_content") is not None:
        raise ProviderProtocolError("Chat Completions tool call has duplicate replay metadata")
    matches[0]["extra_content"] = deepcopy(extra_content)
    return reasoning_details


def _argument_bytes(value: Any) -> bytes:
    if not isinstance(value, str):
        raise MalformedToolCallError("Chat Completions tool arguments were not text")
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError as exc:
        raise MalformedToolCallError("Chat Completions tool arguments were invalid JSON") from exc
    if not isinstance(decoded, dict):
        raise MalformedToolCallError("Chat Completions tool arguments were not a JSON object")
    return value.encode("utf-8")


def _normalize_usage(raw_usage: Any) -> dict[str, int]:
    if not isinstance(raw_usage, dict):
        raise ProviderProtocolError("Chat Completions usage was not an object")
    prompt_details = raw_usage.get("prompt_tokens_details")
    completion_details = raw_usage.get("completion_tokens_details")
    if prompt_details is not None and not isinstance(prompt_details, dict):
        raise ProviderProtocolError("Chat Completions prompt token details were not an object")
    if completion_details is not None and not isinstance(completion_details, dict):
        raise ProviderProtocolError("Chat Completions completion token details were not an object")
    gross_input = _token_count(raw_usage, "prompt_tokens", required=True)
    reported_output = _token_count(raw_usage, "completion_tokens", required=True)
    cache_read_tokens = _token_count(prompt_details or {}, "cached_tokens")
    cache_write_tokens = _token_count(prompt_details or {}, "cache_write_tokens")
    reasoning = _token_count(completion_details or {}, "reasoning_tokens")
    if cache_read_tokens > gross_input:
        raise ProviderProtocolError(
            "Chat Completions cached input tokens exceed total input tokens"
        )
    output = _output_including_reasoning(
        raw_usage,
        prompt_tokens=gross_input,
        completion_tokens=reported_output,
        reasoning_tokens=reasoning,
    )
    return canonical_token_usage(
        {
            "input_tokens": gross_input - cache_read_tokens - cache_write_tokens,
            "output_tokens": output,
            "cache_read_tokens": cache_read_tokens,
            "cache_write_tokens": cache_write_tokens,
            "reasoning_output_tokens": reasoning,
        }
    )


def _output_including_reasoning(
    raw_usage: dict[str, Any],
    *,
    prompt_tokens: int,
    completion_tokens: int,
    reasoning_tokens: int,
) -> int:
    """Normalize both common Chat Completions reasoning conventions.

    OpenAI includes reasoning in ``completion_tokens``. Some compatible
    providers report visible completion and reasoning separately, with
    ``total_tokens`` proving the split. Athena's canonical output count always
    includes reasoning, so use the explicit total when it is unambiguous.
    """
    if reasoning_tokens == 0:
        return completion_tokens
    total_tokens = _token_count(raw_usage, "total_tokens") if "total_tokens" in raw_usage else None
    if total_tokens == prompt_tokens + completion_tokens + reasoning_tokens:
        return completion_tokens + reasoning_tokens
    if total_tokens == prompt_tokens + completion_tokens:
        if reasoning_tokens > completion_tokens:
            raise ProviderProtocolError(
                "Chat Completions reasoning tokens conflict with total output tokens"
            )
        return completion_tokens
    if reasoning_tokens > completion_tokens:
        # Even without a usable total, reasoning cannot be a subset of the
        # reported completion count. Treat the explicit counts as disjoint.
        return completion_tokens + reasoning_tokens
    return completion_tokens


def _token_count(raw: dict[str, Any], key: str, *, required: bool = False) -> int:
    if key not in raw:
        if required:
            raise ProviderProtocolError(f"Chat Completions usage omitted {key}")
        return 0
    value = raw[key]
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ProviderProtocolError(f"Chat Completions usage has invalid {key}")
    return value


def _empty_usage() -> dict[str, int]:
    return {
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
        "reasoning_output_tokens": 0,
    }


def _active_context_tokens(usage: dict[str, int]) -> int:
    return usage["input_tokens"] + usage["cache_read_tokens"] + usage["cache_write_tokens"]


def _http_timeout() -> httpx.Timeout:
    return httpx.Timeout(connect=10.0, write=30.0, pool=10.0, read=None)


async def _raise_for_status(response: httpx.Response) -> None:
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise await provider_error_from_response(
            provider=_DIAGNOSTIC_PROVIDER,
            response=response,
        ) from exc
