"""Provider adapters for session model turns, executed inside the worker.

The stateless worker owns the provider SDK/HTTP call. The streaming SSE state
machine, content-block assembly, and usage accounting stay here, while Rust
owns transcript lifecycle, tool scheduling, and durable persistence.

Production turns support the exact adapters advertised by the worker.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable, Callable
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx

from ._pb import pb
from .anthropic_tool_schema import (
    AnthropicToolSchemaProjectionError as AnthropicToolSchemaProjectionError,
)
from .anthropic_tool_schema import (
    anthropic_tool_definitions as _anthropic_tool_definitions,
)
from .inference_http import inference_http_client
from .inference_targets import ADAPTER_STORAGE_NAMES, ResolvedInferenceTarget
from .provider_diagnostics import ModelTurnDiagnostics
from .provider_errors import (
    provider_error_from_response,
    provider_error_from_stream,
)

SessionTextDeltaCallback = Callable[[str, str], Awaitable[None]]

_OPENAI_EXPLICIT_PROMPT_CACHE_MODELS = frozenset(
    {
        "gpt-5.6-sol",
        "gpt-5.6-terra",
        "gpt-6.2-astra",
        "gpt-6.2-sol",
        "gpt-6-luna",
    }
)


@dataclass(slots=True)
class SessionTurnRequest:
    target: ResolvedInferenceTarget
    system: str
    messages: list[dict[str, Any]]
    tools: list[dict[str, Any]]
    state: dict[str, Any] | None = None
    context_generation: int = 1
    prompt_cache_key: str = ""
    # Used only by the bounded compaction operation. Ordinary agent turns leave
    # this unset and therefore have no Athena-owned per-sample output budget.
    max_output_tokens: int | None = None
    parallel_tool_calls: bool = True
    on_text_delta: SessionTextDeltaCallback | None = None
    # OpenAI-compatible Chat Completions transport settings. The adapter owns
    # the reserved wire fields and rejects attempts to override them.
    settings: dict[str, Any] = field(default_factory=dict)
    stream: bool = True
    include_usage: bool = True
    timeout_seconds: float | None = None


@dataclass(slots=True)
class TextContentBlock:
    text: str
    stream_key: str = ""


@dataclass(slots=True)
class ToolCallContentBlock:
    tool_use_id: str
    tool_name: str
    input_json_utf8: bytes
    model_tool_format: str = ""


@dataclass(slots=True)
class ProviderReplayContentBlock:
    adapter: int
    provider_payload_json_utf8: bytes


ModelContentBlock = TextContentBlock | ToolCallContentBlock | ProviderReplayContentBlock


@dataclass(slots=True)
class SessionTurnResponse:
    content: list[ModelContentBlock]
    usage: dict[str, Any]
    state: dict[str, Any] | None = None
    disposition: str = "complete"
    truncation_reason: str = "none"
    active_context_tokens: int = 0
    usage_reported: bool = True
    diagnostics: ModelTurnDiagnostics | None = None
    # Provider-native terminal reason retained for adapters that expose one.
    # Existing worker protobufs intentionally ignore it until routing owns the
    # corresponding public contract.
    finish_reason: str = ""


class SessionModelBackend(Protocol):
    """Normalized session model turn interface."""

    async def run_turn(self, request: SessionTurnRequest) -> SessionTurnResponse: ...


class InferenceAdapterNotSupportedError(RuntimeError):
    """Raised when no backend is wired for an advertised adapter."""


class IncompleteProviderStreamError(RuntimeError):
    """Raised when provider transport ends before its terminal event."""


class ProviderProtocolError(RuntimeError):
    """Raised when a provider event cannot satisfy the canonical turn contract."""


class MalformedToolCallError(ProviderProtocolError):
    """The provider could not produce a valid tool call for this turn."""


def _anthropic_terminal_disposition(stop_reason: str) -> tuple[str, str]:
    if stop_reason in {"end_turn", "tool_use", "stop_sequence", "refusal"}:
        return "complete", "none"
    if stop_reason == "pause_turn":
        return "continue", "none"
    if stop_reason == "max_tokens":
        return "truncated", "output_limit"
    if stop_reason == "model_context_window_exceeded":
        return "truncated", "context_limit"
    raise ProviderProtocolError(f"unsupported Anthropic stop reason: {stop_reason or 'missing'}")


def _normalize_openai_usage(raw_usage: Any) -> dict[str, Any]:
    if not isinstance(raw_usage, dict):
        raise ProviderProtocolError("OpenAI terminal response omitted provider usage")
    usage = dict(raw_usage)
    input_details = usage.get("input_tokens_details")
    output_details = usage.get("output_tokens_details")
    if input_details is not None and not isinstance(input_details, dict):
        raise ProviderProtocolError("OpenAI input token details are not an object")
    if output_details is not None and not isinstance(output_details, dict):
        raise ProviderProtocolError("OpenAI output token details are not an object")
    gross_input = _token_count(usage, "input_tokens", required=True)
    gross_output = _token_count(usage, "output_tokens", required=True)
    cached_tokens = _token_count(input_details or {}, "cached_tokens")
    cache_write_tokens = _token_count(input_details or {}, "cache_write_tokens")
    reasoning_tokens = _token_count(output_details or {}, "reasoning_tokens")
    if cached_tokens > gross_input:
        raise ProviderProtocolError("OpenAI cached input tokens exceed total input tokens")
    if reasoning_tokens > gross_output:
        raise ProviderProtocolError("OpenAI reasoning tokens exceed total output tokens")
    return canonical_token_usage(
        {
            "input_tokens": gross_input - cached_tokens - cache_write_tokens,
            "output_tokens": gross_output,
            "cache_read_tokens": cached_tokens,
            "cache_write_tokens": cache_write_tokens,
            "reasoning_output_tokens": reasoning_tokens,
        }
    )


def _token_count(usage: dict[str, Any], key: str, *, required: bool = False) -> int:
    if key not in usage:
        if required:
            raise ProviderProtocolError(f"provider usage omitted {key}")
        return 0
    value = usage[key]
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ProviderProtocolError(f"provider usage has invalid {key}")
    return value


def canonical_token_usage(raw_usage: Any) -> dict[str, int]:
    """Validate the provider-neutral accounting contract without coercion."""
    if not isinstance(raw_usage, dict):
        raise ProviderProtocolError("provider terminal response omitted usage")
    return {
        "input_tokens": _token_count(raw_usage, "input_tokens", required=True),
        "output_tokens": _token_count(raw_usage, "output_tokens", required=True),
        "cache_read_tokens": _token_count(raw_usage, "cache_read_tokens"),
        "cache_write_tokens": _token_count(raw_usage, "cache_write_tokens"),
        "reasoning_output_tokens": _token_count(raw_usage, "reasoning_output_tokens"),
    }


def _normalize_anthropic_usage(raw_usage: Any) -> dict[str, int]:
    if not isinstance(raw_usage, dict):
        raise ProviderProtocolError("Anthropic terminal response omitted provider usage")
    output_details = raw_usage.get("output_tokens_details")
    if output_details is not None and not isinstance(output_details, dict):
        raise ProviderProtocolError("Anthropic output token details are not an object")
    output_tokens = _token_count(raw_usage, "output_tokens", required=True)
    thinking_tokens = _token_count(output_details or {}, "thinking_tokens")
    if thinking_tokens > output_tokens:
        raise ProviderProtocolError("Anthropic thinking tokens exceed total output tokens")
    return canonical_token_usage(
        {
            "input_tokens": _token_count(raw_usage, "input_tokens", required=True),
            "output_tokens": output_tokens,
            "cache_read_tokens": _token_count(raw_usage, "cache_read_input_tokens"),
            "cache_write_tokens": _token_count(raw_usage, "cache_creation_input_tokens"),
            "reasoning_output_tokens": thinking_tokens,
        }
    )


def _active_context_tokens(usage: dict[str, Any]) -> int:
    canonical = canonical_token_usage(usage)
    return (
        canonical["input_tokens"] + canonical["cache_read_tokens"] + canonical["cache_write_tokens"]
    )


class AnthropicSessionBackend:
    """Anthropic Messages adapter for the session loop."""

    async def run_turn(self, request: SessionTurnRequest) -> SessionTurnResponse:
        usage: dict[str, Any] = {}
        blocks_by_index: dict[int, dict[str, Any]] = {}
        terminal_observed = False
        stop_reason = ""
        messages = _normalize_anthropic_messages(request.messages)
        # Thinking blocks cannot carry an explicit cache breakpoint.
        for message in reversed(messages):
            cacheable = next(
                (
                    block
                    for block in reversed(message["content"])
                    if block["type"] not in {"thinking", "redacted_thinking"}
                ),
                None,
            )
            if cacheable is not None:
                cacheable["cache_control"] = {"type": "ephemeral"}
                break
        max_tokens = request.max_output_tokens or 64_000
        payload: dict[str, Any] = {
            "model": request.target.model_key,
            # The Messages API requires a per-request ceiling. This is an
            # adapter requirement, not an Athena product output limit. A
            # provider length stop is returned as a terminal truncated turn;
            # Athena does not synthesize a "continue output" request.
            "max_tokens": max_tokens,
            "system": [
                {"type": "text", "text": request.system, "cache_control": {"type": "ephemeral"}}
            ],
            "messages": messages,
            "tools": _anthropic_tool_definitions(request.tools),
            "stream": True,
        }
        thinking = request.target.thinking
        if isinstance(thinking, str):
            payload["thinking"] = {"type": "adaptive", "display": "omitted"}
            payload["output_config"] = {"effort": thinking}
        elif thinking is not None:
            if not 1_024 <= thinking < max_tokens:
                raise ProviderProtocolError(
                    "Anthropic budget must be at least 1024 and below max_tokens"
                )
            payload["thinking"] = {
                "type": "enabled",
                "budget_tokens": thinking,
                "display": "omitted",
            }
        if request.tools:
            payload["tool_choice"] = {
                "type": "auto",
                "disable_parallel_tool_use": not request.parallel_tool_calls,
            }

        diagnostics = ModelTurnDiagnostics.start(payload, system_prefix=payload["system"])
        async with (
            inference_http_client(_session_http_timeout()) as client,
            client.stream(
                "POST",
                request.target.endpoint_url,
                headers=request.target.request_headers({"anthropic-version": "2023-06-01"}),
                json=payload,
            ) as response,
        ):
            await _raise_for_status_with_detail(response, provider="anthropic")
            diagnostics.observe_response(response)
            async for raw_event_type, event_payload in _iter_sse_json_events(response):
                event_type = raw_event_type or str(event_payload.get("type") or "")
                if event_type == "message_start":
                    message = event_payload.get("message")
                    if isinstance(message, dict):
                        diagnostics.observe_response(response, message)
                        _merge_usage(usage, message.get("usage"))
                elif event_type == "content_block_start":
                    index = _int(event_payload.get("index"))
                    if index is None:
                        raise ProviderProtocolError(
                            "Anthropic content_block_start omitted its index"
                        )
                    content_block = event_payload.get("content_block")
                    if not isinstance(content_block, dict):
                        raise ProviderProtocolError(
                            "Anthropic content_block_start omitted its content block"
                        )
                    block_type = str(content_block.get("type") or "")
                    if block_type not in {
                        "text",
                        "tool_use",
                        "thinking",
                        "redacted_thinking",
                    }:
                        raise ProviderProtocolError(
                            f"unsupported Anthropic content block: {block_type or 'missing'}"
                        )
                    block_state: dict[str, Any] = deepcopy(content_block)
                    if block_type == "text":
                        block_state["text"] = str(content_block.get("text") or "")
                    elif block_type == "tool_use":
                        block_state["id"] = content_block.get("id")
                        block_state["name"] = content_block.get("name")
                        block_state["input"] = (
                            dict(content_block["input"])
                            if isinstance(content_block.get("input"), dict)
                            else {}
                        )
                        block_state["input_json_buffer"] = ""
                        block_state["has_partial_json"] = False
                    blocks_by_index[index] = block_state
                elif event_type == "content_block_delta":
                    index = _int(event_payload.get("index"))
                    if index is None:
                        raise ProviderProtocolError(
                            "Anthropic content_block_delta omitted its index"
                        )
                    delta = event_payload.get("delta")
                    if not isinstance(delta, dict):
                        raise ProviderProtocolError(
                            "Anthropic content_block_delta omitted its delta"
                        )
                    block_state = blocks_by_index.setdefault(index, {"type": ""})
                    delta_type = str(delta.get("type") or "")
                    if delta_type == "text_delta":
                        text_delta = str(delta.get("text") or "")
                        if not text_delta:
                            continue
                        block_state["type"] = "text"
                        block_state["text"] = str(block_state.get("text") or "") + text_delta
                        if request.on_text_delta is not None:
                            await request.on_text_delta(
                                _anthropic_text_stream_key(index),
                                text_delta,
                            )
                    elif delta_type == "input_json_delta":
                        block_state["type"] = "tool_use"
                        block_state["input_json_buffer"] = str(
                            block_state.get("input_json_buffer") or ""
                        ) + str(delta.get("partial_json") or "")
                        block_state["has_partial_json"] = True
                    elif delta_type == "thinking_delta":
                        if str(block_state.get("type") or "") != "thinking":
                            raise ProviderProtocolError(
                                "Anthropic thinking delta did not belong to a thinking block"
                            )
                        block_state["thinking"] = str(block_state.get("thinking") or "") + str(
                            delta.get("thinking") or ""
                        )
                    elif delta_type == "signature_delta":
                        if str(block_state.get("type") or "") != "thinking":
                            raise ProviderProtocolError(
                                "Anthropic signature delta did not belong to a thinking block"
                            )
                        block_state["signature"] = str(block_state.get("signature") or "") + str(
                            delta.get("signature") or ""
                        )
                    else:
                        raise ProviderProtocolError(
                            f"unsupported Anthropic content delta: {delta_type or 'missing'}"
                        )
                elif event_type == "message_delta":
                    _merge_usage(usage, event_payload.get("usage"))
                    delta = event_payload.get("delta")
                    if isinstance(delta, dict) and delta.get("stop_reason") is not None:
                        stop_reason = str(delta.get("stop_reason") or "").strip()
                elif event_type == "message_stop":
                    terminal_observed = True
                elif event_type == "error":
                    raise provider_error_from_stream(
                        provider="anthropic",
                        payload=event_payload,
                        response=response,
                    )

        if not terminal_observed:
            raise IncompleteProviderStreamError("anthropic stream ended before message_stop")
        disposition, truncation_reason = _anthropic_terminal_disposition(stop_reason)
        diagnostics.observe_usage(
            usage, details=None, read="cache_read_input_tokens", write="cache_creation_input_tokens"
        )
        usage = _normalize_anthropic_usage(usage)
        return SessionTurnResponse(
            content=_anthropic_stream_content_blocks(blocks_by_index),
            usage=usage,
            disposition=disposition,
            truncation_reason=truncation_reason,
            active_context_tokens=_active_context_tokens(usage),
            diagnostics=diagnostics,
        )


class OpenAISessionBackend:
    """OpenAI Responses adapter for the session loop."""

    async def run_turn(self, request: SessionTurnRequest) -> SessionTurnResponse:
        custom_text_input_fields = _custom_text_input_fields(request.tools)
        explicit_prompt_caching = _openai_supports_explicit_prompt_caching(request.target.model_key)
        payload: dict[str, Any] = {
            "model": request.target.model_key,
            "instructions": request.system,
            "tools": [_openai_tool(tool) for tool in request.tools],
            "parallel_tool_calls": request.parallel_tool_calls,
            "stream": True,
            "store": False,
            "include": ["reasoning.encrypted_content"],
        }
        if request.target.thinking is not None:
            payload["reasoning"] = {
                "effort": request.target.thinking,
                "summary": "auto",
                "context": "all_turns",
            }
        if explicit_prompt_caching:
            payload["prompt_cache_options"] = {"mode": "explicit"}
        if request.prompt_cache_key:
            payload["prompt_cache_key"] = request.prompt_cache_key
        if request.max_output_tokens is not None:
            payload["max_output_tokens"] = request.max_output_tokens
        payload["input"] = _openai_history(
            request.messages, explicit_cache_breakpoints=explicit_prompt_caching
        )
        response_id: str | None = None
        usage: dict[str, Any] = {}
        output_items_by_index: dict[int, dict[str, Any]] = {}
        terminal_observed = False
        disposition = "complete"
        truncation_reason = "none"
        diagnostics = ModelTurnDiagnostics.start(payload, system_prefix=payload["instructions"])
        async with (
            inference_http_client(_session_http_timeout()) as client,
            client.stream(
                "POST",
                request.target.endpoint_url,
                headers=request.target.request_headers(),
                json=payload,
            ) as response,
        ):
            await _raise_for_status_with_detail(response, provider="openai")
            diagnostics.observe_response(response)
            async for raw_event_type, event_payload in _iter_sse_json_events(response):
                event_type = raw_event_type or str(event_payload.get("type") or "")
                diagnostics.observe_response(response, event_payload.get("response"))
                if event_type == "response.created":
                    response_info = event_payload.get("response")
                    if isinstance(response_info, dict):
                        response_id = str(response_info.get("id") or response_id or "")
                elif event_type == "response.output_text.delta":
                    delta = str(event_payload.get("delta") or "")
                    if delta and request.on_text_delta is not None:
                        await request.on_text_delta(
                            _openai_text_stream_key(
                                item_id=event_payload.get("item_id"),
                                output_index=event_payload.get("output_index"),
                                content_index=event_payload.get("content_index"),
                            ),
                            delta,
                        )
                elif event_type == "response.output_item.done":
                    item = event_payload.get("item")
                    output_index = _int(event_payload.get("output_index"))
                    if not isinstance(item, dict) or output_index is None:
                        raise ProviderProtocolError(
                            "OpenAI response.output_item.done omitted its indexed item"
                        )
                    output_items_by_index[output_index] = item
                elif event_type == "response.completed":
                    response_info = event_payload.get("response")
                    if not isinstance(response_info, dict):
                        raise ProviderProtocolError(
                            "OpenAI response.completed omitted its response object"
                        )
                    response_id = str(response_info.get("id") or response_id or "")
                    diagnostics.observe_usage(
                        response_info.get("usage"),
                        details="input_tokens_details",
                        read="cached_tokens",
                        write="cache_write_tokens",
                    )
                    usage = _normalize_openai_usage(response_info.get("usage"))
                    terminal_observed = True
                elif event_type == "response.incomplete":
                    response_info = event_payload.get("response")
                    if not isinstance(response_info, dict):
                        raise ProviderProtocolError(
                            "OpenAI response.incomplete omitted its response object"
                        )
                    response_id = str(response_info.get("id") or response_id or "")
                    diagnostics.observe_usage(
                        response_info.get("usage"),
                        details="input_tokens_details",
                        read="cached_tokens",
                        write="cache_write_tokens",
                    )
                    usage = _normalize_openai_usage(response_info.get("usage"))
                    details = response_info.get("incomplete_details")
                    reason = str(details.get("reason") if isinstance(details, dict) else "").strip()
                    if reason != "max_output_tokens":
                        raise ProviderProtocolError(
                            f"unsupported OpenAI incomplete reason: {reason or 'missing'}"
                        )
                    terminal_observed = True
                    disposition = "truncated"
                    truncation_reason = "output_limit"
                elif event_type in {"response.failed", "error"}:
                    raise provider_error_from_stream(
                        provider="openai",
                        payload=event_payload,
                        response=response,
                    )

        if not terminal_observed:
            raise IncompleteProviderStreamError(
                "OpenAI stream ended before response.completed or response.incomplete"
            )
        if not response_id:
            raise ProviderProtocolError("OpenAI terminal response omitted its response id")

        return SessionTurnResponse(
            content=_openai_stream_content_blocks(
                output_items_by_index,
                custom_text_input_fields=custom_text_input_fields,
            ),
            usage=usage,
            disposition=disposition,
            truncation_reason=truncation_reason,
            active_context_tokens=_active_context_tokens(usage),
            diagnostics=diagnostics,
        )


def _openai_tool(tool: dict[str, Any]) -> dict[str, Any]:
    if str(tool.get("type") or "") == "custom":
        return {
            "type": "custom",
            "name": tool["name"],
            "description": tool.get("description") or "",
            "format": tool.get("format") or {"type": "text"},
        }
    return {
        "type": "function",
        "name": tool["name"],
        "description": tool.get("description") or "",
        "parameters": tool.get("input_schema") or {"type": "object", "properties": {}},
    }


def _openai_tool_result(tool_result: dict[str, Any]) -> dict[str, Any]:
    model_tool_format = str(tool_result.get("model_tool_format") or "function")
    if model_tool_format == "custom_text":
        return {
            "type": "custom_tool_call_output",
            "call_id": tool_result.get("tool_use_id"),
            "output": tool_result.get("content", ""),
        }
    return {
        "type": "function_call_output",
        "call_id": tool_result.get("tool_use_id"),
        "output": tool_result.get("content", ""),
    }


def _custom_text_input_fields(tools: list[dict[str, Any]]) -> dict[str, str]:
    fields: dict[str, str] = {}
    for tool in tools:
        if str(tool.get("_athena_input_format") or "") != "custom_text":
            continue
        name = str(tool.get("name") or "").strip()
        if name:
            fields[name] = (
                str(tool.get("_athena_custom_text_input_field") or "input").strip() or "input"
            )
    return fields


def _flush_openai_text(history: list[dict[str, Any]], role: str, text_parts: list[str]) -> None:
    if text_parts:
        history.append({"role": role, "content": "\n".join(text_parts)})
        text_parts.clear()


def _openai_supports_explicit_prompt_caching(model: str) -> bool:
    return model in _OPENAI_EXPLICIT_PROMPT_CACHE_MODELS


def _openai_mark_explicit_cache_boundary(item: dict[str, Any]) -> None:
    field = "content" if item.get("role") == "user" else "output"
    item[field] = [
        {
            "type": "input_text",
            "text": item[field],
            "prompt_cache_breakpoint": {"mode": "explicit"},
        }
    ]


def _openai_history(
    messages: list[dict[str, Any]],
    *,
    explicit_cache_breakpoints: bool = False,
) -> list[dict[str, Any]]:
    """Project durable messages into ordered native Responses input items."""
    history: list[dict[str, Any]] = []
    cacheable_round_ends: dict[int, int] = {}
    round_index = 0
    for message in messages:
        history_start = len(history)
        role = str(message.get("role") or "user")
        if role == "assistant":
            round_index += 1
        content = message.get("content")
        if isinstance(content, str):
            if content.strip():
                history.append({"role": role, "content": content})
                if role == "user":
                    cacheable_round_ends[round_index] = len(history) - 1
            continue
        if not isinstance(content, list):
            continue
        text_parts: list[str] = []

        for block in content:
            if not isinstance(block, dict):
                continue
            block_type = str(block.get("type") or "")
            if block_type == "text":
                text = str(block.get("text") or "").strip()
                if text:
                    text_parts.append(text)
                continue
            _flush_openai_text(history, role, text_parts)
            if block_type == "tool_use":
                model_tool_format = str(block.get("model_tool_format") or "function")
                if model_tool_format == "custom_text":
                    input_value = block.get("input")
                    if isinstance(input_value, dict) and len(input_value) == 1:
                        custom_input = str(next(iter(input_value.values())))
                    else:
                        custom_input = json.dumps(input_value or {}, sort_keys=True)
                    history.append(
                        {
                            "type": "custom_tool_call",
                            "call_id": block.get("id"),
                            "name": block.get("name"),
                            "input": custom_input,
                        }
                    )
                else:
                    history.append(
                        {
                            "type": "function_call",
                            "call_id": block.get("id"),
                            "name": block.get("name"),
                            "arguments": json.dumps(block.get("input") or {}, sort_keys=True),
                        }
                    )
            elif block_type == "tool_result":
                history.append(_openai_tool_result(block))
            elif (
                block_type == "provider_replay"
                and block.get("adapter")
                == (ADAPTER_STORAGE_NAMES[pb.INFERENCE_ADAPTER_OPENAI_RESPONSES])
            ):
                provider_payload = block.get("provider_payload")
                if isinstance(provider_payload, dict):
                    payload_type = str(provider_payload.get("type") or "")
                    if payload_type in {"reasoning", "phase"}:
                        history.append(deepcopy(provider_payload))
        _flush_openai_text(history, role, text_parts)

        if len(history) > history_start:
            last_item = history[-1]
            if (
                last_item.get("role") == "user"
                and isinstance(last_item.get("content"), str)
                and last_item["content"]
            ) or (
                last_item.get("type") in {"function_call_output", "custom_tool_call_output"}
                and isinstance(last_item.get("output"), str)
                and last_item["output"]
            ):
                cacheable_round_ends[round_index] = len(history) - 1

    if explicit_cache_breakpoints:
        # A tool result and its context update share a sample boundary.
        for index in list(cacheable_round_ends.values())[-2:]:
            _openai_mark_explicit_cache_boundary(history[index])
    return history


def get_session_backend(target: ResolvedInferenceTarget) -> SessionModelBackend:
    """Resolve a backend from the exact typed adapter on the assignment."""
    if target.adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES:
        return AnthropicSessionBackend()
    if target.adapter == pb.INFERENCE_ADAPTER_OPENAI_RESPONSES:
        return OpenAISessionBackend()
    if target.adapter == pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS:
        # Import lazily because the transport consumes the normalized request
        # types defined in this module.
        from .openai_chat_completions import OpenAIChatCompletionsTransport

        return OpenAIChatCompletionsTransport()
    raise InferenceAdapterNotSupportedError(
        f"Inference adapter {target.adapter} is not wired in the worker"
    )


def _normalize_anthropic_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    for message in messages:
        role = str(message.get("role") or "user")
        content = _anthropic_message_content(message.get("content"))
        if not content:
            continue
        if normalized and normalized[-1]["role"] == role:
            normalized[-1]["content"].extend(content)
        else:
            normalized.append({"role": role, "content": content})
    return normalized


def _anthropic_message_content(content: Any) -> list[dict[str, Any]]:
    if isinstance(content, str):
        text = content.strip()
        return [{"type": "text", "text": text}] if text else []
    if not isinstance(content, list):
        return []

    blocks: list[dict[str, Any]] = []
    for block in content:
        if not isinstance(block, dict):
            continue
        block_type = str(block.get("type") or "")
        if block_type == "text":
            text = str(block.get("text") or "").strip()
            if text:
                blocks.append({"type": "text", "text": text})
        elif block_type == "tool_use":
            blocks.append(
                {
                    "type": "tool_use",
                    "id": block.get("id"),
                    "name": block.get("name"),
                    "input": block.get("input") or {},
                }
            )
        elif block_type == "tool_result":
            blocks.append(
                {
                    "type": "tool_result",
                    "tool_use_id": block.get("tool_use_id"),
                    "content": block.get("content", ""),
                    "is_error": bool(block.get("is_error")),
                }
            )
        elif (
            block_type == "provider_replay"
            and block.get("adapter")
            == (ADAPTER_STORAGE_NAMES[pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES])
        ):
            provider_payload = block.get("provider_payload")
            if isinstance(provider_payload, dict):
                payload_type = str(provider_payload.get("type") or "")
                if payload_type in {"thinking", "redacted_thinking"}:
                    blocks.append(deepcopy(provider_payload))
    return blocks


async def _raise_for_status_with_detail(response: httpx.Response, *, provider: str) -> None:
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise await provider_error_from_response(provider=provider, response=response) from exc


def _session_http_timeout() -> httpx.Timeout:
    return httpx.Timeout(
        connect=10.0,
        write=30.0,
        pool=10.0,
        read=None,
    )


async def _iter_sse_json_events(
    response: httpx.Response,
) -> AsyncIterator[tuple[str, dict[str, Any]]]:
    async for event_type, data in _iter_sse_events(response):
        if data == "[DONE]":
            break
        try:
            payload = json.loads(data)
        except json.JSONDecodeError as exc:
            raise IncompleteProviderStreamError(
                "provider stream emitted malformed JSON before terminal completion"
            ) from exc
        if not isinstance(payload, dict):
            raise IncompleteProviderStreamError(
                "provider stream emitted a non-object event before terminal completion"
            )
        resolved_event_type = event_type or str(payload.get("type") or "")
        yield resolved_event_type, payload


async def _iter_sse_events(response: httpx.Response) -> AsyncIterator[tuple[str, str]]:
    event_type = ""
    data_lines: list[str] = []
    async for raw_line in response.aiter_lines():
        line = raw_line.rstrip("\r")
        if not line:
            if data_lines:
                yield event_type, "\n".join(data_lines)
            event_type = ""
            data_lines = []
            continue
        if line.startswith(":"):
            continue
        if line.startswith("event:"):
            event_type = line[6:].strip()
            continue
        if line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
    if data_lines:
        yield event_type, "\n".join(data_lines)


def _anthropic_stream_content_blocks(
    blocks_by_index: dict[int, dict[str, Any]],
) -> list[ModelContentBlock]:
    content_blocks: list[ModelContentBlock] = []
    for index in sorted(blocks_by_index):
        block = blocks_by_index[index]
        block_type = str(block.get("type") or "")
        if block_type == "text":
            text = str(block.get("text") or "").strip()
            if text:
                content_blocks.append(
                    TextContentBlock(
                        text=text,
                        stream_key=_anthropic_text_stream_key(index),
                    )
                )
        elif block_type == "tool_use":
            content_blocks.append(
                ToolCallContentBlock(
                    tool_use_id=str(block.get("id") or ""),
                    tool_name=str(block.get("name") or ""),
                    input_json_utf8=_anthropic_tool_use_input_json(block),
                )
            )
        elif block_type in {"thinking", "redacted_thinking"}:
            content_blocks.append(
                ProviderReplayContentBlock(
                    adapter=pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
                    provider_payload_json_utf8=_provider_object_json_bytes(block),
                )
            )
    return content_blocks


def _openai_stream_content_blocks(
    output_items_by_index: dict[int, dict[str, Any]],
    *,
    custom_text_input_fields: dict[str, str] | None = None,
) -> list[ModelContentBlock]:
    custom_text_input_fields = custom_text_input_fields or {}
    content_blocks: list[ModelContentBlock] = []
    for output_index in sorted(output_items_by_index):
        item = output_items_by_index[output_index]
        item_type = str(item.get("type") or "")
        if item_type == "message":
            item_id = item.get("id")
            content_items = item.get("content")
            if not isinstance(content_items, list):
                raise ProviderProtocolError("OpenAI message output content is not a list")
            for content_index, content in enumerate(content_items):
                if not isinstance(content, dict):
                    raise ProviderProtocolError("OpenAI message output block is not an object")
                content_type = str(content.get("type") or "")
                if content_type == "refusal":
                    text = str(content.get("refusal") or "").strip()
                elif content_type in {"output_text", "text"}:
                    text = str(content.get("text") or "").strip()
                else:
                    raise ProviderProtocolError(
                        f"unsupported OpenAI message output block: {content_type or 'missing'}"
                    )
                if not text:
                    continue
                content_blocks.append(
                    TextContentBlock(
                        text=text,
                        stream_key=_openai_text_stream_key(
                            item_id=item_id,
                            output_index=output_index,
                            content_index=content_index,
                        ),
                    )
                )
        elif item_type == "function_call":
            content_blocks.append(
                ToolCallContentBlock(
                    tool_use_id=str(item.get("call_id") or item.get("id") or ""),
                    tool_name=str(item.get("name") or ""),
                    input_json_utf8=_provider_json_bytes(item.get("arguments")),
                )
            )
        elif item_type == "custom_tool_call":
            tool_name = str(item.get("name") or "")
            input_field = custom_text_input_fields.get(tool_name, "input")
            content_blocks.append(
                ToolCallContentBlock(
                    tool_use_id=str(item.get("call_id") or item.get("id") or ""),
                    tool_name=tool_name,
                    input_json_utf8=_provider_json_bytes(
                        {input_field: str(item.get("input") or "")}
                    ),
                    model_tool_format="custom_text",
                )
            )
        elif item_type in {"reasoning", "phase"}:
            content_blocks.append(
                ProviderReplayContentBlock(
                    adapter=pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
                    provider_payload_json_utf8=_provider_object_json_bytes(item),
                )
            )
        else:
            raise ProviderProtocolError(f"unsupported OpenAI output item: {item_type or 'missing'}")
    return content_blocks


def _provider_json_bytes(value: Any) -> bytes:
    """Keep provider-supplied argument JSON raw; serialize object fallbacks only."""
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, dict):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return b""


def _provider_object_json_bytes(value: Any) -> bytes:
    if not isinstance(value, dict):
        raise ProviderProtocolError("provider replay payload is not an object")
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _anthropic_tool_use_input_json(block: dict[str, Any]) -> bytes:
    raw_input = block.get("input_json_buffer")
    if isinstance(raw_input, str) and raw_input:
        return raw_input.encode("utf-8")
    return _provider_json_bytes(block.get("input"))


def _merge_usage(target: dict[str, Any], update: Any) -> None:
    if not isinstance(update, dict):
        return
    for key, value in update.items():
        if isinstance(value, dict) and isinstance(target.get(key), dict):
            merged = dict(target[key])
            merged.update(value)
            target[key] = merged
        else:
            target[key] = value


def _anthropic_text_stream_key(index: int) -> str:
    return f"anthropic:text:{index}"


def _openai_text_stream_key(
    *,
    item_id: Any,
    output_index: Any,
    content_index: Any,
) -> str:
    if isinstance(item_id, str) and item_id.strip():
        base = item_id.strip()
    else:
        resolved_output_index = _int(output_index)
        base = f"output:{resolved_output_index if resolved_output_index is not None else 0}"
    resolved_content_index = _int(content_index)
    return (
        f"openai:{base}:content:"
        f"{resolved_content_index if resolved_content_index is not None else 0}"
    )


def _int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except (TypeError, ValueError):
            return None
    return None
