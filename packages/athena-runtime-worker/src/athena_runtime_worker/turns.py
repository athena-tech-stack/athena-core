"""Mapping between the ModelTurn gRPC contract and the provider backends.

Decodes a `ModelTurnSpec` into the provider `SessionTurnRequest`, runs the
backend (streaming text deltas through the supplied callback), and encodes the
`SessionTurnResponse` back into a `ModelTurnResult`. Also classifies provider
failures into the typed `ErrorInfo` the gateway forwards.
"""

from __future__ import annotations

from typing import Any

import httpx

from . import providers
from ._pb import pb
from .context import CompiledContext
from .failures import error_info, failure_pb
from .inference_http import InferenceDestinationError
from .inference_targets import ResolvedInferenceTarget
from .json_objects import encode_json_object
from .provider_errors import (
    ProviderHttpError,
    safe_diagnostic_field,
    safe_diagnostic_message,
)


def build_session_turn_request(
    spec: pb.ModelTurnSpec,
    target: ResolvedInferenceTarget,
    compiled: CompiledContext,
    provider_state: dict[str, Any] | None,
    on_text_delta: providers.SessionTextDeltaCallback | None,
) -> providers.SessionTurnRequest:
    return providers.SessionTurnRequest(
        target=target,
        system=compiled.system_prompt,
        messages=compiled.messages,
        tools=compiled.tools,
        state=provider_state,
        context_generation=int(spec.context_inputs.context_generation),
        prompt_cache_key=spec.prompt_cache_key,
        parallel_tool_calls=True,
        on_text_delta=on_text_delta,
    )


def _token_usage(usage: dict[str, Any]) -> pb.TokenUsage:
    canonical = providers.canonical_token_usage(usage)
    return pb.TokenUsage(
        input_tokens=canonical["input_tokens"],
        output_tokens=canonical["output_tokens"],
        cache_read_tokens=canonical["cache_read_tokens"],
        cache_write_tokens=canonical["cache_write_tokens"],
        reasoning_output_tokens=canonical["reasoning_output_tokens"],
    )


def session_turn_response_to_proto(response: providers.SessionTurnResponse) -> pb.ModelTurnResult:
    disposition = {
        "complete": pb.MODEL_TURN_DISPOSITION_COMPLETE,
        "continue": pb.MODEL_TURN_DISPOSITION_CONTINUE,
        "truncated": pb.MODEL_TURN_DISPOSITION_TRUNCATED,
    }.get(response.disposition)
    truncation_reason = {
        "none": pb.TRUNCATION_REASON_NONE,
        "output_limit": pb.TRUNCATION_REASON_OUTPUT_LIMIT,
        "context_limit": pb.TRUNCATION_REASON_CONTEXT_LIMIT,
    }.get(response.truncation_reason)
    if disposition is None or truncation_reason is None:
        raise providers.ProviderProtocolError("provider returned an unknown terminal disposition")
    if (
        isinstance(response.active_context_tokens, bool)
        or not isinstance(response.active_context_tokens, int)
        or response.active_context_tokens < 0
    ):
        raise providers.ProviderProtocolError(
            "provider returned invalid active context token usage"
        )
    result = pb.ModelTurnResult(
        usage=_token_usage(response.usage or {}),
        disposition=disposition,
        truncation_reason=truncation_reason,
        active_context_tokens=response.active_context_tokens,
    )
    if response.diagnostics is not None:
        observed = response.diagnostics
        result.diagnostics.CopyFrom(
            pb.ModelTurnDiagnostics(
                request_model_key=observed.request_model_key,
                request_started_at_unix_ms=observed.request_started_at_unix_ms,
                system_prefix_sha256=observed.system_prefix_sha256,
                tool_schema_sha256=observed.tool_schema_sha256,
                tool_count=observed.tool_count,
                usage_reported=observed.usage_reported,
                cache_read_tokens_reported=observed.cache_read_tokens_reported,
                cache_write_tokens_reported=observed.cache_write_tokens_reported,
                provider_request_id=observed.provider_request_id,
                provider_response_id=observed.provider_response_id,
                response_model_key=observed.response_model_key,
            )
        )
    for block in response.content:
        if isinstance(block, providers.TextContentBlock):
            result.content_blocks.append(
                pb.ModelContentBlock(
                    text=pb.ModelTextBlock(
                        text=block.text,
                        stream_key=block.stream_key,
                    )
                )
            )
        elif isinstance(block, providers.ToolCallContentBlock):
            result.content_blocks.append(
                pb.ModelContentBlock(
                    tool_call=pb.ModelToolCall(
                        tool_use_id=block.tool_use_id,
                        tool_name=block.tool_name,
                        input_json_utf8=block.input_json_utf8,
                        model_tool_format=block.model_tool_format,
                    )
                )
            )
        elif isinstance(block, providers.ProviderReplayContentBlock):
            result.content_blocks.append(
                pb.ModelContentBlock(
                    provider_replay=pb.ModelProviderReplayBlock(
                        adapter=block.adapter,
                        provider_payload_json_utf8=block.provider_payload_json_utf8,
                    )
                )
            )
        else:
            raise providers.ProviderProtocolError("provider returned an unknown content block")
    if response.state is not None:
        result.provider_state.CopyFrom(encode_json_object(response.state))
    return result


async def run_model_turn(
    spec: pb.ModelTurnSpec,
    target: ResolvedInferenceTarget,
    compiled: CompiledContext,
    provider_state: dict[str, Any] | None,
    on_text_delta: providers.SessionTextDeltaCallback | None,
) -> pb.ModelTurnResult:
    backend = providers.get_session_backend(target)
    request = build_session_turn_request(spec, target, compiled, provider_state, on_text_delta)
    response = await backend.run_turn(request)
    return session_turn_response_to_proto(response)


def classify_provider_error(exc: BaseException) -> pb.ErrorInfo:
    """Map a turn failure to the typed ErrorInfo the control plane routes on."""
    message = safe_diagnostic_message(str(exc)) or exc.__class__.__name__
    if isinstance(
        exc,
        (
            providers.InferenceAdapterNotSupportedError,
            providers.AnthropicToolSchemaProjectionError,
        ),
    ):
        return error_info(
            certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
            kind=failure_pb.FAILURE_KIND_INTERNAL,
            code="worker_internal",
            message=message,
        )
    if isinstance(exc, providers.IncompleteProviderStreamError):
        return error_info(
            certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
            kind=failure_pb.FAILURE_KIND_UNAVAILABLE,
            code="provider_incomplete_stream",
            message=message,
            retryable=True,
        )
    if isinstance(exc, providers.ProviderProtocolError):
        return error_info(
            certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
            kind=failure_pb.FAILURE_KIND_FAILED_PRECONDITION,
            code=(
                "provider_malformed_tool_call"
                if isinstance(exc, providers.MalformedToolCallError)
                else "provider_protocol"
            ),
            message=message,
        )
    if isinstance(exc, InferenceDestinationError):
        return error_info(
            certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
            kind=failure_pb.FAILURE_KIND_FAILED_PRECONDITION,
            code="inference_destination_rejected",
            message=message,
        )
    if isinstance(exc, httpx.TimeoutException):
        return error_info(
            certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
            kind=failure_pb.FAILURE_KIND_UNAVAILABLE,
            code="provider_timeout",
            message=message or "provider request timed out",
            retryable=True,
        )
    if isinstance(exc, httpx.TransportError):
        return error_info(
            certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
            kind=failure_pb.FAILURE_KIND_UNAVAILABLE,
            code="provider_error",
            message=message,
            retryable=True,
        )
    if isinstance(exc, ProviderHttpError):
        if exc.is_context_limit:
            kind = failure_pb.FAILURE_KIND_RESOURCE_EXHAUSTED
            code = "provider_context_limit"
        elif exc.is_auth_error:
            kind = failure_pb.FAILURE_KIND_UNAUTHENTICATED
            code = "provider_auth"
        else:
            kind = failure_pb.FAILURE_KIND_UNAVAILABLE
            code = "provider_error"
        return error_info(
            certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
            kind=kind,
            code=code,
            message=message,
            retryable=exc.retryable and not exc.is_context_limit,
            provider_status=exc.status_code or 0,
            provider=safe_diagnostic_field(exc.provider),
            provider_request_id=safe_diagnostic_field(exc.request_id),
            provider_error_type=safe_diagnostic_field(exc.error_type),
            provider_error_code=safe_diagnostic_field(exc.error_code),
        )
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        auth = status in (401, 403)
        return error_info(
            certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
            kind=(
                failure_pb.FAILURE_KIND_UNAUTHENTICATED
                if auth
                else failure_pb.FAILURE_KIND_UNAVAILABLE
            ),
            code="provider_auth" if auth else "provider_error",
            message=message,
            retryable=status == 429 or status >= 500,
            provider_status=status,
        )
    return error_info(
        certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
        kind=failure_pb.FAILURE_KIND_INTERNAL,
        code="provider_error",
        message=message,
    )


def context_compile_error(exc: BaseException) -> pb.ErrorInfo:
    """Build the bounded diagnostic for a provider-context compilation failure."""
    detail = safe_diagnostic_message(str(exc)) or exc.__class__.__name__
    return error_info(
        certainty=failure_pb.FAILURE_CERTAINTY_KNOWN,
        kind=failure_pb.FAILURE_KIND_FAILED_PRECONDITION,
        code="context_compile_error",
        message=safe_diagnostic_message(f"context compile failed: {detail}"),
    )
