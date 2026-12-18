#!/usr/bin/env python3
"""Live Vertex OpenAI-compatible Chat Completions smoke test.

Runs one non-streaming text request, one streaming text request, and one
streamed tool-call request through the runtime-worker transport. It prints only
endpoint/model/result metadata; the ADC bearer token is never printed.
Production workers do not load ADC: this standalone smoke mints the same
short-lived bearer value that Rust supplies in an assignment-scoped target.

Claude-on-Vertex is intentionally not exercised here. Claude uses the
publisher-model ``:rawPredict``/``:streamRawPredict`` endpoints, the Anthropic
Messages body (including ``anthropic_version: vertex-2023-10-16``), and
Anthropic SSE events. Supporting it requires a separate Anthropic-on-Vertex
wire adapter;
Claude responses must not be passed through the Chat Completions parser.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from typing import Any

from athena_runtime_worker._pb import pb
from athena_runtime_worker.credentials import GoogleAdcBearerToken
from athena_runtime_worker.inference_targets import ResolvedInferenceTarget
from athena_runtime_worker.openai_chat_completions import OpenAIChatCompletionsTransport
from athena_runtime_worker.providers import (
    ProviderReplayContentBlock,
    SessionTurnRequest,
    TextContentBlock,
    ToolCallContentBlock,
)

_DEFAULT_LOCATION = "global"
_DEFAULT_MODEL = "google/gemini-3.5-flash"


def _args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--project",
        default=os.getenv("GOOGLE_CLOUD_PROJECT", ""),
        help="Google Cloud project (or GOOGLE_CLOUD_PROJECT)",
    )
    parser.add_argument(
        "--location",
        default=os.getenv("GOOGLE_CLOUD_LOCATION", _DEFAULT_LOCATION),
        help="Vertex location (or GOOGLE_CLOUD_LOCATION; default: global)",
    )
    parser.add_argument(
        "--model",
        default=os.getenv("GOOGLE_CLOUD_MODEL", _DEFAULT_MODEL),
        help="Provider-qualified model id (or GOOGLE_CLOUD_MODEL)",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=180.0,
        help="Smoke-only whole-request deadline",
    )
    return parser.parse_args()


def _base_url(project: str, location: str) -> str:
    host = (
        "aiplatform.googleapis.com"
        if location == "global"
        else f"{location}-aiplatform.googleapis.com"
    )
    return f"https://{host}/v1/projects/{project}/locations/{location}/endpoints/openapi"


def _summary(result: Any) -> dict[str, Any]:
    text = "".join(block.text for block in result.content if isinstance(block, TextContentBlock))
    tool_calls = [
        {
            "name": block.tool_name,
            "arguments": json.loads(block.input_json_utf8),
        }
        for block in result.content
        if isinstance(block, ToolCallContentBlock)
    ]
    return {
        "finish_reason": result.finish_reason,
        "text": text,
        "tool_calls": tool_calls,
        "usage": result.usage if result.usage_reported else None,
    }


def _assistant_tool_history(result: Any) -> tuple[list[dict[str, Any]], ToolCallContentBlock]:
    blocks: list[dict[str, Any]] = []
    selected_call: ToolCallContentBlock | None = None
    replay_seen = False
    for block in result.content:
        if isinstance(block, TextContentBlock):
            blocks.append({"type": "text", "text": block.text})
        elif isinstance(block, ToolCallContentBlock):
            if selected_call is not None:
                raise RuntimeError("smoke expected exactly one tool call")
            selected_call = block
            blocks.append(
                {
                    "type": "tool_use",
                    "id": block.tool_use_id,
                    "name": block.tool_name,
                    "input": json.loads(block.input_json_utf8),
                }
            )
        elif isinstance(block, ProviderReplayContentBlock):
            replay_seen = True
            blocks.append(
                {
                    "type": "provider_replay",
                    "adapter": "openai_chat_completions",
                    "provider_payload": json.loads(block.provider_payload_json_utf8),
                }
            )
    if selected_call is None:
        raise RuntimeError("Vertex model completed without the required tool call")
    if not replay_seen:
        raise RuntimeError("Vertex tool call omitted required opaque continuation metadata")
    return blocks, selected_call


async def _run(args: argparse.Namespace) -> None:
    project = args.project.strip()
    location = args.location.strip()
    model = args.model.strip()
    if not project:
        raise SystemExit("GOOGLE_CLOUD_PROJECT or --project is required")
    if not location:
        raise SystemExit("GOOGLE_CLOUD_LOCATION or --location is required")
    if not model:
        raise SystemExit("GOOGLE_CLOUD_MODEL or --model is required")
    if "/" not in model:
        model = f"google/{model}"

    endpoint_url = _base_url(project, location) + "/chat/completions"
    credential = await GoogleAdcBearerToken().get_token()
    target = ResolvedInferenceTarget(
        route_id="vertex-smoke",
        adapter=pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
        endpoint_url=endpoint_url,
        model_key=model,
        auth_scheme=pb.INFERENCE_AUTH_SCHEME_BEARER,
        ephemeral_credential=credential,
    )
    transport = OpenAIChatCompletionsTransport()
    common = {
        "target": target,
        "system": "",
        "timeout_seconds": args.timeout_seconds,
        "settings": {"temperature": 0},
    }

    non_streaming = await transport.run_turn(
        SessionTurnRequest(
            **common,
            stream=False,
            messages=[{"role": "user", "content": "Reply with exactly: nonstream-ok"}],
            tools=[],
        )
    )

    streamed_deltas: list[str] = []

    async def on_delta(_stream_key: str, delta: str) -> None:
        streamed_deltas.append(delta)

    streaming = await transport.run_turn(
        SessionTurnRequest(
            **common,
            stream=True,
            messages=[{"role": "user", "content": "Reply with exactly: stream-ok"}],
            tools=[],
            on_text_delta=on_delta,
        )
    )

    tool_settings = {
        **common["settings"],
        "tool_choice": "required",
        "extra_body": {"google": {"stream_function_call_arguments": True}},
    }
    tool_definition = {
        "name": "lookup_weather",
        "description": "Return weather for one city.",
        "input_schema": {
            "type": "object",
            "properties": {
                "city": {"type": "string"},
                "unit": {
                    "type": "string",
                    "enum": ["celsius", "fahrenheit"],
                },
            },
            "required": ["city", "unit"],
            "additionalProperties": False,
        },
    }
    tool_prompt = "Call lookup_weather for Boston with unit celsius. Do not answer in prose."
    tool_call = await transport.run_turn(
        SessionTurnRequest(
            **{**common, "settings": tool_settings},
            stream=True,
            messages=[
                {
                    "role": "user",
                    "content": tool_prompt,
                }
            ],
            tools=[tool_definition],
        )
    )

    tool_summary = _summary(tool_call)
    assistant_history, selected_call = _assistant_tool_history(tool_call)
    tool_continuation = await transport.run_turn(
        SessionTurnRequest(
            **common,
            stream=False,
            messages=[
                {"role": "user", "content": tool_prompt},
                {"role": "assistant", "content": assistant_history},
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": selected_call.tool_use_id,
                            "content": "18 degrees Celsius and sunny",
                        }
                    ],
                },
            ],
            tools=[tool_definition],
        )
    )
    continuation_summary = _summary(tool_continuation)
    if tool_continuation.finish_reason != "stop" or not continuation_summary["text"]:
        raise RuntimeError("Vertex did not complete after replaying the tool result")
    report = {
        "endpoint": endpoint_url,
        "model": model,
        "non_streaming": _summary(non_streaming),
        "streaming": {
            **_summary(streaming),
            "delta_count": len(streamed_deltas),
        },
        "tool_call": tool_summary,
        "tool_continuation": continuation_summary,
        "tool_call_worked": True,
        "tool_continuation_worked": True,
    }
    print(json.dumps(report, indent=2, sort_keys=True))


def main() -> None:
    asyncio.run(_run(_args()))


if __name__ == "__main__":
    main()
