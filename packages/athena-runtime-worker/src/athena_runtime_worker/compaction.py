"""Worker-side transcript compaction planning and summary generation.

The worker owns provider calls and replay projection. Rust supplies policy,
persists the returned checkpoint, and remains the sole durable-state owner.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any

from . import context, providers
from ._pb import pb
from .context_projection import BYTES_PER_ESTIMATED_TOKEN
from .inference_targets import target_from_spec
from .json_objects import decode_json_object

RAW_TAIL_TOKEN_LIMIT = 8_000
COMPACTION_INPUT_OVERHEAD_BYTES = 512

SUMMARY_PROMPT = (
    "You are Athena's internal session compactor. Produce a continuation handoff for the "
    "same session after context loss.\n\n"
    "Do not write a short recap. Preserve enough operational detail that the session can "
    "continue without re-reading files unless verification is genuinely needed.\n\n"
    "Return plain text with these sections:\n"
    "- User goal and latest instruction\n"
    "- Current task state\n"
    "- Relevant files, paths, IDs, and config keys\n"
    "- Changes already made\n"
    "- Commands or tools already run and their outcomes\n"
    "- Failed attempts and error messages\n"
    "- Important decisions, constraints, approvals, and pending questions\n"
    "- Current repo, workflow, run, daemon, or session state\n"
    "- Exact next step\n\n"
    'If a section has no known facts, write "None known". Do not invent actions. '
    "Prefer concrete file names, IDs, config keys, error text, and observed outcomes over "
    "general prose. Do not mention that compaction happened or apologize for lost context."
)


@dataclass(slots=True)
class CompactionPlan:
    messages: list[dict[str, Any]]
    covers_through_seq: int
    source_message_count: int
    tail_message_count: int
    preserved_recent_message_count: int
    input_shrunk: bool = False


class OversizedUserMessageError(ValueError):
    """The unfinished tail is one user message that cannot fit verbatim."""


def _summary_message(inputs: Any) -> dict[str, Any] | None:
    if not inputs.HasField("latest_summary"):
        return None
    payload = decode_json_object(inputs.latest_summary)
    text = context._compaction_summary_text(payload)
    return {"role": "user", "content": text} if text else None


def _serialized_message_bytes(messages: list[dict[str, Any]]) -> int:
    return len(
        json.dumps(
            messages,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
            ensure_ascii=False,
        ).encode()
    )


def _compaction_units(
    messages: list[context.ProjectedTranscriptMessage],
) -> list[list[context.ProjectedTranscriptMessage]]:
    """Split between user requests and after each completed model round."""
    units: list[list[context.ProjectedTranscriptMessage]] = []
    current: list[context.ProjectedTranscriptMessage] = []
    for message in messages:
        if message.starts_conversation_turn and any(
            entry.starts_conversation_turn for entry in current
        ):
            units.append(current)
            current = []
        current.append(message)
        if message.completes_model_round:
            units.append(current)
            current = []
    if current:
        units.append(current)
    return units


def _flatten_units(
    units: list[list[context.ProjectedTranscriptMessage]],
) -> list[context.ProjectedTranscriptMessage]:
    return [message for unit in units for message in unit]


def _provider_messages(
    entries: list[context.ProjectedTranscriptMessage],
) -> list[dict[str, Any]]:
    return [entry.message for entry in entries]


def _initial_raw_tail(
    messages: list[context.ProjectedTranscriptMessage],
) -> list[context.ProjectedTranscriptMessage] | None:
    """Keep the largest recent suffix under 8k without splitting a model round."""
    units = _compaction_units(messages)
    byte_budget = RAW_TAIL_TOKEN_LIMIT * BYTES_PER_ESTIMATED_TOKEN
    selected: list[list[context.ProjectedTranscriptMessage]] = []
    for unit in reversed(units):
        candidate = [unit, *selected]
        if _serialized_message_bytes(_provider_messages(_flatten_units(candidate))) > byte_budget:
            break
        selected = candidate

    if selected:
        if len(selected) == len(units):
            if len(units) == 1:
                if units[0][-1].completes_model_round:
                    return []
                return None
            selected.pop(0)
        return _flatten_units(selected)
    if not units:
        return []

    unfinished = units[-1]
    if not unfinished[-1].completes_model_round:
        oversized_user_messages = [
            entry
            for entry in unfinished
            if entry.starts_conversation_turn
            and _serialized_message_bytes([entry.message]) > byte_budget
        ]
        if oversized_user_messages:
            raise OversizedUserMessageError
        return None

    # A completed round can be summarized in full, leaving no raw tail.
    return []


def _projected_suffix_cut_index(
    decoded: list[context.DecodedTranscriptItem],
    target_tail: list[context.ProjectedTranscriptMessage],
) -> int | None:
    for candidate in range(len(decoded), -1, -1):
        if context.project_decoded_entries(decoded[candidate:]) == target_tail:
            return candidate
    return None


def _projected_prefix_cut_index(
    decoded: list[context.DecodedTranscriptItem],
    target_prefix: list[context.ProjectedTranscriptMessage],
    maximum: int,
) -> int | None:
    for candidate in range(maximum, -1, -1):
        if context.project_decoded_entries(decoded[:candidate]) == target_prefix:
            return candidate
    return None


def _bounded_compaction_messages(
    messages: list[dict[str, Any]], max_input_tokens: int
) -> tuple[list[dict[str, Any]], bool] | None:
    if max_input_tokens <= 0:
        return None
    # Rust and Python share the generated four-UTF-8-bytes-per-token estimate.
    # Reserve the compactor instructions inside the same ceiling.
    char_budget = (
        max_input_tokens * BYTES_PER_ESTIMATED_TOKEN
        - len(SUMMARY_PROMPT.encode())
        - COMPACTION_INPUT_OVERHEAD_BYTES
    )
    if char_budget <= 0:
        return None
    bounded = json.loads(json.dumps(messages))
    if _serialized_message_bytes(bounded) <= char_budget:
        return bounded, False

    # Never truncate or omit content that the checkpoint claims to cover.
    # Provider context rejection retries by lowering the durable cutoff so one
    # newest whole unit remains in the raw transcript instead.
    return None


def plan_compaction(inputs: Any, spec: pb.CompactionSpec) -> CompactionPlan | None:
    items = list(inputs.transcript_items)
    decoded = context.decode_transcript_items(items)
    tail_messages = context.project_decoded_entries(decoded)
    summary_message = _summary_message(inputs)
    target_tail = _initial_raw_tail(tail_messages)
    if target_tail is None:
        return None
    base_cut_index = _projected_suffix_cut_index(decoded, target_tail)
    if base_cut_index is None or base_cut_index <= 0:
        return None

    base_summary_messages = context.project_decoded_entries(decoded[:base_cut_index])
    summary_units = _compaction_units(base_summary_messages)
    deferred_count = int(spec.additional_history_units_to_defer)
    latest_summary = (
        decode_json_object(inputs.latest_summary) if inputs.HasField("latest_summary") else {}
    )
    while deferred_count < len(summary_units):
        target_summary_messages = _flatten_units(
            summary_units[: len(summary_units) - deferred_count]
        )
        cut_index = _projected_prefix_cut_index(
            decoded,
            target_summary_messages,
            base_cut_index,
        )
        if cut_index is None or cut_index <= 0:
            return None

        summary_items = items[:cut_index]
        summary_messages = _provider_messages(target_summary_messages)
        if summary_message is not None:
            summary_messages.insert(0, summary_message)
        bounded = _bounded_compaction_messages(summary_messages, int(spec.max_input_tokens))
        if bounded is not None:
            bounded_messages, input_shrunk = bounded
            covers = max(
                [int(item.seq) for item in summary_items]
                + [int(latest_summary.get("covers_through_seq", 0) or 0)]
            )
            return CompactionPlan(
                messages=bounded_messages,
                covers_through_seq=covers,
                source_message_count=len(summary_messages),
                tail_message_count=len(tail_messages),
                preserved_recent_message_count=len(
                    context.project_decoded_entries(decoded[cut_index:])
                ),
                input_shrunk=input_shrunk or deferred_count > 0,
            )
        # The local conservative bound uses the same coverage-safe retry as a
        # provider context rejection: keep the newest compactable whole unit
        # raw, lower the cutoff, and retry. Never shorten claimed content.
        deferred_count += 1

    # Keep at least one newly covered whole unit. Otherwise the checkpoint
    # would advance while summarizing only its prior summary.
    return None


async def run_compaction(
    spec: pb.CompactionSpec,
) -> pb.CompactionResult:
    if not spec.HasField("context_inputs"):
        raise ValueError("compaction assignment is missing context_inputs")
    if spec.context_inputs.context_generation < 1:
        raise ValueError("compaction assignment has no valid context generation")
    target = target_from_spec(spec, assignment="compaction")
    if spec.max_output_tokens < 1:
        raise ValueError("compaction assignment has no output-token budget")
    if spec.max_input_tokens < 1:
        raise ValueError("compaction assignment has no input-token budget")
    inputs = spec.context_inputs
    try:
        plan = await asyncio.to_thread(plan_compaction, inputs, spec)
    except OversizedUserMessageError:
        return pb.CompactionResult(
            compacted=False,
            strategy="oversized_user_message",
        )
    if plan is None:
        return pb.CompactionResult(
            compacted=False,
            strategy="no_safe_boundary",
        )

    backend = providers.get_session_backend(target)
    response = await backend.run_turn(
        providers.SessionTurnRequest(
            target=target,
            system=SUMMARY_PROMPT,
            messages=plan.messages,
            tools=[],
            max_output_tokens=int(spec.max_output_tokens),
        )
    )
    if response.disposition != "complete":
        raise providers.ProviderProtocolError(
            f"compaction provider did not complete: {response.disposition}"
        )
    summary_text = "\n\n".join(
        block.text.strip()
        for block in response.content
        if isinstance(block, providers.TextContentBlock) and block.text.strip()
    ).strip()
    if not summary_text:
        raise RuntimeError("compaction provider returned no summary text")
    usage = providers.canonical_token_usage(response.usage)
    result = pb.CompactionResult(
        compacted=True,
        summary_text=summary_text,
        covers_through_seq=plan.covers_through_seq,
        usage=pb.TokenUsage(
            input_tokens=usage["input_tokens"],
            output_tokens=usage["output_tokens"],
            cache_read_tokens=usage["cache_read_tokens"],
            cache_write_tokens=usage["cache_write_tokens"],
            reasoning_output_tokens=usage["reasoning_output_tokens"],
        ),
        source_message_count=plan.source_message_count,
        tail_message_count=plan.tail_message_count,
        preserved_recent_message_count=plan.preserved_recent_message_count,
        strategy=("checkpoint_replay_shrunk" if plan.input_shrunk else "checkpoint_replay"),
    )
    return result
