"""Worker attachment validation and provider-context formatting."""

from __future__ import annotations

from typing import Any

from google.protobuf.json_format import ParseDict, ParseError

from ._pb import message_pb


def _human_size(num_bytes: int | None) -> str:
    if num_bytes is None:
        return ""
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.1f} MB"


def parse_attachment(
    raw_attachment: Any, *, index: int | None = None
) -> message_pb.MessageAttachment:
    """Decode the canonical message already admitted by Rust."""
    if not isinstance(raw_attachment, dict):
        raise ValueError(f"Invalid attachment payload at index {index}")
    try:
        result = ParseDict(raw_attachment, message_pb.MessageAttachment())
    except ParseError as exc:
        raise ValueError(f"Invalid attachment payload at index {index}") from exc
    if result.WhichOneof("attachment") is None:
        raise ValueError(f"Invalid attachment payload at index {index}")
    return result


def _status(attachment: Any) -> str:
    descriptor = attachment.DESCRIPTOR.fields_by_name["status"].enum_type
    return (
        descriptor.values_by_number[attachment.status]
        .name.removeprefix("RUN_STATUS_")
        .removeprefix("ATTEMPT_STATUS_")
        .lower()
    )


def parse_attachments(raw_attachments: Any) -> list[message_pb.MessageAttachment]:
    """Validate a sequence of attachment payloads and raise on non-canonical input."""

    if raw_attachments is None:
        return []
    if not isinstance(raw_attachments, list):
        raise ValueError("attachments must be a list")
    return [parse_attachment(item, index=index) for index, item in enumerate(raw_attachments)]


def format_attachments_context(raw_attachments: Any) -> str:
    """Convert canonical attachment payloads into plain-text LLM context."""

    attachments = parse_attachments(raw_attachments)
    context_parts: list[str] = []
    for message in attachments:
        kind = message.WhichOneof("attachment")
        attachment = getattr(message, kind)
        if kind == "pasted_content":
            context_parts.append(
                f"[Pasted content ({attachment.char_count} chars)]:\n{attachment.content}"
            )
            continue

        if kind == "node":
            status = _status(attachment) if attachment.HasField("status") else ""
            status_info = f" (status: {status})" if status else ""
            context_parts.append(
                f'[Node: "{attachment.label}" (node ID: {attachment.node_id}, '
                f"workflow: {attachment.workflow_key}, "
                f"source: attachment:{attachment.attachment_id}, "
                f"block: {attachment.block_key or 'none'}){status_info}]"
            )
            continue

        if kind == "run":
            name = attachment.run_name or f"run #{attachment.run_number}"
            context = f'[Run: "{name}" (id: {attachment.run_id}) -- status: {_status(attachment)}'
            node_count = attachment.node_count
            if node_count:
                context += f", {node_count} nodes"
            context += "]"
            if attachment.failed_node:
                context += f"\n  failed node: {attachment.failed_node}"
            if attachment.error_message:
                context += f"\n  error: {attachment.error_message}"
            context_parts.append(context)
            continue

        if kind == "run_node":
            status = f", status: {_status(attachment)}" if attachment.HasField("status") else ""
            context_parts.append(
                f'[Run node: "{attachment.label or attachment.node_id}" '
                f"(Run: {attachment.run_id}, node ID: {attachment.node_id}, "
                f"block: {attachment.block_key or 'none'}{status})]"
            )
            continue

        if kind == "artifact":
            size_str = (
                f", {_human_size(attachment.size_bytes)}"
                if attachment.HasField("size_bytes")
                else ""
            )
            hash_str = f", hash: {attachment.content_hash[:12]}" if attachment.content_hash else ""
            context_parts.append(
                f'[Artifact: "{attachment.artifact_name}" '
                f"({attachment.artifact_id}{size_str}{hash_str})]"
            )
            continue

        if kind == "workflow":
            context_parts.append(
                f'[Workflow: "{attachment.workflow_name}" '
                f"(key: {attachment.workflow_key}, "
                f"source: attachment:{attachment.attachment_id}) -- "
                f"{attachment.node_count} nodes]"
            )
            continue

    return "\n\n".join(context_parts)
