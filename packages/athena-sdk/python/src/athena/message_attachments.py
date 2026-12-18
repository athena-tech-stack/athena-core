"""SDK resources accepted by :meth:`Agent.send`."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, TypeAlias

from google.protobuf.descriptor import FieldDescriptor

from athena._proto.session.v1 import message_pb2 as pb
from athena.context import RegisteredArtifact
from athena.runs import Run, RunNode
from athena.value_types import ArtifactRef
from athena.workflows import Workflow, WorkflowNode


@dataclass(frozen=True, slots=True)
class PastedContent:
    """Explicit inline text attached to a message; the server builds its preview."""

    content: str

    def __post_init__(self) -> None:
        if not isinstance(self.content, str):
            raise TypeError("PastedContent.content must be a string")
        if not self.content:
            raise ValueError("PastedContent.content must not be empty")


MessageAttachment: TypeAlias = (
    Run | RunNode | ArtifactRef | RegisteredArtifact | Workflow | WorkflowNode | PastedContent
)


def _workflow_reference(workflow: Workflow) -> pb.MessageWorkflowInput:
    source = workflow._attachment_source
    if source is None:
        raise ValueError(
            "Message workflow attachments require a SessionRepo.workflow(...) resource"
        )
    return pb.MessageWorkflowInput(
        attachment_id=source.source_id.removeprefix("attachment:"),
        workflow_key=workflow.workflow_key,
    )


def _message_attachment_input(attachment: MessageAttachment) -> pb.MessageAttachmentInput:
    """Project only identity or authored content, never cached display metadata."""

    if isinstance(attachment, Run):
        return pb.MessageAttachmentInput(run=pb.MessageRunInput(run_id=str(attachment.id)))
    if isinstance(attachment, RunNode):
        return pb.MessageAttachmentInput(
            run_node=pb.MessageRunNodeInput(
                run_id=str(attachment.run.id), node_id=attachment.node_id
            )
        )
    if isinstance(attachment, RegisteredArtifact):
        return pb.MessageAttachmentInput(
            artifact=pb.MessageArtifactInput(artifact_id=str(attachment.artifact_id))
        )
    if isinstance(attachment, ArtifactRef):
        return pb.MessageAttachmentInput(
            artifact=pb.MessageArtifactInput(artifact_id=str(attachment.artifact_id))
        )
    if isinstance(attachment, WorkflowNode):
        workflow = _workflow_reference(attachment.workflow)
        return pb.MessageAttachmentInput(
            node=pb.MessageNodeInput(
                attachment_id=workflow.attachment_id,
                workflow_key=workflow.workflow_key,
                node_id=attachment.node_id,
            )
        )
    if isinstance(attachment, Workflow):
        return pb.MessageAttachmentInput(workflow=_workflow_reference(attachment))
    if isinstance(attachment, PastedContent):
        return pb.MessageAttachmentInput(
            pasted_content=pb.MessagePastedContentInput(content=attachment.content)
        )
    raise TypeError(
        "Message attachments must be Run, RunNode, ArtifactRef, RegisteredArtifact, "
        "SessionRepo workflow or workflow node resources, or PastedContent"
    )


def _message_attachment_view(message: pb.MessageAttachment) -> dict[str, Any]:
    """Keep the public SDK attachment snapshot projection on canonical fields."""
    kind = message.WhichOneof("attachment")
    if kind is None:
        raise ValueError("Message attachment omitted its variant")
    value = getattr(message, kind)
    result: dict[str, Any] = {"type": kind}
    for field in value.DESCRIPTOR.fields:
        item = getattr(value, field.name)
        if field.has_presence and not value.HasField(field.name):
            if (kind == "run" and field.name in {"error_message", "failed_node"}) or (
                kind == "node" and field.name == "status"
            ):
                continue
            item = None
        elif field.type == FieldDescriptor.TYPE_ENUM:
            item = (
                field.enum_type.values_by_number[item]
                .name.removeprefix("RUN_STATUS_")
                .removeprefix("ATTEMPT_STATUS_")
                .lower()
            )
        result[field.json_name] = item
    return result
