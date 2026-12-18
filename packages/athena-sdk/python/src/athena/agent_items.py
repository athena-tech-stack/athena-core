"""Immutable typed projections for durable user-visible Agent content."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, TypeAlias
from uuid import UUID


class AgentApprovalRequestKind(StrEnum):
    """Closed public family of pending Agent approval requests."""

    COMMAND = "command"
    FILE_CHANGE = "file_change"
    TOOL = "tool"


@dataclass(frozen=True, slots=True)
class AgentApprovalFileChange:
    """One file affected by a pending approval request."""

    path: str
    kind: str


@dataclass(frozen=True, slots=True)
class AgentApprovalResponse:
    """Explicit approval or rejection of one exact pending request."""

    request_id: str
    approved: bool
    call_id: UUID | None = None
    call_state: str | None = None


@dataclass(frozen=True, slots=True)
class AgentApprovalRequest:
    """One typed pending approval returned by receipt-scoped turn wait."""

    request_id: str
    kind: AgentApprovalRequestKind
    summary: str
    reason: str | None
    tool_name: str | None
    parameters: Any | None
    parameters_present: bool
    command: tuple[str, ...]
    cwd: str | None
    file_changes: tuple[AgentApprovalFileChange, ...]
    ordinal: int
    total: int
    call_id: UUID | None = None
    call_state: str | None = None

    def approve(self) -> AgentApprovalResponse:
        """Build an explicit approval response for this exact request."""

        return AgentApprovalResponse(request_id=self.request_id, approved=True)

    def reject(self) -> AgentApprovalResponse:
        """Build an explicit rejection response for this exact request."""

        return AgentApprovalResponse(request_id=self.request_id, approved=False)


@dataclass(frozen=True, slots=True)
class AgentQuestionOption:
    """One selectable answer advertised by Athena."""

    label: str
    description: str


@dataclass(frozen=True, slots=True)
class AgentQuestion:
    """One fully materialized question in a pending input request."""

    question_id: str
    question: str
    header: str
    options: tuple[AgentQuestionOption, ...]
    multi_select: bool
    allow_other: bool
    secret: bool


AgentQuestionAnswer: TypeAlias = str | Sequence[str]
"""One single- or multi-value answer supplied for an Agent question."""

CanonicalAgentQuestionAnswer: TypeAlias = str | tuple[str, ...]
"""Normalized durable representation of one Agent question answer."""


@dataclass(frozen=True, slots=True)
class AgentQuestionAnswers:
    """Answer-submission intent for one exact pending question request."""

    request_id: str
    answers: tuple[tuple[str, CanonicalAgentQuestionAnswer], ...]


@dataclass(frozen=True, slots=True)
class AgentQuestionResponse:
    """Durable, server-redacted response to one exact question request.

    ``public_text`` is the server-owned display projection. It contains no
    secret answer values.
    """

    request_id: str
    answers: tuple[tuple[str, CanonicalAgentQuestionAnswer], ...]
    redacted_question_ids: tuple[str, ...]
    public_text: str


@dataclass(frozen=True, slots=True)
class AgentQuestionRequest:
    """A question set with its recorded request state when read from history."""

    request_id: str
    questions: tuple[AgentQuestion, ...]
    ordinal: int
    total: int
    request_state: str | None = None
    call_id: UUID | None = None

    def answer(
        self,
        answers: Mapping[str, AgentQuestionAnswer],
    ) -> AgentQuestionAnswers:
        """Build one complete typed answer response for this exact request."""

        return AgentQuestionAnswers(
            request_id=self.request_id,
            answers=_question_answers(answers),
        )


AgentRequestResponse: TypeAlias = AgentApprovalResponse | AgentQuestionAnswers
"""Typed response accepted by ``Agent.respond()``."""

AgentPendingRequest: TypeAlias = AgentApprovalRequest | AgentQuestionRequest
"""Typed pending request returned while an Agent turn is gated."""


@dataclass(frozen=True, slots=True)
class AgentUserMessage:
    """One durable user-visible message and its exact attachment values."""

    text: str
    attachments: tuple[Any, ...]
    receipt_id: UUID
    idempotency_key: str
    sender_display_name: str | None = None
    sender_agent_id: UUID | None = None
    sender_session_id: UUID | None = None


@dataclass(frozen=True, slots=True)
class AgentAssistantMessage:
    """One durable user-visible assistant text block."""

    text: str


@dataclass(frozen=True, slots=True)
class AgentToolCall:
    """One durable user-visible tool invocation."""

    call_id: UUID
    provider_call_id: str | None
    tool_name: str
    input: Any
    state: str | None = None


@dataclass(frozen=True, slots=True)
class AgentToolResult:
    """One durable user-visible tool result."""

    call_id: UUID
    provider_call_id: str | None
    tool_name: str
    content: str
    is_error: bool
    output: Any
    status: str


@dataclass(frozen=True, slots=True)
class AgentSystemMessage:
    """One durable user-visible server notice."""

    text: str


@dataclass(frozen=True, slots=True)
class AgentInterrupt:
    """One durable user-requested interruption."""

    reason: str | None


AgentItemContent: TypeAlias = (
    AgentUserMessage
    | AgentAssistantMessage
    | AgentToolCall
    | AgentToolResult
    | AgentApprovalRequest
    | AgentApprovalResponse
    | AgentQuestionRequest
    | AgentQuestionResponse
    | AgentSystemMessage
    | AgentInterrupt
)
"""Closed union of durable user-visible Agent item payloads."""


@dataclass(frozen=True, slots=True)
class AgentItem:
    """One immutable item in the typed, user-visible Agent transcript."""

    id: UUID
    agent_id: UUID
    sequence: int
    turn_id: UUID | None
    created_at: datetime
    content: AgentItemContent


def _question_answers(
    answers: Mapping[str, AgentQuestionAnswer],
) -> tuple[tuple[str, CanonicalAgentQuestionAnswer], ...]:
    if not isinstance(answers, Mapping):
        raise TypeError("answers must be a mapping from question_id to answer")
    canonical: list[tuple[str, CanonicalAgentQuestionAnswer]] = []
    for question_id, answer in answers.items():
        normalized_id = _question_id(question_id)
        if isinstance(answer, str):
            value: CanonicalAgentQuestionAnswer = answer
        elif isinstance(answer, Sequence) and not isinstance(
            answer, (bytes, bytearray, memoryview)
        ):
            values = tuple(answer)
            if not all(isinstance(item, str) for item in values):
                raise TypeError(f"answer for question '{normalized_id}' must contain only strings")
            value = values
        else:
            raise TypeError(
                f"answer for question '{normalized_id}' must be a string or a sequence of strings"
            )
        canonical.append((normalized_id, value))
    canonical.sort(key=lambda item: item[0])
    return tuple(canonical)


def _question_id(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError("question_id must be a string")
    normalized = value.strip()
    if not normalized:
        raise ValueError("question_id must be non-empty")
    if normalized != value:
        raise ValueError("question_id must not contain surrounding whitespace")
    return value


__all__ = [
    "CanonicalAgentQuestionAnswer",
    "AgentApprovalFileChange",
    "AgentApprovalRequest",
    "AgentApprovalRequestKind",
    "AgentApprovalResponse",
    "AgentAssistantMessage",
    "AgentInterrupt",
    "AgentItem",
    "AgentItemContent",
    "AgentPendingRequest",
    "AgentQuestion",
    "AgentQuestionAnswer",
    "AgentQuestionAnswers",
    "AgentQuestionOption",
    "AgentQuestionRequest",
    "AgentQuestionResponse",
    "AgentRequestResponse",
    "AgentSystemMessage",
    "AgentToolCall",
    "AgentToolResult",
    "AgentUserMessage",
]
