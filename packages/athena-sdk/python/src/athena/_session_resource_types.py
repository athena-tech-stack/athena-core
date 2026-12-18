"""Shared value types and errors for canonical Session resources."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Literal, TypeAlias
from uuid import UUID

from athena._failure import FailureError, failure_value
from athena._proto.common.v1.errors_pb2 import Failure


@dataclass(frozen=True, slots=True)
class HumanAgentSubmission:
    """A message submitted directly by its authenticated user."""

    principal_user_id: UUID


@dataclass(frozen=True, slots=True)
class ActionAgentSubmission:
    """A message submitted by one exact executing Run attempt."""

    principal_user_id: UUID
    run_id: UUID
    node_id: str
    execution_attempt_id: UUID


@dataclass(frozen=True, slots=True)
class ManagedAgentSubmission:
    """A message submitted by an authenticated Agent in its operating Session."""

    principal_user_id: UUID
    agent_id: UUID
    session_id: UUID


AgentSubmissionOrigin: TypeAlias = (
    HumanAgentSubmission | ActionAgentSubmission | ManagedAgentSubmission
)
"""Authenticated origin of one accepted Agent message."""


RepoBranchSource = Literal["published", "origin"]


@dataclass(frozen=True, slots=True)
class RepoBranch:
    """One branch head from the explicitly requested repository source."""

    name: str
    commit_sha: str


@dataclass(frozen=True, slots=True)
class RepoBranchRetirementCleanup:
    """Snapshot of asynchronous cleanup for one retired branch.

    ``retained_repository_roots`` is the subset of ``completed`` bindings whose
    repository roots were retained. Pending cleanup continues on the server,
    including when an endpoint must reconnect first.
    """

    pending: int
    completed: int
    retained_repository_roots: int


@dataclass(frozen=True, slots=True)
class RepoBranchRetirement:
    """Accepted branch retirement and its current checkout cleanup counts."""

    operation_id: UUID
    cleanup: RepoBranchRetirementCleanup


@dataclass(frozen=True, slots=True)
class RepoSelection:
    """Immutable branch intent used when creating or extending a Session."""

    canonical_ref: str
    branch_name: str


@dataclass(frozen=True, slots=True)
class SessionListItem:
    """Compact summary for one Session returned by ``sessions.list()``."""

    id: UUID
    lab_id: UUID
    title: str
    archived: bool
    unlisted: bool
    run_count: int
    created_at: datetime
    updated_at: datetime


class AthenaClientError(RuntimeError):
    """Base error for block-scoped Athena client resources."""


class AthenaClientUnavailable(AthenaClientError):
    """A resource operation was attempted without runtime injection."""


class AthenaProtocolError(AthenaClientError):
    """The canonical service returned a response that violates its contract."""


@dataclass(frozen=True, slots=True)
class AthenaFieldViolation:
    """One structured invalid-field detail returned by an Athena service."""

    field: str
    description: str


class AthenaTransportError(AthenaClientError, FailureError):
    """A service or transport failure with retry and structured error details."""

    def __init__(
        self,
        message: str,
        *,
        retryable: bool,
        kind: str = "internal",
        certainty: str = "unknown",
        transport_status: str | None = None,
        error_code: str | None = None,
        field_violations: tuple[AthenaFieldViolation, ...] = (),
    ) -> None:
        FailureError.__init__(
            self,
            failure_value(
                kind=kind,
                certainty=certainty,
                message=message,
                retryable=retryable,
                code=error_code or transport_status or "athena_transport_error",
            ),
        )
        self.transport_status = transport_status
        self.error_code = error_code
        self.field_violations = field_violations


class AthenaIdempotencyConflict(AthenaTransportError):
    """One idempotency key was replayed with different command content."""

    def __init__(
        self,
        message: str,
        *,
        transport_status: str | None = None,
        error_code: str | None = None,
        kind: str = "conflict",
        certainty: str = "known",
        field_violations: tuple[AthenaFieldViolation, ...] = (),
    ) -> None:
        super().__init__(
            message,
            retryable=False,
            kind=kind,
            certainty=certainty,
            transport_status=transport_status,
            error_code=error_code,
            field_violations=field_violations,
        )


class SessionRepoAuthoringState(StrEnum):
    """Availability of the caller's exact selected authoring surface."""

    UNKNOWN = "unknown"
    AVAILABLE = "available"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True, slots=True)
class SessionRepoAuthoringProjection:
    """Observed checkout state for one caller-private SessionRepo.

    ``head_sha`` is the checkout's reported HEAD, not the published branch head.
    It may be absent while checkout preparation is pending or unavailable.
    ``preparation_failure`` is the existing structured failure for this attachment's
    current selection. Reads only observe it; preparation owns retries and recovery.
    """

    state: SessionRepoAuthoringState
    head_sha: str | None = None
    dirty: bool | None = None
    preparation_failure: Failure | None = None


class AgentActivity(StrEnum):
    """Work observed on the Agent's current driver."""

    MODEL = "model"
    TOOL = "tool"
    COMPACTING = "compacting"


class AgentStatus(StrEnum):
    """Current activity, independent of the outcome of any one assignment."""

    IDLE = "idle"
    QUEUED = "queued"
    RUNNING = "running"
    WAITING_FOR_INPUT = "waiting_for_input"
    WAITING_FOR_APPROVAL = "waiting_for_approval"
    CLOSED = "closed"


class AgentTurnStatus(StrEnum):
    """Receipt-scoped state returned by the bounded turn wait."""

    COMPLETED = "completed"
    FAILED = "failed"
    INTERRUPTED = "interrupted"
    WAITING_FOR_APPROVAL = "waiting_for_approval"
    WAITING_FOR_INPUT = "waiting_for_input"


class AgentApprovalMode(StrEnum):
    """Caller-private tool approval policy for one Agent."""

    ASK = "ask"
    EDITS = "edits"
    SKIP = "skip"


class BuiltInLabRole(StrEnum):
    """Built-in Lab Roles assignable to an Agent."""

    ADMIN = "admin"
    EDITOR = "editor"
    VIEWER = "viewer"


@dataclass(frozen=True, slots=True)
class AgentAuthority:
    """Typed execution authority for one Agent.

    Use :meth:`owner`, :meth:`built_in`, or :meth:`custom` to construct values.
    """

    kind: Literal["owner", "built_in_role", "custom_role"]
    built_in_role: BuiltInLabRole | None = None
    custom_role_id: UUID | None = None

    def __post_init__(self) -> None:
        if self.kind == "owner":
            if self.built_in_role is not None or self.custom_role_id is not None:
                raise ValueError("owner authority must not specify a role")
        elif self.kind == "built_in_role":
            if (
                not isinstance(self.built_in_role, BuiltInLabRole)
                or self.custom_role_id is not None
            ):
                raise ValueError("built_in_role authority requires a BuiltInLabRole")
        elif self.kind == "custom_role":
            if not isinstance(self.custom_role_id, UUID) or self.built_in_role is not None:
                raise ValueError("custom_role authority requires a custom_role_id UUID")
        else:
            raise ValueError(f"unsupported AgentAuthority kind {self.kind!r}")

    @classmethod
    def owner(cls) -> AgentAuthority:
        """Inherit the owning user's live Lab Role."""

        return cls(kind="owner")

    @classmethod
    def built_in(cls, role: BuiltInLabRole) -> AgentAuthority:
        """Pin this Agent to one built-in Lab Role."""

        if not isinstance(role, BuiltInLabRole):
            raise TypeError(
                "role must be BuiltInLabRole.ADMIN, BuiltInLabRole.EDITOR, or BuiltInLabRole.VIEWER"
            )
        return cls(kind="built_in_role", built_in_role=role)

    @classmethod
    def custom(cls, role_id: UUID | str) -> AgentAuthority:
        """Pin this Agent to one custom Lab Role UUID in the Session's Lab."""

        return cls(kind="custom_role", custom_role_id=_uuid(role_id, field_name="role_id"))


def _agent_authority(
    value: AgentAuthority | BuiltInLabRole | None,
) -> AgentAuthority | None:
    if value is None:
        return None
    if isinstance(value, AgentAuthority):
        return value
    if isinstance(value, BuiltInLabRole):
        return AgentAuthority.built_in(value)
    raise TypeError("role must be an AgentAuthority or BuiltInLabRole")


def _canonical_text(field_name: str, value: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{field_name} must be non-empty")
    if normalized != value:
        raise ValueError(f"{field_name} must not contain surrounding whitespace")
    return value


def _approval_mode(value: AgentApprovalMode | None) -> AgentApprovalMode | None:
    if value is None:
        return None
    if not isinstance(value, AgentApprovalMode):
        raise TypeError(
            "approval_mode must be AgentApprovalMode.ASK, "
            "AgentApprovalMode.EDITS, or AgentApprovalMode.SKIP"
        )
    return value


def _stop_reason(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError("reason must be a string or None")
    normalized = value.strip()
    return normalized or None


def _page_size(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError("page_size must be an integer")
    if value < 1 or value > 100:
        raise ValueError("page_size must be between 1 and 100")
    return value


def _memory_namespaces(values: Sequence[str] | None) -> tuple[str, ...]:
    if values is None:
        return ()
    if isinstance(values, (str, bytes, bytearray)) or not isinstance(values, Sequence):
        raise TypeError("memory_namespaces must be a sequence of strings")
    return tuple(_canonical_text("memory_namespaces entry", item) for item in values)


def _wait_timeout(value: float | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("Agent wait timeout must be a number of seconds or None")
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError("Agent wait timeout must be positive and finite")
    return seconds


def _uuid(value: UUID | str, *, field_name: str) -> UUID:
    if isinstance(value, UUID):
        return value
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a UUID or canonical UUID string")
    try:
        parsed = UUID(value)
    except ValueError as exc:
        raise ValueError(f"{field_name} must be a canonical UUID") from exc
    if str(parsed) != value:
        raise ValueError(f"{field_name} must use the canonical UUID representation")
    return parsed


def _message_text(value: str, *, has_attachments: bool) -> str:
    if not isinstance(value, str):
        raise TypeError("message must be a string")
    if not value.strip() and not has_attachments:
        raise ValueError("message must contain non-whitespace text or attachments")
    return value


def _session_title(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError("title must be a string")
    normalized = value.strip()
    if not normalized:
        raise ValueError("title must be non-empty")
    if len(normalized) > 255:
        raise ValueError("title must contain at most 255 characters")
    return normalized


def _agent_title(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError("title must be a string")
    normalized = " ".join(value.split())
    if not normalized:
        raise ValueError("title must be non-empty")
    if len(normalized) > 120:
        raise ValueError("title must contain at most 120 characters")
    return normalized
