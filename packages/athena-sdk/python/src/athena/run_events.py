"""Public Run journal, overlay gate and firing records."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import IntEnum
from typing import Any
from uuid import UUID

from athena._proto.run.v1 import event_pb2 as event_pb
from athena._proto.run.v1 import profile_pb2 as profile_pb


class RunEventType(IntEnum):
    """Kinds accepted by Run event filters."""

    METRIC = event_pb.RUN_EVENT_TYPE_METRIC
    PROGRESS = event_pb.RUN_EVENT_TYPE_PROGRESS
    ARTIFACT_WRITTEN = event_pb.RUN_EVENT_TYPE_ARTIFACT_WRITTEN
    ATTEMPT_STATUS = event_pb.RUN_EVENT_TYPE_ATTEMPT_STATUS
    RUN_STATUS = event_pb.RUN_EVENT_TYPE_RUN_STATUS
    LOG = event_pb.RUN_EVENT_TYPE_LOG
    PLACEMENT_QUEUE_DEPTH = event_pb.RUN_EVENT_TYPE_PLACEMENT_QUEUE_DEPTH
    NODES_HELD = event_pb.RUN_EVENT_TYPE_NODES_HELD
    NODES_RELEASED = event_pb.RUN_EVENT_TYPE_NODES_RELEASED
    GATE = event_pb.RUN_EVENT_TYPE_GATE


class RunEventOrder(IntEnum):
    ASCENDING = event_pb.RUN_EVENT_ORDER_ASCENDING
    DESCENDING = event_pb.RUN_EVENT_ORDER_DESCENDING


class RunEventWatchStart(IntEnum):
    LATEST = event_pb.RUN_EVENT_WATCH_START_LATEST
    BEGINNING = event_pb.RUN_EVENT_WATCH_START_BEGINNING


@dataclass(frozen=True, slots=True)
class RunEvent:
    """One journal entry with its kind-specific payload and server display fields."""

    event_id: int
    run_id: UUID
    run_sequence: int
    execution_attempt_id: UUID | None
    event_name: str | None
    node_id: str | None
    created_at: datetime
    event_type: RunEventType
    payload: Mapping[str, Any]
    display: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class RunEventPage:
    events: tuple[RunEvent, ...]
    next_page_token: str | None


@dataclass(frozen=True, slots=True)
class RunEventUpdate:
    """A checkpoint can advance the resume token without an event."""

    event: RunEvent | None
    resume_token: str


class GateSource(IntEnum):
    PROFILE = profile_pb.GATE_SOURCE_PROFILE
    RUNTIME = profile_pb.GATE_SOURCE_RUNTIME


@dataclass(frozen=True, slots=True)
class Gate:
    """A Run gate and its server-projected predicate display."""

    id: UUID
    run_id: UUID
    definition: Mapping[str, Any]
    source: GateSource
    active_from_sequence: int
    retired_from_sequence: int | None
    created_at: datetime
    updated_at: datetime
    created_by: UUID | None
    predicate_summary: str
    predicate_display: Mapping[str, Any]
    resolved_wake_agent_id: UUID | None


@dataclass(frozen=True, slots=True)
class GateList:
    gates: tuple[Gate, ...]
    total: int
    has_more: bool


@dataclass(frozen=True, slots=True)
class GateFiringDecision:
    run_id: UUID | None
    node_ids: tuple[str, ...]
    input: Mapping[str, Any] | None
    resolved_at: datetime


@dataclass(frozen=True, slots=True)
class GateFiring:
    """One gate evaluation that fired. Unlimited budgets are represented by None."""

    firing_id: UUID
    gate_id: UUID
    trigger_event: RunEvent
    budget_before: int | None
    budget_after: int | None
    fired_at: datetime
    actions: tuple[Mapping[str, Any], ...]
    resolved_at: datetime | None
    decisions: tuple[GateFiringDecision, ...]
    has_open_reviews: bool = False


@dataclass(frozen=True, slots=True)
class GateFiringList:
    firings: tuple[GateFiring, ...]
    has_more: bool
    next_before_sequence: int | None
