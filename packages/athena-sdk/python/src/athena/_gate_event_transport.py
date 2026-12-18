"""Gate and journal RPCs and response projections."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from decimal import Decimal
from typing import Any, cast
from uuid import UUID

import grpc
from google.protobuf.json_format import MessageToDict
from google.protobuf.message import Message

from athena._grpc_errors import (
    grpc_service_failure,
)
from athena._proto.common.v1 import pagination_pb2 as pagination_pb
from athena._proto.run.v1 import event_pb2 as event_pb
from athena._proto.run.v1 import gate_pb2 as gate_pb
from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._run_rpc import _RunRpc
from athena._run_wire import (
    _decode_optional_json_object,
    _decode_timestamp,
    _run_transport_error,
    _wire_uuid,
)
from athena.run_events import (
    Gate,
    GateFiring,
    GateFiringDecision,
    GateFiringList,
    GateList,
    GateSource,
    RunEvent,
    RunEventOrder,
    RunEventPage,
    RunEventType,
    RunEventUpdate,
    RunEventWatchStart,
)
from athena.runs import (
    RunProtocolError,
)


class _GateEventTransport(_RunRpc):
    _run_stub: Any
    _event_stub: Any

    async def create_gate(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        definition: profile_pb.GateDefinition,
    ) -> Gate:
        request = service_pb.CreateGateRequest(
            run_id=str(run_id),
            idempotency_key=idempotency_key,
            definition=definition,
        )
        response = await self._unary(
            self._run_stub.CreateGate,
            request,
            operation="create Gate",
            replay=True,
        )
        if not isinstance(response, gate_pb.Gate):
            raise RunProtocolError("CreateGate returned a non-Gate message")
        return _gate(response)

    async def list_gates(
        self,
        run_id: UUID,
        *,
        include_retired: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> GateList:
        response = await self._unary(
            self._run_stub.ListGates,
            service_pb.ListGatesRequest(
                run_id=str(run_id),
                include_retired=include_retired,
                limit=limit,
                offset=offset,
            ),
            operation="list Gates",
            replay=True,
        )
        if not isinstance(response, gate_pb.GateList):
            raise RunProtocolError("ListGates returned a non-GateList message")
        return GateList(tuple(_gate(g) for g in response.gates), response.total, response.has_more)

    async def get_gate(self, run_id: UUID, gate_id: UUID) -> Gate:
        response = await self._unary(
            self._run_stub.GetGate,
            service_pb.GetGateRequest(run_id=str(run_id), gate_id=str(gate_id)),
            operation="get Gate",
            replay=True,
        )
        if not isinstance(response, gate_pb.Gate):
            raise RunProtocolError("GetGate returned a non-Gate message")
        return _gate(response)

    async def set_gate_budget(
        self,
        run_id: UUID,
        gate_id: UUID,
        *,
        idempotency_key: str,
        budget: profile_pb.GateBudget,
    ) -> Gate:
        response = await self._unary(
            self._run_stub.SetGateBudget,
            service_pb.SetGateBudgetRequest(
                run_id=str(run_id),
                gate_id=str(gate_id),
                idempotency_key=idempotency_key,
                budget=budget,
            ),
            operation="set Gate budget",
            replay=True,
        )
        if not isinstance(response, gate_pb.Gate):
            raise RunProtocolError("SetGateBudget returned a non-Gate message")
        return _gate(response)

    async def retire_gate(
        self,
        run_id: UUID,
        gate_id: UUID,
        *,
        idempotency_key: str,
    ) -> Gate:
        response = await self._unary(
            self._run_stub.RetireGate,
            service_pb.RetireGateRequest(
                run_id=str(run_id),
                gate_id=str(gate_id),
                idempotency_key=idempotency_key,
            ),
            operation="retire Gate",
            replay=True,
        )
        if not isinstance(response, gate_pb.Gate):
            raise RunProtocolError("RetireGate returned a non-Gate message")
        return _gate(response)

    async def list_gate_firings(
        self,
        run_id: UUID,
        gate_id: UUID,
        *,
        limit: int = 50,
        before_sequence: int | None = None,
    ) -> GateFiringList:
        request = service_pb.ListGateFiringsRequest(
            run_id=str(run_id),
            gate_id=str(gate_id),
            limit=limit,
        )
        if before_sequence is not None:
            request.before_sequence = before_sequence
        response = await self._unary(
            self._run_stub.ListGateFirings,
            request,
            operation="list Gate firings",
            replay=True,
        )
        if not isinstance(response, gate_pb.GateFiringList):
            raise RunProtocolError("ListGateFirings returned a non-GateFiringList message")
        return GateFiringList(
            tuple(_firing(item) for item in response.firings),
            response.has_more,
            response.next_before_sequence if response.HasField("next_before_sequence") else None,
        )

    async def query_run_events(
        self,
        *,
        run_ids: tuple[UUID, ...],
        event_types: Sequence[RunEventType | int] = (),
        event_name: str | None = None,
        node_id: str | None = None,
        order: RunEventOrder | int = RunEventOrder.ASCENDING,
        page_size: int = 100,
        page_token: str | None = None,
    ) -> RunEventPage:
        page = pagination_pb.PageRequest(page_size=page_size)
        if page_token is not None:
            page.page_token = page_token
        request = event_pb.QueryRunEventsRequest(
            run_ids=[str(rid) for rid in run_ids],
            event_types=[cast(event_pb.RunEventType, int(et)) for et in event_types],
            order=cast(event_pb.RunEventOrder, int(order)),
            page=page,
        )
        if event_name is not None:
            request.event_name = event_name
        if node_id is not None:
            request.node_id = node_id
        response = await self._unary(
            self._event_stub.QueryRunEvents,
            request,
            operation="query Run events",
            replay=True,
        )
        if not isinstance(response, event_pb.RunEventPage):
            raise RunProtocolError("QueryRunEvents returned a non-RunEventPage message")
        return RunEventPage(
            tuple(_event(e) for e in response.events), response.page.next_page_token or None
        )

    def watch_run_events(
        self,
        *,
        run_ids: tuple[UUID, ...],
        event_types: Sequence[RunEventType | int] = (),
        event_name: str | None = None,
        node_id: str | None = None,
        resume_token: str | None = None,
        start: RunEventWatchStart | int | None = None,
    ) -> AsyncIterator[RunEventUpdate]:
        if resume_token is not None:
            if start not in (None, event_pb.RUN_EVENT_WATCH_START_UNSPECIFIED):
                raise ValueError("start and resume_token are mutually exclusive")
            start = event_pb.RUN_EVENT_WATCH_START_UNSPECIFIED
        elif start is None:
            start = event_pb.RUN_EVENT_WATCH_START_LATEST
        request = event_pb.WatchRunEventsRequest(
            run_ids=[str(rid) for rid in run_ids],
            event_types=[cast(event_pb.RunEventType, int(et)) for et in event_types],
            start=cast(event_pb.RunEventWatchStart, int(start)),
        )
        if event_name is not None:
            request.event_name = event_name
        if node_id is not None:
            request.node_id = node_id
        if resume_token is not None:
            request.resume_token = resume_token
        return self._watch_run_events(request)

    async def _watch_run_events(
        self, request: event_pb.WatchRunEventsRequest
    ) -> AsyncIterator[RunEventUpdate]:
        try:
            stream = self._event_stub.WatchRunEvents(request, **self._rpc_kwargs(streaming=True))
            async for response in stream:
                if not isinstance(response, event_pb.WatchRunEventsResponse):
                    raise RunProtocolError(
                        "WatchRunEvents returned a non-WatchRunEventsResponse message"
                    )
                yield RunEventUpdate(
                    _event(response.event) if response.HasField("event") else None,
                    response.resume_token,
                )
        except grpc.aio.AioRpcError as exc:
            failure = grpc_service_failure(
                exc,
                operation="watch Run events",
                resumable_stream=True,
            )
            raise _run_transport_error(failure) from exc


def _fields(value: Message) -> dict[str, Any]:
    return MessageToDict(
        value,
        always_print_fields_with_no_presence=True,
        preserving_proto_field_name=True,
    )


def _event(value: event_pb.RunEvent) -> RunEvent:
    kind = value.WhichOneof("payload")
    if kind is None or not value.HasField("created_at"):
        raise RunProtocolError("RunEvent omitted payload or created_at")
    return RunEvent(
        event_id=value.event_id,
        run_id=_wire_uuid(value.run_id, field_name="RunEvent.run_id"),
        run_sequence=value.run_sequence,
        execution_attempt_id=_wire_uuid(
            value.execution_attempt_id, field_name="RunEvent.execution_attempt_id"
        )
        if value.HasField("execution_attempt_id")
        else None,
        event_name=value.event_name if value.HasField("event_name") else None,
        node_id=value.node_id if value.HasField("node_id") else None,
        created_at=_decode_timestamp(value.created_at, field_name="RunEvent.created_at"),
        event_type=RunEventType[kind.upper()],
        payload=_fields(getattr(value, kind)),
        display=_fields(value.display),
    )


def _gate(value: gate_pb.Gate) -> Gate:
    if not all(value.HasField(field) for field in ("created_at", "updated_at", "definition")):
        raise RunProtocolError("Gate omitted definition or timestamps")
    try:
        source = GateSource(value.source)
    except ValueError as exc:
        raise RunProtocolError("Invalid Gate source") from exc
    return Gate(
        id=_wire_uuid(value.id, field_name="Gate.id"),
        run_id=_wire_uuid(value.run_id, field_name="Gate.run_id"),
        definition=_fields(value.definition),
        source=source,
        active_from_sequence=value.active_from_sequence,
        retired_from_sequence=value.retired_from_sequence
        if value.HasField("retired_from_sequence")
        else None,
        created_at=_decode_timestamp(value.created_at, field_name="Gate.created_at"),
        updated_at=_decode_timestamp(value.updated_at, field_name="Gate.updated_at"),
        created_by=_wire_uuid(value.created_by, field_name="Gate.created_by")
        if value.HasField("created_by")
        else None,
        predicate_summary=value.predicate_summary,
        predicate_display=_fields(value.predicate_display),
        resolved_wake_agent_id=_wire_uuid(
            value.resolved_wake_agent_id, field_name="Gate.resolved_wake_agent_id"
        )
        if value.HasField("resolved_wake_agent_id")
        else None,
    )


def _budget(value: profile_pb.GateBudget) -> int | None:
    match value.WhichOneof("budget"):
        case "remaining":
            return value.remaining
        case "unlimited":
            return None
        case _:
            raise RunProtocolError("Gate firing omitted budget")


def _firing(value: gate_pb.GateFiring) -> GateFiring:
    return GateFiring(
        firing_id=_wire_uuid(value.firing_id, field_name="GateFiring.firing_id"),
        gate_id=_wire_uuid(value.gate_id, field_name="GateFiring.gate_id"),
        trigger_event=_event(value.trigger_event),
        budget_before=_budget(value.budget_before),
        budget_after=_budget(value.budget_after),
        fired_at=_decode_timestamp(value.fired_at, field_name="GateFiring.fired_at"),
        actions=tuple(_fields(action) for action in value.actions),
        resolved_at=_decode_timestamp(value.resolved_at, field_name="GateFiring.resolved_at")
        if value.HasField("resolved_at")
        else None,
        decisions=tuple(
            GateFiringDecision(
                run_id=_wire_uuid(d.run_id, field_name="GateFiringDecision.run_id")
                if d.HasField("run_id")
                else None,
                node_ids=tuple(d.node_ids),
                input=_decode_optional_json_object(
                    d.input_json,
                    field_name="GateFiringDecision.input",
                    parse_float=Decimal,
                )
                if d.HasField("input_json")
                else None,
                resolved_at=_decode_timestamp(
                    d.resolved_at, field_name="GateFiringDecision.resolved_at"
                ),
            )
            for d in value.decisions
        ),
        has_open_reviews=bool(value.has_open_reviews),
    )
