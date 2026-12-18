"""Transport interface used by Run resources and their shared wait coordinator."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import TYPE_CHECKING, Any, Protocol
from uuid import UUID

from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena.artifacts import _ArtifactsTransport
from athena.metrics import _MetricsTransport
from athena.notes import _NotesTransport
from athena.run_events import (
    Gate,
    GateFiringList,
    GateList,
    RunEventOrder,
    RunEventPage,
    RunEventType,
    RunEventUpdate,
    RunEventWatchStart,
)
from athena.run_profiles import _RunProfileTransport

if TYPE_CHECKING:
    from athena.runs import RunListPage, RunOutputs, RunSnapshot, RunWatchUpdate, _LaunchRunRequest


class _RunTransport(
    _NotesTransport, _ArtifactsTransport, _MetricsTransport, _RunProfileTransport, Protocol
):
    """Async adapter boundary implemented by the generated Protobuf client."""

    def set_metadata(self, metadata: Sequence[tuple[str, str | bytes]]) -> None: ...

    async def launch_run(self, request: _LaunchRunRequest) -> RunSnapshot: ...

    async def get_run(self, run_id: UUID) -> RunSnapshot: ...

    def watch_runs(self, run_ids: tuple[UUID, ...]) -> AsyncIterator[RunWatchUpdate]: ...

    async def get_run_result(self, run_id: UUID) -> RunOutputs: ...

    async def get_run_output_id(self, run_id: UUID, name: str) -> UUID: ...

    async def get_run_output_value(self, run_id: UUID, name: str) -> Any: ...

    async def get_run_metric(self, run_id: UUID, name: str) -> float | None: ...

    async def pause_run(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        reason: str | None = None,
    ) -> RunSnapshot: ...

    async def resume_run(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        input_json: str | None = None,
        expected_review_id: str,
    ) -> RunSnapshot: ...

    async def kill_run(self, run_id: UUID, *, idempotency_key: str) -> RunSnapshot: ...

    async def kill_nodes(
        self,
        run_id: UUID,
        *,
        node_ids: tuple[str, ...],
        idempotency_key: str,
    ) -> RunSnapshot: ...

    async def release_held_nodes(
        self,
        run_id: UUID,
        *,
        node_ids: tuple[str, ...],
        idempotency_key: str,
        input_json: str | None = None,
        expected_review_ids: dict[str, str],
    ) -> RunSnapshot: ...

    async def list_runs(
        self,
        *,
        lab_id: UUID | None = None,
        session_id: UUID | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> RunListPage: ...

    async def fail_run(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        error_message: str | None = None,
    ) -> RunSnapshot: ...

    async def delete_run(self, run_id: UUID, *, lab_id: UUID, idempotency_key: str) -> UUID: ...

    async def create_gate(
        self,
        run_id: UUID,
        *,
        idempotency_key: str,
        definition: profile_pb.GateDefinition,
    ) -> Gate: ...

    async def list_gates(
        self,
        run_id: UUID,
        *,
        include_retired: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> GateList: ...

    async def get_gate(self, run_id: UUID, gate_id: UUID) -> Gate: ...

    async def set_gate_budget(
        self,
        run_id: UUID,
        gate_id: UUID,
        *,
        idempotency_key: str,
        budget: profile_pb.GateBudget,
    ) -> Gate: ...

    async def retire_gate(
        self,
        run_id: UUID,
        gate_id: UUID,
        *,
        idempotency_key: str,
    ) -> Gate: ...

    async def list_gate_firings(
        self,
        run_id: UUID,
        gate_id: UUID,
        *,
        limit: int = 50,
        before_sequence: int | None = None,
    ) -> GateFiringList: ...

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
    ) -> RunEventPage: ...

    def watch_run_events(
        self,
        *,
        run_ids: tuple[UUID, ...],
        event_types: Sequence[RunEventType | int] = (),
        event_name: str | None = None,
        node_id: str | None = None,
        resume_token: str | None = None,
        start: RunEventWatchStart | int | None = None,
    ) -> AsyncIterator[RunEventUpdate]: ...
