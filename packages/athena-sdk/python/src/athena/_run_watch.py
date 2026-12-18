"""Reconcile Run snapshots and recover interrupted watch streams."""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator, Callable
from uuid import UUID

import grpc

from athena._failure import FailureError
from athena._grpc_errors import (
    grpc_service_failure,
)
from athena._proto.run.v1 import run_pb2 as run_pb
from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._retry import recover_operation
from athena._run_wire import _decode_snapshot, _run_transport_error, _wire_uuid
from athena.runs import (
    RunProtocolError,
    RunWatchDeleted,
    RunWatchSnapshot,
    RunWatchSnapshotComplete,
    RunWatchUpdate,
)

OpenStream = Callable[[service_pb.WatchRunsRequest], AsyncIterator[run_pb.WatchRunsResponse]]
_MAX_WATCH_RUNS = 1_000


async def watch_runs(
    run_ids: tuple[UUID, ...],
    open_stream: OpenStream,
    *,
    reconnect_grace_seconds: int | None,
    timeout_s: float,
) -> AsyncIterator[RunWatchUpdate]:
    updates = _watch_runs_once(run_ids, open_stream)

    async def reconnect() -> list[RunWatchUpdate]:
        nonlocal updates
        await updates.aclose()
        updates = _watch_runs_once(run_ids, open_stream)
        # Recovery completes only after all requested Runs are reconciled.
        # A repeatedly interrupted partial snapshot must not renew grace.
        # The protocol bounds it to one update per Run plus the completion marker.
        snapshot: list[RunWatchUpdate] = []
        async for update in updates:
            snapshot.append(update)
            if isinstance(update, RunWatchSnapshotComplete):
                return snapshot
        raise RunProtocolError("WatchRuns ended before snapshot reconciliation")

    try:
        while True:
            try:
                update = await anext(updates)
            except FailureError as interruption:
                snapshot = await recover_operation(
                    reconnect,
                    reconnect_grace_seconds=reconnect_grace_seconds,
                    deadline_s=timeout_s,
                    interruption=interruption,
                    operation_name="watch Runs",
                )
                for update in snapshot:
                    yield update
                continue
            yield update
    finally:
        await updates.aclose()


async def _watch_runs_once(
    run_ids: tuple[UUID, ...],
    open_stream: OpenStream,
) -> AsyncGenerator[RunWatchUpdate, None]:
    if not run_ids:
        raise ValueError("watch_runs requires at least one Run ID")
    if len(run_ids) > _MAX_WATCH_RUNS:
        raise ValueError(f"watch_runs accepts at most {_MAX_WATCH_RUNS} Run IDs")
    if len(set(run_ids)) != len(run_ids):
        raise ValueError("watch_runs Run IDs must be unique")

    requested = set(run_ids)
    request = service_pb.WatchRunsRequest(run_ids=[str(run_id) for run_id in run_ids])
    initial_seen: set[UUID] = set()
    barrier_seen = False
    # A watch is intentionally long-lived. Local wait timeouts cancel
    # their waiter, not the shared authoritative state stream.
    try:
        stream = open_stream(request)
        async for response in stream:
            if not isinstance(response, run_pb.WatchRunsResponse):
                raise RunProtocolError("WatchRuns returned a non-WatchRunsResponse message")
            update_kind = response.WhichOneof("update")
            if update_kind == "snapshot":
                snapshot = _decode_snapshot(response.snapshot)
                _require_watched_id(snapshot.id, requested)
                if not barrier_seen:
                    if snapshot.id in initial_seen:
                        raise RunProtocolError(
                            f"WatchRuns repeated initial snapshot for Run '{snapshot.id}'"
                        )
                    initial_seen.add(snapshot.id)
                yield RunWatchSnapshot(snapshot)
            elif update_kind == "run_deleted":
                deleted_id = _wire_uuid(
                    response.run_deleted.run_id,
                    field_name="WatchRuns run_deleted.run_id",
                )
                _require_watched_id(deleted_id, requested)
                if not barrier_seen:
                    if deleted_id in initial_seen:
                        raise RunProtocolError(
                            f"WatchRuns repeated initial state for Run '{deleted_id}'"
                        )
                    initial_seen.add(deleted_id)
                yield RunWatchDeleted(deleted_id)
            elif update_kind == "snapshot_complete":
                if barrier_seen:
                    raise RunProtocolError("WatchRuns emitted SnapshotComplete more than once")
                missing = requested - initial_seen
                if missing:
                    missing_ids = ", ".join(sorted(str(run_id) for run_id in missing))
                    raise RunProtocolError(
                        "WatchRuns completed its initial snapshot before emitting state for "
                        f"Run IDs: {missing_ids}"
                    )
                barrier_seen = True
                yield RunWatchSnapshotComplete()
            else:
                raise RunProtocolError("WatchRuns returned an empty update")
        raise RunProtocolError("WatchRuns ended unexpectedly")
    except grpc.aio.AioRpcError as exc:
        failure = grpc_service_failure(
            exc,
            operation="watch Runs",
            resumable_stream=True,
        )
        raise _run_transport_error(failure) from exc


def _require_watched_id(run_id: UUID, requested: set[UUID]) -> None:
    if run_id not in requested:
        raise RunProtocolError(f"WatchRuns returned unrequested Run '{run_id}'")
