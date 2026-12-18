"""Read-only async gRPC resource manager for Athena metrics and progress projections."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol
from uuid import UUID

from athena._run_validation import _uuid as _parse_uuid


@dataclass(frozen=True, slots=True)
class MetricSeries:
    """Summary of one scalar metric series recorded for a Run."""

    run_id: UUID
    name: str
    point_count: int
    node_id: str | None = None
    latest_value: float | None = None
    latest_step: float | None = None
    latest_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class MetricPoint:
    """One recorded scalar metric sample."""

    run_id: UUID
    name: str
    value: float
    created_at: datetime
    node_id: str | None = None
    step: float | None = None


@dataclass(frozen=True, slots=True)
class MetricPointsPage:
    """Ordered page of scalar metric samples."""

    points: list[MetricPoint]
    truncated: bool
    next_page_token: str | None = None


@dataclass(frozen=True, slots=True)
class NodeProgress:
    """Latest bounded progress snapshot for a Run or node."""

    run_id: UUID
    current: int
    total: int
    updated_at: datetime
    node_id: str | None = None
    message: str | None = None


class _MetricsTransport(Protocol):
    async def list_metric_series(
        self,
        *,
        run_ids: tuple[UUID, ...],
        node_id: str | None = None,
        name: str | None = None,
        limit: int = 100,
    ) -> list[MetricSeries]: ...

    async def query_metric_points(
        self,
        *,
        run_ids: tuple[UUID, ...],
        name: str,
        node_id: str | None = None,
        min_step: float | None = None,
        max_step: float | None = None,
        limit: int = 1000,
        page_token: str | None = None,
    ) -> MetricPointsPage: ...

    async def get_latest_progress(
        self,
        run_id: UUID,
        *,
        node_id: str | None = None,
    ) -> list[NodeProgress]: ...


class MetricsManager:
    """Read-only gRPC manager for Run metric series, points, and latest progress."""

    __slots__ = ("_transport",)

    def __init__(self, transport: _MetricsTransport) -> None:
        self._transport = transport

    async def series(
        self,
        *,
        run_ids: Sequence[UUID | str],
        name: str | None = None,
        node_id: str | None = None,
        limit: int = 100,
    ) -> list[MetricSeries]:
        """List available scalar metric series across one or more runs."""

        normalized_ids = tuple(_parse_uuid(item, field_name="run_ids") for item in run_ids)
        return await self._transport.list_metric_series(
            run_ids=normalized_ids,
            node_id=node_id,
            name=name,
            limit=limit,
        )

    async def points(
        self,
        *,
        name: str,
        run_id: UUID | str | None = None,
        run_ids: Sequence[UUID | str] | None = None,
        node_id: str | None = None,
        min_step: float | None = None,
        max_step: float | None = None,
        limit: int = 1000,
        page_token: str | None = None,
    ) -> MetricPointsPage:
        """Query scalar metric points for one or more runs."""

        if run_id is not None and run_ids is not None:
            raise ValueError("Specify either run_id or run_ids, not both")
        if run_id is not None:
            normalized_ids = (_parse_uuid(run_id, field_name="run_id"),)
        elif run_ids is not None:
            normalized_ids = tuple(_parse_uuid(item, field_name="run_ids") for item in run_ids)
        else:
            raise ValueError("Either run_id or run_ids is required")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("name must be a non-empty string")
        return await self._transport.query_metric_points(
            run_ids=normalized_ids,
            name=name,
            node_id=node_id,
            min_step=min_step,
            max_step=max_step,
            limit=limit,
            page_token=page_token,
        )

    async def latest_progress(
        self,
        run_id: UUID | str,
        *,
        node_id: str | None = None,
    ) -> list[NodeProgress]:
        """Retrieve the latest per-node progress snapshots for a run."""

        return await self._transport.get_latest_progress(
            _parse_uuid(run_id, field_name="run_id"),
            node_id=node_id,
        )


__all__ = [
    "MetricPoint",
    "MetricPointsPage",
    "MetricSeries",
    "MetricsManager",
    "NodeProgress",
]
