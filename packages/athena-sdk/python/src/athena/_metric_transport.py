"""Metric RPCs and response projections."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._run_rpc import _RunRpc
from athena._run_wire import (
    _decode_timestamp,
    _wire_uuid,
)
from athena.metrics import (
    MetricPoint,
    MetricPointsPage,
    MetricSeries,
    NodeProgress,
)
from athena.runs import (
    RunProtocolError,
)


class _MetricTransport(_RunRpc):
    _run_stub: Any

    async def list_metric_series(
        self,
        *,
        run_ids: tuple[UUID, ...],
        node_id: str | None = None,
        name: str | None = None,
        limit: int = 100,
    ) -> list[MetricSeries]:
        request = service_pb.ListMetricSeriesRequest(
            run_ids=[str(rid) for rid in run_ids],
            limit=limit,
        )
        if node_id is not None:
            request.node_id = node_id
        if name is not None:
            request.name = name
        response = await self._unary(
            self._run_stub.ListMetricSeries,
            request,
            operation="list metric series",
            replay=True,
        )
        if not isinstance(response, service_pb.ListMetricSeriesResponse):
            raise RunProtocolError("ListMetricSeries returned an unexpected response")
        return [_decode_metric_series(item) for item in response.series]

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
    ) -> MetricPointsPage:
        request = service_pb.QueryMetricPointsRequest(
            run_ids=[str(rid) for rid in run_ids],
            name=name,
            limit=limit,
        )
        if node_id is not None:
            request.node_id = node_id
        if min_step is not None:
            request.min_step = min_step
        if max_step is not None:
            request.max_step = max_step
        if page_token is not None:
            request.page_token = page_token
        response = await self._unary(
            self._run_stub.QueryMetricPoints,
            request,
            operation="query metric points",
            replay=True,
        )
        if not isinstance(response, service_pb.QueryMetricPointsResponse):
            raise RunProtocolError("QueryMetricPoints returned an unexpected response")
        return MetricPointsPage(
            points=[_decode_metric_point(item) for item in response.points],
            truncated=bool(response.truncated),
            next_page_token=(
                response.next_page_token if response.HasField("next_page_token") else None
            ),
        )

    async def get_latest_progress(
        self,
        run_id: UUID,
        *,
        node_id: str | None = None,
    ) -> list[NodeProgress]:
        request = service_pb.GetLatestProgressRequest(run_id=str(run_id))
        if node_id is not None:
            request.node_id = node_id
        response = await self._unary(
            self._run_stub.GetLatestProgress,
            request,
            operation="get latest progress",
            replay=True,
        )
        if not isinstance(response, service_pb.GetLatestProgressResponse):
            raise RunProtocolError("GetLatestProgress returned an unexpected response")
        return [_decode_node_progress(item) for item in response.progress]


def _decode_metric_series(value: service_pb.MetricSeriesItem) -> MetricSeries:
    return MetricSeries(
        run_id=_wire_uuid(value.run_id, field_name="MetricSeriesItem.run_id"),
        name=value.name,
        point_count=int(value.point_count),
        node_id=value.node_id if value.HasField("node_id") else None,
        latest_value=float(value.latest_value) if value.HasField("latest_value") else None,
        latest_step=float(value.latest_step) if value.HasField("latest_step") else None,
        latest_at=(
            _decode_timestamp(value.latest_at, field_name="MetricSeriesItem.latest_at")
            if value.HasField("latest_at")
            else None
        ),
    )


def _decode_metric_point(value: service_pb.MetricPointItem) -> MetricPoint:
    if not value.HasField("created_at"):
        raise RunProtocolError("MetricPointItem omitted created_at")
    return MetricPoint(
        run_id=_wire_uuid(value.run_id, field_name="MetricPointItem.run_id"),
        name=value.name,
        value=float(value.value),
        created_at=_decode_timestamp(value.created_at, field_name="MetricPointItem.created_at"),
        node_id=value.node_id if value.HasField("node_id") else None,
        step=float(value.step) if value.HasField("step") else None,
    )


def _decode_node_progress(value: service_pb.NodeProgressItem) -> NodeProgress:
    if not value.HasField("updated_at"):
        raise RunProtocolError("NodeProgressItem omitted updated_at")
    return NodeProgress(
        run_id=_wire_uuid(value.run_id, field_name="NodeProgressItem.run_id"),
        current=int(value.current),
        total=int(value.total),
        updated_at=_decode_timestamp(value.updated_at, field_name="NodeProgressItem.updated_at"),
        node_id=value.node_id if value.HasField("node_id") else None,
        message=value.message if value.HasField("message") else None,
    )
