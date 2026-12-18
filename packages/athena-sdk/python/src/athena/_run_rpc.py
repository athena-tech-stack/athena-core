"""Shared Run service call options and transport errors."""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

import grpc

from athena._retry import DEFAULT_UNARY_DEADLINE_S, invoke_unary
from athena._run_wire import (
    _service_error,
)

GrpcMetadata = Sequence[tuple[str, str | bytes]]


class _RunRpc:
    """Shared unary retry, metadata and deadline handling for Run services."""

    def __init__(
        self,
        metadata: GrpcMetadata,
        timeout_s: float | None,
        reconnect_grace_seconds: int | None = None,
    ) -> None:
        if timeout_s is not None and (
            isinstance(timeout_s, bool)
            or not isinstance(timeout_s, (int, float))
            or not math.isfinite(float(timeout_s))
            or timeout_s <= 0
        ):
            raise ValueError("Run RPC timeout_s must be a finite positive number")
        self._metadata = tuple(metadata)
        self._reconnect_grace_seconds = reconnect_grace_seconds
        self._timeout_s = DEFAULT_UNARY_DEADLINE_S if timeout_s is None else float(timeout_s)

    def set_metadata(self, metadata: GrpcMetadata) -> None:
        self._metadata = tuple(metadata)

    async def _unary(
        self,
        method: Any,
        request: Any,
        *,
        operation: str,
        replay: bool,
    ) -> Any:
        try:
            return await invoke_unary(
                lambda remaining: method(request, **self._rpc_kwargs(timeout_s=remaining)),
                replay=replay,
                deadline_s=self._timeout_s,
                reconnect_grace_seconds=self._reconnect_grace_seconds,
                operation_name=operation,
            )
        except grpc.aio.AioRpcError as exc:
            raise _service_error(exc, operation=operation) from exc

    def _rpc_kwargs(
        self,
        *,
        streaming: bool = False,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {}
        if self._metadata:
            kwargs["metadata"] = self._metadata
        if not streaming:
            kwargs["timeout"] = self._timeout_s if timeout_s is None else timeout_s
        return kwargs
