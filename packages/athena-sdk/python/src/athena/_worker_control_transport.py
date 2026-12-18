"""Worker control I/O independent of the user-code asyncio loop.

The synchronous gRPC request producer has its own transport thread. CPU-bound
user code therefore cannot suppress heartbeats by occupying the asyncio loop.
Responses join that loop through one blocking read at a time; cancellation owns
both the producer and the outstanding transport read.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any, cast

import grpc

from athena._proto.runtime.block.v1 import block_worker_pb2 as pb


class AssignmentControlCall:
    def __init__(
        self,
        method: Callable[..., Any],
        fence: pb.WorkerFence,
        interval_s: float,
        metadata: tuple[tuple[str, str], ...],
    ) -> None:
        self._stopped = threading.Event()

        def heartbeats() -> Iterator[pb.AssignmentControlRequest]:
            while not self._stopped.is_set():
                yield pb.AssignmentControlRequest(fence=fence)
                if self._stopped.wait(interval_s):
                    return

        self._call = method(heartbeats(), metadata=metadata)

    def cancel(self) -> None:
        self._stopped.set()
        self._call.cancel()

    def __aiter__(self) -> AsyncIterator[pb.AssignmentControlResponse]:
        return self._responses()

    async def _responses(self) -> AsyncIterator[pb.AssignmentControlResponse]:
        try:
            while True:
                # Never propagate StopIteration across an asyncio Future.
                response = await asyncio.to_thread(next, self._call, None)
                if response is None:
                    return
                yield response
        except grpc.RpcError as error:
            # Keep one failure/recovery classifier for both gRPC transports.
            call = cast(grpc.Call, error)
            raise grpc.aio.AioRpcError(
                code=call.code(),
                initial_metadata=grpc.aio.Metadata(*(call.initial_metadata() or ())),
                trailing_metadata=grpc.aio.Metadata(*(call.trailing_metadata() or ())),
                details=call.details(),
            ) from error
        finally:
            self.cancel()
