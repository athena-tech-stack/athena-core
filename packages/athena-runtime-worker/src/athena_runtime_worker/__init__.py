"""Athena stateless Python provider runtime worker.

The worker dials the Rust control-api ``RuntimeWorkerGatewayService`` over gRPC and
serves provider model-turn and compaction tasks. It owns provider SDK calls and
compaction helpers only; Rust owns tool execution and all durable state.

Keep package import dependency-light so provider wire-projection helpers can be
shared with acceptance fixtures without loading gRPC, HTTP, or worker state.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .worker import RuntimeWorker, WorkerConfig

__all__ = ["RuntimeWorker", "WorkerConfig"]


def __getattr__(name: str) -> Any:
    if name in __all__:
        from .worker import RuntimeWorker, WorkerConfig

        return {"RuntimeWorker": RuntimeWorker, "WorkerConfig": WorkerConfig}[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
