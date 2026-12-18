"""Generated worker gateway protobuf/gRPC import surface.

The generated tree is committed under ``athena_runtime_worker.generated.athena``
with package-scoped imports so the worker never mutates ``sys.path`` or collides
with ``buildathena-sdk``'s top-level ``athena`` package.
"""

from __future__ import annotations

from athena_runtime_worker.generated.athena.common.v1 import errors_pb2 as failure_pb
from athena_runtime_worker.generated.athena.runtime.worker.v1 import runtime_worker_pb2 as pb
from athena_runtime_worker.generated.athena.runtime.worker.v1 import (
    runtime_worker_pb2_grpc as pb_grpc,
)
from athena_runtime_worker.generated.athena.session.v1 import message_pb2 as message_pb

__all__ = ["failure_pb", "message_pb", "pb", "pb_grpc"]
