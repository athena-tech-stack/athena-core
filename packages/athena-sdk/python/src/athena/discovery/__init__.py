"""Typed discovery contracts exposed by the Athena SDK."""

from athena._proto.discovery.v1.discovery_pb2 import (
    BlockInput,
    BlockRegistry,
    DiscoveredBlock,
    DiscoveredWorkflow,
)

__all__ = [
    "BlockInput",
    "BlockRegistry",
    "DiscoveredBlock",
    "DiscoveredWorkflow",
]
