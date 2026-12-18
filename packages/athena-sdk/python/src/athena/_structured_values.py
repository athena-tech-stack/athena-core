"""Size planning shared by execution input, output, and expansion encoders.

Planning selects each representation before any upload. Only reference-free
JSON subtrees may become bulk data; all other leaves retain their identity.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from google.protobuf.message import Message

from athena._proto.value.v1 import value_pb2 as pb
from athena._value_codec import _encode_integer_decimal, encode_value
from athena.output_handle import OutputHandle
from athena.value_types import EncodedValue, InlineBytes

INLINE_BYTES = pb.EXECUTION_VALUE_LIMIT_INLINE_BYTES
MESSAGE_BYTES = pb.EXECUTION_VALUE_LIMIT_MESSAGE_BYTES


class ValueSizeError(ValueError):
    """An execution value cannot fit its supported transport boundary."""


@dataclass(frozen=True)
class BulkValue:
    """A reference-free JSON subtree selected for the existing blob path."""

    value: Any


def validate_message_size(message: Message) -> None:
    size = message.ByteSize()
    if size > MESSAGE_BYTES:
        raise ValueSizeError(
            f"{message.DESCRIPTOR.name} is {size} bytes; the execution message limit is "
            f"{MESSAGE_BYTES} bytes including the envelope. Reduce reference metadata "
            "or split the operation into smaller calls."
        )


def _framed(size: int) -> int:
    # One-byte field tag plus the varint length of a length-delimited field.
    return 1 + max(1, (size.bit_length() + 6) // 7) + size


def _utf8_size(value: str) -> int:
    if value.isascii():
        return len(value)
    # Count non-ASCII bytes in bounded chunks, preserving strict UTF-8 validation
    # without allocating a second full-size representation just for sizing.
    chunk_chars = 16 * 1024
    return sum(
        len(value[offset : offset + chunk_chars].encode("utf-8"))
        for offset in range(0, len(value), chunk_chars)
    )


@dataclass
class _Node:
    value: Any
    size: int
    json: bool
    children: list[tuple[str, _Node]] | None = None


def _inspect(value: Any, path: str, ancestors: set[int]) -> _Node:
    # Every boundary plans the same authored value before selecting uploads.
    if isinstance(value, OutputHandle) and value._format is None:
        if value._serializer is not None:
            raise ValueError(
                "OutputHandle with a custom serializer must declare its canonical format"
            )
        value = value.get_data()
    # Value's scalar oneof tags each occupy one byte, including default values.
    if value is None or isinstance(value, bool):
        return _Node(value, 2, True)  # Empty null message or one-byte boolean.
    if isinstance(value, str):
        return _Node(value, _framed(_utf8_size(value)), True)
    if isinstance(value, int):
        return _Node(value, _framed(len(_encode_integer_decimal(value))), True)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{path} must not contain NaN or infinity")
        return _Node(value, 9, True)  # Tag plus fixed-width double.
    if isinstance(value, InlineBytes):
        payload = value.data
    elif isinstance(value, EncodedValue) and isinstance(value.body, bytes):
        payload = value.body
    else:
        payload = None
    if payload is not None:
        payload_size = len(payload)
        # Large explicit inline payloads are rejected without first copying
        # them into protobuf. Small ones use the canonical codec's exact size.
        size = (
            payload_size
            if payload_size > INLINE_BYTES
            else encode_value(value, path=path).ByteSize()
        )
        return _Node(value, size, False)
    if not isinstance(value, (list, tuple, Mapping)):
        return _Node(value, 0, False)
    identity = id(value)
    if identity in ancestors:
        raise ValueError(f"{path} cannot contain cyclic containers")
    ancestors.add(identity)
    try:
        children = []
        size = 0
        is_object = isinstance(value, Mapping)
        entries = value.items() if is_object else enumerate(value)
        for key, item in entries:
            if is_object and not isinstance(key, str):
                raise TypeError(f"{path} object keys must be strings; got non-string key {key!r}")
            if is_object and (
                not isinstance(key, str) or not key or key.strip() != key or "\0" in key
            ):
                raise ValueError(f"{path} object keys must be non-empty, trimmed, NUL-free strings")
            name = str(key)
            child = _inspect(item, f"{path}/{name}", ancestors)
            children.append((name, child))
            size += (
                _framed(_framed(_utf8_size(name)) + _framed(child.size))
                if is_object
                else _framed(child.size)
            )
        normalized = (
            {name: child.value for name, child in children}
            if is_object
            else [child.value for _, child in children]
        )
        return _Node(normalized, _framed(size), all(c.json for _, c in children), children)
    finally:
        ancestors.remove(identity)


class InlineBudget:
    """One deterministic inline-data allowance for a complete operation."""

    def __init__(self) -> None:
        self.remaining = INLINE_BYTES

    def plan(self, value: Any, *, path: str) -> Any:
        return self._select(_inspect(value, path, set()))

    def _select(self, node: _Node) -> Any:
        if node.json:
            if node.size > self.remaining:
                return BulkValue(node.value)
            self.remaining -= node.size
            return node.value
        if node.children is None:
            if node.size > self.remaining:
                raise ValueSizeError(
                    f"{type(node.value).__name__} exceeds the remaining inline value budget "
                    f"({self.remaining} bytes). Publish bulk bytes or use an EncodedValue "
                    "with a durable BlobRef body."
                )
            self.remaining -= node.size
            return node.value
        # Container names/framing count even when its reference leaves are not
        # inline data. The final RPC check accounts for exact reference sizes.
        overhead = node.size - sum(child.size for _, child in node.children)
        self.remaining = max(0, self.remaining - overhead)
        if isinstance(node.value, dict):
            return {name: self._select(child) for name, child in node.children}
        return [self._select(child) for _, child in node.children]
