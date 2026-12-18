"""Binding-local operation identity, independent of unrelated call ordering.

The server owns execution scope and request conflict checks. This allocator
only reconstructs local operation names from authored requests on replay.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import fields, is_dataclass
from decimal import Decimal
from enum import Enum
from typing import Any, TypeVar
from uuid import UUID, uuid4

from google.protobuf.message import Message
from pydantic import BaseModel

from athena._value_codec import EXPLICIT_VALUE_TYPES, ValueDecodeMode, decode_value, encode_value
from athena._value_tree import OutputReference
from athena.value_wire import PreparedBulkValue


def request_identity(value: Any) -> Any:
    """Produce a typed, canonical identity without resolving or uploading data."""
    from athena.run_profiles import RunProfileSpec

    if isinstance(value, RunProfileSpec):
        declaration = type(value.message)()
        declaration.CopyFrom(value.message)
        config = []
        for override in declaration.config_overrides:
            config.append(
                request_identity(
                    decode_value(
                        override.values,
                        field_name="profile configuration",
                        mode=ValueDecodeMode.WIRE_EXACT,
                    )
                )
            )
            override.ClearField("values")
        return ["run_profile", request_identity(declaration), config]
    if isinstance(value, Message):
        return [
            "message",
            value.DESCRIPTOR.full_name,
            value.SerializeToString(deterministic=True).hex(),
        ]
    if isinstance(value, OutputReference):
        return ["output", value._replay_identity()]
    if isinstance(value, PreparedBulkValue):
        return ["bulk", value.codec, value.media_type, hashlib.sha256(value.payload).hexdigest()]
    if isinstance(value, EXPLICIT_VALUE_TYPES):
        encoded = encode_value(value, path="replay request")
        return ["value", encoded.SerializeToString(deterministic=True).hex()]
    if isinstance(value, UUID):
        return ["uuid", str(value)]
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Replay request Decimal values must be finite")
        return ["decimal", str(value)]
    if isinstance(value, Enum):
        return request_identity(value.value)
    if isinstance(value, BaseModel):
        return request_identity(value.model_dump(mode="python"))
    if is_dataclass(value) and not isinstance(value, type):
        return request_identity({field.name: getattr(value, field.name) for field in fields(value)})
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise TypeError("Replay request object keys must be strings")
        return ["object", [[key, request_identity(value[key])] for key in sorted(value)]]
    if isinstance(value, (list, tuple)):
        return ["list", [request_identity(item) for item in value]]
    encoded = encode_value(value, path="replay request")
    return ["value", encoded.SerializeToString(deterministic=True).hex()]


class ReplayIdentityAllocator:
    """Count occurrences only among identical requests at an authored call site."""

    def __init__(self) -> None:
        self._occurrences: dict[str, int] = {}

    def allocate(self, *, kind: str, operation: str, location: str, request: Any) -> str:
        if not isinstance(operation, str) or not operation:
            raise TypeError("Replay operation must be a non-empty string")
        encoded = json.dumps(
            [kind, operation, location, request_identity(request)],
            ensure_ascii=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        family = hashlib.sha256(encoded).hexdigest()
        occurrence = self._occurrences.get(family, 0) + 1
        self._occurrences[family] = occurrence
        return f"{kind}-{family}-{occurrence}"


_Command = TypeVar("_Command")


def mutation_key(operation: str, request: Mapping[str, Any]) -> str:
    """Allocate once per interactive call, or reconstruct the key on Block replay."""
    from athena.runtime import active_block_runtime_context

    context = active_block_runtime_context()
    if context is None:
        return str(uuid4())
    return context._allocate_logical_mutation_key(operation, request)


def mutation_command(
    operation: str, command_type: Callable[..., _Command], **request: Any
) -> _Command:
    # Freeze the original fingerprint encoding across the public Agent rename.
    # Existing controller retries must reconstruct the same idempotency key;
    # the command itself carries only the canonical Agent fields.
    replay_request = request
    if operation.startswith("agent."):
        operation = "chat." + operation.removeprefix("agent.")
        replay_request = {
            ("chat_id" if field == "agent_id" else field): value for field, value in request.items()
        }
    key = mutation_key(operation, replay_request)
    return command_type(**request, idempotency_key=key)


def agent_response_key(request_id: str) -> str:
    digest = hashlib.sha256(request_id.encode("utf-8")).hexdigest()
    return f"chat-respond-{digest}"  # Frozen idempotency-key encoding.
