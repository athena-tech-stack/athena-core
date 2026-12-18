"""Canonical JSON Schema projection for typed Workflow inputs."""

from __future__ import annotations

import json
from typing import Any

from pydantic import TypeAdapter
from pydantic.errors import PydanticUserError

from athena._proto.value.v1 import value_pb2 as value_pb

WORKFLOW_VALIDATION_SCHEMA_CODEC = "athena.workflow.validation-schema.v1+json"
WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE = "application/schema+json"
WORKFLOW_VALIDATION_SCHEMA_DIALECT = "https://json-schema.org/draft/2020-12/schema"
WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES = 1024 * 1024


def workflow_input_validation_schema(
    annotation: Any,
    *,
    input_name: str,
) -> value_pb.EncodedValue:
    """Encode one resolved language annotation as canonical JSON Schema."""

    try:
        document = TypeAdapter(annotation).json_schema()
    except (TypeError, PydanticUserError) as error:
        raise ValueError(
            f"workflow input {input_name!r} annotation cannot be represented as JSON Schema: "
            f"{error}"
        ) from error
    body = json.dumps(
        document,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    if len(body) > WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES:
        raise ValueError(
            f"workflow input {input_name!r} validation schema exceeds "
            f"{WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES} bytes"
        )
    return value_pb.EncodedValue(
        codec=WORKFLOW_VALIDATION_SCHEMA_CODEC,
        inline_bytes=body,
        media_type=WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE,
        schema_uri=WORKFLOW_VALIDATION_SCHEMA_DIALECT,
    )


__all__ = [
    "WORKFLOW_VALIDATION_SCHEMA_CODEC",
    "WORKFLOW_VALIDATION_SCHEMA_DIALECT",
    "WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES",
    "WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE",
    "workflow_input_validation_schema",
]
