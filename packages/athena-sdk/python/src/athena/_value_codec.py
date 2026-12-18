"""Canonical Python SDK translation for ``athena.value.v1.Value``."""

from __future__ import annotations

import json
import math
import pickle
from collections.abc import Mapping
from enum import Enum
from typing import Any
from uuid import UUID

from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena.value_types import ArtifactRef, BlobRef, EncodedValue, InlineBytes, ListRef

EXPLICIT_VALUE_TYPES = (ArtifactRef, BlobRef, EncodedValue, InlineBytes, ListRef)


def is_value_leaf(value: Any) -> bool:
    """Whether a leaf has canonical wire meaning rather than opaque Python data."""
    return value is None or isinstance(value, (bool, int, float, str, *EXPLICIT_VALUE_TYPES))


class ProtoValueError(ValueError):
    """A canonical Value could not be decoded without losing wire meaning."""


class ValueDecodeMode(Enum):
    """Select explicit materialization or a lossless wire-value projection."""

    MATERIALIZED = "materialized"
    WIRE_EXACT = "wire_exact"


def encode_value(value: Any, *, path: str) -> value_pb.Value:
    """Encode one supported ergonomic SDK value without bounded integers."""

    if value is None:
        return value_pb.Value(null_value=value_pb.NullValue())
    if isinstance(value, bool):
        return value_pb.Value(bool_value=value)
    if isinstance(value, str):
        return value_pb.Value(string_value=value)
    if isinstance(value, int):
        return value_pb.Value(integer_decimal=_encode_integer_decimal(value))
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{path} must not contain NaN or infinity")
        return value_pb.Value(float_value=value)
    if isinstance(value, InlineBytes):
        inline = value_pb.InlineBytes(data=value.data)
        if value.media_type is not None:
            inline.media_type = value.media_type
        return value_pb.Value(inline_bytes=inline)
    if isinstance(value, BlobRef):
        return value_pb.Value(blob_ref=_encode_blob_ref(value))
    if isinstance(value, ListRef):
        return value_pb.Value(
            list_ref=value_pb.ListRef(
                execution_output_id=str(value.execution_output_id),
                item_count=value.item_count,
            )
        )
    if isinstance(value, ArtifactRef):
        artifact = artifact_pb.ArtifactRef(artifact_id=str(value.artifact_id))
        if value.name is not None:
            artifact.name = value.name
        if value.uri is not None:
            artifact.external_uri = value.uri
        if value.content is not None:
            artifact.content.CopyFrom(_encode_blob_ref(value.content))
        return value_pb.Value(artifact_ref=artifact)
    if isinstance(value, EncodedValue):
        encoded = value_pb.EncodedValue(codec=value.codec)
        if isinstance(value.body, BlobRef):
            encoded.blob.CopyFrom(_encode_blob_ref(value.body))
        else:
            encoded.inline_bytes = value.body
        if value.media_type is not None:
            encoded.media_type = value.media_type
        if value.schema_uri is not None:
            encoded.schema_uri = value.schema_uri
        return value_pb.Value(encoded_value=encoded)
    if isinstance(value, Mapping):
        fields: list[value_pb.ObjectField] = []
        for name, item in value.items():
            if not isinstance(name, str):
                raise TypeError(f"{path} contains non-string object key {name!r}")
            fields.append(
                value_pb.ObjectField(
                    name=name,
                    value=encode_value(item, path=f"{path}.{name}"),
                )
            )
        return value_pb.Value(object_value=value_pb.ObjectValue(fields=fields))
    if isinstance(value, (list, tuple)):
        return value_pb.Value(
            list_value=value_pb.ListValue(
                items=[
                    encode_value(item, path=f"{path}[{index}]") for index, item in enumerate(value)
                ]
            )
        )
    if isinstance(value, (bytes, bytearray, memoryview)):
        raise TypeError(f"{path} contains bytes; bytes are not supported as inline values")
    raise TypeError(f"{path} contains unsupported Value {type(value).__name__}")


def decode_value(
    value: value_pb.Value,
    *,
    field_name: str,
    mode: ValueDecodeMode = ValueDecodeMode.MATERIALIZED,
) -> Any:
    """Decode one canonical Value under one explicit boundary policy.

    Run results use ``MATERIALIZED`` after acquiring any required transfer
    capability. Transcript reads use ``WIRE_EXACT`` and therefore retain
    byte/reference metadata without network I/O.
    """

    kind = value.WhichOneof("kind")
    if kind == "null_value":
        return None
    if kind == "bool_value":
        return value.bool_value
    if kind == "string_value":
        return value.string_value
    if kind == "integer_decimal":
        decimal = value.integer_decimal
        digits = decimal.removeprefix("-")
        if (
            decimal == "-0"
            or decimal.startswith("+")
            or not digits
            or not digits.isascii()
            or not digits.isdigit()
            or (len(digits) > 1 and digits.startswith("0"))
        ):
            raise ProtoValueError(f"{field_name} contained a noncanonical decimal integer")
        return _parse_decimal_integer(decimal)
    if kind == "float_value":
        if not math.isfinite(value.float_value):
            raise ProtoValueError(f"{field_name} contained a non-finite float")
        return float(value.float_value)
    if kind == "inline_bytes":
        if mode is ValueDecodeMode.WIRE_EXACT:
            return InlineBytes(
                data=bytes(value.inline_bytes.data),
                media_type=(
                    value.inline_bytes.media_type
                    if value.inline_bytes.HasField("media_type")
                    else None
                ),
            )
        return bytes(value.inline_bytes.data)
    if kind == "artifact_ref":
        artifact = value.artifact_ref
        artifact_id = _canonical_uuid(
            artifact.artifact_id,
            field_name=f"{field_name}.artifact_id",
        )
        try:
            return ArtifactRef(
                artifact_id=artifact_id,
                name=artifact.name if artifact.HasField("name") else None,
                uri=(artifact.external_uri if artifact.HasField("external_uri") else None),
                content=(
                    _decode_blob_ref(
                        artifact.content,
                        field_name=f"{field_name}.content",
                    )
                    if artifact.HasField("content")
                    else None
                ),
            )
        except (TypeError, ValueError) as exc:
            raise ProtoValueError(f"{field_name} contained an invalid ArtifactRef") from exc
    if kind == "list_ref":
        try:
            reference = ListRef(
                execution_output_id=_canonical_uuid(
                    value.list_ref.execution_output_id,
                    field_name=f"{field_name}.execution_output_id",
                ),
                item_count=value.list_ref.item_count,
            )
        except (TypeError, ValueError) as exc:
            raise ProtoValueError(f"{field_name} contained an invalid ListRef") from exc
        if mode is ValueDecodeMode.WIRE_EXACT:
            return reference
        raise ProtoValueError(
            f"{field_name} contains a ListRef outside the output transfer boundary"
        )
    if kind == "list_value":
        return [
            decode_value(
                item,
                field_name=f"{field_name}[{index}]",
                mode=mode,
            )
            for index, item in enumerate(value.list_value.items)
        ]
    if kind == "object_value":
        decoded: dict[str, Any] = {}
        for field in value.object_value.fields:
            if field.name in decoded:
                raise ProtoValueError(
                    f"{field_name} contained duplicate object field {field.name!r}"
                )
            if not field.HasField("value"):
                raise ProtoValueError(f"{field_name}.{field.name} omitted its Value")
            decoded[field.name] = decode_value(
                field.value,
                field_name=f"{field_name}.{field.name}",
                mode=mode,
            )
        return decoded
    if kind == "encoded_value":
        encoded = value.encoded_value
        body_kind = encoded.WhichOneof("body")
        if mode is ValueDecodeMode.WIRE_EXACT:
            if body_kind == "inline_bytes":
                body: bytes | BlobRef = bytes(encoded.inline_bytes)
            elif body_kind == "blob":
                body = _decode_blob_ref(
                    encoded.blob,
                    field_name=f"{field_name}.body",
                )
            else:
                raise ProtoValueError(f"{field_name} encoded value omitted its body")
            try:
                return EncodedValue(
                    codec=encoded.codec,
                    body=body,
                    media_type=(encoded.media_type if encoded.HasField("media_type") else None),
                    schema_uri=(encoded.schema_uri if encoded.HasField("schema_uri") else None),
                )
            except (TypeError, ValueError) as exc:
                raise ProtoValueError(f"{field_name} contained an invalid EncodedValue") from exc
        if body_kind != "inline_bytes":
            raise ProtoValueError(
                f"{field_name} contains blob-backed encoded bytes without a transfer capability"
            )
        return decode_codec(
            bytes(encoded.inline_bytes),
            codec=encoded.codec,
            field_name=field_name,
        )
    if kind == "blob_ref":
        if mode is ValueDecodeMode.WIRE_EXACT:
            return _decode_blob_ref(value.blob_ref, field_name=field_name)
        raise ProtoValueError(
            f"{field_name} contains a BlobRef outside the output transfer boundary"
        )
    raise ProtoValueError(f"{field_name} omitted its Value kind")


def _encode_blob_ref(value: BlobRef) -> artifact_pb.BlobRef:
    encoded = artifact_pb.BlobRef(
        blob_id=value.blob_id,
        content_digest=value.content_digest,
        size_bytes=value.size_bytes,
    )
    if value.media_type is not None:
        encoded.media_type = value.media_type
    if value.codec is not None:
        encoded.codec = value.codec
    return encoded


def _decode_blob_ref(
    value: artifact_pb.BlobRef,
    *,
    field_name: str,
) -> BlobRef:
    try:
        return BlobRef(
            blob_id=value.blob_id,
            content_digest=value.content_digest,
            size_bytes=value.size_bytes,
            media_type=value.media_type if value.HasField("media_type") else None,
            codec=value.codec if value.HasField("codec") else None,
        )
    except (TypeError, ValueError) as exc:
        raise ProtoValueError(f"{field_name} contained an invalid BlobRef") from exc


def decode_codec(payload: bytes, *, codec: str, field_name: str) -> Any:
    """Decode a supported exact inline or transferred value codec."""

    if codec == "bytes":
        return payload
    if codec == "pickle":
        try:
            return pickle.loads(payload)
        except (
            EOFError,
            pickle.UnpicklingError,
            AttributeError,
            ImportError,
            IndexError,
        ) as exc:
            raise ProtoValueError(f"{field_name} contained invalid pickle data") from exc
    if codec != "json":
        raise ProtoValueError(f"{field_name} used unsupported codec {codec!r}")
    try:
        text = payload.decode("utf-8", errors="strict")
        decoded = json.loads(
            text,
            parse_int=_parse_decimal_integer,
            parse_constant=lambda token: _raise_nonfinite_json(field_name, token),
            object_pairs_hook=lambda pairs: _unique_json_object(field_name, pairs),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtoValueError(f"{field_name} contained invalid UTF-8 JSON") from exc
    _validate_decoded_json(decoded, field_name=field_name)
    return decoded


def _canonical_uuid(value: str, *, field_name: str) -> UUID:
    try:
        parsed = UUID(value)
    except (AttributeError, TypeError, ValueError) as exc:
        raise ProtoValueError(f"{field_name} was not a UUID") from exc
    if str(parsed) != value:
        raise ProtoValueError(f"{field_name} was not a canonical UUID")
    return parsed


def encode_json_value(value: Any) -> bytes:
    """Encode a validated reference-free JSON tree without limiting integers."""
    chunks: list[bytes] = []

    def write(item: Any) -> None:
        if isinstance(item, dict):
            chunks.append(b"{")
            for index, (name, child) in enumerate(item.items()):
                if not isinstance(name, str):
                    raise TypeError("JSON object keys must be strings")
                if index:
                    chunks.append(b",")
                chunks.append(json.dumps(name, ensure_ascii=False).encode("utf-8"))
                chunks.append(b":")
                write(child)
            chunks.append(b"}")
        elif isinstance(item, (list, tuple)):
            chunks.append(b"[")
            for index, child in enumerate(item):
                if index:
                    chunks.append(b",")
                write(child)
            chunks.append(b"]")
        elif isinstance(item, int) and not isinstance(item, bool):
            chunks.append(_encode_integer_decimal(item).encode("ascii"))
        else:
            chunks.append(json.dumps(item, ensure_ascii=False, allow_nan=False).encode("utf-8"))

    write(value)
    return b"".join(chunks)


def _encode_integer_decimal(value: int) -> str:
    if value == 0:
        return "0"
    negative = value < 0
    magnitude = -value if negative else value
    chunks: list[int] = []
    while magnitude:
        magnitude, remainder = divmod(magnitude, 1_000_000_000)
        chunks.append(remainder)
    encoded = str(chunks.pop())
    encoded += "".join(f"{chunk:09d}" for chunk in reversed(chunks))
    return f"-{encoded}" if negative else encoded


def _parse_decimal_integer(value: str) -> int:
    negative = value.startswith("-")
    digits = value[1:] if negative else value
    result = 0
    first_chunk_size = len(digits) % 9 or 9
    result = int(digits[:first_chunk_size])
    for offset in range(first_chunk_size, len(digits), 9):
        result = result * 1_000_000_000 + int(digits[offset : offset + 9])
    return -result if negative else result


def _raise_nonfinite_json(field_name: str, token: str) -> None:
    raise ProtoValueError(f"{field_name} contained non-finite JSON number {token}")


def _unique_json_object(
    field_name: str,
    pairs: list[tuple[str, Any]],
) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ProtoValueError(f"{field_name} contained duplicate object key {key!r}")
        result[key] = value
    return result


def _validate_decoded_json(value: Any, *, field_name: str) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise ProtoValueError(f"{field_name} contained a non-finite JSON number")
    if isinstance(value, list):
        for item in value:
            _validate_decoded_json(item, field_name=field_name)
    elif isinstance(value, dict):
        for item in value.values():
            _validate_decoded_json(item, field_name=field_name)


__all__ = ["ProtoValueError", "decode_codec", "decode_value", "encode_value"]
