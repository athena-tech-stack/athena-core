"""Block-worker transfer and hydration on top of the canonical Value codec.

``athena._value_codec`` owns the Python projection for
``athena.value.v1.Value``. This module adds bounded blob transfer and bulk
encoding for the disposable Block worker.
"""

from __future__ import annotations

import hashlib
import pickle
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

import httpx

from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._transfer_errors import transfer_failures
from athena._value_codec import (
    EXPLICIT_VALUE_TYPES,
    ProtoValueError,
    ValueDecodeMode,
    _canonical_uuid,
    decode_codec,
    encode_json_value,
)
from athena._value_codec import (
    decode_value as decode_value,
)
from athena._value_codec import (
    encode_value as encode_value,
)

ValueWireError = ProtoValueError


async def hydrate_value(
    value: value_pb.Value,
    *,
    field_name: str,
    acquire: Callable[[str, tuple[str, ...]], Awaitable[artifact_pb.TransferCapability]],
    data_client: httpx.AsyncClient,
    read_list_page: Callable[[tuple[str, ...], int], Awaitable[value_pb.ListPage]] | None = None,
    value_path: tuple[str, ...] = (),
) -> Any:
    """Decode a Value and exercise separately acquired capabilities for blobs."""

    kind = value.WhichOneof("kind")
    if kind == "list_ref":
        reference = decode_value(value, field_name=field_name, mode=ValueDecodeMode.WIRE_EXACT)
        root_id = str(reference.execution_output_id)
        root_path = (
            value_path if value_path and value_path[-1] == root_id else (*value_path, root_id)
        )
        if root_id in root_path[:-1]:
            raise ValueWireError(f"{field_name} contains a cyclic list reference")
        items: list[Any] = []
        while len(items) < reference.item_count:
            if read_list_page is None:
                raise ValueWireError(f"{field_name} requires an authorized list page reader")
            page = await read_list_page(root_path, len(items))
            if (
                not isinstance(page, value_pb.ListPage)
                or page.start_index != len(items)
                or page.item_count == 0
                or page.item_count > reference.item_count - len(items)
                or not page.HasField("value")
            ):
                raise ValueWireError(f"{field_name} received an invalid list page range")
            page_id = str(
                _canonical_uuid(page.page_output_id, field_name=f"{field_name}.page_output_id")
            )
            if page_id in root_path or page_id == "00000000-0000-0000-0000-000000000000":
                raise ValueWireError(f"{field_name} received an invalid list page identity")
            page_kind = page.value.WhichOneof("kind")
            if page_kind != "list_value" and not (
                page_kind == "blob_ref" and page.value.blob_ref.codec == "json"
            ):
                raise ValueWireError(f"{field_name} received an invalid list page value")
            decoded_page = await hydrate_value(
                page.value,
                field_name=f"{field_name}[{page.start_index}:]",
                acquire=acquire,
                data_client=data_client,
                read_list_page=read_list_page,
                value_path=(*root_path, page_id),
            )
            if not isinstance(decoded_page, list) or len(decoded_page) != page.item_count:
                raise ValueWireError(f"{field_name} received a list page with the wrong item count")
            items.extend(decoded_page)
        return items
    if kind == "list_value":
        return [
            await hydrate_value(
                item,
                field_name=f"{field_name}[{index}]",
                acquire=acquire,
                data_client=data_client,
                read_list_page=read_list_page,
                value_path=value_path,
            )
            for index, item in enumerate(value.list_value.items)
        ]
    if kind == "object_value":
        decoded: dict[str, Any] = {}
        for field in value.object_value.fields:
            if not field.name or field.name in decoded or not field.HasField("value"):
                raise ValueWireError(
                    f"{field_name} contained an invalid object field {field.name!r}"
                )
            decoded[field.name] = await hydrate_value(
                field.value,
                field_name=f"{field_name}.{field.name}",
                acquire=acquire,
                data_client=data_client,
                read_list_page=read_list_page,
                value_path=value_path,
            )
        return decoded
    if kind == "blob_ref":
        blob = value.blob_ref
        payload = await download_blob(
            blob,
            await acquire(blob.blob_id, value_path),
            field_name=field_name,
            data_client=data_client,
        )
        codec = blob.codec if blob.HasField("codec") else "bytes"
        return decode_codec(payload, codec=codec, field_name=field_name)
    if kind == "encoded_value" and value.encoded_value.WhichOneof("body") == "blob":
        encoded = value.encoded_value
        blob = encoded.blob
        payload = await download_blob(
            blob,
            await acquire(blob.blob_id, value_path),
            field_name=field_name,
            data_client=data_client,
        )
        return decode_codec(payload, codec=encoded.codec, field_name=field_name)
    return decode_value(value, field_name=field_name)


async def download_blob(
    blob: artifact_pb.BlobRef,
    capability: artifact_pb.TransferCapability,
    *,
    field_name: str,
    data_client: httpx.AsyncClient,
) -> bytes:
    """Download and verify one immutable BlobRef."""

    if not blob.blob_id.strip():
        raise ValueWireError(f"{field_name} BlobRef omitted blob_id")
    digest = blob.content_digest
    if (
        len(digest) != 64
        or digest != digest.lower()
        or any(character not in "0123456789abcdef" for character in digest)
    ):
        raise ValueWireError(f"{field_name} BlobRef contained a noncanonical SHA-256 digest")
    parsed = urlsplit(capability.url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueWireError(f"{field_name} transfer capability contained an invalid URL")
    if not capability.HasField("expires_at"):
        raise ValueWireError(f"{field_name} transfer capability omitted expires_at")
    try:
        expires_at = capability.expires_at.ToDatetime(tzinfo=UTC)
    except (OverflowError, ValueError) as error:
        raise ValueWireError(
            f"{field_name} transfer capability contained an invalid expires_at"
        ) from error
    if expires_at <= datetime.now(UTC):
        raise ValueWireError(f"{field_name} transfer capability has expired")
    headers: dict[str, str] = {}
    for header in capability.headers:
        normalized = header.name.lower()
        if not normalized or normalized in headers:
            raise ValueWireError(f"{field_name} transfer capability contained duplicate headers")
        headers[normalized] = header.value
    with transfer_failures():
        response = await data_client.get(
            capability.url,
            headers=headers,
            follow_redirects=True,
            timeout=None,
        )
        response.raise_for_status()
    payload = bytes(response.content)
    if len(payload) != blob.size_bytes:
        raise ValueWireError(
            f"{field_name} BlobRef size mismatch: expected {blob.size_bytes}, "
            f"received {len(payload)}"
        )
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueWireError(f"{field_name} BlobRef failed SHA-256 verification")
    return payload


@dataclass(frozen=True)
class PreparedBulkValue:
    """One serialization shared by replay identity and the eventual upload."""

    payload: bytes
    codec: str
    media_type: str


def encode_bulk_value(value: Any) -> tuple[bytes, str, str]:
    """Serialize one opaque input/output leaf with an explicit canonical codec."""

    from athena._structured_values import BulkValue
    from athena.output_handle import OutputHandle

    if isinstance(value, PreparedBulkValue):
        return value.payload, value.codec, value.media_type

    if isinstance(value, EXPLICIT_VALUE_TYPES):
        raise TypeError(
            f"{type(value).__name__} has explicit wire meaning and must use canonical value encoding"
        )

    if isinstance(value, BulkValue):
        return encode_json_value(value.value), "json", "application/json"

    if isinstance(value, OutputHandle):
        if value._format not in {"json", "pickle", "bytes"}:
            raise ValueError("An opaque OutputHandle must declare json, pickle, or bytes format")
        payload = value.serialize()
        if not isinstance(payload, bytes):
            raise TypeError("OutputHandle serializer must return bytes")
        media_types = {
            "json": "application/json",
            "pickle": "application/vnd.python.pickle",
            "bytes": "application/octet-stream",
        }
        return payload, value._format, value.mime_type or media_types[value._format]

    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value), "bytes", "application/octet-stream"
    try:
        payload = encode_json_value(value)
    except (TypeError, ValueError, OverflowError):
        return (
            pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL),
            "pickle",
            "application/vnd.python.pickle",
        )
    return payload, "json", "application/json"
