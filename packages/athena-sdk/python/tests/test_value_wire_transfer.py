"""Behavioral coverage for bounded worker Value transfer and hydration."""

from __future__ import annotations

import hashlib
import json
import pickle
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena.value_wire import ValueWireError, download_blob, encode_bulk_value, hydrate_value


def _blob(payload: bytes, *, blob_id: str = "blob-1", codec: str = "bytes") -> artifact_pb.BlobRef:
    return artifact_pb.BlobRef(
        blob_id=blob_id,
        content_digest=hashlib.sha256(payload).hexdigest(),
        size_bytes=len(payload),
        codec=codec,
    )


def _capability(
    *,
    url: str = "https://data.example/blob",
    expires_at: datetime | None = None,
    headers: list[tuple[str, str]] | None = None,
) -> artifact_pb.TransferCapability:
    capability = artifact_pb.TransferCapability(url=url)
    if expires_at is not None:
        capability.expires_at.FromDatetime(expires_at)
    for name, value in headers or []:
        capability.headers.add(name=name, value=value)
    return capability


@pytest.mark.asyncio
async def test_hydrate_recurses_nested_values_and_downloads_both_blob_forms() -> None:
    raw = b"raw-bytes"
    document = {"score": 0.875, "labels": ["a", "b"]}
    encoded = json.dumps(document).encode()
    values = value_pb.Value(
        object_value=value_pb.ObjectValue(
            fields=[
                value_pb.ObjectField(
                    name="items",
                    value=value_pb.Value(
                        list_value=value_pb.ListValue(
                            items=[
                                value_pb.Value(blob_ref=_blob(raw, blob_id="raw")),
                                value_pb.Value(
                                    encoded_value=value_pb.EncodedValue(
                                        codec="json",
                                        blob=_blob(encoded, blob_id="json", codec="json"),
                                    )
                                ),
                            ]
                        )
                    ),
                )
            ]
        )
    )
    payloads = {"raw": raw, "json": encoded}
    acquired: list[str] = []

    async def acquire(blob_id: str, value_path: tuple[str, ...]) -> artifact_pb.TransferCapability:
        acquired.append(blob_id)
        return _capability(
            url=f"https://data.example/{blob_id}",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            headers=[("X-Signed-Token", "secret")],
        )

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.headers["x-signed-token"] == "secret"
        return httpx.Response(200, content=payloads[request.url.path.removeprefix("/")])

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as data_client:
        hydrated = await hydrate_value(
            values,
            field_name="input",
            acquire=acquire,
            data_client=data_client,
        )

    assert hydrated == {"items": [raw, document]}
    assert acquired == ["raw", "json"]


@pytest.mark.parametrize(
    "field",
    [
        value_pb.ObjectField(name=""),
        value_pb.ObjectField(name="item"),
    ],
)
@pytest.mark.asyncio
async def test_hydrate_rejects_incomplete_object_fields(field: value_pb.ObjectField) -> None:
    value = value_pb.Value(object_value=value_pb.ObjectValue(fields=[field]))
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(ValueWireError, match="invalid object field"):
            await hydrate_value(
                value,
                field_name="input",
                acquire=lambda _blob_id, _path: pytest.fail("acquire must not be called"),
                data_client=data_client,
            )


@pytest.mark.asyncio
async def test_hydrate_rejects_duplicate_object_fields() -> None:
    value = value_pb.Value(
        object_value=value_pb.ObjectValue(
            fields=[
                value_pb.ObjectField(name="item", value=value_pb.Value(string_value="first")),
                value_pb.ObjectField(name="item", value=value_pb.Value(string_value="second")),
            ]
        )
    )
    async with httpx.AsyncClient() as data_client:
        with pytest.raises(ValueWireError, match="invalid object field 'item'"):
            await hydrate_value(
                value,
                field_name="input",
                acquire=lambda _blob_id, _path: pytest.fail("acquire must not be called"),
                data_client=data_client,
            )


@pytest.mark.parametrize(
    ("blob", "capability", "message"),
    [
        (
            _blob(b"ok", blob_id=""),
            _capability(expires_at=datetime.now(UTC) + timedelta(minutes=5)),
            "omitted blob_id",
        ),
        (
            artifact_pb.BlobRef(blob_id="blob", content_digest="BAD", size_bytes=2),
            _capability(expires_at=datetime.now(UTC) + timedelta(minutes=5)),
            "noncanonical SHA-256",
        ),
        (
            _blob(b"ok"),
            _capability(
                url="file:///tmp/blob", expires_at=datetime.now(UTC) + timedelta(minutes=5)
            ),
            "invalid URL",
        ),
        (_blob(b"ok"), _capability(), "omitted expires_at"),
        (
            _blob(b"ok"),
            _capability(expires_at=datetime.now(UTC) - timedelta(seconds=1)),
            "has expired",
        ),
        (
            _blob(b"ok"),
            _capability(
                expires_at=datetime.now(UTC) + timedelta(minutes=5),
                headers=[("X-Key", "one"), ("x-key", "two")],
            ),
            "duplicate headers",
        ),
    ],
)
@pytest.mark.asyncio
async def test_download_rejects_invalid_capabilities_before_network_access(
    blob: artifact_pb.BlobRef,
    capability: artifact_pb.TransferCapability,
    message: str,
) -> None:
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: pytest.fail("network must not be reached"))
    ) as data_client:
        with pytest.raises(ValueWireError, match=message):
            await download_blob(
                blob,
                capability,
                field_name="input",
                data_client=data_client,
            )


@pytest.mark.asyncio
async def test_download_rejects_unrepresentable_expiry_before_network_access() -> None:
    capability = _capability()
    capability.expires_at.seconds = 253_402_300_800
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: pytest.fail("network must not be reached"))
    ) as data_client:
        with pytest.raises(ValueWireError, match="invalid expires_at"):
            await download_blob(
                _blob(b"ok"),
                capability,
                field_name="input",
                data_client=data_client,
            )


@pytest.mark.parametrize(
    ("payload", "blob", "message"),
    [
        (b"x", _blob(b"expected"), "size mismatch"),
        (b"corrupt!", _blob(b"expected"), "SHA-256 verification"),
    ],
)
@pytest.mark.asyncio
async def test_download_fails_closed_on_payload_integrity_mismatch(
    payload: bytes,
    blob: artifact_pb.BlobRef,
    message: str,
) -> None:
    capability = _capability(expires_at=datetime.now(UTC) + timedelta(minutes=5))
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: httpx.Response(200, content=payload))
    ) as data_client:
        with pytest.raises(ValueWireError, match=message):
            await download_blob(
                blob,
                capability,
                field_name="input",
                data_client=data_client,
            )


def test_bulk_encoding_uses_bytes_json_and_pickle_by_value_kind() -> None:
    assert encode_bulk_value(memoryview(b"raw")) == (
        b"raw",
        "bytes",
        "application/octet-stream",
    )

    payload, codec, media_type = encode_bulk_value({"greeting": "héllo"})
    assert json.loads(payload) == {"greeting": "héllo"}
    assert (codec, media_type) == ("json", "application/json")

    python_only = {1, 2, 3}
    payload, codec, media_type = encode_bulk_value(python_only)
    assert pickle.loads(payload) == python_only
    assert (codec, media_type) == ("pickle", "application/vnd.python.pickle")


@pytest.mark.asyncio
async def test_paged_lists_hydrate_in_order_with_exact_nested_download_paths() -> None:
    from uuid import UUID

    from athena import ArtifactRef

    root, first, second, nested, nested_page, alias = (str(UUID(int=n)) for n in range(1, 7))
    artifact_id = UUID(int=7)
    payload = b'["third", "fourth"]'
    blob = _blob(payload, blob_id="json-page", codec="json")
    reference = value_pb.Value(list_ref=value_pb.ListRef(execution_output_id=root, item_count=4))
    pages = {
        ((alias, root), 0): value_pb.ListPage(
            start_index=0,
            item_count=2,
            page_output_id=first,
            value=value_pb.Value(
                list_value=value_pb.ListValue(
                    items=[
                        value_pb.Value(
                            artifact_ref=artifact_pb.ArtifactRef(artifact_id=str(artifact_id))
                        ),
                        value_pb.Value(
                            list_ref=value_pb.ListRef(execution_output_id=nested, item_count=1)
                        ),
                    ]
                )
            ),
        ),
        ((alias, root, first, nested), 0): value_pb.ListPage(
            start_index=0,
            item_count=1,
            page_output_id=nested_page,
            value=value_pb.Value(
                list_value=value_pb.ListValue(items=[value_pb.Value(integer_decimal="42")])
            ),
        ),
        ((alias, root), 2): value_pb.ListPage(
            start_index=2, item_count=2, page_output_id=second, value=value_pb.Value(blob_ref=blob)
        ),
    }
    reads = []
    downloads = []

    async def read_page(path: tuple[str, ...], index: int) -> value_pb.ListPage:
        reads.append((path, index))
        return pages[(path, index)]

    async def acquire(blob_id: str, path: tuple[str, ...]) -> artifact_pb.TransferCapability:
        downloads.append((blob_id, path))
        return _capability(expires_at=datetime.now(UTC) + timedelta(minutes=5))

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=payload))
    ) as client:
        result = await hydrate_value(
            reference,
            field_name="result",
            acquire=acquire,
            data_client=client,
            read_list_page=read_page,
            value_path=(alias,),
        )
    assert result == [ArtifactRef(artifact_id=artifact_id), [42], "third", "fourth"]
    assert reads == list(pages)
    assert downloads == [("json-page", (alias, root, second))]


@pytest.mark.parametrize(
    "malformation",
    ["gap", "empty", "overflow", "count", "missing", "identity", "cycle", "wrong_value"],
)
@pytest.mark.asyncio
async def test_paged_list_rejects_malformed_progress_without_requesting_another_page(
    malformation: str,
) -> None:
    from uuid import UUID

    root, page_id = str(UUID(int=1)), str(UUID(int=2))
    reference = value_pb.Value(list_ref=value_pb.ListRef(execution_output_id=root, item_count=2))
    page = value_pb.ListPage(
        start_index=0,
        item_count=2,
        page_output_id=page_id,
        value=value_pb.Value(
            list_value=value_pb.ListValue(
                items=[value_pb.Value(bool_value=True), value_pb.Value(bool_value=False)]
            )
        ),
    )
    if malformation == "gap":
        page.start_index = 1
    if malformation == "empty":
        page.item_count = 0
    if malformation == "overflow":
        page.item_count = 3
    if malformation == "count":
        page.value.list_value.items.pop()
    if malformation == "missing":
        page.ClearField("value")
    if malformation == "identity":
        page.page_output_id = "not-a-uuid"
    if malformation == "cycle":
        page.page_output_id = root
    if malformation == "wrong_value":
        page.value.CopyFrom(value_pb.Value(string_value="not a page"))
    reads = 0

    async def read_page(path: tuple[str, ...], index: int) -> value_pb.ListPage:
        nonlocal reads
        reads += 1
        assert reads == 1
        assert (path, index) == ((root,), 0)
        return page

    async with httpx.AsyncClient() as client:
        with pytest.raises(ValueWireError):
            await hydrate_value(
                reference,
                field_name="result",
                acquire=lambda *_: pytest.fail("unexpected download"),
                data_client=client,
                read_list_page=read_page,
            )
    assert reads == 1


@pytest.mark.asyncio
async def test_empty_list_reference_needs_no_page_request() -> None:
    from uuid import UUID

    async with httpx.AsyncClient() as client:
        assert (
            await hydrate_value(
                value_pb.Value(
                    list_ref=value_pb.ListRef(execution_output_id=str(UUID(int=1)), item_count=0)
                ),
                field_name="empty",
                acquire=lambda *_: pytest.fail("unexpected download"),
                data_client=client,
            )
            == []
        )
