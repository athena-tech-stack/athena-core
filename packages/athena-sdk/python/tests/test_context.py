from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena.context import BlockContext
from athena.value_types import ArtifactRef
from athena.value_wire import encode_value


def _future_timestamp() -> Timestamp:
    timestamp = Timestamp()
    timestamp.FromDatetime(datetime(2099, 1, 1, tzinfo=UTC))
    return timestamp


class _Worker:
    reconnect_grace_seconds = 0

    def __init__(
        self,
        *,
        upload_path: Path | None = None,
        artifact: block_pb.ArtifactMetadata | None = None,
        capability: artifact_pb.TransferCapability | None = None,
    ) -> None:
        self.upload_path = upload_path
        self.artifact = artifact
        self.capability = capability
        self.events: list[dict[str, Any]] = []
        self.pause_entered = asyncio.Event()
        self.resume = asyncio.Event()
        self.prepare_calls: list[dict[str, Any]] = []
        self.commit_calls: list[dict[str, Any]] = []
        self.external_calls: list[dict[str, Any]] = []

    async def publish_event(self, **kwargs: Any) -> None:
        self.events.append(kwargs)

    async def wait_until_runnable(self, **_kwargs: Any):
        self.pause_entered.set()
        await self.resume.wait()
        return block_pb.GetTaskReadinessResponse(
            runnable={},
            run_id=str(uuid4()),
            node_id="train",
        )

    async def prepare_artifact_upload(self, **kwargs: Any):
        self.prepare_calls.append(kwargs)
        assert self.upload_path is not None
        return block_pb.PrepareArtifactUploadResponse(
            artifact_upload_id="upload-a",
            upload_required=True,
            local=block_pb.LocalOutputTarget(path=str(self.upload_path)),
        )

    async def commit_artifact_upload(self, **kwargs: Any):
        self.commit_calls.append(kwargs)
        assert self.artifact is not None
        return self.artifact

    async def register_external_artifact(self, **kwargs: Any):
        self.external_calls.append(kwargs)
        assert self.artifact is not None
        return self.artifact

    async def get_artifact(self, **_kwargs: Any):
        assert self.artifact is not None
        return self.artifact

    async def acquire_artifact_download(self, **_kwargs: Any):
        assert self.capability is not None
        return self.capability


def _artifact(
    artifact_id: str,
    *,
    payload: bytes | None = None,
    format: str = "json",
    external_uri: str | None = None,
) -> block_pb.ArtifactMetadata:
    ref = artifact_pb.ArtifactRef(
        artifact_id=artifact_id,
        name="dataset",
    )
    if external_uri is not None:
        ref.external_uri = external_uri
    if payload is not None:
        ref.content.CopyFrom(
            artifact_pb.BlobRef(
                blob_id="blob-a",
                content_digest=hashlib.sha256(payload).hexdigest(),
                size_bytes=len(payload),
                codec=format,
            )
        )
    return block_pb.ArtifactMetadata(
        artifact=ref,
        format=format,
        media_type="application/json",
        tags=["training"],
        metadata=encode_value({"split": "train"}, path="metadata"),
        byte_delivery=(
            block_pb.ARTIFACT_BYTE_DELIVERY_REFERENCE_ONLY
            if external_uri is not None
            else block_pb.ARTIFACT_BYTE_DELIVERY_MANAGED
        ),
    )


@pytest.mark.asyncio
async def test_context_uses_typed_events_and_cooperative_pause() -> None:
    worker = _Worker()
    context = BlockContext(
        run_id=uuid4(),
        node_id="train",
        config={"epochs": 2},
        secrets={"TOKEN": "secret"},
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
    )
    try:
        await context.emit_metric(
            "loss value",
            0.5,
            step=1.25,
        )
        await context.emit_progress(2, 10, "training")
        await context.emit_log("started", level="info", source="trainer")

        pause = asyncio.create_task(context.check_pause())
        await worker.pause_entered.wait()
        assert not pause.done()
        worker.resume.set()
        assert await pause is False
    finally:
        await context.close()

    metric = worker.events[0]["metric"]
    assert metric.name == "loss value"
    assert metric.step == 1.25
    assert metric.value == 0.5
    assert worker.events[1]["progress"].completed == 2
    assert worker.events[2]["log"].target == "trainer"


@pytest.mark.asyncio
async def test_context_preserves_authored_event_text_for_rust_admission() -> None:
    worker = _Worker()
    context = BlockContext(worker=worker, task_id="task-a")  # type: ignore[arg-type]
    try:
        await context.emit_log(" message\n", source=" source ")
        await context.emit_metric(" loss value ", 1)
        await context.emit_metric("", 1)
    finally:
        await context.close()

    assert worker.events[0]["log"].message == " message\n"
    assert worker.events[0]["log"].target == " source "
    assert worker.events[1]["metric"].name == " loss value "
    assert worker.events[2]["metric"].name == ""


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["emit_metric", "emit_metrics"])
async def test_context_rejects_retired_metric_labels(method: str) -> None:
    worker = _Worker()
    context = BlockContext(worker=worker, task_id="task-a")  # type: ignore[arg-type]
    try:
        arguments = ("loss", 1) if method == "emit_metric" else ({"loss": 1},)
        with pytest.raises(TypeError, match="unexpected keyword argument 'labels'"):
            await getattr(context, method)(*arguments, labels={"split": "train"})
    finally:
        await context.close()
    assert worker.events == []


@pytest.mark.asyncio
async def test_context_forwards_domain_values_to_rust_admission() -> None:
    worker = _Worker()
    context = BlockContext(worker=worker, task_id="task-a")  # type: ignore[arg-type]
    try:
        await context.emit_metric("loss", float("inf"))
        await context.emit_progress(3, 2)
    finally:
        await context.close()
    assert worker.events[0]["metric"].value == float("inf")
    assert worker.events[1]["progress"].completed == 3
    assert worker.events[1]["progress"].total == 2


@pytest.mark.asyncio
async def test_managed_artifact_registration_uploads_and_returns_typed_token(
    tmp_path: Path,
) -> None:
    payload = b'{"rows":3}'
    source = tmp_path / "dataset.json"
    source.write_bytes(payload)
    upload_path = tmp_path / "upload.bin"
    artifact_id = str(uuid4())
    worker = _Worker(
        upload_path=upload_path,
        artifact=_artifact(artifact_id, payload=payload),
    )
    context = BlockContext(
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
    )
    try:
        registered = await context.artifacts.register(
            source,
            name="dataset",
            format="json",
            tags=["training"],
            metadata={"split": "train"},
        )
    finally:
        await context.close()

    assert upload_path.read_bytes() == payload
    assert worker.prepare_calls[0]["sha256"] == hashlib.sha256(payload).digest()
    assert registered.artifact_id == UUID(artifact_id)
    assert registered.as_ref() == registered.ref
    assert registered.as_data().artifact is registered


@pytest.mark.asyncio
async def test_external_artifact_is_reference_only() -> None:
    artifact_id = str(uuid4())
    worker = _Worker(
        artifact=_artifact(
            artifact_id,
            external_uri="s3://bucket/model",
        )
    )
    context = BlockContext(
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
    )
    try:
        registered = await context.artifacts.register(
            "s3://bucket/model",
            name="model",
            connection="warehouse",
        )
        with pytest.raises(ValueError, match="reference-only"):
            await context.artifacts.resolve(registered)
        with pytest.raises(ValueError, match="cannot be returned as data"):
            registered.as_data()
    finally:
        await context.close()

    assert worker.external_calls[0]["provider_connection_name"] == "warehouse"


@pytest.mark.asyncio
async def test_artifact_resolve_verifies_blob_and_loads_codec(
    tmp_path: Path,
) -> None:
    payload = b'{"rows":3}'
    artifact_id = str(uuid4())

    async def transfer(request: httpx.Request) -> httpx.Response:
        assert request.headers["x-download-token"] == "token"
        return httpx.Response(200, content=payload)

    data_client = httpx.AsyncClient(transport=httpx.MockTransport(transfer))
    worker = _Worker(
        artifact=_artifact(artifact_id, payload=payload),
        capability=artifact_pb.TransferCapability(
            url="https://data.example.test/blob",
            expires_at=_future_timestamp(),
            headers=[
                artifact_pb.TransferHeader(
                    name="x-download-token",
                    value="token",
                )
            ],
        ),
    )
    context = BlockContext(
        worker=worker,  # type: ignore[arg-type]
        task_id="task-a",
        data_client=data_client,
    )
    ref = ArtifactRef(artifact_id=artifact_id)
    try:
        monkeypatch_dir = tmp_path / "artifacts"
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv("ATHENA_ARTIFACTS_DIR", str(monkeypatch_dir))
            resolved = await context.artifacts.resolve(ref)
            loaded = await context.artifacts.load(ref)
    finally:
        await context.close()
        await data_client.aclose()

    assert resolved.read_bytes() == payload
    assert loaded == {"rows": 3}


@pytest.mark.asyncio
async def test_pure_context_has_no_ambient_worker_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ATHENA_FAIL_ON_EVENT_ERROR", "true")
    context = BlockContext(config={"epochs": 1})
    try:
        assert context.config == {"epochs": 1}
        with pytest.raises(RuntimeError, match="harness-injected"):
            await context.emit_log("cannot publish")
    finally:
        await context.close()


@pytest.mark.asyncio
async def test_signed_upload_has_inactivity_timeouts_and_recovers_transport_stalls(monkeypatch):
    from athena._retry import recover_operation
    from athena.context import _write_upload_target

    target = block_pb.PrepareOutputResponse(
        output_upload_id="upload",
        upload_required=True,
        signed=block_pb.SignedOutputTarget(
            url="https://storage.test/upload",
            expires_unix_ms=4070908800000,
        ),
    )
    requests = []

    def respond(request):
        requests.append(request)
        assert all(value == 30.0 for value in request.extensions["timeout"].values())
        if len(requests) == 1:
            raise httpx.WriteTimeout("stalled", request=request)
        return httpx.Response(200)

    client_type = httpx.AsyncClient
    monkeypatch.setattr(
        "athena.context.httpx.AsyncClient",
        lambda **kwargs: client_type(transport=httpx.MockTransport(respond), **kwargs),
    )

    async def wait(_delay):
        pass

    monkeypatch.setattr("athena._retry._sleep", wait)
    await recover_operation(
        lambda: _write_upload_target(target, b"same payload", media_type=None),
        reconnect_grace_seconds=60,
    )
    assert len(requests) == 2
    assert [request.content for request in requests] == [b"same payload", b"same payload"]
