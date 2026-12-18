from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from athena import ArtifactRef
from athena._proto.execution.v1 import output_pb2 as execution_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._value_codec import encode_value
from athena.block_worker_client import BlockWorkerClientError
from athena.context import RegisteredArtifact
from athena.harness import (
    CONTROL_ENDPOINT_ENV,
    _cancel_active,
    _execute_and_finish,
    _publish_output,
    _publish_runtime_input,
    _read_task_inputs,
    _run_worker,
)
from athena.output_handle import OutputHandle


class _Worker:
    reconnect_grace_seconds = 0

    def __init__(
        self,
        *,
        inputs: list[block_pb.TaskInputDescriptor] | None = None,
        upload_path: Path | None = None,
        input_capability: artifact_pb.TransferCapability | None = None,
    ) -> None:
        self.inputs = inputs or []
        self.upload_path = upload_path
        self.input_capability = input_capability
        self.input_download_calls: list[dict[str, Any]] = []
        self.finish_calls: list[dict[str, Any]] = []
        self.prepare_output_calls: list[dict[str, Any]] = []
        self.commit_output_calls: list[dict[str, Any]] = []
        self.prepare_runtime_calls: list[dict[str, Any]] = []
        self.commit_runtime_calls: list[dict[str, Any]] = []

    async def read_task_inputs(self, _task_id: str):
        for descriptor in self.inputs:
            yield descriptor

    async def acquire_input_download(self, **kwargs: Any):
        self.input_download_calls.append(kwargs)
        if self.input_capability is None:
            raise AssertionError("inline test values must not acquire a BlobRef")
        return self.input_capability

    async def prepare_output(self, **kwargs: Any):
        self.prepare_output_calls.append(kwargs)
        if kwargs.get("source_artifact_id") is not None:
            return block_pb.PrepareOutputResponse(
                output_upload_id="artifact-output",
                upload_required=False,
            )
        assert self.upload_path is not None
        return block_pb.PrepareOutputResponse(
            output_upload_id="output-upload",
            upload_required=True,
            local=block_pb.LocalOutputTarget(path=str(self.upload_path)),
        )

    async def commit_output(self, **kwargs: Any):
        self.commit_output_calls.append(kwargs)
        prepared = self.prepare_output_calls[-1]
        digest = prepared["sha256"].hex()
        blob = artifact_pb.BlobRef(
            blob_id=f"blob-{len(self.commit_output_calls)}",
            content_digest=digest,
            size_bytes=prepared["byte_length"],
            codec=prepared["codec"],
        )
        response = block_pb.CommitOutputResponse(
            output_name=prepared["output_name"],
            value=value_pb.Value(blob_ref=blob),
        )
        return response

    async def prepare_runtime_call_input_upload(self, **kwargs: Any):
        self.prepare_runtime_calls.append(kwargs)
        assert self.upload_path is not None
        return block_pb.PrepareRuntimeCallInputUploadResponse(
            input_upload_id="runtime-upload",
            upload_required=True,
            local=block_pb.LocalOutputTarget(path=str(self.upload_path)),
        )

    async def commit_runtime_call_input_upload(self, **kwargs: Any):
        self.commit_runtime_calls.append(kwargs)
        prepared = self.prepare_runtime_calls[-1]
        return execution_pb.RuntimeInput(
            new_value=value_pb.Value(
                encoded_value=value_pb.EncodedValue(
                    codec=prepared["codec"],
                    blob=artifact_pb.BlobRef(
                        blob_id="runtime-blob",
                        content_digest=prepared["sha256"].hex(),
                        size_bytes=prepared["byte_length"],
                        codec=prepared["codec"],
                    ),
                )
            ),
        )

    async def finish_attempt(self, **kwargs: Any) -> int:
        self.finish_calls.append(kwargs)
        return block_pb.FINISH_DISPOSITION_APPLIED


def _descriptor(
    kind: int,
    name: str,
    value: Any,
) -> block_pb.TaskInputDescriptor:
    return block_pb.TaskInputDescriptor(
        kind=kind,
        name=name,
        value=encode_value(value, path=name),
    )


def _future_timestamp() -> Timestamp:
    timestamp = Timestamp()
    timestamp.FromDatetime(datetime(2099, 1, 1, tzinfo=UTC))
    return timestamp


@pytest.mark.asyncio
async def test_missing_kubernetes_secret_fails_without_a_server_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    variable = "ATHENA_BLOCK_SECRET_missing_password"
    monkeypatch.delenv(variable, raising=False)
    worker = _Worker(
        inputs=[_descriptor(block_pb.TASK_INPUT_KIND_SECRET_ENVIRONMENT, "DB_PASSWORD", variable)]
    )
    async with httpx.AsyncClient() as client:
        with pytest.raises(
            RuntimeError, match="Kubernetes secret for 'DB_PASSWORD' was not supplied"
        ):
            await _read_task_inputs(worker, _task(tmp_path / "block.py"), client)  # type: ignore[arg-type]


def _task(file_path: Path, entrypoint: str = "execute") -> block_pb.BlockTaskDescriptor:
    return block_pb.BlockTaskDescriptor(
        task_id=str(uuid4()),
        run_id=str(uuid4()),
        node_id="train",
        runner_reconnect_grace_seconds=0,
        file_path=str(file_path),
        entrypoint=entrypoint,
        attempt=block_pb.AttemptBinding(
            execution_attempt_id=str(uuid4()),
            dispatch_id="dispatch-a",
            dispatch_token="dispatch-token",
            compute_endpoint_id=str(uuid4()),
            compute_endpoint_backend_id=str(uuid4()),
        ),
        code_ref={
            "repo_url": "https://example.test/repo.git",
            "commit_sha": "a" * 40,
        },
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("contents", [b"value\r\nwith newline\n", b"", None, b"credential-\xff"])
async def test_secret_file_preserves_values_and_sanitizes_read_failures(
    tmp_path: Path, contents: bytes | None
) -> None:
    source = tmp_path / "mounted-secret"
    if contents is not None:
        source.write_bytes(contents)
    worker = _Worker(
        inputs=[_descriptor(block_pb.TASK_INPUT_KIND_SECRET_FILE, "TOKEN", str(source))]
    )
    async with httpx.AsyncClient() as client:
        if contents is None or contents.endswith(b"\xff"):
            with pytest.raises(
                RuntimeError, match="Kubernetes secret file for 'TOKEN' could not be read as UTF-8"
            ) as failure:
                await _read_task_inputs(worker, _task(tmp_path / "block.py"), client)  # type: ignore[arg-type]
            import traceback

            diagnostic = "".join(traceback.format_exception(failure.value))
            assert "credential-" not in diagnostic
            assert str(source) not in str(failure.value)
        else:
            _, _, secrets = await _read_task_inputs(worker, _task(tmp_path / "block.py"), client)  # type: ignore[arg-type]
            assert secrets == {"TOKEN": contents.decode("utf-8")}


@pytest.mark.asyncio
@pytest.mark.parametrize("secret_source", ["server", "internal_env", "named_env", "file"])
async def test_task_executes_typed_config_input_secret_and_finishes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    secret_source: str,
) -> None:
    block_file = tmp_path / "block.py"
    block_file.write_text(
        "\n".join(
            [
                "from athena import block",
                "from athena.runtime import active_block_runtime_context",
                "",
                "@block(outputs=['result'])",
                "def execute(ctx, *, value):",
                "    runtime = active_block_runtime_context()",
                "    assert runtime is not None",
                "    assert ctx.athena is runtime.athena",
                "    assert ctx.athena.runs is runtime.athena.runs",
                "    assert ctx.config == {'offset': 2}",
                "    return {'result': value + ctx.config['offset'] + int(ctx.secrets['TOKEN'])}",
            ]
        )
    )
    output_path = tmp_path / "result.json"
    secret_file = tmp_path / "token"
    secret_file.write_bytes(b"4")
    secret_kind, secret_value = {
        "server": (block_pb.TASK_INPUT_KIND_SECRET, "4"),
        "internal_env": (
            block_pb.TASK_INPUT_KIND_SECRET_ENVIRONMENT,
            "ATHENA_BLOCK_SECRET_test_token",
        ),
        "named_env": (block_pb.TASK_INPUT_KIND_SECRET_ENVIRONMENT, "SERVICE_TOKEN"),
        "file": (block_pb.TASK_INPUT_KIND_SECRET_FILE, str(secret_file)),
    }[secret_source]
    worker = _Worker(
        inputs=[
            _descriptor(block_pb.TASK_INPUT_KIND_CONFIG, "offset", 2),
            _descriptor(block_pb.TASK_INPUT_KIND_INPUT, "value", 3),
            _descriptor(
                secret_kind,
                "TOKEN",
                secret_value,
            ),
        ],
        upload_path=output_path,
    )
    monkeypatch.setenv(CONTROL_ENDPOINT_ENV, "http://127.0.0.1:1")
    if secret_source in {"internal_env", "named_env"}:
        monkeypatch.setenv(secret_value, "4")

    async with httpx.AsyncClient() as data_client:
        await _execute_and_finish(
            worker,  # type: ignore[arg-type]
            _task(block_file),
            data_client,
        )

    assert len(worker.finish_calls) == 1
    completion = worker.finish_calls[0]["completed"]
    assert completion.WhichOneof("kind") == "outputs"
    assert [output.name for output in completion.outputs.outputs] == ["result"]
    assert completion.outputs.outputs[0].value.WhichOneof("kind") == "integer_decimal"
    assert completion.outputs.outputs[0].value.integer_decimal == "9"
    assert not output_path.exists(), "inline results do not upload payload bytes"


@pytest.mark.asyncio
async def test_expansion_upload_identity_includes_codec_and_media_type(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    block_file = tmp_path / "block.py"
    block_file.write_text(
        "from athena import block\n"
        "from athena.output_handle import OutputHandle\n"
        "@block(outputs=['value'])\n"
        "def child(ctx, *, item):\n"
        "    return {'value': item}\n"
        "@block(outputs=['result'])\n"
        "def execute(ctx):\n"
        "    values = [\n"
        "        OutputHandle.from_data(1, format='json'),\n"
        "        OutputHandle.from_data(b'1', format='bytes'),\n"
        "        OutputHandle.from_data(b'1', format='bytes', mime_type='text/plain'),\n"
        "        OutputHandle.from_data(1, format='json'),\n"
        "    ]\n"
        "    return {'result': [child(item=value).output('value') for value in values]}\n"
    )
    reservations = {}
    uploads = {}

    class Worker(_Worker):
        async def prepare_output(self, **kwargs):
            self.prepare_output_calls.append(kwargs)
            name = kwargs["output_name"]
            metadata = (kwargs["sha256"], kwargs["codec"], kwargs["media_type"])
            assert reservations.setdefault(name, metadata) == metadata
            uploads[name] = kwargs
            return block_pb.PrepareOutputResponse(output_upload_id=name, upload_required=False)

        async def commit_output(self, **kwargs):
            prepared = uploads[kwargs["output_upload_id"]]
            return block_pb.CommitOutputResponse(
                output_name=prepared["output_name"],
                value=value_pb.Value(
                    blob_ref=artifact_pb.BlobRef(
                        blob_id=prepared["output_name"],
                        content_digest=prepared["sha256"].hex(),
                        size_bytes=prepared["byte_length"],
                        codec=prepared["codec"],
                        media_type=prepared["media_type"],
                    )
                ),
            )

    worker = Worker()
    monkeypatch.setenv(CONTROL_ENDPOINT_ENV, "http://127.0.0.1:1")
    async with httpx.AsyncClient() as data_client:
        await _execute_and_finish(worker, _task(block_file), data_client)

    completion = worker.finish_calls[0]["completed"]
    assert completion.WhichOneof("kind") == "expansion"
    names = [call["output_name"] for call in worker.prepare_output_calls]
    assert len(names) == 4
    assert len(set(names[:3])) == 3
    assert names[0] == names[3]
    blobs = [node.inputs[0].value.literal.blob_ref for node in completion.expansion.ir.nodes]
    assert [(blob.codec, blob.media_type) for blob in blobs] == [
        ("json", "application/json"),
        ("bytes", "application/octet-stream"),
        ("bytes", "text/plain"),
        ("json", "application/json"),
    ]


@pytest.mark.asyncio
async def test_task_failure_message_is_normalized_before_finish(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    block_file = tmp_path / "block.py"
    block_file.write_text(
        "\n".join(
            [
                "from athena import block",
                "",
                "@block(outputs=['result'])",
                "def execute(ctx):",
                "    raise RuntimeError('  model failed\\n')",
            ]
        )
    )
    worker = _Worker()
    monkeypatch.setenv(CONTROL_ENDPOINT_ENV, "http://127.0.0.1:1")

    async with httpx.AsyncClient() as data_client:
        await _execute_and_finish(
            worker,  # type: ignore[arg-type]
            _task(block_file),
            data_client,
        )

    assert len(worker.finish_calls) == 1
    failure = worker.finish_calls[0]["failed"]
    assert failure.failure.code == "RuntimeError"
    assert failure.failure.message == "model failed"
    assert "RuntimeError:   model failed" in failure.traceback


@pytest.mark.asyncio
async def test_task_input_blob_uses_one_typed_transfer_capability() -> None:
    payload = b'{"items":[1,2]}'
    digest = hashlib.sha256(payload).hexdigest()
    descriptor = block_pb.TaskInputDescriptor(
        kind=block_pb.TASK_INPUT_KIND_INPUT,
        name="dataset",
        value=value_pb.Value(
            blob_ref=artifact_pb.BlobRef(
                blob_id="input-blob",
                content_digest=digest,
                size_bytes=len(payload),
                codec="json",
            )
        ),
    )
    worker = _Worker(
        inputs=[descriptor],
        input_capability=artifact_pb.TransferCapability(
            url="https://data.example.test/input-blob",
            headers=[artifact_pb.TransferHeader(name="x-signed-token", value="signed")],
            expires_at=_future_timestamp(),
        ),
    )

    async def transfer(request: httpx.Request) -> httpx.Response:
        assert request.headers["x-signed-token"] == "signed"
        return httpx.Response(200, content=payload)

    async with httpx.AsyncClient(transport=httpx.MockTransport(transfer)) as data_client:
        config, inputs, secrets = await _read_task_inputs(
            worker,  # type: ignore[arg-type]
            block_pb.BlockTaskDescriptor(task_id="task-a"),
            data_client,
        )

    assert config == {}
    assert inputs == {"dataset": {"items": [1, 2]}}
    assert secrets == {}
    assert worker.input_download_calls == [
        {"task_id": "task-a", "blob_id": "input-blob", "value_path": ()}
    ]


@pytest.mark.asyncio
async def test_scalar_output_stays_inline_without_upload(
    tmp_path: Path,
) -> None:
    upload_path = tmp_path / "output.bin"
    worker = _Worker(upload_path=upload_path)

    published = await _publish_output(
        worker,  # type: ignore[arg-type]
        "task-a",
        "done",
        True,
        reconnect_grace_seconds=0,
    )

    assert worker.prepare_output_calls == []
    assert worker.commit_output_calls == []
    assert published.value.WhichOneof("kind") == "bool_value"
    assert published.value.bool_value is True


@pytest.mark.asyncio
async def test_bulk_output_uses_typed_prepare_upload_commit(
    tmp_path: Path,
) -> None:
    upload_path = tmp_path / "output.bin"
    worker = _Worker(upload_path=upload_path)
    value = {"payload": object()}

    published = await _publish_output(
        worker,  # type: ignore[arg-type]
        "task-a",
        "model",
        value,
        reconnect_grace_seconds=0,
    )

    assert upload_path.exists()
    assert worker.prepare_output_calls[0]["codec"] == "pickle"
    assert (
        worker.commit_output_calls[0]["sha256"] == hashlib.sha256(upload_path.read_bytes()).digest()
    )
    assert worker.prepare_output_calls[0]["output_name"] == "model/payload"
    assert published.value.object_value.fields[0].name == "payload"
    assert published.value.object_value.fields[0].value.blob_ref.blob_id == "blob-1"


@pytest.mark.asyncio
async def test_structured_output_keeps_references_and_only_uploads_bulk_leaves(
    tmp_path: Path,
) -> None:
    artifact = ArtifactRef(artifact_id=uuid4(), name="image")
    worker = _Worker(upload_path=tmp_path / "leaf.bin")
    published = await _publish_output(
        worker,  # type: ignore[arg-type]
        "task-a",
        "result/~",
        {"items": [artifact, {"again": artifact}], "bulk/~": b"payload", "empty": []},
        reconnect_grace_seconds=0,
    )
    fields = published.value.object_value.fields
    assert [field.name for field in fields] == ["items", "bulk/~", "empty"]
    items = fields[0].value.list_value.items
    assert items[0].artifact_ref.artifact_id == str(artifact.artifact_id)
    assert items[1].object_value.fields[0].value.artifact_ref == items[0].artifact_ref
    assert fields[2].value.WhichOneof("kind") == "list_value"
    assert len(worker.prepare_output_calls) == 1
    assert worker.prepare_output_calls[0]["output_name"] == "result~1~0/bulk~1~0"
    assert worker.prepare_output_calls[0]["codec"] == "bytes"
    assert worker.input_download_calls == []


@pytest.mark.asyncio
async def test_structured_output_rejects_cycles_and_unsupported_keys() -> None:
    cycle: list[Any] = []
    cycle.append(cycle)
    worker = _Worker()
    for value in [cycle, {3: "invalid"}, {"": "invalid"}, {" bad ": "invalid"}]:
        with pytest.raises((TypeError, ValueError)):
            await _publish_output(worker, "task-a", "result", value, reconnect_grace_seconds=0)  # type: ignore[arg-type]
    assert worker.prepare_output_calls == []


@pytest.mark.asyncio
async def test_output_handle_preserves_explicit_codec_and_media_type(
    tmp_path: Path,
) -> None:
    upload_path = tmp_path / "output.bin"
    worker = _Worker(upload_path=upload_path)
    value = OutputHandle.from_data(
        {"value": 7},
        format="pickle",
        mime_type="application/x-athena-python",
    )

    await _publish_output(
        worker,  # type: ignore[arg-type]
        "task-a",
        "model",
        value,
        reconnect_grace_seconds=0,
    )

    assert worker.prepare_output_calls[0]["codec"] == "pickle"
    assert worker.prepare_output_calls[0]["media_type"] == "application/x-athena-python"
    assert upload_path.read_bytes() == value.serialize()


@pytest.mark.asyncio
async def test_artifact_as_data_reuses_managed_blob_and_preserves_lineage() -> None:
    artifact_id = uuid4()
    content = artifact_pb.BlobRef(
        blob_id="artifact-blob",
        content_digest="a" * 64,
        size_bytes=42,
        codec="json",
    )
    wire = block_pb.ArtifactMetadata(
        artifact=artifact_pb.ArtifactRef(
            artifact_id=str(artifact_id),
            name="dataset",
            content=content,
        ),
        format="json",
        byte_delivery=block_pb.ARTIFACT_BYTE_DELIVERY_MANAGED,
        metadata=encode_value({}, path="metadata"),
    )
    artifact = RegisteredArtifact(
        ref=ArtifactRef(artifact_id=artifact_id, name="dataset"),
        content_hash="a" * 64,
        blob_id="artifact-blob",
        format="json",
        _wire=wire,
    )
    worker = _Worker()

    published = await _publish_output(
        worker,  # type: ignore[arg-type]
        "task-a",
        "dataset",
        artifact.as_data(),
        reconnect_grace_seconds=0,
    )

    prepare = worker.prepare_output_calls[0]
    assert prepare["source_artifact_id"] == str(artifact_id)
    assert prepare["byte_length"] == 42
    assert published.value.blob_ref.blob_id == "blob-1"
    assert worker.input_download_calls == []


@pytest.mark.asyncio
async def test_runtime_call_input_upload_is_typed_and_codec_explicit(
    tmp_path: Path,
) -> None:
    upload_path = tmp_path / "runtime-input.bin"
    worker = _Worker(upload_path=upload_path)

    runtime_input = await _publish_runtime_input(
        worker,  # type: ignore[arg-type]
        "task-a",
        "child",
        "weights",
        object(),
    )

    assert upload_path.exists()
    assert worker.prepare_runtime_calls[0]["codec"] == "pickle"
    assert runtime_input.new_value.encoded_value.blob.blob_id == "runtime-blob"


@pytest.mark.asyncio
async def test_runtime_input_honors_explicit_codec_for_bytes(tmp_path: Path) -> None:
    import pickle

    upload_path = tmp_path / "explicit-pickle.bin"
    worker = _Worker(upload_path=upload_path)
    await _publish_runtime_input(
        worker,  # type: ignore[arg-type]
        "task-a",
        "child",
        "weights",
        OutputHandle.from_data(b"weights", format="pickle"),
    )
    assert worker.prepare_runtime_calls[0]["codec"] == "pickle"
    assert pickle.loads(upload_path.read_bytes()) == b"weights"


@pytest.mark.asyncio
async def test_cancellation_reports_one_typed_terminal_outcome(
    tmp_path: Path,
) -> None:
    worker = _Worker()
    task = _task(tmp_path / "unused.py")
    started = asyncio.Event()

    async def running() -> None:
        started.set()
        await asyncio.Event().wait()

    execution = asyncio.create_task(running())
    await started.wait()
    await _cancel_active(
        worker,  # type: ignore[arg-type]
        task,
        execution,
        "server_cancelled",
    )

    assert execution.cancelled()
    assert worker.finish_calls[0]["cancelled"].reason == "server_cancelled"


@pytest.mark.asyncio
async def test_worker_loop_executes_assignment_and_closes_cleanly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task = _task(tmp_path / "unused.py")
    assignment = block_pb.AssignmentControlResponse(assign_task=block_pb.AssignBlockTask(task=task))
    events: list[tuple[str, str | None]] = []

    class Control:
        async def __aiter__(self):
            yield assignment
            await asyncio.Event().wait()

    class Worker:
        async def open_assignment_control(self) -> Control:
            return Control()

        async def close(self) -> None:
            events.append(("closed", None))

    worker = Worker()

    async def connect() -> Worker:
        return worker

    async def execute(
        received_worker: Worker,
        descriptor: block_pb.BlockTaskDescriptor,
        _data_client: httpx.AsyncClient,
    ) -> None:
        assert received_worker is worker
        events.append(("executed", descriptor.task_id))

    monkeypatch.setattr("athena.harness.connect_block_worker_from_environment", connect)
    monkeypatch.setattr("athena.harness._execute_and_finish", execute)

    await _run_worker()

    assert events == [
        ("executed", task.task_id),
        ("closed", None),
    ]


@pytest.mark.asyncio
async def test_worker_loop_cancels_active_task_when_assignment_control_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task = _task(tmp_path / "unused.py")
    assignment = block_pb.AssignmentControlResponse(assign_task=block_pb.AssignBlockTask(task=task))
    execution_started = asyncio.Event()
    finish_calls: list[dict[str, Any]] = []

    class Control:
        async def __aiter__(self):
            yield assignment
            await execution_started.wait()
            raise BlockWorkerClientError("assignment control failed")

    class Worker:
        async def open_assignment_control(self) -> Control:
            return Control()

        async def finish_attempt(self, **kwargs: Any) -> int:
            finish_calls.append(kwargs)
            return block_pb.FINISH_DISPOSITION_APPLIED

        async def close(self) -> None:
            return None

    worker = Worker()

    async def connect() -> Worker:
        return worker

    async def execute(
        _worker: Worker,
        _descriptor: block_pb.BlockTaskDescriptor,
        _data_client: httpx.AsyncClient,
    ) -> None:
        execution_started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr("athena.harness.connect_block_worker_from_environment", connect)
    monkeypatch.setattr("athena.harness._execute_and_finish", execute)

    with pytest.raises(BlockWorkerClientError, match="assignment control failed"):
        await _run_worker()

    assert len(finish_calls) == 1
    assert finish_calls[0]["task_id"] == task.task_id
    assert finish_calls[0]["cancelled"].reason == "worker_transport_failed"


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["input", "output"])
@pytest.mark.parametrize("status,retryable", [(503, True), (403, False)])
async def test_io_failure_classification_survives_harness(
    tmp_path, monkeypatch, phase, status, retryable
):
    from athena._proto.common.v1 import errors_pb2 as errors_pb

    block_file = tmp_path / "block.py"
    block_file.write_text(
        "from athena import block\n"
        "@block(outputs=['result'])\n"
        "def execute(ctx):\n"
        "    return {'result': object()}\n"
    )
    capability = artifact_pb.TransferCapability(
        url="https://storage.test/blob", expires_at=_future_timestamp()
    )
    inputs = []
    if phase == "input":
        inputs = [
            block_pb.TaskInputDescriptor(
                kind=block_pb.TASK_INPUT_KIND_INPUT,
                name="value",
                value=value_pb.Value(
                    blob_ref=artifact_pb.BlobRef(
                        blob_id="input-blob",
                        size_bytes=1,
                        content_digest=hashlib.sha256(b"1").hexdigest(),
                        codec="json",
                    )
                ),
            )
        ]

    class Worker(_Worker):
        async def prepare_output(self, **kwargs):
            return block_pb.PrepareOutputResponse(
                output_upload_id="upload",
                upload_required=True,
                signed=block_pb.SignedOutputTarget(
                    url="https://storage.test/upload",
                    expires_unix_ms=4070908800000,
                ),
            )

    calls = []

    def respond(request):
        calls.append(request.method)
        return httpx.Response(status, request=request)

    client_type = httpx.AsyncClient
    monkeypatch.setattr(
        "athena.context.httpx.AsyncClient",
        lambda **kwargs: client_type(transport=httpx.MockTransport(respond), **kwargs),
    )
    monkeypatch.setenv(CONTROL_ENDPOINT_ENV, "http://127.0.0.1:1")
    worker = Worker(inputs=inputs, input_capability=capability)
    async with client_type(transport=httpx.MockTransport(respond)) as client:
        await _execute_and_finish(worker, _task(block_file), client)
    assert calls == ["GET" if phase == "input" else "PUT"]
    assert len(worker.finish_calls) == 1
    failed = worker.finish_calls[0]["failed"]
    assert not failed.failure.retryable
    assert failed.failure.code == f"blob_transfer_http_{status}"
    assert failed.failure.kind == (
        errors_pb.FAILURE_KIND_UNAVAILABLE
        if retryable
        else errors_pb.FAILURE_KIND_PERMISSION_DENIED
    )
    assert "https://storage.test" not in failed.failure.message
    assert failed.traceback


@pytest.mark.asyncio
async def test_user_transport_exception_is_not_classified_as_athena_io(tmp_path, monkeypatch):
    block_file = tmp_path / "block.py"
    block_file.write_text(
        "import httpx\n"
        "from athena import block\n"
        "@block(outputs=['result'])\n"
        "def execute(ctx):\n"
        "    raise httpx.ConnectError('user service failed')\n"
    )
    monkeypatch.setenv(CONTROL_ENDPOINT_ENV, "http://127.0.0.1:1")
    worker = _Worker()
    async with httpx.AsyncClient() as client:
        await _execute_and_finish(worker, _task(block_file), client)
    failure = worker.finish_calls[0]["failed"].failure
    assert failure.code == "ConnectError"
    assert not failure.retryable


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["prepare", "upload", "commit"])
async def test_output_recovery_retains_payload_and_executes_block_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    from athena import harness
    from athena._failure import FailureError, failure_value

    block_file = tmp_path / "recover.py"
    invocation_file = tmp_path / "invocations"
    block_file.write_text(
        "from athena import block\n"
        "from pathlib import Path\n"
        "@block(outputs=['result'])\n"
        "def execute(ctx):\n"
        f"    with Path({str(invocation_file)!r}).open('a') as f: f.write('executed\\n')\n"
        "    return {'result': b'completed payload'}\n"
    )
    transient = FailureError(
        failure_value(
            kind="unavailable",
            code="offline",
            message="Hosted unavailable",
            retryable=True,
            certainty="unknown",
        )
    )
    serialization_calls = []
    original_encode = harness.encode_bulk_value

    def encode(value):
        serialization_calls.append(value)
        return original_encode(value)

    monkeypatch.setattr(harness, "encode_bulk_value", encode)
    writes = []
    original_write = harness._write_upload_target

    async def write(prepared, payload, *, media_type):
        writes.append(payload)
        if phase == "upload" and len(writes) == 1:
            raise transient
        await original_write(prepared, payload, media_type=media_type)

    monkeypatch.setattr(harness, "_write_upload_target", write)

    class Worker(_Worker):
        saved = None

        async def prepare_output(self, **kwargs):
            prepared = await super().prepare_output(**kwargs)
            if phase == "prepare" and len(self.prepare_output_calls) == 1:
                raise transient
            if self.saved is not None:
                prepared.upload_required = False
                prepared.ClearField("local")
            return prepared

        async def commit_output(self, **kwargs):
            if self.saved is not None:
                self.commit_output_calls.append(kwargs)
                return self.saved
            committed = await super().commit_output(**kwargs)
            if phase == "commit":
                self.saved = committed  # Server committed; its response was lost.
                raise transient
            return committed

    worker = Worker(upload_path=tmp_path / "output")
    delays = []

    async def wait(delay):
        delays.append(delay)
        assert not worker.finish_calls

    monkeypatch.setattr("athena._retry._sleep", wait)
    monkeypatch.setenv(CONTROL_ENDPOINT_ENV, "http://127.0.0.1:1")
    task = _task(block_file)
    task.runner_reconnect_grace_seconds = 3600
    async with httpx.AsyncClient() as client:
        await _execute_and_finish(worker, task, client)

    assert invocation_file.read_text() == "executed\n"
    assert serialization_calls == [b"completed payload"]
    assert delays == [1.0]
    assert len(worker.prepare_output_calls) == 2
    assert worker.prepare_output_calls[0] == worker.prepare_output_calls[1]
    assert writes == [b"completed payload"] * (2 if phase == "upload" else 1)
    if phase == "commit":
        assert worker.commit_output_calls[0] == worker.commit_output_calls[1]
    assert len(worker.finish_calls) == 1
    assert "completed" in worker.finish_calls[0]


@pytest.mark.asyncio
async def test_inline_completion_is_reported_once_after_execution(tmp_path, monkeypatch):
    marker = tmp_path / "executions"
    source = tmp_path / "inline.py"
    source.write_text(
        "from athena import block\n"
        "from pathlib import Path\n"
        "@block(outputs=['result'])\n"
        "def execute(ctx):\n"
        f"    with Path({str(marker)!r}).open('a') as f: f.write('once\\n')\n"
        "    return {'result': 42}\n"
    )

    class Worker(_Worker):
        async def finish_attempt(self, **kwargs):
            self.finish_calls.append(kwargs)
            return block_pb.FINISH_DISPOSITION_ALREADY_APPLIED

    async def wait(_delay):
        pass

    monkeypatch.setattr("athena._retry._sleep", wait)
    monkeypatch.setenv(CONTROL_ENDPOINT_ENV, "http://127.0.0.1:1")
    task = _task(source)
    task.runner_reconnect_grace_seconds = 3600
    worker = Worker()
    async with httpx.AsyncClient() as client:
        await _execute_and_finish(worker, task, client)
    assert marker.read_text() == "once\n"
    assert len(worker.finish_calls) == 1
    assert not worker.prepare_output_calls


@pytest.mark.asyncio
async def test_task_requires_captured_policy_before_executing(tmp_path):
    task = _task(tmp_path / "must-not-import.py")
    task.ClearField("runner_reconnect_grace_seconds")
    worker = _Worker()
    async with httpx.AsyncClient() as client:
        await _execute_and_finish(worker, task, client)
    assert len(worker.finish_calls) == 1
    assert "reconnect-grace policy" in worker.finish_calls[0]["failed"].failure.message


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["failed", "oversized", "cancelled"])
async def test_harness_reports_original_terminal_outcome_once(tmp_path, monkeypatch, outcome):
    from athena._structured_values import ValueSizeError

    execution_calls = []

    async def execute(*_args):
        execution_calls.append(True)
        if outcome == "failed":
            raise LookupError("original block failure")
        return block_pb.BlockCompletion(outputs=block_pb.BlockOutputs())

    monkeypatch.setattr("athena.harness._execute_task", execute)

    class Worker(_Worker):
        async def finish_attempt(self, **kwargs):
            if "completed" in kwargs:
                raise ValueSizeError("completion exceeds the message limit")
            self.finish_calls.append(kwargs)
            return block_pb.FINISH_DISPOSITION_ALREADY_APPLIED

    delays = []

    async def wait(delay):
        delays.append(delay)

    monkeypatch.setattr("athena._retry._sleep", wait)
    task = _task(tmp_path / "block.py")
    task.runner_reconnect_grace_seconds = 3600
    worker = Worker()
    if outcome == "cancelled":
        execution = asyncio.create_task(asyncio.sleep(60))
        await _cancel_active(worker, task, execution, "cancel requested")
        assert execution.cancelled()
        assert worker.finish_calls[0]["cancelled"].reason == "cancel requested"
    else:
        async with httpx.AsyncClient() as client:
            await _execute_and_finish(worker, task, client)
        assert execution_calls == [True]
        failed = worker.finish_calls[0]["failed"]
        if outcome == "failed":
            assert failed.failure.code == "LookupError"
            assert failed.failure.message == "original block failure"
            assert "raise LookupError" in failed.traceback
        else:
            assert failed.failure.code == "execution_value_too_large"
    assert delays == []
    assert len(worker.finish_calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("retryable, grace", [(False, 3600), (True, 0)])
async def test_harness_propagates_reporting_error_without_a_second_retry_budget(
    tmp_path, monkeypatch, retryable, grace
):
    from athena._failure import FailureError, failure_value

    async def execute(*_args):
        raise LookupError("original failure")

    async def no_retry(_delay):
        pytest.fail("terminal report must not retry")

    monkeypatch.setattr("athena.harness._execute_task", execute)
    monkeypatch.setattr("athena._retry._sleep", no_retry)
    report_error = FailureError(
        failure_value(
            kind="unavailable",
            code="report_rejected",
            message="report unavailable",
            retryable=retryable,
            certainty="known",
        )
    )

    class Worker(_Worker):
        async def finish_attempt(self, **kwargs):
            self.finish_calls.append(kwargs)
            raise report_error

    task = _task(tmp_path / "block.py")
    task.runner_reconnect_grace_seconds = grace
    worker = Worker()
    async with httpx.AsyncClient() as client:
        with pytest.raises(FailureError) as caught:
            await _execute_and_finish(worker, task, client)
    assert caught.value.failure.code == report_error.failure.code
    assert caught.value is report_error
    assert len(worker.finish_calls) == 1


@pytest.mark.asyncio
async def test_paged_task_input_keeps_the_root_and_page_download_scope() -> None:
    root_id, page_id = str(uuid4()), str(uuid4())
    payload = b"[1,2]"
    blob = artifact_pb.BlobRef(
        blob_id="paged-input",
        content_digest=hashlib.sha256(payload).hexdigest(),
        size_bytes=len(payload),
        codec="json",
    )
    reads = []

    class PagedWorker(_Worker):
        async def read_input_list_page(self, **kwargs: Any):
            reads.append(kwargs)
            return value_pb.ListPage(
                start_index=0,
                item_count=2,
                page_output_id=page_id,
                value=value_pb.Value(blob_ref=blob),
            )

    worker = PagedWorker(
        inputs=[
            block_pb.TaskInputDescriptor(
                kind=block_pb.TASK_INPUT_KIND_INPUT,
                name="items",
                value=value_pb.Value(
                    list_ref=value_pb.ListRef(execution_output_id=root_id, item_count=2)
                ),
            )
        ],
        input_capability=artifact_pb.TransferCapability(
            url="https://data.example.test/page", expires_at=_future_timestamp()
        ),
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=payload))
    ) as client:
        config, inputs, secrets = await _read_task_inputs(
            worker, block_pb.BlockTaskDescriptor(task_id="task-a"), client
        )  # type: ignore[arg-type]
    assert (config, inputs, secrets) == ({}, {"items": [1, 2]}, {})
    assert reads == [{"task_id": "task-a", "value_path": (root_id,), "item_index": 0}]
    assert worker.input_download_calls == [
        {"task_id": "task-a", "blob_id": blob.blob_id, "value_path": (root_id, page_id)}
    ]


@pytest.fixture(autouse=True)
def deterministic_retry_jitter(monkeypatch):
    monkeypatch.setattr("athena._retry.random.uniform", lambda _low, high: high)


@pytest.mark.asyncio
async def test_resource_clients_capture_the_assigned_reconnect_grace(tmp_path, monkeypatch):
    from athena import harness

    monkeypatch.setenv("ATHENA_CONTROL_ENDPOINT", "https://control.example.test")
    task = _task(tmp_path / "block.py")
    task.runner_reconnect_grace_seconds = 47
    async with httpx.AsyncClient() as data, harness._attempt_athena_client(task, data) as client:
        task.runner_reconnect_grace_seconds = 0
        assert client.runs._transport._reconnect_grace_seconds == 47
        assert client._coordinator._transport._reconnect_grace_seconds == 47


@pytest.mark.asyncio
async def test_attempt_athena_client_propagates_task_lab_id(tmp_path, monkeypatch):
    from uuid import UUID

    from athena import harness

    monkeypatch.setenv("ATHENA_CONTROL_ENDPOINT", "https://control.example.test")
    expected_lab_id = UUID("11111111-1111-4111-8111-111111111111")
    task = _task(tmp_path / "block.py")
    task.lab_id = str(expected_lab_id)
    async with httpx.AsyncClient() as data, harness._attempt_athena_client(task, data) as client:
        assert client.lab_id == expected_lab_id
        assert client._coordinator._lab_id is None
        assert client.notes._lab_id == expected_lab_id
        assert client.artifacts._lab_id == expected_lab_id
        assert client.run_profiles._lab_id == expected_lab_id
