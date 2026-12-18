"""Block execution context backed only by the typed BlockWorkerService."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import numbers
import os
import pickle
import tempfile
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlparse, urlsplit
from uuid import UUID, uuid4

import httpx
from pydantic import BaseModel

from athena._failure import FailureError
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._retry import recover_operation
from athena._transfer_errors import transfer_failures
from athena._value_codec import decode_codec, decode_value, encode_value
from athena.block_worker_client import BlockWorkerClient
from athena.gate_types import serialize_input_schema
from athena.value_types import ArtifactRef
from athena.value_wire import download_blob

if TYPE_CHECKING:
    from athena.client import AthenaClient

logger = logging.getLogger(__name__)

ArtifactFormat = Literal["json", "pickle", "bytes"]
LogLevel = Literal["debug", "info", "warning", "error"]
_ARTIFACT_FORMATS = {"json", "pickle", "bytes"}
_LOG_LEVELS = {"debug", "info", "warning", "error"}
_LOG_LEVEL_TO_WIRE = {
    "debug": block_pb.WORKER_LOG_LEVEL_DEBUG,
    "info": block_pb.WORKER_LOG_LEVEL_INFO,
    "warning": block_pb.WORKER_LOG_LEVEL_WARNING,
    "error": block_pb.WORKER_LOG_LEVEL_ERROR,
}


def _metric_scalar(field_name: str, value: Any) -> int | float:
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        raise TypeError(f"{field_name} must be a numeric scalar")
    return cast(int | float, value)


def _format_literal(value: str | None) -> ArtifactFormat | None:
    if value in _ARTIFACT_FORMATS:
        return cast(ArtifactFormat, value)
    return None


def _serialize_inline_value(value: Any, fmt: ArtifactFormat) -> bytes:
    if fmt == "json":
        return json.dumps(
            value,
            allow_nan=False,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
    if fmt == "pickle":
        return pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
    if not isinstance(value, bytes):
        raise TypeError("Artifact format='bytes' requires bytes data")
    return value


async def _read_file(path: Path) -> bytes:
    with transfer_failures():
        return await asyncio.to_thread(path.read_bytes)


async def _write_upload_target(
    response: Any,
    payload: bytes,
    *,
    media_type: str | None,
    client: httpx.AsyncClient | None = None,
) -> None:
    """Exercise one local or signed one-use upload target."""

    target = response.WhichOneof("target")
    if target == "local":
        path = Path(response.local.path)
        if not path.is_absolute():
            raise ValueError("BlockWorker local upload target must be absolute")
        with transfer_failures():
            await asyncio.to_thread(path.write_bytes, payload)
        return
    if target != "signed":
        raise ValueError("BlockWorker upload response omitted its target")
    signed = response.signed
    parsed = urlsplit(signed.url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("BlockWorker signed upload target contained an invalid URL")
    if signed.expires_unix_ms <= int(time.time() * 1_000):
        raise ValueError("BlockWorker signed upload target has expired")
    headers: dict[str, str] = {}
    normalized_headers: set[str] = set()
    for header in signed.headers:
        normalized = header.name.lower()
        if not normalized or normalized in normalized_headers:
            raise ValueError("BlockWorker signed upload target contained duplicate headers")
        normalized_headers.add(normalized)
        headers[header.name] = header.value
    if not any(name.lower() == "content-length" for name in headers):
        headers["Content-Length"] = str(len(payload))
    if media_type and not any(name.lower() == "content-type" for name in headers):
        headers["Content-Type"] = media_type
    with transfer_failures():
        if client is not None:
            upload = await client.put(
                signed.url,
                content=payload,
                headers=headers,
            )
        else:
            async with httpx.AsyncClient(timeout=30.0) as upload_client:
                upload = await upload_client.put(
                    signed.url,
                    content=payload,
                    headers=headers,
                )
        upload.raise_for_status()


@dataclass(frozen=True)
class RegisteredArtifact:
    """Explicit publish token returned by ``ctx.artifacts.register()``."""

    ref: ArtifactRef
    content_hash: str | None = None
    blob_id: str | None = None
    mime_type: str | None = None
    tags: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
    format: ArtifactFormat | None = None
    _wire: block_pb.ArtifactMetadata | None = field(
        default=None,
        repr=False,
        compare=False,
    )

    @property
    def artifact_id(self) -> UUID:
        """Return the durable artifact identifier."""

        return self.ref.artifact_id

    @property
    def name(self) -> str | None:
        """Return the registered artifact name, if present."""

        return self.ref.name

    @property
    def uri(self) -> str | None:
        """Return the external artifact URI, if present."""

        return self.ref.uri

    def as_ref(self) -> ArtifactRef:
        """Return the durable reference suitable for downstream inputs."""

        return self.ref

    def as_data(self) -> ArtifactData:
        """Return managed artifact bytes as a downstream block value."""

        if self.uri:
            raise ValueError(
                "External artifacts cannot be returned as data. Return "
                "artifact.as_ref() and use ref.uri downstream."
            )
        if (
            self.content_hash is None
            or self.blob_id is None
            or self.format is None
            or self._wire is None
        ):
            raise ValueError(
                "Artifact is missing managed content or a loadable format. "
                "Register it with format= or return artifact.as_ref()."
            )
        return ArtifactData(artifact=self)

    def __str__(self) -> str:
        return str(self.ref)


@dataclass(frozen=True)
class ArtifactData:
    """Managed artifact data requested for downstream block delivery."""

    artifact: RegisteredArtifact


class ArtifactManager:
    """Attempt-fenced typed artifact operations."""

    def __init__(self, context: BlockContext) -> None:
        self._context = context

    async def register(
        self,
        source: str | Path | bytes | Any,
        *,
        name: str | None = None,
        mime_type: str | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        format: ArtifactFormat | None = None,
        connection: str | None = None,
    ) -> RegisteredArtifact:
        """Register local, in-memory, or external content as a durable artifact."""

        registration = block_pb.ArtifactRegistration(
            name=name or "artifact",
            format=format,
            media_type=mime_type,
            tags=list(tags or []),
            metadata=encode_value(metadata or {}, path="artifact.metadata"),
        )

        if self._is_uri_source(source):
            uri = self._normalize_external_uri(cast(str | Path, source))
            provider = str(connection or "").strip()
            if not provider:
                raise ValueError(
                    "External artifact registration requires connection= with "
                    "a provider connection name."
                )
            if name is None:
                registration.name = Path(urlparse(uri).path).name or "artifact"
            wire = await self._context._worker_required.register_external_artifact(
                task_id=self._context._task_id_required,
                uri=uri,
                provider_connection_name=provider,
                registration=registration,
            )
            return self._registered(wire)

        if self._is_local_path_source(source):
            path = Path(cast(str | Path, source))
            if not path.exists():
                raise FileNotFoundError(f"Artifact file not found: {path}")
            if not path.is_file():
                raise ValueError(f"Artifact path must be a regular file: {path}")
            payload = await _read_file(path)
            if name is None:
                registration.name = path.name
        else:
            if format is None:
                raise ValueError("In-memory artifact registration requires format=")
            payload = _serialize_inline_value(source, format)

        digest = hashlib.sha256(payload).digest()

        async def _prepare_and_upload() -> Any:
            prepared = await self._context._worker_required.prepare_artifact_upload(
                task_id=self._context._task_id_required,
                byte_length=len(payload),
                sha256=digest,
                media_type=mime_type,
            )
            if prepared.upload_required:
                await _write_upload_target(
                    prepared,
                    payload,
                    media_type=mime_type,
                    client=self._context._data_client,
                )
            return prepared

        prepared = await recover_operation(
            _prepare_and_upload,
            reconnect_grace_seconds=self._context._worker_required.reconnect_grace_seconds,
        )
        wire = await self._context._worker_required.commit_artifact_upload(
            task_id=self._context._task_id_required,
            artifact_upload_id=prepared.artifact_upload_id,
            registration=registration,
        )
        return self._registered(wire)

    async def resolve(self, ref: ArtifactRef | RegisteredArtifact) -> Path:
        """Download managed artifact content and return its verified local path."""

        wire = await self._metadata(ref)
        if wire.byte_delivery == block_pb.ARTIFACT_BYTE_DELIVERY_REFERENCE_ONLY:
            raise ValueError(
                f"Artifact {wire.artifact.artifact_id} is reference-only. "
                "Use ref.uri in an environment that can access it."
            )
        if not wire.artifact.HasField("content"):
            raise ValueError(f"Artifact {wire.artifact.artifact_id} omitted managed content")
        blob = wire.artifact.content
        base_dir = Path(
            os.environ.get("ATHENA_ARTIFACTS_DIR")
            or Path(tempfile.gettempdir()) / "athena-artifacts"
        )
        path = base_dir / blob.content_digest[:2] / blob.content_digest[2:4] / blob.content_digest
        if path.exists():
            cached = await _read_file(path)
            if (
                len(cached) == blob.size_bytes
                and hashlib.sha256(cached).hexdigest() == blob.content_digest
            ):
                return path

        async def download() -> bytes:
            capability = await self._context._worker_required.acquire_artifact_download(
                task_id=self._context._task_id_required,
                artifact_id=wire.artifact.artifact_id,
            )
            return await download_blob(
                blob,
                capability,
                field_name=f"artifact {wire.artifact.artifact_id}",
                data_client=self._context._data_client,
            )

        payload = await recover_operation(
            download,
            reconnect_grace_seconds=self._context._worker_required.reconnect_grace_seconds,
        )
        with transfer_failures():
            await asyncio.to_thread(path.parent.mkdir, parents=True, exist_ok=True)
            staging = path.with_name(f".{path.name}.{uuid4()}.tmp")
            try:
                await asyncio.to_thread(staging.write_bytes, payload)
                await asyncio.to_thread(os.replace, staging, path)
            finally:
                if staging.exists():
                    await asyncio.to_thread(staging.unlink)
        return path

    async def load(self, ref: ArtifactRef | RegisteredArtifact) -> Any:
        """Decode managed artifact content using its registered format."""

        wire = await self._metadata(ref)
        fmt = _format_literal(wire.format if wire.HasField("format") else None)
        if fmt is None:
            raise ValueError(
                f"Artifact {wire.artifact.artifact_id} has no loadable format. "
                "Use ctx.artifacts.resolve(ref) instead."
            )
        path = await self.resolve(ref)
        return decode_codec(
            await _read_file(path),
            codec=fmt,
            field_name=f"artifact {wire.artifact.artifact_id}",
        )

    async def _metadata(
        self,
        ref: ArtifactRef | RegisteredArtifact,
    ) -> block_pb.ArtifactMetadata:
        if isinstance(ref, RegisteredArtifact) and ref._wire is not None:
            wire = block_pb.ArtifactMetadata()
            wire.CopyFrom(ref._wire)
            return wire
        artifact = self._coerce_artifact_ref(ref)
        return await self._context._worker_required.get_artifact(
            task_id=self._context._task_id_required,
            artifact_id=str(artifact.artifact_id),
        )

    def _registered(self, wire: block_pb.ArtifactMetadata) -> RegisteredArtifact:
        if not wire.HasField("artifact"):
            raise ValueError("BlockWorker artifact response omitted ArtifactRef")
        artifact = wire.artifact
        ref = ArtifactRef(
            artifact_id=UUID(artifact.artifact_id),
            name=artifact.name if artifact.HasField("name") else None,
            uri=(artifact.external_uri if artifact.HasField("external_uri") else None),
        )
        decoded_metadata = decode_value(
            wire.metadata,
            field_name=f"artifact {artifact.artifact_id}.metadata",
        )
        if not isinstance(decoded_metadata, dict):
            raise ValueError("BlockWorker artifact metadata must be an object")
        content = artifact.content if artifact.HasField("content") else None
        frozen = block_pb.ArtifactMetadata()
        frozen.CopyFrom(wire)
        return RegisteredArtifact(
            ref=ref,
            content_hash=None if content is None else content.content_digest,
            blob_id=None if content is None else content.blob_id,
            mime_type=wire.media_type if wire.HasField("media_type") else None,
            tags=list(wire.tags),
            metadata=decoded_metadata,
            format=_format_literal(wire.format if wire.HasField("format") else None),
            _wire=frozen,
        )

    @staticmethod
    def _coerce_artifact_ref(
        ref: ArtifactRef | RegisteredArtifact,
    ) -> ArtifactRef:
        return ref.ref if isinstance(ref, RegisteredArtifact) else ref

    @staticmethod
    def _is_uri_source(source: object) -> bool:
        return isinstance(source, str) and bool(urlparse(source).scheme)

    @classmethod
    def _is_local_path_source(cls, source: object) -> bool:
        return isinstance(source, (str, Path)) and not cls._is_uri_source(source)

    @staticmethod
    def _normalize_external_uri(uri: str | Path) -> str:
        if isinstance(uri, Path):
            return f"file://{uri.absolute()}"
        parsed = urlparse(uri)
        return uri if parsed.scheme else f"file://{Path(uri).absolute()}"


class BlockContext:
    """Context injected into one block invocation.

    The harness injects the already-open worker and exact task fence. Direct
    construction remains useful for pure block/unit tests, but typed runtime
    operations then fail explicitly instead of consulting ambient legacy
    credentials. ``config`` is the exact mapping composed from the block's
    ``ConfigRef`` and any Run Profile override. Parameters after ``ctx`` in the
    block signature are separate dataflow inputs; config is never expanded into
    function keyword arguments.
    """

    def __init__(
        self,
        run_id: UUID | None = None,
        node_id: str | None = None,
        lab_id: UUID | None = None,
        inputs: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        secrets: dict[str, str] | None = None,
        *,
        worker: BlockWorkerClient | None = None,
        task_id: str | None = None,
        data_client: httpx.AsyncClient | None = None,
        athena: AthenaClient | None = None,
    ) -> None:
        if (worker is None) != (task_id is None):
            raise ValueError("worker and task_id must be supplied together")
        self.run_id: UUID | None = run_id
        self.node_id: str | None = node_id
        self.lab_id: UUID | None = lab_id
        self._raw_inputs = inputs or {}
        self.config: dict[str, Any] = config or {}
        self.secrets: dict[str, str] = secrets or {}
        # All canonical resource families share one runtime-injected root.
        # BlockContext never constructs credentials or transports on its own.
        self._athena = athena
        self._worker = worker
        self._task_id = task_id
        self._data_client = data_client or httpx.AsyncClient(timeout=30.0)
        self._owns_data_client = data_client is None
        self._fail_on_event_error = (
            os.environ.get("ATHENA_FAIL_ON_EVENT_ERROR", "").lower() == "true"
        )
        self._consecutive_event_failures = 0
        self.artifacts: ArtifactManager = ArtifactManager(self)

    @property
    def _worker_required(self) -> BlockWorkerClient:
        if self._worker is None:
            raise RuntimeError("Block worker operations require a harness-injected typed worker")
        return self._worker

    @property
    def _task_id_required(self) -> str:
        if self._task_id is None:
            raise RuntimeError("Block worker operations require a harness-injected task fence")
        return self._task_id

    @property
    def athena(self) -> AthenaClient:
        """Return the one runtime-injected Athena resource root."""

        if self._athena is None:
            from athena.session_resources import AthenaClientUnavailable

            raise AthenaClientUnavailable(
                "Athena client access is unavailable in this block context. "
                "The runtime must inject canonical transports."
            )
        return self._athena

    async def emit_metric(
        self,
        name: str,
        value: int | float,
        *,
        step: int | float | None = None,
    ) -> None:
        """Publish one finite numeric metric for this block attempt.

        Names are preserved exactly. Rust accepts 1–255 ASCII letters, digits,
        slashes, underscores, dots, or hyphens, and rejects other names.
        """

        metric_value = _metric_scalar("metric value", value)
        metric_step = None if step is None else _metric_scalar("metric step", step)
        await self._publish_event(
            metric=block_pb.WorkerMetricEvent(
                name=name,
                value=float(metric_value),
                step=metric_step,
            )
        )

    async def emit_metrics(
        self,
        metrics: Mapping[str, int | float],
        *,
        step: int | float | None = None,
    ) -> None:
        """Publish several metrics with a shared optional step."""

        for name, value in metrics.items():
            await self.emit_metric(name, value, step=step)

    async def emit_progress(
        self,
        current: int,
        total: int,
        message: str | None = None,
    ) -> None:
        """Publish bounded progress for this block attempt."""

        await self._publish_event(
            progress=block_pb.WorkerProgressEvent(
                name="progress",
                completed=current,
                total=total,
                message=message,
            )
        )

    async def emit_log(
        self,
        message: str,
        *,
        level: LogLevel = "info",
        source: str | None = None,
    ) -> None:
        """Publish one structured log message for this block attempt."""

        if level not in _LOG_LEVELS:
            raise ValueError(f"level must be one of {sorted(_LOG_LEVELS)}")
        await self._publish_event(
            log=block_pb.WorkerLogEvent(
                level=_LOG_LEVEL_TO_WIRE[level],
                message=message,
                target=source,
            )
        )

    async def _publish_event(
        self,
        *,
        log: block_pb.WorkerLogEvent | None = None,
        progress: block_pb.WorkerProgressEvent | None = None,
        metric: block_pb.WorkerMetricEvent | None = None,
    ) -> None:
        event_id = str(uuid4())
        try:
            await self._worker_required.publish_event(
                event_id=event_id,
                task_id=self._task_id_required,
                log=log,
                progress=progress,
                metric=metric,
            )
        except Exception as error:
            if isinstance(error, FailureError) and error.kind == "invalid_argument":
                raise ValueError(str(error)) from error
            self._consecutive_event_failures += 1
            failures = self._consecutive_event_failures
            if failures & (failures - 1) == 0:
                logger.error(
                    "Athena telemetry has %d consecutive events without confirmed delivery "
                    "for run %s, node %s, task %s (latest event %s): %s",
                    failures,
                    self.run_id,
                    self.node_id,
                    self._task_id or "<unset>",
                    event_id,
                    error,
                )
            if self._fail_on_event_error:
                raise
        else:
            if self._consecutive_event_failures:
                logger.warning(
                    "Athena telemetry delivery resumed after %d events without confirmed "
                    "delivery for task %s",
                    self._consecutive_event_failures,
                    self._task_id_required,
                )
                self._consecutive_event_failures = 0

    async def check_pause(self) -> bool:
        """Block until the exact task is runnable, then return ``False``."""

        await self._worker_required.wait_until_runnable(task_id=self._task_id_required)
        return False

    async def pause(
        self,
        reason: str | None = None,
        *,
        input_schema: Mapping[str, Any] | type[BaseModel] | None = None,
    ) -> Any:
        """Request a cooperative Run pause and block until resumed.

        When ``input_schema`` is a Pydantic ``BaseModel`` subclass, its JSON Schema
        is attached to the pause request and the resumption payload is validated and
        returned as an instance of that model. When ``input_schema`` is a JSON Schema
        mapping, the parsed payload dict is returned. Otherwise returns the parsed
        payload or ``None``.
        """

        schema_json = serialize_input_schema(input_schema)
        from athena.runtime import active_block_runtime_context

        runtime = active_block_runtime_context()
        if runtime is None:
            raise RuntimeError("pause requires an executing block")
        request_id = runtime._allocate_logical_mutation_key(
            "block.pause",
            {
                "reason": reason,
                "input_schema": json.loads(schema_json, parse_float=Decimal)
                if schema_json
                else None,
            },
        )
        await self._worker_required.request_pause(
            request_id=request_id,
            task_id=self._task_id_required,
            reason=reason,
            input_schema_json=schema_json,
        )
        readiness = await self._worker_required.wait_until_runnable(
            task_id=self._task_id_required,
            pause_request_id=request_id,
        )
        raw_payload = (
            readiness.resolution_payload_json
            if readiness.HasField("resolution_payload_json")
            else None
        )
        if isinstance(input_schema, type) and issubclass(input_schema, BaseModel):
            return input_schema.model_validate_json(
                raw_payload if raw_payload is not None else "null", by_alias=True
            )
        return json.loads(raw_payload, parse_float=Decimal) if raw_payload is not None else None

    async def close(self) -> None:
        """Close locally owned HTTP resources."""

        if self._owns_data_client and not self._data_client.is_closed:
            await self._data_client.aclose()

    async def __aenter__(self) -> BlockContext:
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.close()
