"""Artifact RPCs and response projections."""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

import httpx

from athena._failure import FailureError
from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._retry import recover_operation
from athena._run_rpc import _RunRpc
from athena._run_wire import (
    _decode_optional_json_object,
    _decode_timestamp,
    _wire_uuid,
)
from athena._transfer_errors import transfer_failures
from athena.artifacts import (
    ArtifactLineage,
    ArtifactLineageEdge,
    ArtifactListPage,
    LabArtifact,
)
from athena.runs import (
    RunProtocolError,
    RunTransportError,
)


class _ArtifactTransport(_RunRpc):
    _run_stub: Any
    _data_client: httpx.AsyncClient

    async def list_artifacts(
        self,
        *,
        lab_id: UUID | None = None,
        run_id: UUID | None = None,
        node_id: str | None = None,
        kind: str | None = None,
        query: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> ArtifactListPage:
        request = service_pb.ListArtifactsRequest(limit=limit, offset=offset)
        if lab_id is not None:
            request.lab_id = str(lab_id)
        if run_id is not None:
            request.run_id = str(run_id)
        if node_id is not None:
            request.node_id = node_id
        if kind is not None:
            request.kind = kind
        if query is not None:
            request.query = query
        response = await self._unary(
            self._run_stub.ListArtifacts,
            request,
            operation="list artifacts",
            replay=True,
        )
        if not isinstance(response, service_pb.ListArtifactsResponse):
            raise RunProtocolError("ListArtifacts returned an unexpected response")
        return ArtifactListPage(
            artifacts=[_decode_lab_artifact(item) for item in response.artifacts],
            total=int(response.total),
            has_more=bool(response.has_more),
        )

    async def get_artifact_metadata(
        self,
        *,
        lab_id: UUID | None = None,
        artifact_id: UUID | None = None,
        content_hash: str | None = None,
    ) -> LabArtifact:
        request = service_pb.GetArtifactMetadataRequest()
        if lab_id is not None:
            request.lab_id = str(lab_id)
        if artifact_id is not None:
            request.artifact_id = str(artifact_id)
        if content_hash is not None:
            request.content_hash = content_hash
        response = await self._unary(
            self._run_stub.GetArtifactMetadata,
            request,
            operation="get artifact metadata",
            replay=True,
        )
        if not isinstance(response, service_pb.LabArtifact):
            raise RunProtocolError("GetArtifactMetadata returned an unexpected response")
        return _decode_lab_artifact(response)

    async def get_artifact_lineage(
        self,
        artifact_id: UUID,
        *,
        lab_id: UUID | None = None,
    ) -> ArtifactLineage:
        request = service_pb.GetArtifactLineageRequest(artifact_id=str(artifact_id))
        if lab_id is not None:
            request.lab_id = str(lab_id)
        response = await self._unary(
            self._run_stub.GetArtifactLineage,
            request,
            operation="get artifact lineage",
            replay=True,
        )
        if not isinstance(response, service_pb.GetArtifactLineageResponse):
            raise RunProtocolError("GetArtifactLineage returned an unexpected response")
        if not response.HasField("artifact"):
            raise RunProtocolError("GetArtifactLineage omitted artifact")
        return ArtifactLineage(
            artifact=_decode_lab_artifact(response.artifact),
            upstream=[_decode_lab_artifact(item) for item in response.upstream],
            downstream=[_decode_lab_artifact(item) for item in response.downstream],
            edges=[_decode_lineage_edge(edge) for edge in response.edges],
        )

    async def acquire_artifact_download(
        self,
        artifact_id: UUID,
        *,
        lab_id: UUID | None = None,
    ) -> artifact_pb.TransferCapability:
        request = service_pb.AcquireArtifactDownloadRequest(artifact_id=str(artifact_id))
        if lab_id is not None:
            request.lab_id = str(lab_id)
        capability = await self._unary(
            self._run_stub.AcquireArtifactDownload,
            request,
            operation="acquire artifact download",
            replay=False,
        )
        if not isinstance(capability, artifact_pb.TransferCapability):
            raise RunProtocolError(
                "AcquireArtifactDownload returned a non-TransferCapability message"
            )
        parsed = urlsplit(capability.url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise RunProtocolError("AcquireArtifactDownload returned an invalid transfer URL")
        return capability

    async def read_artifact_bytes(
        self,
        artifact_id: UUID,
        *,
        lab_id: UUID | None = None,
    ) -> bytes:
        async def fetch() -> bytes:
            capability = await self.acquire_artifact_download(artifact_id, lab_id=lab_id)
            with transfer_failures():
                response = await self._data_client.get(
                    capability.url,
                    headers={header.name: header.value for header in capability.headers},
                    timeout=self._timeout_s,
                )
                response.raise_for_status()
                return bytes(response.content)

        try:
            return await recover_operation(
                fetch,
                reconnect_grace_seconds=self._reconnect_grace_seconds,
                deadline_s=self._timeout_s,
                operation_name="download artifact bytes",
            )
        except FailureError as exc:
            raise RunTransportError(
                str(exc),
                kind=exc.kind,
                certainty=exc.certainty,
                retryable=exc.retryable,
                error_code=exc.failure.code,
                transport_status="data_download",
            ) from exc

    async def download_artifact(
        self,
        artifact_id: UUID,
        dest: Path,
        *,
        lab_id: UUID | None = None,
    ) -> Path:
        async def fetch_to_disk() -> Path:
            capability = await self.acquire_artifact_download(artifact_id, lab_id=lab_id)
            dest.parent.mkdir(parents=True, exist_ok=True)
            temp: Path | None = None
            try:
                with (
                    tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as handle,
                    transfer_failures(),
                ):
                    temp = Path(handle.name)
                    async with self._data_client.stream(
                        "GET",
                        capability.url,
                        headers={header.name: header.value for header in capability.headers},
                        timeout=self._timeout_s,
                    ) as response:
                        response.raise_for_status()
                        async for chunk in response.aiter_bytes():
                            handle.write(chunk)
                temp.replace(dest)
            finally:
                if temp is not None:
                    temp.unlink(missing_ok=True)
            return dest

        try:
            return await recover_operation(
                fetch_to_disk,
                reconnect_grace_seconds=self._reconnect_grace_seconds,
                deadline_s=self._timeout_s,
                operation_name="download artifact file",
            )
        except FailureError as exc:
            raise RunTransportError(
                str(exc),
                kind=exc.kind,
                certainty=exc.certainty,
                retryable=exc.retryable,
                error_code=exc.failure.code,
                transport_status="data_download",
            ) from exc


def _decode_lab_artifact(value: service_pb.LabArtifact) -> LabArtifact:
    if not value.HasField("created_at"):
        raise RunProtocolError("LabArtifact omitted created_at")
    return LabArtifact(
        id=_wire_uuid(value.artifact_id, field_name="LabArtifact.artifact_id"),
        lab_id=_wire_uuid(value.lab_id, field_name="LabArtifact.lab_id"),
        kind=value.kind,
        created_at=_decode_timestamp(value.created_at, field_name="LabArtifact.created_at"),
        name=value.name if value.HasField("name") else None,
        media_type=value.media_type if value.HasField("media_type") else None,
        size_bytes=int(value.size_bytes) if value.HasField("size_bytes") else None,
        content_hash=value.content_hash if value.HasField("content_hash") else None,
        external_uri=value.external_uri if value.HasField("external_uri") else None,
        producer_run_id=(
            _wire_uuid(value.producer_run_id, field_name="LabArtifact.producer_run_id")
            if value.HasField("producer_run_id")
            else None
        ),
        producer_node_id=(value.producer_node_id if value.HasField("producer_node_id") else None),
        metadata=(
            _decode_optional_json_object(
                value.metadata_json, field_name="LabArtifact.metadata_json"
            )
            if value.HasField("metadata_json")
            else None
        ),
    )


def _decode_lineage_edge(value: service_pb.ArtifactLineageEdge) -> ArtifactLineageEdge:
    return ArtifactLineageEdge(
        source_artifact_id=_wire_uuid(
            value.source_artifact_id,
            field_name="ArtifactLineageEdge.source_artifact_id",
        ),
        target_artifact_id=_wire_uuid(
            value.target_artifact_id,
            field_name="ArtifactLineageEdge.target_artifact_id",
        ),
        relation=value.relation,
        run_id=(
            _wire_uuid(value.run_id, field_name="ArtifactLineageEdge.run_id")
            if value.HasField("run_id")
            else None
        ),
        node_id=value.node_id if value.HasField("node_id") else None,
    )
