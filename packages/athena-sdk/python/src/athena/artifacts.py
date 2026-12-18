"""Read-only async gRPC resource manager for Athena artifact metadata and lineage."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

from athena._run_validation import _uuid as _parse_uuid


@dataclass(frozen=True, slots=True)
class LabArtifact:
    """Metadata for one durable artifact registered in a lab."""

    id: UUID
    lab_id: UUID
    kind: str
    created_at: datetime
    name: str | None = None
    media_type: str | None = None
    size_bytes: int | None = None
    content_hash: str | None = None
    external_uri: str | None = None
    producer_run_id: UUID | None = None
    producer_node_id: str | None = None
    metadata: Mapping[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class ArtifactListPage:
    """Paginated list of lab artifacts."""

    artifacts: list[LabArtifact]
    total: int
    has_more: bool


@dataclass(frozen=True, slots=True)
class ArtifactLineageEdge:
    """Directed provenance edge between two artifacts."""

    source_artifact_id: UUID
    target_artifact_id: UUID
    relation: str
    run_id: UUID | None = None
    node_id: str | None = None


@dataclass(frozen=True, slots=True)
class ArtifactLineage:
    """Upstream and downstream provenance graph for one artifact."""

    artifact: LabArtifact
    upstream: list[LabArtifact]
    downstream: list[LabArtifact]
    edges: list[ArtifactLineageEdge]


class _ArtifactsTransport(Protocol):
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
    ) -> ArtifactListPage: ...

    async def get_artifact_metadata(
        self,
        *,
        lab_id: UUID | None = None,
        artifact_id: UUID | None = None,
        content_hash: str | None = None,
    ) -> LabArtifact: ...

    async def get_artifact_lineage(
        self,
        artifact_id: UUID,
        *,
        lab_id: UUID | None = None,
    ) -> ArtifactLineage: ...

    async def read_artifact_bytes(
        self,
        artifact_id: UUID,
        *,
        lab_id: UUID | None = None,
    ) -> bytes: ...

    async def download_artifact(
        self,
        artifact_id: UUID,
        dest: Path,
        *,
        lab_id: UUID | None = None,
    ) -> Path: ...


class ArtifactsReadManager:
    """Read-only gRPC manager for lab artifact metadata and lineage."""

    __slots__ = ("_lab_id", "_transport")

    def __init__(
        self,
        transport: _ArtifactsTransport,
        *,
        lab_id: UUID | None = None,
    ) -> None:
        self._transport = transport
        self._lab_id = lab_id

    def _resolve_lab_id(self, lab_id: UUID | str | None) -> UUID | None:
        return _parse_uuid(lab_id, field_name="lab_id") if lab_id is not None else self._lab_id

    async def list(
        self,
        *,
        lab_id: UUID | str | None = None,
        run_id: UUID | str | None = None,
        node_id: str | None = None,
        kind: str | None = None,
        query: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> ArtifactListPage:
        """List artifacts in a lab with optional filters."""

        return await self._transport.list_artifacts(
            lab_id=self._resolve_lab_id(lab_id),
            run_id=_parse_uuid(run_id, field_name="run_id") if run_id is not None else None,
            node_id=node_id,
            kind=kind,
            query=query,
            limit=limit,
            offset=offset,
        )

    async def get(
        self,
        artifact_id: UUID | str,
        *,
        lab_id: UUID | str | None = None,
    ) -> LabArtifact:
        """Get metadata for a single artifact by ID."""

        return await self._transport.get_artifact_metadata(
            lab_id=self._resolve_lab_id(lab_id),
            artifact_id=_parse_uuid(artifact_id, field_name="artifact_id"),
        )

    async def by_hash(
        self,
        content_hash: str,
        *,
        lab_id: UUID | str | None = None,
    ) -> LabArtifact:
        """Look up the latest artifact in a lab matching an exact content hash."""

        if not isinstance(content_hash, str) or not content_hash.strip():
            raise ValueError("content_hash must be a non-empty string")
        return await self._transport.get_artifact_metadata(
            lab_id=self._resolve_lab_id(lab_id),
            content_hash=content_hash.strip(),
        )

    async def lineage(
        self,
        artifact_id: UUID | str,
        *,
        lab_id: UUID | str | None = None,
    ) -> ArtifactLineage:
        """Retrieve upstream input and downstream output lineage for an artifact."""

        return await self._transport.get_artifact_lineage(
            _parse_uuid(artifact_id, field_name="artifact_id"),
            lab_id=self._resolve_lab_id(lab_id),
        )

    async def read_bytes(
        self,
        artifact_id: UUID | str,
        *,
        lab_id: UUID | str | None = None,
    ) -> bytes:
        """Download an artifact's bytes via a gRPC-minted TransferCapability."""

        return await self._transport.read_artifact_bytes(
            _parse_uuid(artifact_id, field_name="artifact_id"),
            lab_id=self._resolve_lab_id(lab_id),
        )

    async def download(
        self,
        artifact_id: UUID | str,
        dest: str | Path,
        *,
        lab_id: UUID | str | None = None,
    ) -> Path:
        """Stream an artifact's bytes to ``dest`` via a gRPC-minted TransferCapability."""

        return await self._transport.download_artifact(
            _parse_uuid(artifact_id, field_name="artifact_id"),
            Path(dest),
            lab_id=self._resolve_lab_id(lab_id),
        )


__all__ = [
    "ArtifactLineage",
    "ArtifactLineageEdge",
    "ArtifactListPage",
    "ArtifactsReadManager",
    "LabArtifact",
]
