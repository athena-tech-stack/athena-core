"""Note RPCs and response projections."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._replay_identity import mutation_key
from athena._run_rpc import _RunRpc
from athena._run_wire import (
    _decode_timestamp,
    _wire_uuid,
)
from athena.notes import (
    NoteGraph,
    NoteGraphEdge,
    NoteGraphNode,
    NoteHistoryPage,
    NoteListPage,
    NotePreview,
    NoteRecord,
    NoteRevision,
)
from athena.runs import (
    RunProtocolError,
)


class _NoteTransport(_RunRpc):
    _run_stub: Any

    async def list_notes(
        self,
        *,
        lab_id: UUID | None = None,
        query: str | None = None,
        namespaces: list[str] | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> NoteListPage:
        request = service_pb.ListNotesRequest(
            namespaces=namespaces or [],
            limit=limit,
        )
        if lab_id is not None:
            request.lab_id = str(lab_id)
        if query is not None:
            request.query = query
        if cursor is not None:
            request.cursor = cursor
        response = await self._unary(
            self._run_stub.ListNotes,
            request,
            operation="list notes",
            replay=True,
        )
        if not isinstance(response, service_pb.ListNotesResponse):
            raise RunProtocolError("ListNotes returned an unexpected response")
        return NoteListPage(
            notes=[_decode_note_preview(item) for item in response.notes],
            next_cursor=response.next_cursor if response.HasField("next_cursor") else None,
        )

    async def get_note(
        self,
        note_id: UUID,
        *,
        lab_id: UUID | None = None,
        revision: int | None = None,
    ) -> NoteRecord:
        request = service_pb.GetNoteRequest(note_id=str(note_id))
        if lab_id is not None:
            request.lab_id = str(lab_id)
        if revision is not None:
            request.revision = revision
        response = await self._unary(
            self._run_stub.GetNote,
            request,
            operation="get note",
            replay=True,
        )
        if not isinstance(response, service_pb.NoteRecord):
            raise RunProtocolError("GetNote returned an unexpected response")
        return _decode_note_record(response)

    async def save_note(
        self,
        *,
        lab_id: UUID | None = None,
        note_id: UUID | None = None,
        title: str,
        body: str,
        namespace: str | None = None,
    ) -> NoteRecord:
        request = service_pb.SaveNoteRequest(title=title, body=body)
        if lab_id is not None:
            request.lab_id = str(lab_id)
        if note_id is not None:
            request.note_id = str(note_id)
        if namespace is not None:
            request.namespace = namespace
        request.idempotency_key = mutation_key("note.save", {"request": request})
        response = await self._unary(
            self._run_stub.SaveNote,
            request,
            operation="save note",
            replay=True,
        )
        if not isinstance(response, service_pb.NoteRecord):
            raise RunProtocolError("SaveNote returned an unexpected response")
        return _decode_note_record(response)

    async def delete_note(
        self,
        note_id: UUID,
        *,
        lab_id: UUID | None = None,
    ) -> UUID:
        request = service_pb.DeleteNoteRequest(note_id=str(note_id))
        if lab_id is not None:
            request.lab_id = str(lab_id)
        request.idempotency_key = mutation_key("note.delete", {"request": request})
        response = await self._unary(
            self._run_stub.DeleteNote,
            request,
            operation="delete note",
            replay=True,
        )
        if not isinstance(response, service_pb.DeleteNoteResponse):
            raise RunProtocolError("DeleteNote returned an unexpected response")
        return _wire_uuid(response.note_id, field_name="DeleteNoteResponse.note_id")

    async def list_note_history(
        self,
        note_id: UUID,
        *,
        lab_id: UUID | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> NoteHistoryPage:
        request = service_pb.ListNoteHistoryRequest(
            note_id=str(note_id),
            limit=limit,
        )
        if lab_id is not None:
            request.lab_id = str(lab_id)
        if cursor is not None:
            request.cursor = cursor
        response = await self._unary(
            self._run_stub.ListNoteHistory,
            request,
            operation="list note history",
            replay=True,
        )
        if not isinstance(response, service_pb.ListNoteHistoryResponse):
            raise RunProtocolError("ListNoteHistory returned an unexpected response")
        return NoteHistoryPage(
            revisions=[_decode_note_revision(item) for item in response.revisions],
            next_cursor=response.next_cursor if response.HasField("next_cursor") else None,
        )

    async def get_note_graph(
        self,
        *,
        lab_id: UUID | None = None,
        namespaces: list[str] | None = None,
    ) -> NoteGraph:
        request = service_pb.GetNoteGraphRequest(namespaces=namespaces or [])
        if lab_id is not None:
            request.lab_id = str(lab_id)
        response = await self._unary(
            self._run_stub.GetNoteGraph,
            request,
            operation="get note graph",
            replay=True,
        )
        if not isinstance(response, service_pb.GetNoteGraphResponse):
            raise RunProtocolError("GetNoteGraph returned an unexpected response")
        return NoteGraph(
            nodes=[
                NoteGraphNode(
                    id=_wire_uuid(item.note_id, field_name="NoteGraphNode.note_id"),
                    lab_id=_wire_uuid(item.lab_id, field_name="NoteGraphNode.lab_id"),
                    title=item.title,
                    namespace=item.namespace,
                )
                for item in response.nodes
            ],
            partial=response.partial,
            edges=[_decode_note_graph_edge(edge) for edge in response.edges],
        )

    async def list_note_namespaces(
        self,
        *,
        lab_id: UUID | None = None,
    ) -> list[str]:
        request = service_pb.ListNoteNamespacesRequest()
        if lab_id is not None:
            request.lab_id = str(lab_id)
        response = await self._unary(
            self._run_stub.ListNoteNamespaces,
            request,
            operation="list note namespaces",
            replay=True,
        )
        if not isinstance(response, service_pb.ListNoteNamespacesResponse):
            raise RunProtocolError("ListNoteNamespaces returned an unexpected response")
        return list(response.namespaces)


def _decode_note_preview(value: service_pb.NotePreview) -> NotePreview:
    if not value.HasField("updated_at"):
        raise RunProtocolError("NotePreview omitted updated_at")
    return NotePreview(
        id=_wire_uuid(value.note_id, field_name="NotePreview.note_id"),
        lab_id=_wire_uuid(value.lab_id, field_name="NotePreview.lab_id"),
        title=value.title,
        body=value.body,
        body_truncated=value.body_truncated,
        updated_at=_decode_timestamp(value.updated_at, field_name="NotePreview.updated_at"),
        namespace=value.namespace,
        targets=tuple(value.targets),
    )


def _decode_note_record(value: service_pb.NoteRecord) -> NoteRecord:
    if not value.HasField("created_at"):
        raise RunProtocolError("NoteRecord omitted created_at")
    if not value.HasField("updated_at"):
        raise RunProtocolError("NoteRecord omitted updated_at")
    return NoteRecord(
        id=_wire_uuid(value.note_id, field_name="NoteRecord.note_id"),
        lab_id=_wire_uuid(value.lab_id, field_name="NoteRecord.lab_id"),
        title=value.title,
        body=value.body,
        revision=int(value.revision),
        created_at=_decode_timestamp(value.created_at, field_name="NoteRecord.created_at"),
        updated_at=_decode_timestamp(value.updated_at, field_name="NoteRecord.updated_at"),
        namespace=value.namespace,
        created_by=value.created_by if value.HasField("created_by") else None,
        targets=tuple(value.targets),
    )


def _decode_note_revision(value: service_pb.NoteRevisionSummary) -> NoteRevision:
    if not value.HasField("created_at"):
        raise RunProtocolError("NoteRevisionSummary omitted created_at")
    return NoteRevision(
        note_id=_wire_uuid(value.note_id, field_name="NoteRevisionSummary.note_id"),
        revision=int(value.revision),
        title=value.title,
        created_at=_decode_timestamp(value.created_at, field_name="NoteRevisionSummary.created_at"),
        namespace=value.namespace,
        edited_by=value.edited_by if value.HasField("edited_by") else None,
    )


def _decode_note_graph_edge(value: service_pb.NoteGraphEdge) -> NoteGraphEdge:
    return NoteGraphEdge(
        source_note_id=_wire_uuid(value.source_note_id, field_name="NoteGraphEdge.source_note_id"),
        target_kind=value.target_kind,
        target_id=value.target_id,
    )
