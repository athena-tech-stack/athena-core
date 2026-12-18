"""Async gRPC resource manager for lab-scoped Athena Notes."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol
from uuid import UUID

from athena._run_validation import _uuid as _parse_uuid

from .policy_types import OMITTED, _Omitted


@dataclass(frozen=True, slots=True)
class NoteRecord:
    """One lab-scoped Note revision."""

    id: UUID
    lab_id: UUID
    title: str
    body: str
    revision: int
    created_at: datetime
    updated_at: datetime
    namespace: str
    created_by: str | None = None
    targets: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class NotePreview:
    """Listing projection. Fetch the full Note before editing a truncated body."""

    id: UUID
    lab_id: UUID
    title: str
    body: str
    body_truncated: bool
    updated_at: datetime
    namespace: str
    targets: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NoteListPage:
    """Cursor-paginated list of notes."""

    notes: list[NotePreview]
    next_cursor: str | None = None


@dataclass(frozen=True, slots=True)
class NoteRevision:
    """Compact metadata for one historical revision of a note."""

    note_id: UUID
    revision: int
    title: str
    created_at: datetime
    namespace: str
    edited_by: str | None = None


@dataclass(frozen=True, slots=True)
class NoteHistoryPage:
    """Cursor-paginated revision history for a note."""

    revisions: list[NoteRevision]
    next_cursor: str | None = None


@dataclass(frozen=True, slots=True)
class NoteGraphNode:
    """Identity and title of a Note in a reference graph."""

    id: UUID
    lab_id: UUID
    title: str
    namespace: str


@dataclass(frozen=True, slots=True)
class NoteGraphEdge:
    """Directed reference edge from a note to another resource."""

    source_note_id: UUID
    target_kind: str
    target_id: str


@dataclass(frozen=True, slots=True)
class NoteGraph:
    """Reference graph of lab notes and their outgoing links."""

    nodes: list[NoteGraphNode]
    edges: list[NoteGraphEdge]
    partial: bool


class _NotesTransport(Protocol):
    async def list_notes(
        self,
        *,
        lab_id: UUID | None = None,
        query: str | None = None,
        namespaces: list[str] | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> NoteListPage: ...

    async def get_note(
        self,
        note_id: UUID,
        *,
        lab_id: UUID | None = None,
        revision: int | None = None,
    ) -> NoteRecord: ...

    async def save_note(
        self,
        *,
        lab_id: UUID | None = None,
        note_id: UUID | None = None,
        title: str,
        body: str,
        namespace: str | None = None,
    ) -> NoteRecord: ...

    async def delete_note(
        self,
        note_id: UUID,
        *,
        lab_id: UUID | None = None,
    ) -> UUID: ...

    async def list_note_history(
        self,
        note_id: UUID,
        *,
        lab_id: UUID | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> NoteHistoryPage: ...

    async def get_note_graph(
        self,
        *,
        lab_id: UUID | None = None,
        namespaces: list[str] | None = None,
    ) -> NoteGraph: ...

    async def list_note_namespaces(
        self,
        *,
        lab_id: UUID | None = None,
    ) -> list[str]: ...


class NotesManager:
    """Async gRPC manager for lab-scoped notes."""

    __slots__ = ("_lab_id", "_transport")

    def __init__(
        self,
        transport: _NotesTransport,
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
        query: str | None = None,
        namespaces: list[str] | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> NoteListPage:
        """List Note previews. Check body_truncated before using the body."""

        return await self._transport.list_notes(
            lab_id=self._resolve_lab_id(lab_id),
            query=query,
            namespaces=namespaces,
            limit=limit,
            cursor=cursor,
        )

    async def get(
        self,
        note_id: UUID | str,
        *,
        lab_id: UUID | str | None = None,
        revision: int | None = None,
    ) -> NoteRecord:
        """Retrieve one note (or a specific revision) from a lab."""

        return await self._transport.get_note(
            _parse_uuid(note_id, field_name="note_id"),
            lab_id=self._resolve_lab_id(lab_id),
            revision=revision,
        )

    async def save(
        self,
        *,
        title: str,
        body: str,
        note_id: UUID | str | None = None,
        namespace: str | _Omitted = OMITTED,
        lab_id: UUID | str | None = None,
    ) -> NoteRecord:
        """Save in one namespace. Omit to retain membership or use the create default."""
        if not isinstance(namespace, _Omitted) and (
            not isinstance(namespace, str) or not namespace.strip()
        ):
            raise ValueError("namespace must be a non-empty string")

        return await self._transport.save_note(
            lab_id=self._resolve_lab_id(lab_id),
            note_id=_parse_uuid(note_id, field_name="note_id") if note_id is not None else None,
            title=title,
            body=body,
            namespace=None if isinstance(namespace, _Omitted) else namespace,
        )

    async def delete(
        self,
        note_id: UUID | str,
        *,
        lab_id: UUID | str | None = None,
    ) -> UUID:
        """Delete a note from a lab and return its deleted UUID."""

        return await self._transport.delete_note(
            _parse_uuid(note_id, field_name="note_id"),
            lab_id=self._resolve_lab_id(lab_id),
        )

    async def history(
        self,
        note_id: UUID | str,
        *,
        lab_id: UUID | str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> NoteHistoryPage:
        """List prior revision metadata for a note."""

        return await self._transport.list_note_history(
            _parse_uuid(note_id, field_name="note_id"),
            lab_id=self._resolve_lab_id(lab_id),
            limit=limit,
            cursor=cursor,
        )

    async def graph(
        self,
        *,
        lab_id: UUID | str | None = None,
        namespaces: list[str] | None = None,
    ) -> NoteGraph:
        """Query the Note graph. A partial graph omits some accessible Notes and their edges."""

        return await self._transport.get_note_graph(
            lab_id=self._resolve_lab_id(lab_id),
            namespaces=namespaces,
        )

    async def namespaces(self, *, lab_id: UUID | str | None = None) -> list[str]:
        """List accessible Note namespaces, including default when allowed."""

        return await self._transport.list_note_namespaces(
            lab_id=self._resolve_lab_id(lab_id),
        )


__all__ = [
    "NoteGraph",
    "NoteGraphEdge",
    "NoteGraphNode",
    "NoteHistoryPage",
    "NoteListPage",
    "NotePreview",
    "NoteRecord",
    "NoteRevision",
    "NotesManager",
]
