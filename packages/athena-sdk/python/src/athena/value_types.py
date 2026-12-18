"""SDK-owned ergonomic projections of canonical ``athena.value.v1`` types."""

from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class BlobRef(BaseModel):
    """Opaque identity and metadata for immutable stored bytes.

    A ``BlobRef`` is not a download capability and never exposes a storage key.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    blob_id: str = Field(min_length=1)
    content_digest: str = Field(min_length=1)
    size_bytes: int = Field(ge=0)
    media_type: str | None = None
    codec: str | None = None


class ListRef(BaseModel):
    """Immutable paged list identity; access still requires its owning input or output."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    execution_output_id: UUID
    item_count: int = Field(ge=0, le=2**64 - 1)

    @field_validator("execution_output_id")
    @classmethod
    def non_nil_output_id(cls, value: UUID) -> UUID:
        if value.int == 0:
            raise ValueError("list output identity must be non-nil")
        return value


class InlineBytes(BaseModel):
    """One deliberately inline byte value with its optional media type."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    data: bytes
    media_type: str | None = None


class EncodedValue(BaseModel):
    """Exact ecosystem-native encoding retained without implicit decoding."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    codec: str = Field(min_length=1)
    body: bytes | BlobRef
    media_type: str | None = None
    schema_uri: str | None = None


class ArtifactRef(BaseModel):
    """Identity and optional content metadata for a durable artifact."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    artifact_id: UUID
    name: str | None = None
    uri: str | None = None
    content: BlobRef | None = None

    def __str__(self) -> str:
        return f"ArtifactRef({self.artifact_id})"

    def __hash__(self) -> int:
        return hash((self.artifact_id, self.name, self.uri, self.content))


__all__ = [
    "ArtifactRef",
    "BlobRef",
    "EncodedValue",
    "InlineBytes",
    "ListRef",
]
