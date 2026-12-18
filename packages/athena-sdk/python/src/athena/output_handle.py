"""Explicit serialization for block returns, block inputs, and Run inputs.

Plain Python values normally use automatic encoding. ``OutputHandle.from_data``
with an explicit ``format`` chooses a bytes, JSON, or pickle blob at any of those
boundaries, using the shared managed upload path.
"""

from __future__ import annotations

import hashlib
import pickle
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, cast
from uuid import uuid4

from athena._value_codec import decode_codec, encode_json_value

if TYPE_CHECKING:
    from athena.storage.protocol import StorageBackend

T = TypeVar("T")


class _Missing(Enum):
    """A missing-data sentinel that retains identity across copying and pickling."""

    DATA = 0


_MISSING = _Missing.DATA


@dataclass
class OutputHandle(Generic[T]):
    """Handle to block output data that may currently exist in memory or storage.

    Prefer plain values for automatic encoding. Use ``from_data(value,
    format="pickle")`` (or ``"json"`` / ``"bytes"``) to select a codec explicitly
    for a block return, dynamic block input, or independent Run input. Custom
    serializers must emit bytes compatible with the selected standard codec;
    Python deserializer callbacks are not transported to other processes.
    Built-in JSON uses the canonical value codec. ``None`` is a loaded null
    value, distinct from a handle whose data has not been loaded.
    """

    # Unique identifier for this handle
    handle_id: str = field(default_factory=lambda: str(uuid4()))

    # None is a present null value; only the sentinel means data is not loaded.
    _data: T | _Missing = field(default=_MISSING, repr=False)

    # Storage information (populated after materialization)
    storage_key: str | None = None
    content_hash: str | None = None

    # Metadata for artifact registration
    name: str | None = None
    mime_type: str | None = None
    tags: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)

    # Provenance tracking
    node_id: str | None = None

    # Lineage tracking
    input_handles: list[OutputHandle[Any]] = field(default_factory=list)

    # Serialization function (defaults to JSON)
    _serializer: Callable[[T], bytes] | None = field(default=None, repr=False)
    _deserializer: Callable[[bytes], T] | None = field(default=None, repr=False)

    # Serialization format: "json" (default), "pickle", or raw "bytes"
    _format: Literal["json", "pickle", "bytes"] | None = field(default=None, repr=False)

    @classmethod
    def from_data(
        cls,
        data: T,
        name: str | None = None,
        mime_type: str | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        inputs: list[OutputHandle[Any]] | None = None,
        serializer: Callable[[T], bytes] | None = None,
        deserializer: Callable[[bytes], T] | None = None,
        node_id: str | None = None,
        format: Literal["json", "pickle", "bytes"] | None = None,
    ) -> OutputHandle[T]:
        """Create an OutputHandle from in-memory data.

        With an explicit format, the shared input/output encoder publishes the
        wrapped value as one managed blob. Without a format it encodes the value
        normally, preserving typed containers and references.

        Args:
            data: The data to wrap
            name: Human-readable name for the artifact
            mime_type: MIME type if applicable
            tags: Tags for categorization
            metadata: Additional metadata
            inputs: Input handles for lineage tracking
            serializer: Custom serialization function (overrides format)
            deserializer: Custom deserialization function (overrides format)
            node_id: ID of the node that created this handle
            format: Serialization format - "json" (default), "pickle", or "bytes"

        Returns:
            OutputHandle wrapping the data
        """
        return cls(
            _data=data,
            name=name,
            mime_type=mime_type,
            tags=tags or [],
            metadata=metadata or {},
            node_id=node_id,
            input_handles=inputs or [],
            _serializer=serializer,
            _deserializer=deserializer,
            _format=format,
        )

    @classmethod
    def from_storage(
        cls,
        storage_key: str,
        content_hash: str,
        name: str | None = None,
        deserializer: Callable[[bytes], T] | None = None,
        node_id: str | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        format: Literal["json", "pickle", "bytes"] | None = None,
    ) -> OutputHandle[T]:
        """Create an OutputHandle referencing data already in storage.

        Used when:
        - Loading artifacts from previous runs
        - Resuming a paused run
        - Loading external artifacts as inputs

        Args:
            storage_key: Key/path in storage
            content_hash: Content hash for verification
            name: Human-readable name
            deserializer: Custom deserialization function
            node_id: ID of the node that created this handle
            tags: Tags for categorization
            metadata: Additional metadata
            format: Serialization format used when data was stored

        Returns:
            OutputHandle referencing stored data
        """
        return cls(
            storage_key=storage_key,
            content_hash=content_hash,
            name=name,
            node_id=node_id,
            tags=tags or [],
            metadata=metadata or {},
            _deserializer=deserializer,
            _format=format,
        )

    @property
    def is_materialized(self) -> bool:
        """Check if data has been persisted to storage."""
        return self.storage_key is not None and self.content_hash is not None

    @property
    def has_data(self) -> bool:
        """Check if in-memory data is available."""
        return self._data is not _MISSING

    def get_data(self) -> T:
        """Get in-memory data.

        Returns data already loaded in this process. If data is not in memory,
        use ``load_data()`` with a storage backend instead.

        Returns:
            The in-memory data

        Raises:
            ValueError: If no in-memory data is available
        """
        if not self.has_data:
            raise ValueError(
                "No in-memory data available. "
                "Use load_data() with a storage backend to fetch from storage."
            )
        return cast(T, self._data)

    def set_data(self, data: T) -> None:
        """Set in-memory data.

        Note: This clears any existing storage info since data may have changed.
        """
        self._data = data
        self.storage_key = None
        self.content_hash = None

    def serialize(self) -> bytes:
        """Serialize the in-memory data to bytes.

        A custom serializer takes precedence over the format. Without one, an
        explicit format selects the codec; otherwise bytes pass through unchanged
        and other values use JSON.

        Returns:
            Serialized bytes

        Raises:
            ValueError: If no data to serialize
        """
        if not self.has_data:
            raise ValueError("No data to serialize")
        data = self.get_data()

        if self._serializer:
            return self._serializer(data)

        if self._format is None and isinstance(data, bytes):
            return data

        if self._format == "pickle":
            return pickle.dumps(data)
        if self._format == "bytes":
            if isinstance(data, bytes):
                return data
            raise TypeError("OutputHandle format='bytes' requires bytes data")

        # Default to JSON (language-agnostic)
        return encode_json_value(data)

    def deserialize(self, data: bytes) -> T:
        """Deserialize bytes to data.

        Uses custom deserializer if provided, otherwise uses format-based
        deserialization (JSON by default, pickle if specified).

        Args:
            data: Serialized bytes

        Returns:
            Deserialized data
        """
        if self._deserializer:
            return self._deserializer(data)

        return decode_codec(data, codec=self._format or "json", field_name="OutputHandle")

    def compute_hash(self) -> str:
        """Compute content hash for the data.

        Returns:
            SHA256 hash of serialized data
        """
        serialized = self.serialize()
        return hashlib.sha256(serialized).hexdigest()

    async def materialize(self, storage: StorageBackend) -> str:
        """Persist data to storage.

        Args:
            storage: Storage backend to use

        Returns:
            Content hash of the stored data
        """
        if self.is_materialized:
            assert self.content_hash is not None  # guaranteed by is_materialized
            return self.content_hash

        serialized = self.serialize()
        content_hash = hashlib.sha256(serialized).hexdigest()
        storage_path = await storage.put(content_hash, serialized)

        self.storage_key = storage_path
        self.content_hash = content_hash

        return content_hash

    async def load_data(self, storage: StorageBackend) -> T:
        """Load data from storage.

        If data is already in memory, returns it directly.
        Otherwise fetches from storage and caches in memory.

        Args:
            storage: Storage backend to use

        Returns:
            The data
        """
        if self.has_data:
            return self.get_data()

        if not self.is_materialized:
            raise ValueError("Handle has no materialized data to load")

        # Fetch from storage
        assert self.content_hash is not None  # guaranteed by is_materialized check above
        raw_data = await storage.get(self.content_hash)
        data = self.deserialize(raw_data)
        self._data = data
        return data

    def release_memory(self) -> None:
        """Release in-memory data to free memory.

        Only safe to call after materialization.

        Raises:
            ValueError: If not yet materialized
        """
        if not self.is_materialized:
            raise ValueError("Cannot release memory before materialization")
        self._data = _MISSING
