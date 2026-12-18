"""Storage backend protocol and implementations.

Storage backends:
- LocalStorageBackend: Content-addressed local filesystem storage
- MemoryStorageBackend: In-memory storage for testing
"""

from athena.storage.local import LocalStorageBackend, compute_content_hash, compute_file_hash
from athena.storage.memory import MemoryStorageBackend
from athena.storage.protocol import StorageBackend

__all__ = [
    "StorageBackend",
    "LocalStorageBackend",
    "MemoryStorageBackend",
    "compute_content_hash",
    "compute_file_hash",
]
