"""Tests for OutputHandle.

Comprehensive tests to ensure proper coverage of the output_handle module.
"""

import copy
import pickle
from unittest.mock import AsyncMock

import pytest

from athena._value_codec import ProtoValueError, decode_codec
from athena.output_handle import OutputHandle
from athena.storage import MemoryStorageBackend
from athena.value_wire import encode_bulk_value


class TestOutputHandleFromData:
    """Tests for OutputHandle.from_data factory method."""

    def test_from_data_basic(self):
        """Test creating handle from basic data."""
        handle = OutputHandle.from_data({"key": "value"}, name="test")
        assert handle.name == "test"
        assert handle.has_data
        assert not handle.is_materialized
        assert handle.get_data() == {"key": "value"}

    def test_from_data_with_all_options(self):
        """Test creating handle with all optional parameters."""
        handle = OutputHandle.from_data(
            data=[1, 2, 3],
            name="test",
            mime_type="application/json",
            tags=["test", "data"],
            metadata={"source": "test"},
            node_id="step-1",
            format="json",
        )
        assert handle.name == "test"
        assert handle.mime_type == "application/json"
        assert handle.tags == ["test", "data"]
        assert handle.metadata == {"source": "test"}
        assert handle.node_id == "step-1"
        assert handle._format == "json"

    def test_from_data_with_custom_serializer(self):
        """Test creating handle with custom serializer."""

        def custom_ser(x: str) -> bytes:
            return b"custom:" + str(x).encode()

        def custom_deser(x: bytes) -> str:
            return x.decode().replace("custom:", "")

        handle = OutputHandle.from_data(
            "test",
            name="custom",
            serializer=custom_ser,
            deserializer=custom_deser,
        )
        assert handle.serialize() == b"custom:test"
        assert handle.deserialize(b"custom:hello") == "hello"


class TestOutputHandleFromStorage:
    """Tests for OutputHandle.from_storage factory method."""

    def test_from_storage_basic(self):
        """Test creating handle from storage reference."""
        handle = OutputHandle.from_storage(
            storage_key="/artifacts/abc123",
            content_hash="abc123",
            name="stored",
        )
        assert handle.storage_key == "/artifacts/abc123"
        assert handle.content_hash == "abc123"
        assert handle.name == "stored"
        assert handle.is_materialized
        assert not handle.has_data

    def test_from_storage_with_all_options(self):
        """Test creating from storage with all options."""

        def custom_deser(x: bytes) -> str:
            return x.decode()

        handle = OutputHandle.from_storage(
            storage_key="/artifacts/xyz",
            content_hash="xyz789",
            name="stored",
            deserializer=custom_deser,
            node_id="step-1",
        )
        assert handle.node_id == "step-1"
        assert handle._deserializer is custom_deser


class TestOutputHandleSerialization:
    """Tests for OutputHandle serialization methods."""

    def test_serialize_dict_to_json(self):
        """Test serializing dict to JSON (default)."""
        handle = OutputHandle.from_data({"a": 1, "b": 2})
        serialized = handle.serialize()
        assert b'"a"' in serialized
        assert b'"b"' in serialized

    def test_serialize_bytes_passthrough(self):
        """Test that bytes are passed through as-is."""
        data = b"raw bytes"
        handle = OutputHandle.from_data(data)
        assert handle.serialize() == data

    def test_serialize_str_as_json(self):
        """Test that strings are JSON-serialized (symmetric with deserialize)."""
        handle = OutputHandle.from_data("hello world")
        assert handle.serialize() == b'"hello world"'

    def test_serialize_with_pickle_format(self):
        """Test serializing with pickle format."""
        import pickle

        data = {"complex": [1, 2, {"nested": True}]}
        handle = OutputHandle.from_data(data, format="pickle")
        serialized = handle.serialize()
        assert pickle.loads(serialized) == data

    def test_serialize_no_data_raises(self):
        """Test that serializing without data raises ValueError."""
        handle = OutputHandle.from_storage("/key", "hash")
        with pytest.raises(ValueError, match="No data to serialize"):
            handle.serialize()

    def test_deserialize_json(self):
        """Test deserializing JSON."""
        handle = OutputHandle.from_data({})  # format will default to json
        result = handle.deserialize(b'{"key": "value"}')
        assert result == {"key": "value"}

    def test_deserialize_pickle(self):
        """Test deserializing pickle."""
        import pickle

        data = {"test": [1, 2, 3]}
        handle = OutputHandle.from_data(data, format="pickle")
        serialized = pickle.dumps(data)
        result = handle.deserialize(serialized)
        assert result == data

    def test_deserialize_bytes_format(self):
        """Test deserializing raw bytes without JSON coercion."""
        handle = OutputHandle.from_data(b"", format="bytes")
        assert handle.deserialize(b"\x00\x01raw") == b"\x00\x01raw"

    def test_compute_hash(self):
        """Test computing content hash."""
        handle = OutputHandle.from_data("test data")
        hash1 = handle.compute_hash()
        hash2 = handle.compute_hash()
        assert hash1 == hash2
        assert len(hash1) == 64  # SHA-256 hex

    def test_explicit_json_roundtrips_arbitrary_integers(self):
        value = {"integer": 10**5000, "negative": -(10**5000), "text": "é"}
        handle = OutputHandle.from_data(value, format="json")
        payload, codec, media_type = encode_bulk_value(handle)
        assert codec == "json"
        assert media_type == "application/json"
        assert decode_codec(payload, codec=codec, field_name="input") == value
        assert handle.deserialize(payload) == value

    @pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
    def test_explicit_json_rejects_nonfinite_numbers_before_publication(self, value):
        handle = OutputHandle.from_data({"nested": [value]}, format="json")
        with pytest.raises(ValueError, match="JSON compliant"):
            encode_bulk_value(handle)

    @pytest.mark.parametrize("payload", [b"NaN", b"Infinity", b"1e999", b'{"x":1,"x":2}'])
    def test_json_deserialization_enforces_canonical_validation(self, payload):
        handle = OutputHandle.from_storage("/key", "hash", format="json")
        with pytest.raises(ProtoValueError):
            handle.deserialize(payload)


class TestOutputHandleNullData:
    @pytest.mark.parametrize("format", [None, "json", "pickle"])
    @pytest.mark.asyncio
    async def test_null_survives_materialize_release_and_reload(self, format):
        storage = MemoryStorageBackend()
        storage.get = AsyncMock(wraps=storage.get)
        handle = OutputHandle.from_data(None, format=format)
        assert handle.has_data
        assert handle.get_data() is None
        assert await handle.load_data(storage) is None
        storage.get.assert_not_awaited()

        await handle.materialize(storage)
        handle.release_memory()
        assert not handle.has_data
        with pytest.raises(ValueError, match="No in-memory data"):
            handle.get_data()

        assert await handle.load_data(storage) is None
        assert handle.has_data
        assert handle.get_data() is None
        assert await handle.load_data(storage) is None
        storage.get.assert_awaited_once()

    @pytest.mark.parametrize("format", ["json", "pickle"])
    def test_null_uses_explicit_bulk_codec(self, format):
        payload, codec, _ = encode_bulk_value(OutputHandle.from_data(None, format=format))
        assert codec == format
        assert decode_codec(payload, codec=codec, field_name="input") is None

    def test_setting_null_marks_data_present_and_clears_storage(self):
        handle = OutputHandle.from_storage("/key", "hash")
        handle.set_data(None)
        assert handle.has_data
        assert handle.get_data() is None
        assert not handle.is_materialized

    @pytest.mark.parametrize("has_data", [False, True])
    def test_copy_and_pickle_preserve_missing_versus_null(self, has_data):
        handle = OutputHandle.from_data(None) if has_data else OutputHandle()
        for restored in (copy.deepcopy(handle), pickle.loads(pickle.dumps(handle))):
            assert restored.has_data is has_data
            if has_data:
                assert restored.get_data() is None
            else:
                with pytest.raises(ValueError, match="No data to serialize"):
                    restored.serialize()


class TestOutputHandleDataAccess:
    """Tests for data access methods."""

    def test_get_data_returns_data(self):
        """Test get_data returns the in-memory data."""
        handle = OutputHandle.from_data([1, 2, 3])
        assert handle.get_data() == [1, 2, 3]

    def test_get_data_no_data_raises(self):
        """Test get_data raises when no data available."""
        handle = OutputHandle.from_storage("/key", "hash")
        with pytest.raises(ValueError, match="No in-memory data available"):
            handle.get_data()

    def test_set_data_clears_storage(self):
        """Test that set_data clears storage info."""
        handle = OutputHandle.from_storage("/key", "hash")
        assert handle.is_materialized

        handle.set_data("new data")

        assert handle.has_data
        assert not handle.is_materialized
        assert handle.storage_key is None
        assert handle.content_hash is None


class TestOutputHandleMaterialization:
    """Tests for materialization."""

    @pytest.mark.asyncio
    async def test_materialize_data(self):
        """Test materializing in-memory data."""
        storage = MemoryStorageBackend()
        handle = OutputHandle.from_data({"test": "data"}, name="test")

        content_hash = await handle.materialize(storage)

        assert handle.is_materialized
        assert handle.content_hash == content_hash
        assert await storage.exists(content_hash)

    @pytest.mark.asyncio
    async def test_materialize_already_materialized(self):
        """Test that materializing twice returns existing hash."""
        storage = MemoryStorageBackend()
        handle = OutputHandle.from_data("data")

        hash1 = await handle.materialize(storage)
        hash2 = await handle.materialize(storage)

        assert hash1 == hash2


class TestOutputHandleLoadData:
    """Tests for loading data from storage."""

    @pytest.mark.asyncio
    async def test_load_data_returns_inmemory_if_available(self):
        """Test that load_data returns in-memory data if available."""
        storage = MemoryStorageBackend()
        handle = OutputHandle.from_data([1, 2, 3])

        data = await handle.load_data(storage)
        assert data == [1, 2, 3]

    @pytest.mark.asyncio
    async def test_load_data_fetches_from_storage(self):
        """Test that load_data fetches from storage when needed."""
        storage = MemoryStorageBackend()
        # Store data manually
        await storage.put("hash123", b'{"loaded": true}')

        handle = OutputHandle.from_storage("/path", "hash123")
        data = await handle.load_data(storage)

        assert data == {"loaded": True}
        assert handle.has_data  # Cached in memory

    @pytest.mark.asyncio
    async def test_load_data_not_materialized_raises(self):
        """Test that load_data raises if not materialized."""
        storage = MemoryStorageBackend()
        handle = OutputHandle()  # No data, no storage ref

        with pytest.raises(ValueError, match="no materialized data"):
            await handle.load_data(storage)


class TestOutputHandleReleaseMemory:
    """Tests for memory release."""

    def test_release_memory_after_materialized(self):
        """Test releasing memory after materialization."""
        handle = OutputHandle.from_data("data")
        handle.storage_key = "/path"
        handle.content_hash = "hash"

        assert handle.has_data
        handle.release_memory()
        assert not handle.has_data

    def test_release_memory_not_materialized_raises(self):
        """Test that releasing memory before materialization raises."""
        handle = OutputHandle.from_data("data")

        with pytest.raises(ValueError, match="Cannot release memory before materialization"):
            handle.release_memory()
