"""Focused ownership tests for the canonical SDK Proto Value codec."""

from __future__ import annotations

from uuid import UUID

import pytest
from google.protobuf.message import Message

from athena import (
    ArtifactRef,
    BlobRef,
    EncodedValue,
    InlineBytes,
)
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._run_wire import _decode_value as decode_run_value
from athena._session_projection import _decode_exact_value as decode_session_value
from athena._value_codec import (
    ProtoValueError,
    ValueDecodeMode,
    decode_value,
    encode_value,
)
from athena.runs import RunProtocolError
from athena.session_resources import AthenaProtocolError

ARTIFACT_ID = UUID("11111111-1111-4111-8111-111111111111")
HUGE_INTEGER = 10**250 + 123456789
VERY_LARGE_DECIMAL = "1" + ("0" * 5_000)
VERY_LARGE_INTEGER = 10**5_000


def test_value_codec_round_trips_unbounded_integers_and_artifacts() -> None:
    source = {
        "huge": HUGE_INTEGER,
        "negative": -HUGE_INTEGER,
        "artifact": ArtifactRef(
            artifact_id=ARTIFACT_ID,
            name="candidate",
            uri="https://artifacts.example/candidate",
        ),
    }

    wire = encode_value(source, path="value")
    decoded = decode_value(wire, field_name="value")

    assert wire.object_value.fields[0].value.integer_decimal == str(HUGE_INTEGER)
    assert decoded == source


def test_exact_json_codec_preserves_arbitrary_integer_and_rejects_duplicates() -> None:
    exact_json = (
        b'{"huge":'
        + str(HUGE_INTEGER).encode()
        + b',"nested":{"negative":'
        + str(-HUGE_INTEGER).encode()
        + b"}}"
    )
    wire = value_pb.Value(
        encoded_value=value_pb.EncodedValue(
            codec="json",
            inline_bytes=exact_json,
        )
    )

    assert decode_value(wire, field_name="exact") == {
        "huge": HUGE_INTEGER,
        "nested": {"negative": -HUGE_INTEGER},
    }

    duplicate = value_pb.Value(
        encoded_value=value_pb.EncodedValue(
            codec="json",
            inline_bytes=b'{"same":1,"same":2}',
        )
    )
    with pytest.raises(ProtoValueError, match="duplicate object key 'same'"):
        decode_value(duplicate, field_name="exact")


def test_integer_codec_is_not_bounded_by_python_decimal_digit_guard() -> None:
    encoded = encode_value(VERY_LARGE_INTEGER, path="huge")
    decoded = decode_value(encoded, field_name="huge")
    exact_json = value_pb.Value(
        encoded_value=value_pb.EncodedValue(
            codec="json",
            inline_bytes=b'{"huge":' + VERY_LARGE_DECIMAL.encode() + b"}",
        )
    )

    assert encoded.integer_decimal == VERY_LARGE_DECIMAL
    assert decoded == VERY_LARGE_INTEGER
    assert hash(decoded) == hash(VERY_LARGE_INTEGER)
    assert decode_value(exact_json, field_name="exact") == {"huge": VERY_LARGE_INTEGER}


def test_transport_adapters_preserve_boundary_specific_protocol_errors() -> None:
    malformed = value_pb.Value(integer_decimal="01")
    message = "value contained a noncanonical decimal integer"

    with pytest.raises(RunProtocolError, match=message):
        decode_run_value(malformed, field_name="value")
    with pytest.raises(AthenaProtocolError, match=message):
        decode_session_value(malformed, field_name="value")

    malformed_artifact = value_pb.Value(
        artifact_ref=artifact_pb.ArtifactRef(artifact_id="not-a-uuid")
    )
    artifact_message = "value.artifact_id was not a UUID"
    with pytest.raises(RunProtocolError, match=artifact_message):
        decode_run_value(malformed_artifact, field_name="value")
    with pytest.raises(AthenaProtocolError, match=artifact_message):
        decode_session_value(malformed_artifact, field_name="value")


def test_wire_exact_mode_preserves_byte_blob_encoded_and_artifact_metadata() -> None:
    blob = BlobRef(
        blob_id="blob:candidate",
        content_digest="a" * 64,
        size_bytes=123,
        media_type="application/json",
        codec="json",
    )
    source = {
        "inline": InlineBytes(data=b"\x00\xff", media_type="application/octet-stream"),
        "blob": blob,
        "encoded_inline": EncodedValue(
            codec="json",
            body=b'{"exact":1}',
            media_type="application/json",
            schema_uri="urn:athena:test",
        ),
        "encoded_blob": EncodedValue(
            codec="json",
            body=blob,
            media_type="application/json",
            schema_uri="urn:athena:test",
        ),
        "artifact": ArtifactRef(
            artifact_id=ARTIFACT_ID,
            name="candidate",
            content=blob,
        ),
    }

    decoded = decode_value(
        encode_value(source, path="value"),
        field_name="value",
        mode=ValueDecodeMode.WIRE_EXACT,
    )

    assert decoded == source
    assert all(not isinstance(value, Message) for value in decoded.values())
    with pytest.raises(ProtoValueError, match="outside the output transfer boundary"):
        decode_value(encode_value(blob, path="blob"), field_name="blob")


def test_wire_exact_mode_rejects_malformed_blob_metadata() -> None:
    malformed = value_pb.Value(
        blob_ref=artifact_pb.BlobRef(
            blob_id="",
            content_digest="",
            size_bytes=1,
        )
    )

    with pytest.raises(ProtoValueError, match="invalid BlobRef"):
        decode_value(
            malformed,
            field_name="value",
            mode=ValueDecodeMode.WIRE_EXACT,
        )


def test_list_references_preserve_identity_and_require_explicit_hydration() -> None:
    from athena import ListRef

    reference = ListRef(execution_output_id=ARTIFACT_ID, item_count=2**63)
    wire = encode_value({"pages": reference}, path="value")
    assert decode_value(wire, field_name="value", mode=ValueDecodeMode.WIRE_EXACT) == {
        "pages": reference
    }
    with pytest.raises(ProtoValueError, match="ListRef outside the output transfer boundary"):
        decode_value(wire, field_name="value")
    with pytest.raises(ValueError, match="non-nil"):
        ListRef(execution_output_id=UUID(int=0), item_count=0)
