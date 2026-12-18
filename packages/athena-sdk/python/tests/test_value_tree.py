"""Explicit wire values retain their meaning across the shared value boundary."""

from pathlib import Path
from uuid import uuid4

import pytest

from athena._structured_values import INLINE_BYTES, BulkValue, InlineBudget, ValueSizeError
from athena._value_codec import encode_value
from athena._value_tree import concrete_tree, encode_tree
from athena.harness import _publish_output
from athena.output_handle import OutputHandle
from athena.runtime import BlockRuntimeContext
from athena.value_types import ArtifactRef, BlobRef, EncodedValue, InlineBytes
from athena.value_wire import encode_bulk_value

BLOB = BlobRef(
    blob_id="sha256:" + "a" * 64,
    content_digest="a" * 64,
    size_bytes=20 * INLINE_BYTES,
    codec="bytes",
    media_type="application/octet-stream",
)
EXPLICIT_VALUES = [
    InlineBytes(data=b"", media_type="application/octet-stream"),
    InlineBytes(data=b"\x00\xff", media_type="application/octet-stream"),
    BLOB,
    EncodedValue(
        codec="bytes", body=b"\x00\xff", media_type="application/custom", schema_uri="urn:test:v1"
    ),
    EncodedValue(
        codec="bytes", body=BLOB, media_type="application/custom", schema_uri="urn:test:v1"
    ),
    ArtifactRef(artifact_id=uuid4(), name="result", content=BLOB),
]


async def forbidden_upload(*args, **kwargs):
    raise AssertionError("Explicit wire values must not enter opaque publication")


@pytest.mark.asyncio
async def test_unformatted_null_handle_encodes_as_null_without_upload():
    tree = await encode_tree(
        OutputHandle.from_data(None), path="input", publish_leaf=forbidden_upload
    )
    assert concrete_tree(tree) == encode_value(None, path="input")


@pytest.mark.parametrize("value", EXPLICIT_VALUES, ids=lambda value: type(value).__name__)
@pytest.mark.asyncio
async def test_outputs_and_nested_inputs_preserve_explicit_wire_values(value, monkeypatch):
    monkeypatch.setattr("athena.harness._publish_output_leaf", forbidden_upload)
    context = BlockRuntimeContext(
        worker=None,
        task_id="task",
        publish_input=forbidden_upload,
        hydrate_output=None,
        workspace_path=Path.cwd(),
    )
    for payload in (value, {"mixed": ["plain", value]}):
        expected = encode_value(payload, path="payload")
        output = await _publish_output(None, "task", "payload", payload, reconnect_grace_seconds=0)
        child_input = await context._runtime_call_input("child", "payload", payload)
        assert output.value == expected
        assert concrete_tree(child_input) == expected


@pytest.mark.parametrize("value", EXPLICIT_VALUES, ids=lambda value: type(value).__name__)
def test_opaque_encoder_rejects_explicit_wire_values(value):
    with pytest.raises(TypeError, match="must use canonical value encoding"):
        encode_bulk_value(value)


@pytest.mark.parametrize(
    "value", [InlineBytes(data=b"payload"), EncodedValue(codec="bytes", body=b"payload")]
)
def test_explicit_inline_bytes_share_the_cumulative_budget(value):
    budget = InlineBudget()
    assert budget.plan(value, path="first") is value
    assert budget.remaining == INLINE_BYTES - encode_value(value, path="first").ByteSize()
    assert isinstance(budget.plan("x" * (INLINE_BYTES - 4), path="second"), BulkValue)

    budget.remaining = encode_value(value, path="third").ByteSize() - 1
    with pytest.raises(ValueSizeError, match="remaining inline value budget"):
        budget.plan(value, path="third")


@pytest.mark.parametrize(
    "value",
    [
        InlineBytes(data=b"x" * (INLINE_BYTES + 1)),
        EncodedValue(codec="bytes", body=b"x" * (INLINE_BYTES + 1)),
    ],
)
@pytest.mark.asyncio
async def test_oversize_explicit_inline_bytes_reject_before_upload(value):
    with pytest.raises(ValueSizeError, match="remaining inline value budget"):
        await encode_tree(value, path="input", publish_leaf=forbidden_upload)


@pytest.mark.parametrize("value", [BLOB, EncodedValue(codec="bytes", body=BLOB)])
@pytest.mark.asyncio
async def test_blob_payload_size_does_not_consume_inline_budget(value):
    budget = InlineBudget()
    budget.remaining = 0
    tree = await encode_tree(value, path="input", publish_leaf=forbidden_upload, budget=budget)
    assert concrete_tree(tree) == encode_value(value, path="input")
    assert budget.remaining == 0
