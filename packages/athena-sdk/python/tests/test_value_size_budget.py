from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from athena._proto.execution.v1 import output_pb2 as execution_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._structured_values import (
    INLINE_BYTES,
    MESSAGE_BYTES,
    BulkValue,
    InlineBudget,
    ValueSizeError,
    validate_message_size,
)
from athena._value_codec import decode_codec, decode_value, encode_value
from athena._value_tree import OutputReference, concrete_tree, encode_tree
from athena.harness import _publish_output
from athena.output_handle import OutputHandle
from athena.runtime import BlockRuntimeContext
from athena.value_types import ArtifactRef
from athena.value_wire import encode_bulk_value


@pytest.mark.parametrize(
    "value",
    [
        None,
        False,
        True,
        0,
        -1,
        10**5000,
        -(10**5000),
        0.0,
        -0.0,
        1e300,
        "",
        "é",
        "\u0800",
        "😀",
        "x" * 127,
        "x" * 128,
        "é" * 8192,
        "😀" * 16385,
        {"é": [None, False, -42, 1.25, "😀"]},
    ],
    ids=lambda value: type(value).__name__,
)
def test_planned_inline_size_matches_protobuf(value) -> None:
    budget = InlineBudget()
    budget.plan(value, path="input")
    assert INLINE_BYTES - budget.remaining == encode_value(value, path="input").ByteSize()


@pytest.mark.parametrize("character", ["x", "é", "😀"])
def test_large_string_sizing_has_bounded_allocations_and_constructs_no_proto(
    character, monkeypatch
) -> None:
    import tracemalloc

    def unexpected_proto(*args, **kwargs):
        raise AssertionError("Size planning must not construct a Protobuf Value")

    monkeypatch.setattr(value_pb, "Value", unexpected_proto)
    value = character * (5 * 1024 * 1024)
    tracemalloc.start()
    try:
        planned = InlineBudget().plan(value, path="input")
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert isinstance(planned, BulkValue)
    assert planned.value is value
    assert peak < 512 * 1024


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_sizing_still_rejects_nonfinite_scalars(value) -> None:
    with pytest.raises(ValueError, match="input must not contain NaN or infinity"):
        InlineBudget().plan(value, path="input")


def test_sizing_validates_utf8_even_past_the_inline_limit() -> None:
    with pytest.raises(UnicodeEncodeError):
        InlineBudget().plan("é" * INLINE_BYTES + "\ud800", path="input")


class Publisher:
    def __init__(self) -> None:
        self.payloads: dict[str, bytes] = {}
        self.paths: list[str] = []

    async def leaf(self, path: str, value: Any) -> value_pb.Value:
        payload, codec, media = encode_bulk_value(value)
        digest = hashlib.sha256(payload).hexdigest()
        self.payloads[digest] = payload
        self.paths.append(path)
        return value_pb.Value(
            blob_ref=artifact_pb.BlobRef(
                blob_id=f"sha256:{digest}",
                content_digest=digest,
                size_bytes=len(payload),
                codec=codec,
                media_type=media,
            )
        )

    def materialize(self, value: value_pb.Value) -> Any:
        kind = value.WhichOneof("kind")
        if kind == "blob_ref":
            assert value.blob_ref.codec == "json"
            return decode_codec(
                self.payloads[value.blob_ref.content_digest], codec="json", field_name="result"
            )
        if kind == "list_value":
            return [self.materialize(item) for item in value.list_value.items]
        if kind == "object_value":
            return {
                field.name: self.materialize(field.value) for field in value.object_value.fields
            }
        return decode_value(value, field_name="result")


@pytest.mark.parametrize(
    "value",
    [
        "x" * (5 * 1024 * 1024),
        ["small value" * 8] * 15_000,
        {"samples": list(range(180_000))},
    ],
    ids=["large-string", "repeated-list", "large-object"],
)
@pytest.mark.asyncio
async def test_outputs_and_nested_inputs_use_identical_bulk_decisions(value, monkeypatch) -> None:
    publisher = Publisher()

    async def output_leaf(worker, task_id, path, item, *, reconnect_grace_seconds):
        return await publisher.leaf(path, item)

    monkeypatch.setattr("athena.harness._publish_output_leaf", output_leaf)
    output = await _publish_output(None, "task", "payload", value, reconnect_grace_seconds=0)

    async def publish_input(call_key, path, item):
        return execution_pb.RuntimeInput(new_value=await publisher.leaf(path, item))

    context = BlockRuntimeContext(
        worker=None,
        task_id="task",
        publish_input=publish_input,
        hydrate_output=None,
        workspace_path=Path.cwd(),
    )
    nested = await context._runtime_call_input("child", "payload", value)
    assert concrete_tree(nested) == output.value
    assert output.value.WhichOneof("kind") == "blob_ref"
    assert publisher.materialize(output.value) == value
    assert publisher.paths == ["payload", "payload"]
    assert output.ByteSize() < INLINE_BYTES


@pytest.mark.asyncio
async def test_mixed_tree_keeps_symbolic_and_artifact_references_visible() -> None:
    class Reference(OutputReference):
        async def _resolve_id(self):
            return output_id

        async def _load(self):
            raise AssertionError("Forwarding must not hydrate")

    output_id = uuid4()
    artifact = ArtifactRef(artifact_id=uuid4())
    publisher = Publisher()
    tree = await encode_tree(
        {"prior": Reference(), "artifact": artifact, "a/b~c": ["x" * INLINE_BYTES]},
        path="input",
        publish_leaf=publisher.leaf,
    )
    fields = {field.name: field.value for field in tree.object.fields}
    assert fields["prior"].execution_output_id == str(output_id)
    assert fields["artifact"].new_value.artifact_ref.artifact_id == str(artifact.artifact_id)
    assert publisher.paths == ["input/a~1b~0c"]
    assert publisher.materialize(fields["a/b~c"].new_value) == ["x" * INLINE_BYTES]


@pytest.mark.asyncio
async def test_budget_is_shared_across_named_values_and_boundary_is_exact() -> None:
    publisher = Publisher()
    budget = InlineBudget()
    # A protobuf string this length, including tag and varint, is exactly 1 MiB.
    value = "x" * (INLINE_BYTES - 4)
    assert encode_value(value, path="value").ByteSize() == INLINE_BYTES
    first = await encode_tree(value, path="first", publish_leaf=publisher.leaf, budget=budget)
    second = await encode_tree("next", path="second", publish_leaf=publisher.leaf, budget=budget)
    assert first.new_value.WhichOneof("kind") == "string_value"
    assert second.new_value.WhichOneof("kind") == "blob_ref"
    assert publisher.paths == ["second"]


def test_complete_message_size_includes_envelope_and_reference_metadata() -> None:
    # A single large reference name cannot be hidden inside a JSON blob.
    value = value_pb.Value(
        artifact_ref=artifact_pb.ArtifactRef(
            artifact_id=str(uuid4()),
            name="x" * MESSAGE_BYTES,
        )
    )
    request = block_pb.FinishAttemptRequest(
        task_id="task",
        completed=block_pb.BlockCompletion(
            outputs=block_pb.BlockOutputs(
                outputs=[block_pb.NamedBlockOutput(name="result", value=value)]
            ),
        ),
    )
    with pytest.raises(ValueSizeError, match="FinishAttemptRequest.*including the envelope"):
        validate_message_size(request)


@pytest.mark.asyncio
async def test_shared_budget_is_planned_before_concurrent_encoding() -> None:
    publisher = Publisher()
    budget = InlineBudget()
    first = encode_tree(
        "x" * (INLINE_BYTES - 4), path="first", publish_leaf=publisher.leaf, budget=budget
    )
    second = encode_tree("next", path="second", publish_leaf=publisher.leaf, budget=budget)
    # Reverse execution order must not change which input gets the inline allowance.
    second_tree, first_tree = await asyncio.gather(second, first)
    assert first_tree.new_value.WhichOneof("kind") == "string_value"
    assert second_tree.new_value.WhichOneof("kind") == "blob_ref"
    assert publisher.paths == ["second"]


@pytest.mark.asyncio
async def test_bulk_json_preserves_arbitrary_integers_and_container_order() -> None:
    publisher = Publisher()
    value = {"padding": "x" * INLINE_BYTES, "integer": 10**5000, "tuple": (True, None, "é")}
    tree = await encode_tree(value, path="result", publish_leaf=publisher.leaf)
    result = publisher.materialize(concrete_tree(tree))
    assert result == {**value, "tuple": [True, None, "é"]}
    assert list(result) == list(value)


@pytest.mark.asyncio
async def test_expansion_literals_use_same_size_planner() -> None:
    publisher = Publisher()

    async def publish(value):
        return await publisher.leaf("expansion", value)

    context = BlockRuntimeContext(
        worker=None,
        task_id="task",
        publish_input=None,
        hydrate_output=None,
        serialize_expansion_value=publish,
        workspace_path=Path.cwd(),
    )
    value = ["x" * INLINE_BYTES]
    context._register_call(
        source={"kind": "block", "block_key": "blocks/child.py:child"},
        code_selector=None,
        args=(),
        kwargs={"batch": OutputHandle.from_data(value)},
        label="Child",
        output_names=("value",),
    )
    completion = await context.completion_for({"result": "small"})
    literal = completion.ir.nodes[0].inputs[0].value.literal
    assert literal.WhichOneof("kind") == "blob_ref"
    assert publisher.materialize(literal) == value
    assert completion.ir.outputs[0].value.literal.string_value == "small"


@pytest.mark.asyncio
async def test_expansion_normalizes_wrapped_containers_and_references_without_upload() -> None:
    artifact = ArtifactRef(artifact_id=uuid4())
    value = OutputHandle.from_data({"items": [OutputHandle.from_data(artifact)], "count": 1})

    async def unexpected_upload(*args):
        raise AssertionError("Typed wrapped values must not be uploaded")

    context = BlockRuntimeContext(
        worker=None,
        task_id="task",
        publish_input=unexpected_upload,
        hydrate_output=None,
        serialize_expansion_value=unexpected_upload,
        workspace_path=Path.cwd(),
    )
    context._register_call(
        source={"kind": "block", "block_key": "blocks/child.py:child"},
        code_selector=None,
        args=(),
        kwargs={"batch": value},
        label="Child",
        output_names=("value",),
    )
    normal = concrete_tree(await context._runtime_call_input("other", "batch", value))
    assert normal == encode_value({"items": [artifact], "count": 1}, path="batch")
    completion = await context.completion_for({"result": value})
    for expression in (completion.ir.nodes[0].inputs[0].value, completion.ir.outputs[0].value):
        fields = {field.name: field.value for field in expression.object.fields}
        assert fields["items"].list.items[0].literal == encode_value(artifact, path="artifact")
        assert fields["count"].literal.integer_decimal == "1"


@pytest.mark.parametrize("explicit_format", [None, "json"])
@pytest.mark.asyncio
async def test_expansion_and_normal_encoding_enforce_same_custom_serializer_contract(
    explicit_format,
):
    value = OutputHandle.from_data(
        {"x": 1}, serializer=lambda _: b'{"x":1}', format=explicit_format
    )
    publisher = Publisher()

    async def publish(item):
        return await publisher.leaf("expansion", item)

    context = BlockRuntimeContext(
        worker=None,
        task_id="task",
        publish_input=None,
        hydrate_output=None,
        serialize_expansion_value=publish,
        workspace_path=Path.cwd(),
    )
    context._register_call(
        source={"kind": "block", "block_key": "blocks/child.py:child"},
        code_selector=None,
        args=(),
        kwargs={},
        label="Child",
        output_names=("value",),
    )
    if explicit_format is None:
        with pytest.raises(ValueError, match="custom serializer must declare"):
            await encode_tree(value, path="normal", publish_leaf=publisher.leaf)
        with pytest.raises(ValueError, match="custom serializer must declare"):
            await context.completion_for({"result": value})
        assert publisher.paths == []
    else:
        normal = concrete_tree(await encode_tree(value, path="normal", publish_leaf=publisher.leaf))
        completion = await context.completion_for({"result": value})
        assert completion.ir.outputs[0].value.literal == normal
        assert publisher.materialize(normal) == {"x": 1}
