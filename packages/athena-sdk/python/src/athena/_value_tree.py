"""One recursive Python value boundary for inputs and outputs.

Callers own upload transactions; this module owns structure and explicit
serialization intent. Reference resolution never hydrates payload bytes.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Generator, Mapping
from typing import Any
from uuid import UUID

from athena._async import gather_or_cancel
from athena._proto.execution.v1 import output_pb2 as output_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._structured_values import InlineBudget
from athena._value_codec import encode_value, is_value_leaf
from athena.output_handle import OutputHandle


class OutputReference:
    """Internal shared contract for symbolic execution outputs."""

    def _replay_identity(self) -> tuple[str, ...]:
        """Identify the producer and output without waiting for execution."""
        raise NotImplementedError

    async def _resolve_id(self) -> UUID:
        raise NotImplementedError

    async def _load(self) -> Any:
        raise NotImplementedError

    def __await__(self) -> Generator[Any, None, Any]:
        return self._load().__await__()


class ExecutionOutputReference(OutputReference):
    """An already materialized output retained as lineage during input preparation."""

    def __init__(self, output_id: UUID) -> None:
        self._output_id = output_id

    def _replay_identity(self) -> tuple[str, ...]:
        return ("execution_output", str(self._output_id))

    async def _resolve_id(self) -> UUID:
        return self._output_id


def snapshot_input(value: Any, ancestors: set[int] | None = None) -> Any:
    """Freeze and canonically order containers before planning or fingerprinting."""
    active = ancestors if ancestors is not None else set()
    if isinstance(value, OutputHandle) and value._format is None:
        if value._serializer is not None:
            raise ValueError(
                "OutputHandle with a custom serializer must declare its canonical format"
            )
        value = value.get_data()
    if not isinstance(value, (list, tuple, Mapping)):
        return value
    identity = id(value)
    if identity in active:
        raise TypeError("Runtime call inputs cannot contain cyclic containers")
    active.add(identity)
    try:
        if isinstance(value, Mapping):
            if any(not isinstance(key, str) for key in value):
                raise TypeError("Runtime call input object keys must be strings")
            return {key: snapshot_input(value[key], active) for key in sorted(value)}
        return [snapshot_input(item, active) for item in value]
    finally:
        active.remove(identity)


def path_segment(name: str) -> str:
    return name.replace("~", "~0").replace("/", "~1")


def encode_tree(
    value: Any,
    *,
    path: str,
    publish_leaf: Callable[[str, Any], Awaitable[value_pb.Value]],
    allow_output_refs: bool = True,
    resolve_existing: Callable[[Any], str | None] | None = None,
    budget: InlineBudget | None = None,
) -> Awaitable[output_pb.RuntimeInput]:
    """Plan synchronously, then return concurrent encoding of the selected tree.

    Planning at call time lets callers share a deterministic inline budget
    across trees before awaiting reference resolution or publication.
    """

    async def visit(item: Any, location: str) -> output_pb.RuntimeInput:
        if isinstance(item, OutputReference):
            if not allow_output_refs:
                raise TypeError(f"{location} cannot contain an unresolved output reference")
            return output_pb.RuntimeInput(execution_output_id=str(await item._resolve_id()))
        if resolve_existing is not None:
            output_id = resolve_existing(item)
            if output_id is not None:
                return output_pb.RuntimeInput(execution_output_id=output_id)
        if isinstance(item, dict):
            values = await gather_or_cancel(
                visit(child, f"{location}/{path_segment(name)}") for name, child in item.items()
            )
            return output_pb.RuntimeInput(
                object=output_pb.RuntimeInputObject(
                    fields=[
                        output_pb.NamedRuntimeInput(
                            name=name,
                            value=value,
                        )
                        for name, value in zip(item, values, strict=True)
                    ]
                )
            )
        if isinstance(item, list):
            return output_pb.RuntimeInput(
                list=output_pb.RuntimeInputList(
                    items=await gather_or_cancel(
                        visit(child, f"{location}/{index}") for index, child in enumerate(item)
                    )
                )
            )
        if is_value_leaf(item):
            encoded = encode_value(item, path=location)
        else:
            encoded = await publish_leaf(location, item)
        return output_pb.RuntimeInput(new_value=encoded)

    planned = (budget if budget is not None else InlineBudget()).plan(
        value,
        path=path,
    )
    return visit(planned, path)


def concrete_tree(tree: output_pb.RuntimeInput) -> value_pb.Value:
    """Project an encoded tree without execution-output indirections to Value."""
    kind = tree.WhichOneof("source")
    if kind == "new_value":
        return tree.new_value
    if kind == "list":
        return value_pb.Value(
            list_value=value_pb.ListValue(items=[concrete_tree(item) for item in tree.list.items])
        )
    if kind == "object":
        return value_pb.Value(
            object_value=value_pb.ObjectValue(
                fields=[
                    value_pb.ObjectField(name=field.name, value=concrete_tree(field.value))
                    for field in tree.object.fields
                ]
            )
        )
    raise TypeError("A concrete value tree cannot contain execution-output references")
