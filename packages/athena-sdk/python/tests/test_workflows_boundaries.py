"""Strict workflow-authoring boundary behavior not exercised by happy-path discovery."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any

import pytest

from athena import workflow
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena.value_types import ArtifactRef, BlobRef
from athena.value_wire import decode_value
from athena.workflows import (
    NodeOutputProxy,
    Workflow,
    WorkflowBuildContext,
    WorkflowCompileError,
    WorkflowDefinition,
    WorkflowValueProxy,
    _active_context,
    _bind_declared_inputs,
    _resolved_workflow_annotations,
    _validated_code_selector,
    _workflow_boundary_type,
    _workflow_inputs,
    choose,
    compile_workflow,
    loop_until,
    map_each,
    value_to_expr,
    workflow_value_type_for_source_type,
)


def _input_proxy(name: str = "value") -> WorkflowValueProxy:
    return WorkflowValueProxy(
        workflow_pb.ValueExpression(input=workflow_pb.InputReference(name=name))
    )


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"repo_url": "repo", "branch_name": 1}, "branch_name must be a string"),
        ({"repo_url": "repo", "commit_sha": 1}, "commit_sha must be a string"),
        ({"repo_url": "repo", "branch_name": " "}, "branch_name must be a non-empty"),
        ({"repo_url": "repo", "commit_sha": " "}, "commit_sha must be a non-empty"),
        ({"repo_url": "repo"}, "exactly one"),
        ({"repo_url": "repo", "branch_name": "main", "commit_sha": "a"}, "exactly one"),
    ],
)
def test_code_selector_rejects_ambiguous_revision_identity(
    kwargs: dict[str, Any], message: str
) -> None:
    with pytest.raises(WorkflowCompileError, match=message):
        _validated_code_selector(**kwargs)


def test_explicit_resource_rejects_wrong_attachment_authority_type() -> None:
    with pytest.raises(TypeError, match="AttachmentWorkflowSource"):
        Workflow(
            "flows.py:train",
            repo_url="https://example.test/repo.git",
            branch_name="main",
            _attachment_source="not-authority",  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    ("operation", "operator"),
    [
        (lambda value: value == 2, workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_EQUAL),
        (lambda value: value != 2, workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_NOT_EQUAL),
        (lambda value: value < 2, workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_LESS_THAN),
        (lambda value: value <= 2, workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_LESS_THAN_OR_EQUAL),
        (lambda value: value > 2, workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN),
        (lambda value: value >= 2, workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN_OR_EQUAL),
    ],
)
def test_workflow_comparisons_compile_to_typed_operations(operation, operator: int) -> None:
    result = operation(_input_proxy())

    assert result.expr.operation.operator == operator
    assert decode_value(result.expr.operation.arguments[1].literal, field_name="comparison") == 2


def test_workflow_value_proxies_reject_dynamic_python_behavior() -> None:
    value = _input_proxy()

    with pytest.raises(AttributeError):
        _ = value._private
    with pytest.raises(WorkflowCompileError, match="field access"):
        _ = value.field
    with pytest.raises(WorkflowCompileError, match="Python booleans"):
        bool(value)
    with pytest.raises(WorkflowCompileError, match="cannot be iterated"):
        iter(value)


def test_node_output_requires_explicit_declared_selection() -> None:
    no_outputs = NodeOutputProxy(node_id="train", output_names=())
    selected = NodeOutputProxy(node_id="train", output_names=("model",))

    with pytest.raises(WorkflowCompileError, match="does not declare any outputs"):
        _ = no_outputs.output("model")
    with pytest.raises(WorkflowCompileError, match="does not declare output"):
        _ = selected.output("loss")
    with pytest.raises(WorkflowCompileError, match="Python booleans"):
        bool(selected)
    with pytest.raises(WorkflowCompileError, match="cannot be iterated"):
        iter(selected)
    with pytest.raises(WorkflowCompileError, match="explicit selection"):
        value_to_expr(selected)
    with pytest.raises(WorkflowCompileError):
        value_to_expr(object())


@pytest.mark.parametrize("name", ["result", "output", "wait", "cancel", "items"])
@pytest.mark.parametrize("declared", [True, False])
def test_node_output_selection_handles_method_names(name: str, declared: bool) -> None:
    node = NodeOutputProxy(node_id="child", output_names=(name,) if declared else None)

    assert node.output(name).expr.output == workflow_pb.OutputReference(
        node_id="child", output_name=name
    )


def test_node_outputs_reject_attribute_and_subscript_selection() -> None:
    node = NodeOutputProxy(node_id="child", output_names=("result",))

    with pytest.raises(AttributeError):
        _ = node.result
    with pytest.raises(TypeError):
        _ = node["result"]


@pytest.mark.parametrize(
    ("source_type", "expected"),
    [
        ("athena.ArtifactRef", workflow_pb.WORKFLOW_VALUE_TYPE_ARTIFACT_REF),
        ("athena.value_types.BlobRef", workflow_pb.WORKFLOW_VALUE_TYPE_BLOB_REF),
        ("typing.Any", workflow_pb.WORKFLOW_VALUE_TYPE_ANY),
        ("dict[str, int]", workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE),
    ],
)
def test_source_type_spelling_maps_to_canonical_boundary_type(
    source_type: str,
    expected: int,
) -> None:
    assert workflow_value_type_for_source_type(source_type) == expected


@pytest.mark.parametrize(
    ("annotation", "expected"),
    [
        ("ArtifactRef", workflow_pb.WORKFLOW_VALUE_TYPE_ARTIFACT_REF),
        (Any, workflow_pb.WORKFLOW_VALUE_TYPE_ANY),
        (ArtifactRef, workflow_pb.WORKFLOW_VALUE_TYPE_ARTIFACT_REF),
        (BlobRef, workflow_pb.WORKFLOW_VALUE_TYPE_BLOB_REF),
        (Annotated[int, "units"], workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE),
        (list[int], workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE),
        (int | None, workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE),
        (ArtifactRef | str, workflow_pb.WORKFLOW_VALUE_TYPE_ANY),
    ],
)
def test_python_annotations_collapse_to_canonical_workflow_boundary(
    annotation: Any,
    expected: int,
) -> None:
    assert _workflow_boundary_type(annotation) == expected


def test_unresolvable_workflow_annotation_is_an_authored_error() -> None:
    def authored(value: Any) -> dict[str, Any]:
        return {"value": value}

    authored.__annotations__["value"] = "MissingType"

    with pytest.raises(WorkflowCompileError, match="cannot be resolved"):
        _resolved_workflow_annotations(authored)


def test_workflow_inputs_follow_function_signature() -> None:
    def authored(existing: int, external: str = "default") -> dict[str, int]:
        return {"existing": existing}

    inputs = _workflow_inputs(authored)

    assert [item.name for item in inputs] == ["existing", "external"]
    assert inputs[0].value_type == workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE
    assert not inputs[0].HasField("required")
    assert inputs[1].value_type == workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE
    assert inputs[1].HasField("required")
    assert not inputs[1].required
    assert decode_value(inputs[1].default_value, field_name="workflow input default") == "default"


@pytest.mark.parametrize("inputs", [[], ["value"]])
def test_workflow_decorator_rejects_explicit_inputs(inputs: list[str]) -> None:
    with pytest.raises(TypeError, match="unexpected keyword argument 'inputs'"):
        workflow(inputs=inputs)  # type: ignore[call-overload]


@pytest.mark.parametrize(
    ("names", "args", "kwargs", "message"),
    [
        (["x"], (1, 2), {}, "Too many positional"),
        (["x"], (1,), {"x": 2}, "both positional and keyword"),
        (["x"], (), {}, "missing required"),
        (["x"], (), {"x": 1, "y": 2}, "unexpected argument"),
    ],
)
def test_declared_input_binding_rejects_ambiguous_calls(
    names: list[str],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    message: str,
) -> None:
    with pytest.raises(WorkflowCompileError, match=message):
        _bind_declared_inputs(names, args=args, kwargs=kwargs, callable_name="child")


def test_workflow_build_context_normalizes_nodes_and_rejects_unsupported_kinds(
    tmp_path: Path,
) -> None:
    source = tmp_path / "flows.py"
    source.write_text("pass\n")
    context = WorkflowBuildContext(workspace_path=tmp_path, file_path=source)

    assert context.relative_path(source) == "flows.py"
    assert context.unique_node_id("strange node!") == "strange_node"
    assert context.unique_node_id("strange node!") == "strange_node_2"
    assert context.unique_node_id("!!!") == "node"
    with pytest.raises(WorkflowCompileError, match="concrete source file"):
        context.relative_path(None)
    with pytest.raises(WorkflowCompileError, match="inside the scanned workspace"):
        context.relative_path(tmp_path.parent / "external.py")
    with pytest.raises(WorkflowCompileError, match="existing source file"):
        context.relative_path("missing.py")
    with pytest.raises(WorkflowCompileError, match="Unsupported workflow resource kind"):
        context.record_resource_call(
            resource_kind="dataset",
            resource_key="data.py:load",
            selector={"repo_url": "repo", "branch_name": "main"},
            args=(),
            kwargs={},
        )
    with pytest.raises(WorkflowCompileError, match="Unsupported structural node"):
        context.record_structural_node(
            base_name="bad",
            label="Bad",
            kind=object(),  # type: ignore[arg-type]
        )


def test_compile_requires_workflow_metadata_and_synchronous_function(tmp_path: Path) -> None:
    def plain(value: int) -> dict[str, int]:
        return {"value": value}

    async def async_body(value: int) -> dict[str, int]:
        return {"value": value}

    async_body.__athena_workflow__ = WorkflowDefinition()  # type: ignore[attr-defined]

    class AwaitableResult:
        def __await__(self):
            if False:
                yield None
            return None

    @workflow
    def returns_awaitable(value: int):  # noqa: ARG001
        return AwaitableResult()

    with pytest.raises(WorkflowCompileError, match="not an Athena workflow"):
        compile_workflow(
            plain,
            workspace_path=tmp_path,
            file_path=Path("flows.py"),
            entrypoint="plain",
        )
    with pytest.raises(WorkflowCompileError, match="must be synchronous"):
        compile_workflow(
            async_body,
            workspace_path=tmp_path,
            file_path=Path("flows.py"),
            entrypoint="async_body",
        )
    with pytest.raises(WorkflowCompileError, match="must not return an awaitable"):
        compile_workflow(
            returns_awaitable,
            workspace_path=tmp_path,
            file_path=Path("flows.py"),
            entrypoint="returns_awaitable",
        )


def test_structural_helpers_require_compile_context() -> None:
    with pytest.raises(WorkflowCompileError, match="only be used while compiling"):
        _active_context()


def test_structural_helpers_reject_ambiguous_shapes(tmp_path: Path) -> None:
    context = WorkflowBuildContext(
        workspace_path=Path(__file__).resolve().parent,
        file_path=Path(__file__).resolve(),
    )
    from athena.workflows import _ACTIVE_CONTEXT

    token = _ACTIVE_CONTEXT.set(context)
    try:
        with pytest.raises(WorkflowCompileError, match="exactly one item parameter"):
            map_each(collection=[1], body=lambda: {"value": 1})

        def varargs(*items):
            return {"value": items}

        with pytest.raises(WorkflowCompileError, match=r"cannot use \*args"):
            map_each(collection=[1], body=varargs)

        with pytest.raises(WorkflowCompileError, match="same output names"):
            choose(
                condition=True,
                then=lambda: {"left": 1},
                else_=lambda: {"right": 2},
            )

        with pytest.raises(WorkflowCompileError, match="at least one state binding"):
            loop_until(
                state={},
                body=lambda: {},
                continue_if=lambda: False,
            )

        with pytest.raises(WorkflowCompileError, match="unknown state binding"):
            loop_until(
                state={"count": 0},
                body=lambda count: {"other": count},
                continue_if=lambda count: count < 2,
            )
    finally:
        _ACTIVE_CONTEXT.reset(token)


@pytest.mark.parametrize("limit", [None, 1, 100_001, 2**32 + 1])
def test_structural_bounds_are_optional_and_preserve_explicit_values(
    tmp_path: Path, limit: int | None
) -> None:
    from athena.workflows import _ACTIVE_CONTEXT

    context = WorkflowBuildContext(
        workspace_path=Path(__file__).resolve().parent,
        file_path=Path(__file__).resolve(),
    )
    token = _ACTIVE_CONTEXT.set(context)
    try:
        map_each(collection=[1], body=lambda item: {"value": item}, max_items=limit)
        loop_until(
            state={"count": 0},
            body=lambda count: {"count": count},
            continue_if=lambda count: True,
            max_iterations=limit,
        )
    finally:
        _ACTIVE_CONTEXT.reset(token)
    mapped, looped = context.nodes
    if limit is None:
        assert not mapped.map.HasField("limits")
        assert not looped.loop.HasField("limits")
    else:
        assert mapped.map.limits.HasField("max_items")
        assert mapped.map.limits.max_items == limit
        assert looped.loop.limits.HasField("max_iterations")
        assert looped.loop.limits.max_iterations == limit


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, 2**64])
def test_structural_bounds_reject_invalid_explicit_values(tmp_path: Path, limit: Any) -> None:
    from athena.workflows import _ACTIVE_CONTEXT

    context = WorkflowBuildContext(
        workspace_path=Path(__file__).resolve().parent,
        file_path=Path(__file__).resolve(),
    )
    token = _ACTIVE_CONTEXT.set(context)
    try:
        with pytest.raises(WorkflowCompileError, match="positive 64-bit integer"):
            map_each(collection=[1], body=lambda item: {"value": item}, max_items=limit)
        with pytest.raises(WorkflowCompileError, match="positive 64-bit integer"):
            loop_until(
                state={"count": 0},
                body=lambda count: {"count": count},
                continue_if=lambda count: True,
                max_iterations=limit,
            )
    finally:
        _ACTIVE_CONTEXT.reset(token)


def test_with_options_failure_tolerance_on_call_and_map_nodes(tmp_path: Path) -> None:
    from athena.decorators import block
    from athena.workflows import _ACTIVE_CONTEXT, workflow

    @block
    def leaf(ctx: Any, x: int) -> dict[str, int]:
        return {"y": x}

    @workflow
    def child_flow(x: int):
        return {"y": leaf(x=x).output("y")}

    context = WorkflowBuildContext(
        workspace_path=Path(__file__).resolve().parent,
        file_path=Path(__file__).resolve(),
    )
    token = _ACTIVE_CONTEXT.set(context)
    try:
        call_proxy = leaf(x=1)
        assert call_proxy.with_options(allow_failure=True) is call_proxy
        subflow_proxy = child_flow(x=2).with_options(allow_failure=True)
        assert subflow_proxy._node is not None
        map_default_proxy = map_each(
            collection=[1, 2],
            body=lambda item: {"y": leaf(x=item).output("y")},
        ).with_options(allow_failure=True)
        map_ratio_proxy = map_each(
            collection=[1, 2],
            body=lambda item: {"y": leaf(x=item).output("y")},
        ).with_options(min_success_ratio=0.95)
        map_reset_proxy = (
            map_each(
                collection=[1, 2],
                body=lambda item: {"y": leaf(x=item).output("y")},
            )
            .with_options(min_success_ratio=0.5)
            .with_options(allow_failure=False)
        )
        assert map_default_proxy.output("y") is not None
        assert map_ratio_proxy.output("y") is not None
        assert map_reset_proxy.output("y") is not None
    finally:
        _ACTIVE_CONTEXT.reset(token)

    call_node, subflow_node, map_default_node, map_ratio_node, map_reset_node = context.nodes
    assert call_node.call.allow_failure is True
    assert subflow_node.call.allow_failure is True
    assert map_default_node.map.HasField("min_success_ratio")
    assert map_default_node.map.min_success_ratio == 0.0
    assert map_ratio_node.map.HasField("min_success_ratio")
    assert map_ratio_node.map.min_success_ratio == pytest.approx(0.95)
    assert not map_reset_node.map.HasField("min_success_ratio")


@pytest.mark.parametrize("ratio", [-0.1, 1.1, float("nan"), float("inf"), True, "0.5"])
def test_with_options_validation_rejects_invalid_usage(tmp_path: Path, ratio: Any) -> None:
    from athena.decorators import block
    from athena.workflows import _ACTIVE_CONTEXT

    @block
    def leaf(ctx: Any, x: int) -> dict[str, int]:
        return {"y": x}

    context = WorkflowBuildContext(
        workspace_path=Path(__file__).resolve().parent,
        file_path=Path(__file__).resolve(),
    )
    token = _ACTIVE_CONTEXT.set(context)
    try:
        with pytest.raises(WorkflowCompileError, match="only supported on map_each"):
            leaf(x=1).with_options(min_success_ratio=0.5)
        with pytest.raises(WorkflowCompileError, match="between 0.0 and 1.0"):
            map_each(collection=[1], body=lambda item: {"y": item}).with_options(
                min_success_ratio=ratio
            )
        with pytest.raises(WorkflowCompileError, match="conflicts with min_success_ratio"):
            map_each(collection=[1], body=lambda item: {"y": item}).with_options(
                allow_failure=False,
                min_success_ratio=0.95,
            )
        with pytest.raises(WorkflowCompileError, match="only supported on call and map_each"):
            choose(condition=True, then=lambda: {"y": 1}, else_=lambda: {"y": 2}).with_options(
                allow_failure=True
            )
        with pytest.raises(WorkflowCompileError, match="only supported on call and map_each"):
            loop_until(
                state={"count": 0},
                body=lambda count: {"count": count},
                continue_if=lambda count: False,
            ).with_options(allow_failure=True)
    finally:
        _ACTIVE_CONTEXT.reset(token)
