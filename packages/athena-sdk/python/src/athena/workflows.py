"""Workflow authoring and builder-mode compilation for Athena discovery."""

from __future__ import annotations

import inspect
import math
import types
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import KW_ONLY, dataclass, field
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ParamSpec,
    Protocol,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
    overload,
)

from athena._proto.discovery.v1 import discovery_pb2 as discovery_pb
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena._value_codec import encode_value
from athena._workflow_input_schema import workflow_input_validation_schema
from athena.block_types import workflow_value_type_for_source_type
from athena.decorators import (
    block_input_names,
    block_output_names,
    block_target,
    get_block_spec,
    validate_output_name,
)
from athena.runs import DEFAULT_RUN_PROFILE, AttachmentWorkflowSource
from athena.value_types import ArtifactRef, BlobRef

if TYPE_CHECKING:
    from athena.runs import Run, RunProfileArgument

P = ParamSpec("P")
_ACTIVE_CONTEXT: ContextVar[WorkflowBuildContext | None] = ContextVar(
    "athena_workflow_build_context",
    default=None,
)
_RESERVED_RUN_ARGUMENTS = frozenset({"profile"})


@dataclass(frozen=True)
class WorkflowDefinition:
    """SDK-owned metadata attached by @workflow."""

    name: str | None = None
    description: str | None = None


class WorkflowCallable(Protocol[P]):
    """Typed resource surface returned by :func:`workflow`.

    Calling the decorated workflow during static construction produces
    symbolic named outputs. Calling it from an executing block declares a
    deferred same-Run child call; await that call for its named outputs, select
    an output before awaiting with ``call.output("name")``, or
    request durable cancellation with ``await call.cancel()``. Use :meth:`run`
    to launch the workflow as an independent durable Run.
    """

    __name__: str

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Any: ...

    async def run(
        self,
        *,
        profile: RunProfileArgument = DEFAULT_RUN_PROFILE,
        **inputs: Any,
    ) -> Run:
        """Launch the decorated workflow as an independent durable Run.

        ``profile`` follows ``RunProfileArgument``; omitting it
        delegates profile selection to the server.
        """

        ...


class WorkflowCompileError(ValueError):
    """Raised when workflow code cannot be compiled into static IR."""


def _validated_code_selector(
    *,
    repo_url: str,
    branch_name: str | None = None,
    commit_sha: str | None = None,
) -> dict[str, Any]:
    if not isinstance(repo_url, str) or not repo_url.strip():
        raise WorkflowCompileError("code selector repo_url must be a non-empty string")
    if branch_name is not None and not isinstance(branch_name, str):
        raise WorkflowCompileError("code selector branch_name must be a string")
    if commit_sha is not None and not isinstance(commit_sha, str):
        raise WorkflowCompileError("code selector commit_sha must be a string")
    normalized_repo_url = repo_url.strip()
    normalized_branch_name = branch_name.strip() if branch_name is not None else None
    normalized_commit_sha = commit_sha.strip() if commit_sha is not None else None
    if branch_name is not None and not normalized_branch_name:
        raise WorkflowCompileError("code selector branch_name must be a non-empty string")
    if commit_sha is not None and not normalized_commit_sha:
        raise WorkflowCompileError("code selector commit_sha must be a non-empty string")
    has_branch = branch_name is not None
    has_commit = commit_sha is not None
    if has_branch == has_commit:
        raise WorkflowCompileError(
            "code selector must specify exactly one non-empty branch_name or commit_sha"
        )
    if has_branch:
        return {
            "repo_url": normalized_repo_url,
            "branch_name": normalized_branch_name,
        }
    return {
        "repo_url": normalized_repo_url,
        "commit_sha": normalized_commit_sha,
    }


def _validated_resource_key(value: str, *, resource_kind: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise WorkflowCompileError(f"{resource_kind}_key must be a non-empty string")
    resource_key = value.strip()
    resource_path, separator, entrypoint = resource_key.partition(":")
    if not separator or not resource_path or not entrypoint:
        raise WorkflowCompileError(
            f"{resource_kind}_key must have the shape '<file_path>:<entrypoint>'"
        )
    return resource_key


def _resource_name(resource_key: str) -> str:
    return resource_key.rsplit(":", 1)[-1]


@dataclass(frozen=True, slots=True)
class WorkflowNode:
    """Reference to a definition node in a Workflow, created by ``workflow.node``."""

    workflow: Workflow
    node_id: str

    def __post_init__(self) -> None:
        if not isinstance(self.workflow, Workflow):
            raise TypeError("workflow must be a Workflow resource")
        if not isinstance(self.node_id, str):
            raise TypeError("node_id must be a string")
        if not self.node_id or self.node_id != self.node_id.strip():
            raise ValueError("node_id must be nonempty without surrounding whitespace")


@dataclass(frozen=True, slots=True)
class Workflow:
    """Explicit reference to one discovered workflow."""

    workflow_key: str
    _: KW_ONLY
    repo_url: str
    branch_name: str | None = None
    commit_sha: str | None = None
    _attachment_source: AttachmentWorkflowSource | None = field(
        default=None,
        repr=False,
    )
    _runs: Any = field(
        default=None,
        repr=False,
        compare=False,
    )

    def __post_init__(self) -> None:
        workflow_key = _validated_resource_key(self.workflow_key, resource_kind="workflow")
        selector = _validated_code_selector(
            repo_url=self.repo_url,
            branch_name=self.branch_name,
            commit_sha=self.commit_sha,
        )
        object.__setattr__(self, "workflow_key", workflow_key)
        object.__setattr__(self, "repo_url", selector["repo_url"])
        object.__setattr__(self, "branch_name", selector.get("branch_name"))
        object.__setattr__(self, "commit_sha", selector.get("commit_sha"))
        if self._attachment_source is not None and not isinstance(
            self._attachment_source,
            AttachmentWorkflowSource,
        ):
            raise TypeError("_attachment_source must be an AttachmentWorkflowSource")

    def node(self, node_id: str) -> WorkflowNode:
        """Reference a definition node, for example to attach it with ``Agent.send``."""

        return WorkflowNode(self, node_id)

    @classmethod
    def _for_attachment(
        cls,
        workflow_key: str,
        *,
        repo_url: str,
        branch_name: str,
        source: AttachmentWorkflowSource,
        _runs: Any = None,
    ) -> Workflow:
        """Use attachment authority for `.run()` and its branch for same-Run calls."""

        return cls(
            workflow_key,
            repo_url=repo_url,
            branch_name=branch_name,
            _attachment_source=source,
            _runs=_runs,
        )

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke this workflow in the active authoring context.

        Static workflow construction returns symbolic named outputs. Execution
        inside a block declares a deferred same-Run child call: await it for
        its named outputs, select an output before awaiting with
        ``call.output("name")``, or request durable
        cancellation with ``await call.cancel()``. Use :meth:`run` instead to
        launch an independent durable Run.
        """

        context = _ACTIVE_CONTEXT.get()
        if context is not None:
            return context.record_resource_call(
                resource_kind="workflow",
                resource_key=self.workflow_key,
                selector=_validated_code_selector(
                    repo_url=self.repo_url,
                    branch_name=self.branch_name,
                    commit_sha=self.commit_sha,
                ),
                args=args,
                kwargs=kwargs,
            )
        return self._runtime_call(args=args, kwargs=kwargs)

    async def run(
        self,
        *,
        profile: RunProfileArgument = DEFAULT_RUN_PROFILE,
        **inputs: Any,
    ) -> Run:
        """Launch this workflow as an independent durable Run.

        ``profile`` follows ``RunProfileArgument``; omitting it
        delegates profile selection to the server.
        """

        from athena.runs import PublishedBranchWorkflowSource, PublishedCommitWorkflowSource

        runs = self._runs if self._runs is not None else _active_run_context().athena.runs
        if self._attachment_source is not None:
            source = self._attachment_source
        elif self.branch_name is not None:
            source = PublishedBranchWorkflowSource(
                repo_url=self.repo_url,
                branch_name=self.branch_name,
            )
        else:
            source = PublishedCommitWorkflowSource(
                repo_url=self.repo_url,
                commit_sha=cast(str, self.commit_sha),
            )
        return await runs._launch_workflow(
            workflow_key=self.workflow_key,
            source=source,
            inputs=inputs,
            profile=profile,
        )

    def _runtime_call(
        self,
        *,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        from athena.runtime import active_block_runtime_context

        context = active_block_runtime_context()
        if context is None:
            raise WorkflowCompileError(
                "Workflow resources require a workflow-build or executing-block context. "
                "Launch the workflow with `.run()` instead."
            )
        return context._register_call(
            source={"kind": "graph_static", "workflow_key": self.workflow_key},
            code_selector=_validated_code_selector(
                repo_url=self.repo_url,
                branch_name=self.branch_name,
                commit_sha=self.commit_sha,
            ),
            args=args,
            kwargs=kwargs,
            label=_resource_name(self.workflow_key),
        )


@dataclass(frozen=True, slots=True)
class Block:
    """Explicit reference to one discovered block."""

    block_key: str
    _: KW_ONLY
    repo_url: str
    branch_name: str | None = None
    commit_sha: str | None = None

    def __post_init__(self) -> None:
        block_key = _validated_resource_key(self.block_key, resource_kind="block")
        selector = _validated_code_selector(
            repo_url=self.repo_url,
            branch_name=self.branch_name,
            commit_sha=self.commit_sha,
        )
        object.__setattr__(self, "block_key", block_key)
        object.__setattr__(self, "repo_url", selector["repo_url"])
        object.__setattr__(self, "branch_name", selector.get("branch_name"))
        object.__setattr__(self, "commit_sha", selector.get("commit_sha"))

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke this block in the active authoring context.

        Static workflow construction returns symbolic named outputs. Execution
        inside a block declares a deferred same-Run child call: await it for
        its named outputs, select an output before awaiting with
        ``call.output("name")``, or request durable
        cancellation with ``await call.cancel()``.
        """

        context = _ACTIVE_CONTEXT.get()
        if context is not None:
            return context.record_resource_call(
                resource_kind="block",
                resource_key=self.block_key,
                selector=_validated_code_selector(
                    repo_url=self.repo_url,
                    branch_name=self.branch_name,
                    commit_sha=self.commit_sha,
                ),
                args=args,
                kwargs=kwargs,
            )
        return self._runtime_call(args=args, kwargs=kwargs)

    def _runtime_call(
        self,
        *,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        from athena.runtime import active_block_runtime_context

        context = active_block_runtime_context()
        if context is None:
            raise WorkflowCompileError(
                "Block resources require a workflow-build or executing-block context. "
                "Launch the block's containing workflow with `.run()` instead."
            )
        return context._register_call(
            source={"kind": "block", "block_key": self.block_key},
            code_selector=_validated_code_selector(
                repo_url=self.repo_url,
                branch_name=self.branch_name,
                commit_sha=self.commit_sha,
            ),
            args=args,
            kwargs=kwargs,
            label=_resource_name(self.block_key),
        )


class WorkflowValueProxy:
    """Proxy value used while compiling a workflow body."""

    def __init__(self, expr: workflow_pb.ValueExpression) -> None:
        self.expr = expr

    def __getattr__(self, name: str) -> WorkflowValueProxy:
        if name.startswith("_"):
            raise AttributeError(name)
        raise WorkflowCompileError(
            "Workflow value field access is not supported. "
            "Pass named workflow values explicitly between nodes."
        )

    def _compare(self, op: str, other: Any) -> WorkflowValueProxy:
        operators = {
            "eq": workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_EQUAL,
            "ne": workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_NOT_EQUAL,
            "lt": workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_LESS_THAN,
            "le": workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_LESS_THAN_OR_EQUAL,
            "gt": workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN,
            "ge": workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN_OR_EQUAL,
        }
        return WorkflowValueProxy(
            workflow_pb.ValueExpression(
                operation=workflow_pb.OperationExpression(
                    operator=operators[op],
                    arguments=[self.expr, value_to_expr(other)],
                )
            )
        )

    def __eq__(self, other: object) -> WorkflowValueProxy:  # type: ignore[override]
        return self._compare("eq", other)

    def __ne__(self, other: object) -> WorkflowValueProxy:  # type: ignore[override]
        return self._compare("ne", other)

    def __lt__(self, other: Any) -> WorkflowValueProxy:
        return self._compare("lt", other)

    def __le__(self, other: Any) -> WorkflowValueProxy:
        return self._compare("le", other)

    def __gt__(self, other: Any) -> WorkflowValueProxy:
        return self._compare("gt", other)

    def __ge__(self, other: Any) -> WorkflowValueProxy:
        return self._compare("ge", other)

    def __bool__(self) -> bool:
        raise WorkflowCompileError(
            "Workflow values cannot be used as Python booleans during static compile. "
            "Use an explicit workflow conditional construct."
        )

    def __iter__(self):
        raise WorkflowCompileError(
            "Workflow values cannot be iterated during static compile. Use map or loop."
        )


class NodeOutputProxy:
    """Symbolic node handle; select named outputs with ``node.output(name)``."""

    __slots__ = ("_node_id", "_output_names", "_node")

    def __init__(
        self,
        *,
        node_id: str,
        output_names: tuple[str, ...] | None = None,
        node: workflow_pb.WorkflowNode | None = None,
    ) -> None:
        self._node_id = node_id
        self._output_names = output_names
        self._node = node

    def with_options(
        self,
        *,
        allow_failure: bool | None = None,
        min_success_ratio: float | None = None,
    ) -> NodeOutputProxy:
        """Configure authored node-level options during workflow compilation.

        On a ``CallNode`` (block or sub-workflow call), ``allow_failure=True``
        resolves a terminal failure's outputs to ``None`` without failing the
        Run or skipping downstream dependents; ``min_success_ratio`` is not
        supported on call nodes.

        On a ``MapNode`` (``map_each``), ``min_success_ratio`` must be in
        ``[0.0, 1.0]``; setting ``allow_failure=True`` without
        ``min_success_ratio`` defaults ``min_success_ratio`` to ``0.0``, while
        ``allow_failure=False`` restores strict fail-fast semantics.
        """
        node = self._node
        if node is None:
            raise WorkflowCompileError("with_options() can only be called on a workflow node")
        if allow_failure is not None and not isinstance(allow_failure, bool):
            raise WorkflowCompileError("allow_failure must be a boolean")
        kind = node.WhichOneof("kind")
        if kind == "call":
            if min_success_ratio is not None:
                raise WorkflowCompileError(
                    "min_success_ratio is only supported on map_each nodes, not call nodes"
                )
            if allow_failure is not None:
                node.call.allow_failure = allow_failure
            return self
        if kind == "map":
            if min_success_ratio is not None:
                if isinstance(min_success_ratio, bool) or not isinstance(
                    min_success_ratio, (int, float)
                ):
                    raise WorkflowCompileError(
                        "min_success_ratio must be a finite number between 0.0 and 1.0"
                    )
                ratio = float(min_success_ratio)
                if not math.isfinite(ratio) or ratio < 0.0 or ratio > 1.0:
                    raise WorkflowCompileError(
                        "min_success_ratio must be a finite number between 0.0 and 1.0"
                    )
                if allow_failure is False and ratio < 1.0:
                    raise WorkflowCompileError(
                        "allow_failure=False conflicts with min_success_ratio < 1.0"
                    )
                node.map.min_success_ratio = ratio
            elif allow_failure is True:
                node.map.min_success_ratio = 0.0
            elif allow_failure is False:
                node.map.ClearField("min_success_ratio")
            return self
        if allow_failure is not None or min_success_ratio is not None:
            raise WorkflowCompileError(
                f"allow_failure/min_success_ratio is only supported on call and map_each nodes, "
                f"not {kind or 'unknown'} nodes"
            )
        return self

    def output(self, name: str) -> WorkflowValueProxy:
        """Select a named output to connect or return during workflow construction."""
        output_names = self._output_names
        node_id = self._node_id
        if output_names is not None and name not in output_names:
            if not output_names:
                raise WorkflowCompileError(f"Node '{node_id}' does not declare any outputs")
            raise WorkflowCompileError(
                f"Node '{node_id}' does not declare output '{name}'. "
                f"Declared outputs: {list(output_names)}"
            )
        try:
            validate_output_name(name, source=f"Node '{node_id}' output")
        except TypeError as exc:
            raise WorkflowCompileError(str(exc)) from exc
        return WorkflowValueProxy(
            workflow_pb.ValueExpression(
                output=workflow_pb.OutputReference(
                    node_id=node_id,
                    output_name=name,
                )
            )
        )

    def __bool__(self) -> bool:
        raise WorkflowCompileError(
            "Workflow node outputs cannot be used as Python booleans during static compile."
        )

    def __iter__(self):
        raise WorkflowCompileError(
            "Workflow node outputs cannot be iterated during static compile. Use map or loop."
        )


def value_to_expr(value: Any) -> workflow_pb.ValueExpression:
    if isinstance(value, WorkflowValueProxy):
        return value.expr
    if isinstance(value, NodeOutputProxy):
        raise WorkflowCompileError(
            'Workflow node outputs require explicit selection, for example node.output("result").'
        )
    try:
        literal = encode_value(value, path="workflow literal")
    except (TypeError, ValueError) as exc:
        raise WorkflowCompileError(str(exc)) from exc
    return workflow_pb.ValueExpression(literal=literal)


def workflow_key_for(file_path: str, entrypoint: str) -> str:
    normalized = file_path.replace("\\", "/").strip("/")
    return f"{normalized}:{entrypoint}" if normalized else entrypoint


def _workflow_boundary_type(annotation: Any) -> workflow_pb.WorkflowValueType:
    if annotation is inspect.Signature.empty:
        return workflow_pb.WORKFLOW_VALUE_TYPE_ANY
    if isinstance(annotation, str):
        return workflow_value_type_for_source_type(annotation)
    if annotation is Any:
        return workflow_pb.WORKFLOW_VALUE_TYPE_ANY
    if annotation is ArtifactRef:
        return workflow_pb.WORKFLOW_VALUE_TYPE_ARTIFACT_REF
    if annotation is BlobRef:
        return workflow_pb.WORKFLOW_VALUE_TYPE_BLOB_REF
    origin = get_origin(annotation)
    if origin is Annotated:
        return _workflow_boundary_type(get_args(annotation)[0])
    if origin is None:
        if annotation in {str, int, float, bool, dict, list, tuple}:
            return workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE
        return workflow_pb.WORKFLOW_VALUE_TYPE_ANY
    origin_name = getattr(origin, "__name__", str(origin))
    if origin_name in {"Literal", "list", "dict", "tuple", "set", "frozenset"}:
        return workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE
    if origin in {Union, types.UnionType} or origin_name in {"Union", "Optional"}:
        args = [arg for arg in get_args(annotation) if arg is not type(None)]  # noqa: E721
        if not args:
            return workflow_pb.WORKFLOW_VALUE_TYPE_ANY
        arg_types = {_workflow_boundary_type(arg) for arg in args}
        if len(arg_types) == 1:
            return next(iter(arg_types))
        if workflow_pb.WORKFLOW_VALUE_TYPE_ANY in arg_types:
            return workflow_pb.WORKFLOW_VALUE_TYPE_ANY
        if arg_types == {workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE}:
            return workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE
    return workflow_pb.WORKFLOW_VALUE_TYPE_ANY


def _resolved_workflow_annotations(func: Callable[..., Any]) -> dict[str, Any]:
    authored_func = getattr(func, "__athena_workflow_target__", func)
    try:
        return get_type_hints(authored_func, include_extras=True)
    except (NameError, TypeError) as error:
        raise WorkflowCompileError(
            f"Workflow function '{authored_func.__name__}' has an annotation that cannot be "
            f"resolved: {error}"
        ) from error


def _wire_workflow_input(
    *,
    name: str,
    annotation: Any,
) -> workflow_pb.WorkflowInput:
    value_type = _workflow_boundary_type(annotation)
    wire_input = workflow_pb.WorkflowInput(name=name, value_type=value_type)
    if value_type == workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE:
        try:
            wire_input.validation_schema.CopyFrom(
                workflow_input_validation_schema(annotation, input_name=name)
            )
        except ValueError as error:
            raise WorkflowCompileError(str(error)) from error
    return wire_input


def _workflow_inputs(func: Callable[..., Any]) -> list[workflow_pb.WorkflowInput]:
    signature = inspect.signature(func)
    resolved_annotations = _resolved_workflow_annotations(func)
    inputs: list[workflow_pb.WorkflowInput] = []
    for parameter in signature.parameters.values():
        if parameter.kind in {parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD}:
            raise WorkflowCompileError("Workflow functions cannot use *args or **kwargs")
        if parameter.name in {"ctx", "context"}:
            raise WorkflowCompileError("Workflow functions must declare user inputs, not ctx")
        required = parameter.default is inspect.Signature.empty
        default = None if required else parameter.default
        wire_input = _wire_workflow_input(
            name=parameter.name,
            annotation=resolved_annotations.get(parameter.name, parameter.annotation),
        )
        if not required:
            wire_input.required = False
            wire_input.default_value.CopyFrom(
                encode_value(default, path=f"workflow input {parameter.name} default")
            )
        inputs.append(wire_input)
    return inputs


def _validate_reserved_run_arguments(func: Callable[..., Any]) -> None:
    names = set(inspect.signature(func).parameters)
    reserved = sorted(names & _RESERVED_RUN_ARGUMENTS)
    if reserved:
        raise TypeError(
            f"Workflow inputs cannot use independent-launch argument name(s): {reserved}"
        )


def _workflow_outputs(output_names: list[str]) -> list[str]:
    return [validate_output_name(name, source="workflow output") for name in output_names]


def _bind_declared_inputs(
    names: list[str],
    *,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    callable_name: str,
) -> dict[str, Any]:
    bound: dict[str, Any] = {}
    if len(args) > len(names):
        raise WorkflowCompileError(f"Too many positional arguments for '{callable_name}'")
    for index, value in enumerate(args):
        name = names[index]
        if name in kwargs:
            raise WorkflowCompileError(
                f"Callable '{callable_name}' received both positional and keyword values for '{name}'"
            )
        bound[name] = value
    for name in names[len(args) :]:
        if name not in kwargs:
            raise WorkflowCompileError(
                f"Callable '{callable_name}' is missing required argument '{name}'"
            )
        bound[name] = kwargs[name]
    unexpected = set(kwargs) - set(names)
    if unexpected:
        raise WorkflowCompileError(
            f"Callable '{callable_name}' received unexpected argument(s): {sorted(unexpected)}"
        )
    return bound


def _ordered_output_names(outputs: dict[str, Any]) -> list[str]:
    return list(outputs)


class WorkflowBuildContext:
    def __init__(
        self,
        *,
        workspace_path: Path,
        file_path: Path,
    ) -> None:
        self.workspace_path = workspace_path
        self.file_path = file_path
        self.nodes: list[workflow_pb.WorkflowNode] = []
        self._node_counts: dict[str, int] = {}

    def relative_path(self, raw_path: str | Path | None) -> str:
        if raw_path is None:
            raise WorkflowCompileError(
                "Selector-free decorated calls require a concrete source file inside the "
                "scanned workspace. Use an explicit Block(...) or Workflow(...) reference "
                "for code with unknown provenance."
            )
        workspace_path = self.workspace_path.resolve()
        path = Path(raw_path)
        resolved_path = path.resolve() if path.is_absolute() else (workspace_path / path).resolve()
        try:
            relative_path = resolved_path.relative_to(workspace_path)
        except ValueError as exc:
            raise WorkflowCompileError(
                "Selector-free decorated calls must resolve inside the scanned workspace. "
                "Use an explicit Block(...) or Workflow(...) reference for external code."
            ) from exc
        if not resolved_path.is_file():
            raise WorkflowCompileError(
                "Selector-free decorated calls require an existing source file inside the "
                "scanned workspace. Use an explicit Block(...) or Workflow(...) reference "
                "for external code."
            )
        return str(relative_path).replace("\\", "/")

    def unique_node_id(self, base: str) -> str:
        clean = "".join(ch if ch.isalnum() or ch in {"_", "-"} else "_" for ch in base).strip("_")
        clean = clean or "node"
        count = self._node_counts.get(clean, 0) + 1
        self._node_counts[clean] = count
        return clean if count == 1 else f"{clean}_{count}"

    def record_block_call(
        self,
        func: Callable[..., Any],
        *,
        spec: discovery_pb.DiscoveredBlock,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> NodeOutputProxy:
        self._reject_positional_node_args(args, callable_name=func.__name__)
        node_id = self.unique_node_id(func.__name__)
        source_file = getattr(func, "__athena_source_file__", None) or inspect.getsourcefile(
            block_target(func)
        )
        block_key = workflow_key_for(
            self.relative_path(source_file),
            func.__name__,
        )
        call = workflow_pb.CallNode(
            source=workflow_pb.CallSource(block_key=block_key),
        )
        node = workflow_pb.WorkflowNode(
            id=node_id,
            label=spec.name,
            call=call,
            inputs=_named_expressions(kwargs),
        )
        self.nodes.append(node)
        return NodeOutputProxy(node_id=node_id, node=node)

    def record_workflow_call(
        self,
        func: Callable[..., Any],
        *,
        definition: WorkflowDefinition,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> NodeOutputProxy:
        self._reject_positional_node_args(args, callable_name=func.__name__)
        node_id = self.unique_node_id(func.__name__)
        source_file = getattr(func, "__athena_source_file__", None) or inspect.getsourcefile(func)
        workflow_key = workflow_key_for(
            self.relative_path(source_file),
            getattr(func, "__name__", node_id),
        )
        node = workflow_pb.WorkflowNode(
            id=node_id,
            label=definition.name or func.__name__,
            call=workflow_pb.CallNode(
                source=workflow_pb.CallSource(workflow_key=workflow_key),
            ),
            inputs=_named_expressions(kwargs),
        )
        self.nodes.append(node)
        return NodeOutputProxy(node_id=node_id, node=node)

    def record_resource_call(
        self,
        *,
        resource_kind: str,
        resource_key: str,
        selector: dict[str, Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> NodeOutputProxy:
        callable_name = _resource_name(resource_key)
        self._reject_positional_node_args(args, callable_name=callable_name)
        node_id = self.unique_node_id(callable_name)
        source: workflow_pb.CallSource
        if resource_kind == "block":
            source = workflow_pb.CallSource(block_key=resource_key)
        elif resource_kind == "workflow":
            source = workflow_pb.CallSource(workflow_key=resource_key)
        else:
            raise WorkflowCompileError(f"Unsupported workflow resource kind '{resource_kind}'")
        node = workflow_pb.WorkflowNode(
            id=node_id,
            label=callable_name,
            call=workflow_pb.CallNode(
                source=source,
                code_selector=_code_selector_proto(selector),
            ),
            inputs=_named_expressions(kwargs),
        )
        self.nodes.append(node)
        return NodeOutputProxy(node_id=node_id, node=node)

    @staticmethod
    def _reject_positional_node_args(
        args: tuple[Any, ...],
        *,
        callable_name: str,
    ) -> None:
        if args:
            raise WorkflowCompileError(
                f"Workflow node call '{callable_name}' accepts keyword arguments only"
            )

    def record_structural_node(
        self,
        *,
        base_name: str,
        label: str,
        kind: workflow_pb.BranchNode | workflow_pb.MapNode | workflow_pb.LoopNode,
        output_names: tuple[str, ...] = (),
    ) -> NodeOutputProxy:
        node_id = self.unique_node_id(base_name)
        node = workflow_pb.WorkflowNode(id=node_id, label=label)
        if isinstance(kind, workflow_pb.BranchNode):
            node.branch.CopyFrom(kind)
        elif isinstance(kind, workflow_pb.MapNode):
            node.map.CopyFrom(kind)
        elif isinstance(kind, workflow_pb.LoopNode):
            node.loop.CopyFrom(kind)
        else:
            raise WorkflowCompileError(f"Unsupported structural node {type(kind).__name__}")
        self.nodes.append(node)
        return NodeOutputProxy(
            node_id=node_id,
            output_names=output_names,
            node=node,
        )


def _named_expressions(values: dict[str, Any]) -> list[workflow_pb.NamedValueExpression]:
    """Preserve authored mapping order in the canonical repeated-field form."""

    return [
        workflow_pb.NamedValueExpression(name=name, value=value_to_expr(value))
        for name, value in values.items()
    ]


def _code_selector_proto(selector: dict[str, Any]) -> workflow_pb.CodeSelector:
    wire = workflow_pb.CodeSelector(repo_url=selector["repo_url"])
    if "branch_name" in selector:
        wire.branch_name = selector["branch_name"]
    else:
        wire.commit_sha = selector["commit_sha"]
    return wire


def maybe_record_block_call(
    func: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any | None:
    context = _ACTIVE_CONTEXT.get()
    spec = get_block_spec(func)
    if spec is None:
        return None
    if context is not None:
        return context.record_block_call(func, spec=spec, args=args, kwargs=kwargs)
    from athena.runtime import active_block_runtime_context

    runtime_context = active_block_runtime_context()
    if runtime_context is None:
        return None
    return _record_runtime_block_call(
        runtime_context,
        func,
        spec=spec,
        args=args,
        kwargs=kwargs,
    )


def _record_runtime_block_call(
    runtime_context: Any,
    func: Callable[..., Any],
    *,
    spec: discovery_pb.DiscoveredBlock,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    if args:
        raise WorkflowCompileError(
            f"Runtime block call '{func.__name__}' accepts keyword arguments only"
        )
    bound_inputs = _bind_declared_inputs(
        list(block_input_names(spec)),
        args=(),
        kwargs=kwargs,
        callable_name=func.__name__,
    )
    source_file = getattr(func, "__athena_source_file__", None) or inspect.getsourcefile(func)
    block_key = workflow_key_for(
        runtime_context.relative_source_path(source_file),
        func.__name__,
    )
    return runtime_context._register_call(
        source={"kind": "block", "block_key": block_key},
        code_selector=None,
        args=(),
        kwargs=bound_inputs,
        label=str(getattr(spec, "name", "") or func.__name__),
        output_names=block_output_names(spec),
    )


def maybe_record_workflow_call(
    func: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any | None:
    context = _ACTIVE_CONTEXT.get()
    definition = get_workflow_spec(func)
    if definition is None:
        return None
    if context is not None:
        return context.record_workflow_call(func, definition=definition, args=args, kwargs=kwargs)
    from athena.runtime import active_block_runtime_context

    runtime_context = active_block_runtime_context()
    if runtime_context is None:
        return None
    return _record_runtime_workflow_call(
        runtime_context,
        func,
        definition=definition,
        args=args,
        kwargs=kwargs,
    )


def _record_runtime_workflow_call(
    runtime_context: Any,
    func: Callable[..., Any],
    *,
    definition: WorkflowDefinition,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    if args:
        raise WorkflowCompileError(
            f"Runtime workflow call '{func.__name__}' accepts keyword arguments only"
        )
    source_file = getattr(func, "__athena_source_file__", None) or inspect.getsourcefile(func)
    workflow_key = workflow_key_for(
        runtime_context.relative_source_path(source_file),
        func.__name__,
    )
    return runtime_context._register_call(
        source={"kind": "graph_static", "workflow_key": workflow_key},
        code_selector=None,
        args=(),
        kwargs=kwargs,
        label=definition.name or func.__name__,
    )


def _active_run_context() -> Any:
    from athena.runs import RunContextUnavailable
    from athena.runtime import active_block_runtime_context
    from athena.session_resources import AthenaClientUnavailable

    context = active_block_runtime_context()
    if context is None:
        raise RunContextUnavailable(
            "Workflow.run() requires an executing block runtime with an injected Run transport"
        )
    try:
        _ = context.athena
    except AthenaClientUnavailable as exc:
        raise RunContextUnavailable(
            "Workflow.run() requires an executing block runtime with an injected Run transport"
        ) from exc
    return context


@overload
def workflow(
    _func: Callable[P, Any],
    *,
    name: str | None = None,
    description: str | None = None,
) -> WorkflowCallable[P]: ...


@overload
def workflow(
    _func: None = None,
    *,
    name: str | None = None,
    description: str | None = None,
) -> Callable[[Callable[P, Any]], WorkflowCallable[P]]: ...


def workflow(
    _func: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    description: str | None = None,
) -> Any:
    """Declare a code-defined workflow and return its typed authoring surface."""

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        if get_block_spec(func) is not None:
            raise TypeError("@workflow cannot be combined with @block")
        workflow_definition = WorkflowDefinition(
            name=name,
            description=description or func.__doc__,
        )
        _validate_reserved_run_arguments(func)
        cast(Any, func).__athena_workflow__ = workflow_definition

        def wrapper(*args: Any, **kwargs: Any) -> Any:
            recorded = maybe_record_workflow_call(wrapper, args, kwargs)
            if recorded is not None:
                return recorded
            raise WorkflowCompileError(
                f"Workflow resource '{func.__name__}' requires a workflow-build or "
                "executing-block context. Launch it with `.run()` instead of invoking "
                "the decorated Python wrapper directly."
            )

        async def run(
            *,
            profile: RunProfileArgument = DEFAULT_RUN_PROFILE,
            **inputs: Any,
        ) -> Run:
            runtime_context = _active_run_context()
            source_file = getattr(wrapper, "__athena_source_file__", None)
            workflow_key = workflow_key_for(
                runtime_context.relative_source_path(source_file),
                func.__name__,
            )
            return await runtime_context.athena.runs._launch_workflow(
                workflow_key=workflow_key,
                source=None,
                inputs=inputs,
                profile=profile,
            )

        wrapper.__name__ = func.__name__  # type: ignore[attr-defined]
        wrapper.__doc__ = func.__doc__  # type: ignore[attr-defined]
        wrapper.__signature__ = inspect.signature(func)  # type: ignore[attr-defined]
        wrapper.__athena_workflow__ = func.__athena_workflow__  # type: ignore[attr-defined]
        wrapper.__athena_workflow_target__ = func  # type: ignore[attr-defined]
        wrapper.__athena_source_file__ = inspect.getsourcefile(func)  # type: ignore[attr-defined]
        wrapper.run = run  # type: ignore[attr-defined]
        return wrapper  # type: ignore[return-value]

    if _func is not None:
        return decorator(_func)
    return decorator


def get_workflow_spec(func: Callable[..., Any]) -> WorkflowDefinition | None:
    """Return SDK workflow metadata from a decorated function."""

    return getattr(func, "__athena_workflow__", None)


def compile_workflow(
    func: Callable[..., Any],
    *,
    workspace_path: Path,
    file_path: Path,
    entrypoint: str,
) -> discovery_pb.DiscoveredWorkflow:
    """Compile one decorated workflow function into discovery contract shape."""

    definition = get_workflow_spec(func)
    if definition is None:
        raise WorkflowCompileError(f"Function '{entrypoint}' is not an Athena workflow")
    authored_func = getattr(func, "__athena_workflow_target__", func)

    rel_file = str(file_path).replace("\\", "/")
    workflow_key = workflow_key_for(rel_file, entrypoint)
    inputs = _workflow_inputs(func)
    if inspect.iscoroutinefunction(func):
        raise WorkflowCompileError("Static workflow functions must be synchronous")
    context = WorkflowBuildContext(
        workspace_path=workspace_path,
        file_path=file_path,
    )
    token = _ACTIVE_CONTEXT.set(context)
    try:
        args = [
            WorkflowValueProxy(
                workflow_pb.ValueExpression(input=workflow_pb.InputReference(name=item.name))
            )
            for item in inputs
        ]
        result = authored_func(*args)
    finally:
        _ACTIVE_CONTEXT.reset(token)
    if inspect.isawaitable(result):
        raise WorkflowCompileError("Static workflow functions must not return an awaitable")
    outputs = _result_to_outputs(result)
    interface = workflow_pb.WorkflowInterface(
        inputs=inputs,
        outputs=_workflow_outputs(list(outputs)),
    )
    spec = workflow_pb.WorkflowSpec(
        interface=interface,
        ir=workflow_pb.WorkflowIr(nodes=context.nodes, outputs=list(outputs.values())),
    )
    discovered = discovery_pb.DiscoveredWorkflow(
        name=definition.name or entrypoint,
        workflow_key=workflow_key,
        spec=spec,
        language="python",
    )
    if definition.description is not None:
        discovered.description = definition.description
    return discovered


def _result_to_outputs(result: Any) -> dict[str, workflow_pb.NamedValueExpression]:
    if not isinstance(result, dict):
        raise WorkflowCompileError(
            "Workflow bodies must return a dict mapping output names to explicitly selected values."
        )
    outputs: dict[str, workflow_pb.NamedValueExpression] = {}
    for name, value in result.items():
        validated_name = validate_output_name(name, source="workflow output")
        outputs[validated_name] = workflow_pb.NamedValueExpression(
            name=validated_name,
            value=value_to_expr(value),
        )
    return outputs


def _active_context() -> WorkflowBuildContext:
    context = _ACTIVE_CONTEXT.get()
    if context is None:
        raise WorkflowCompileError(
            "Workflow structural helpers can only be used while compiling @workflow bodies"
        )
    return context


def _compile_nested_body(
    context: WorkflowBuildContext,
    *,
    func: Callable[..., Any],
    inputs: dict[str, WorkflowValueProxy],
) -> tuple[workflow_pb.WorkflowIr, list[str]]:
    nested = WorkflowBuildContext(
        workspace_path=context.workspace_path,
        file_path=context.file_path,
    )
    token = _ACTIVE_CONTEXT.set(nested)
    try:
        result = func(**inputs)
    finally:
        _ACTIVE_CONTEXT.reset(token)
    if inspect.isawaitable(result):
        raise WorkflowCompileError("Workflow structural helpers must not return an awaitable")
    outputs = _result_to_outputs(result)
    return (
        workflow_pb.WorkflowIr(nodes=nested.nodes, outputs=list(outputs.values())),
        _ordered_output_names(outputs),
    )


def map_each(
    *,
    collection: Any,
    body: Callable[..., Any],
    max_items: int | None = None,
    name: str | None = None,
) -> Any:
    """Expand ``body`` once for each collection item.

    ``max_items`` optionally bounds the collection cardinality. Omit it for
    no item limit. Dispatch concurrency is controlled separately by the team's
    per-run policy. The returned symbolic object exposes the nested body's
    named outputs during workflow construction.
    """
    context = _active_context()
    max_items = _optional_limit(max_items, field_name="map max_items")
    signature = inspect.signature(body)
    parameters = list(signature.parameters.values())
    if len(parameters) != 1:
        raise WorkflowCompileError("map_each body must declare exactly one item parameter")
    item_parameter = parameters[0]
    if item_parameter.kind in {item_parameter.VAR_POSITIONAL, item_parameter.VAR_KEYWORD}:
        raise WorkflowCompileError("map_each body cannot use *args or **kwargs")
    item_name = item_parameter.name
    body_ir, output_names = _compile_nested_body(
        context,
        func=body,
        inputs={
            item_name: WorkflowValueProxy(
                workflow_pb.ValueExpression(input=workflow_pb.InputReference(name=item_name))
            )
        },
    )
    return context.record_structural_node(
        base_name=name or "map",
        label=name or "Map",
        kind=workflow_pb.MapNode(
            item_argument=item_name,
            collection=value_to_expr(collection),
            body_ir=body_ir,
            limits=workflow_pb.MapLimits(max_items=max_items) if max_items is not None else None,
        ),
        output_names=tuple(output_names),
    )


def choose(
    *,
    condition: Any,
    then: Callable[[], Any],
    else_: Callable[[], Any],
    name: str | None = None,
) -> Any:
    """Compile one conditional branch into workflow IR.

    ``then`` and ``else_`` are invoked in builder mode to produce branch IR,
    and both must return the same named outputs. The returned symbolic object
    exposes those names during workflow construction.
    """

    context = _active_context()
    then_ir, then_outputs = _compile_nested_body(context, func=then, inputs={})
    else_ir, else_outputs = _compile_nested_body(context, func=else_, inputs={})
    if set(then_outputs) != set(else_outputs):
        raise WorkflowCompileError("Conditional branches must return the same output names")
    return context.record_structural_node(
        base_name=name or "branch",
        label=name or "Branch",
        kind=workflow_pb.BranchNode(
            condition=value_to_expr(condition),
            then_ir=then_ir,
            else_ir=else_ir,
        ),
        output_names=tuple(then_outputs),
    )


def loop_until(
    *,
    state: dict[str, Any],
    body: Callable[..., Any],
    continue_if: Callable[..., Any],
    max_iterations: int | None = None,
    name: str | None = None,
) -> Any:
    """Expand a stateful loop with an optional iteration bound.

    Omit ``max_iterations`` to continue as long as ``continue_if`` holds.
    An explicit bound fails a loop that asks to continue beyond that many
    iterations. The returned symbolic object exposes the loop state names
    during workflow construction.
    """
    context = _active_context()
    max_iterations = _optional_limit(
        max_iterations,
        field_name="loop max_iterations",
    )
    state_names = [validate_output_name(key, source="loop state name") for key in state]
    if not state_names:
        raise WorkflowCompileError("loop_until requires at least one state binding")
    state_inputs = {
        state_name: WorkflowValueProxy(
            workflow_pb.ValueExpression(input=workflow_pb.InputReference(name=state_name))
        )
        for state_name in state_names
    }
    body_ir, _output_names = _compile_nested_body(context, func=body, inputs=state_inputs)
    next_state = {item.name: item for item in body_ir.outputs}
    unexpected = sorted(set(next_state) - set(state_names))
    if unexpected:
        raise WorkflowCompileError(
            f"loop_until body returned unknown state binding(s): {unexpected}"
        )
    for state_name in state_names:
        next_state.setdefault(
            state_name,
            workflow_pb.NamedValueExpression(
                name=state_name,
                value=workflow_pb.ValueExpression(
                    input=workflow_pb.InputReference(name=state_name)
                ),
            ),
        )
    continue_expr = value_to_expr(continue_if(**state_inputs))
    return context.record_structural_node(
        base_name=name or "loop",
        label=name or "Loop",
        kind=workflow_pb.LoopNode(
            initial_state=workflow_pb.LoopBindings(
                bindings=[
                    workflow_pb.NamedValueExpression(
                        name=state_name,
                        value=value_to_expr(value),
                    )
                    for state_name, value in state.items()
                ]
            ),
            body_ir=body_ir,
            next_state=workflow_pb.LoopBindings(
                bindings=[next_state[state_name] for state_name in state_names]
            ),
            continue_condition=continue_expr,
            limits=(
                workflow_pb.LoopLimits(max_iterations=max_iterations)
                if max_iterations is not None
                else None
            ),
        ),
        output_names=tuple(state_names),
    )


def _optional_limit(value: int | None, *, field_name: str) -> int | None:
    if value is None:
        return None
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 1 <= value <= 0xFFFF_FFFF_FFFF_FFFF
    ):
        raise WorkflowCompileError(f"{field_name} must be a positive 64-bit integer or None")
    return value
