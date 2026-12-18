"""Decorators and helpers for Athena blocks."""

from __future__ import annotations

import functools
import inspect
import keyword
import re
from collections.abc import Callable
from typing import Any, Concatenate, ParamSpec, Protocol, overload

from athena._proto.discovery.v1 import discovery_pb2 as discovery_pb
from athena.block_types import BlockEnvironment, workflow_value_type_for_source_type

P = ParamSpec("P")


class BlockDefinition(Protocol[P]):
    """Typed author-facing surface exposed by :func:`block`.

    During static workflow construction, calling a block produces symbolic
    named outputs for downstream nodes. During block execution, the same call
    declares a deferred same-Run child call. Await it to receive
    :class:`athena.CallOutputs`. Before awaiting, select a named output for a
    downstream child with ``call.output("name")``. Use
    ``await call.cancel()`` to request durable cancellation of that child;
    cancelling only a local task waiting on the call does not cancel it.
    """

    __name__: str

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Any: ...


_BLOCK_SPEC_ATTR = "__athena_block__"
_BLOCK_TARGET_ATTR = "__athena_block_target__"
_BLOCK_SOURCE_FILE_ATTR = "__athena_source_file__"
_WORKFLOW_SPEC_ATTR = "__athena_workflow__"
_OUTPUT_NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")


def _annotation_type_name(annotation: Any) -> str:
    if annotation is inspect.Signature.empty or annotation is Any:
        return "Any"
    if isinstance(annotation, str):
        value = annotation.strip()
        return value or "Any"
    name = getattr(annotation, "__name__", None)
    if isinstance(name, str) and name:
        return name
    text = str(annotation).replace("typing.", "").strip()
    return text or "Any"


def _declared_block_inputs(func: Callable[..., Any]) -> list[discovery_pb.BlockInput]:
    signature = inspect.signature(func)
    parameters = list(signature.parameters.values())
    if not parameters:
        raise TypeError("@block functions must declare ctx as the first parameter")

    ctx_parameter = parameters[0]
    if ctx_parameter.name not in {"ctx", "context"}:
        raise TypeError("@block functions must declare ctx as the first parameter")
    if ctx_parameter.kind not in {
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    }:
        raise TypeError("@block ctx parameter must accept the runtime context positionally")

    inputs: list[discovery_pb.BlockInput] = []
    for parameter in parameters[1:]:
        if parameter.kind in {
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        }:
            raise TypeError("@block functions cannot declare *args or **kwargs")
        if parameter.kind is inspect.Parameter.POSITIONAL_ONLY:
            raise TypeError(
                "@block input parameters must be keyword-addressable so the harness can hydrate them"
            )
        if parameter.default is not inspect.Signature.empty:
            raise TypeError(
                "@block input parameters cannot declare Python defaults; "
                "use workflow defaults at the authored boundary instead"
            )
        source_type = _annotation_type_name(parameter.annotation)
        inputs.append(
            discovery_pb.BlockInput(
                name=parameter.name,
                source_type=source_type,
                value_type=workflow_value_type_for_source_type(source_type),
                required=True,
            )
        )
    return inputs


def validate_output_name(value: Any, *, source: str) -> str:
    if not isinstance(value, str) or not _OUTPUT_NAME_PATTERN.fullmatch(value):
        raise TypeError(f"{source} must be a non-private Python identifier; got {value!r}")
    if keyword.iskeyword(value):
        raise TypeError(f"{source} must not be a Python keyword; got {value!r}")
    return value


def _declared_block_outputs(outputs: list[str] | None) -> list[str]:
    declared: list[str] = []
    seen: set[str] = set()
    for item in list(outputs or []):
        name = validate_output_name(item, source="@block output")
        if name in seen:
            raise TypeError(f"@block outputs must be unique; duplicate output '{name}'")
        seen.add(name)
        declared.append(name)
    return declared


def block_input_names(spec: discovery_pb.DiscoveredBlock) -> tuple[str, ...]:
    return tuple(item.name for item in spec.inputs)


def block_output_names(spec: discovery_pb.DiscoveredBlock) -> tuple[str, ...]:
    return tuple(spec.outputs)


def normalize_block_result(
    result: Any,
    *,
    spec: discovery_pb.DiscoveredBlock,
    value_adapter: Callable[[Any], Any] | None = None,
) -> dict[str, Any]:
    declared_outputs = block_output_names(spec)
    adapt = value_adapter or (lambda value: value)
    block_name = spec.name

    if not isinstance(result, dict):
        raise ValueError(
            f"Block '{block_name}' must return a dict with exactly its declared outputs "
            f"{list(declared_outputs)}"
        )

    actual_output_names = list(result)
    if set(actual_output_names) != set(declared_outputs):
        raise ValueError(
            f"Block '{block_name}' returned outputs {actual_output_names}, "
            f"expected {list(declared_outputs)}"
        )
    return {name: adapt(result[name]) for name in declared_outputs}


def block_target(func: Callable[..., Any]) -> Callable[..., Any]:
    return getattr(func, _BLOCK_TARGET_ATTR, func)


@overload
def block(
    _func: Callable[Concatenate[Any, P], Any],
    *,
    name: str | None = None,
    description: str | None = None,
    outputs: list[str] | None = None,
    config: discovery_pb.ConfigRef | None = None,
    secrets: list[str] | None = None,
    environment: discovery_pb.BlockEnvironment | None = None,
) -> BlockDefinition[P]: ...


@overload
def block(
    _func: None = None,
    *,
    name: str | None = None,
    description: str | None = None,
    outputs: list[str] | None = None,
    config: discovery_pb.ConfigRef | None = None,
    secrets: list[str] | None = None,
    environment: discovery_pb.BlockEnvironment | None = None,
) -> Callable[[Callable[Concatenate[Any, P], Any]], BlockDefinition[P]]: ...


def block(
    _func: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    description: str | None = None,
    outputs: list[str] | None = None,
    config: discovery_pb.ConfigRef | None = None,
    secrets: list[str] | None = None,
    environment: discovery_pb.BlockEnvironment | None = None,
) -> Any:
    """Decorator to define an Athena block.

    Examples:
        ```python
        @block(
            name="TrainVAE",
            outputs=["checkpoint", "samples"],
            config=ConfigRef(search_path="conf/blocks", config_name="train_vae"),
            secrets=["OPENAI_API_KEY"],
        )
        async def train_vae(ctx, data):
            epochs = ctx.config["epochs"]
            return {"checkpoint": "model.pt", "samples": "..."}
        ```
    """
    if config is not None and not isinstance(config, discovery_pb.ConfigRef):
        raise TypeError(f"@block config must be a ConfigRef or None; got {type(config).__name__}")
    if environment is not None and not isinstance(environment, discovery_pb.BlockEnvironment):
        raise TypeError(
            "@block environment must be a BlockEnvironment or None; "
            f"got {type(environment).__name__}"
        )
    authored_environment = environment if environment is not None else BlockEnvironment()
    declared_outputs = _declared_block_outputs(outputs)

    def decorator(func: Callable[..., Any]) -> BlockDefinition[Any]:
        if getattr(func, _WORKFLOW_SPEC_ATTR, None) is not None:
            raise TypeError("@block cannot be combined with @workflow")

        input_specs = _declared_block_inputs(func)
        spec = discovery_pb.DiscoveredBlock(
            name=name if name is not None else func.__name__,
            description=description if description is not None else func.__doc__,
            inputs=input_specs,
            outputs=declared_outputs,
            config_ref=config,
            secrets=secrets,
            environment=authored_environment,
        )

        func.__athena_block__ = spec  # type: ignore[attr-defined]
        func.__athena_block_target__ = func  # type: ignore[attr-defined]

        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            from athena.workflows import WorkflowCompileError, maybe_record_block_call

            recorded = maybe_record_block_call(wrapper, args, kwargs)
            if recorded is not None:
                return recorded
            raise WorkflowCompileError(
                f"Block resource '{func.__name__}' requires a workflow-build or "
                "executing-block context. Launch a containing workflow with `.run()` "
                "instead of invoking the decorated Python wrapper directly."
            )

        wrapper.__athena_block__ = spec  # type: ignore[attr-defined]
        wrapper.__athena_block_target__ = func  # type: ignore[attr-defined]
        wrapper.__athena_source_file__ = inspect.getsourcefile(func)  # type: ignore[attr-defined]
        return wrapper  # type: ignore[return-value]

    if _func is not None:
        return decorator(_func)
    return decorator


def get_block_spec(func: Callable[..., Any]) -> discovery_pb.DiscoveredBlock | None:
    """Return the attached block spec, or None for an undecorated function."""

    return getattr(func, _BLOCK_SPEC_ATTR, None)
