"""Python arguments for canonical target and execution-policy messages."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from enum import StrEnum
from typing import Any, TypeVar
from uuid import UUID

from google.protobuf.message import Message

from athena._proto.execution.v1 import attempt_pb2 as execution_pb
from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena._value_codec import encode_value


class _Omitted:
    def __repr__(self) -> str:
        return "OMITTED"


OMITTED = _Omitted()
_MessageT = TypeVar("_MessageT", bound=Message)
_EnumT = TypeVar("_EnumT", bound=int)


class ExecutionBackendKind(StrEnum):
    PROCESS = "process"
    DOCKER = "docker"
    KUBERNETES = "kubernetes"


class ComputePoolScopeKind(StrEnum):
    PERSONAL = "personal"
    LAB = "lab"


def message_argument(
    value: Any, message_type: type[_MessageT], constructor: Callable[..., _MessageT]
) -> _MessageT:
    if isinstance(value, message_type):
        return value
    if isinstance(value, Mapping):
        return constructor(**value)
    raise TypeError(f"expected {message_type.__name__} or keyword mapping")


def integer_argument(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an integer")
    return value


def enum_argument(values: Mapping[str, _EnumT], value: Any, field: str) -> _EnumT:
    if not isinstance(value, str) or value not in values:
        raise ValueError(f"unsupported {field} {value!r}")
    return values[value]


def BlockRef(*, repo_url: str, block_key: str) -> workflow_pb.BlockRef:
    """Identify one block by repository URL and repository-relative block key."""
    return workflow_pb.BlockRef(repo_url=repo_url, block_key=block_key)


def NodeTarget(
    *,
    node: str | _Omitted = OMITTED,
    block: workflow_pb.BlockRef | Mapping[str, Any] | _Omitted = OMITTED,
) -> workflow_pb.NodeTarget:
    """Select one full-ID node pattern or canonical block reference."""
    if isinstance(node, _Omitted) == isinstance(block, _Omitted):
        raise ValueError("supply exactly one node pattern or block reference")
    if not isinstance(node, _Omitted):
        if not isinstance(node, str):
            raise TypeError("node must be a string")
        return workflow_pb.NodeTarget(node=node)
    return workflow_pb.NodeTarget(block=message_argument(block, workflow_pb.BlockRef, BlockRef))


def set_target(message: Any, *, node: Any = OMITTED, block: Any = OMITTED) -> None:
    target = NodeTarget(node=node, block=block)
    if target.WhichOneof("target") == "node":
        message.node = target.node
    else:
        message.block.CopyFrom(target.block)


def ComputePoolRef(*, scope: str, name: str) -> execution_pb.ComputePoolRef:
    """Select a named personal or lab compute pool."""
    scopes = {
        "personal": execution_pb.COMPUTE_POOL_SCOPE_PERSONAL,
        "lab": execution_pb.COMPUTE_POOL_SCOPE_LAB,
    }
    return execution_pb.ComputePoolRef(scope=enum_argument(scopes, scope, "pool scope"), name=name)


def RunResolutionPolicy(
    *,
    mode: str | _Omitted = OMITTED,
    from_run: UUID | str | None | _Omitted = OMITTED,
    artifacts: Mapping[str, UUID | str] | _Omitted = OMITTED,
) -> execution_pb.ResolutionPolicy:
    """Author sparse output resolution. Omission inherits; ``from_run=None`` clears."""
    result = execution_pb.ResolutionPolicy()
    if not isinstance(mode, _Omitted):
        modes = {
            "cache": execution_pb.RESOLUTION_MODE_CACHE,
            "execute": execution_pb.RESOLUTION_MODE_EXECUTE,
            "seed": execution_pb.RESOLUTION_MODE_SEED,
        }
        result.mode = enum_argument(modes, mode, "resolution mode")
    if not isinstance(from_run, _Omitted):
        if from_run is None:
            result.clear_source_run.SetInParent()
        else:
            result.source_run_id = str(from_run)
    if not isinstance(artifacts, _Omitted):
        result.artifacts.CopyFrom(
            execution_pb.ArtifactSeeds(
                entries=[
                    execution_pb.NamedArtifactSeed(output_name=name, artifact_id=str(value))
                    for name, value in sorted(artifacts.items())
                ]
            )
        )
    return result


def CodeTransportPolicy(*, mode: str | _Omitted = OMITTED) -> execution_pb.CodeTransportPolicy:
    """Author immutable code-bundle transport; omission inherits."""
    result = execution_pb.CodeTransportPolicy()
    if not isinstance(mode, _Omitted):
        if mode != "code_bundle":
            raise ValueError(f"unsupported code transport {mode!r}")
        result.mode = execution_pb.CODE_TRANSPORT_MODE_CODE_BUNDLE
    return result


def PlacementPolicy(
    *,
    priority: int | _Omitted = OMITTED,
    queue_timeout_s: int | _Omitted = OMITTED,
    backends: Sequence[str] | None | _Omitted = OMITTED,
    system_retry_limit: int | _Omitted = OMITTED,
    block_retry_limit: int | _Omitted = OMITTED,
    max_execution_s: int | None | _Omitted = OMITTED,
    runner_reconnect_grace_s: int | _Omitted = OMITTED,
    unschedulable_timeout_s: int | None | _Omitted = OMITTED,
) -> execution_pb.PlacementPolicy:
    """Author placement without applying server defaults.

    Omission inherits. Explicit ``None`` clears backend selection, maximum
    execution time, or the unschedulable timeout. Zero remains a supplied value;
    Rust validates each field's range after admission.
    """
    result = execution_pb.PlacementPolicy()
    for field, value in (
        ("priority", priority),
        ("queue_timeout_seconds", queue_timeout_s),
        ("system_retry_limit", system_retry_limit),
        ("block_retry_limit", block_retry_limit),
        ("runner_reconnect_grace_seconds", runner_reconnect_grace_s),
    ):
        if not isinstance(value, _Omitted):
            setattr(result, field, integer_argument(value, field))
    for field, clear, value in (
        ("max_execution_seconds", "clear_max_execution", max_execution_s),
        ("unschedulable_timeout_seconds", "clear_unschedulable_timeout", unschedulable_timeout_s),
    ):
        if not isinstance(value, _Omitted):
            if value is None:
                getattr(result, clear).SetInParent()
            else:
                setattr(result, field, integer_argument(value, field))
    if not isinstance(backends, _Omitted):
        if backends is None:
            result.clear_backends.SetInParent()
        else:
            if isinstance(backends, (str, bytes)):
                raise TypeError("backends must be a sequence of backend names")
            kinds = {
                "process": execution_pb.EXECUTION_BACKEND_PROCESS,
                "docker": execution_pb.EXECUTION_BACKEND_DOCKER,
                "kubernetes": execution_pb.EXECUTION_BACKEND_KUBERNETES,
            }
            result.backends.CopyFrom(
                execution_pb.BackendPreference(
                    backends=[enum_argument(kinds, item, "backend") for item in backends]
                )
            )
    return result


def NodeLaunchPolicyInput(
    *,
    pool_ref: execution_pb.ComputePoolRef | Mapping[str, Any] | None = None,
    resolution_policy: execution_pb.ResolutionPolicy | Mapping[str, Any] | None = None,
    code_transport: execution_pb.CodeTransportPolicy | Mapping[str, Any] | None = None,
    placement: execution_pb.PlacementPolicy | Mapping[str, Any] | None = None,
) -> execution_pb.NodeLaunchPolicy:
    """Compose sparse policy components; omitted or null components inherit."""
    return execution_pb.NodeLaunchPolicy(
        pool=message_argument(pool_ref, execution_pb.ComputePoolRef, ComputePoolRef)
        if pool_ref is not None
        else None,
        resolution=message_argument(
            resolution_policy, execution_pb.ResolutionPolicy, RunResolutionPolicy
        )
        if resolution_policy is not None
        else None,
        code_transport=message_argument(
            code_transport, execution_pb.CodeTransportPolicy, CodeTransportPolicy
        )
        if code_transport is not None
        else None,
        placement=message_argument(placement, execution_pb.PlacementPolicy, PlacementPolicy)
        if placement is not None
        else None,
    )


def ExecutionOverride(
    *, node: Any = OMITTED, block: Any = OMITTED, **policy: Any
) -> execution_pb.ExecutionOverride:
    """Apply sparse execution settings to one node pattern or block reference."""
    result = execution_pb.ExecutionOverride()
    set_target(result, node=node, block=block)
    authored = NodeLaunchPolicyInput(**policy)
    for field in ("pool", "resolution", "code_transport", "placement"):
        if authored.HasField(field):
            getattr(result, field).CopyFrom(getattr(authored, field))
    return result


def ConfigOverride(
    *, values: Mapping[str, Any], node: Any = OMITTED, block: Any = OMITTED
) -> profile_pb.ConfigOverride:
    """Merge user configuration into each matching node or block invocation."""
    result = profile_pb.ConfigOverride(values=encode_value(dict(values), path="config override"))
    set_target(result, node=node, block=block)
    return result


def workflow_launch_policy(
    *,
    defaults: execution_pb.NodeLaunchPolicy | Mapping[str, Any] | None = None,
    overrides: Sequence[execution_pb.ExecutionOverride | Mapping[str, Any]] = (),
) -> execution_pb.WorkflowLaunchPolicy:
    return execution_pb.WorkflowLaunchPolicy(
        defaults=message_argument(defaults, execution_pb.NodeLaunchPolicy, NodeLaunchPolicyInput)
        if defaults is not None
        else None,
        overrides=[
            message_argument(item, execution_pb.ExecutionOverride, ExecutionOverride)
            for item in overrides
        ],
    )
