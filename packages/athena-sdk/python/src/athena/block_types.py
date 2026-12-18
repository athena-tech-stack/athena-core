"""Python authoring constructors for the canonical discovery messages.

Constructors encode author-facing arguments and Python interpreter conventions. Rust
discovery admission owns domain validation.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any, Literal

from athena._proto.discovery.v1 import discovery_pb2 as discovery_pb
from athena._proto.execution.v1 import attempt_pb2 as execution_pb
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena.policy_types import OMITTED, _Omitted


def ConfigRef(
    *, search_path: str, config_name: str, overrides: Sequence[str] = ()
) -> discovery_pb.ConfigRef:
    """Reference a Hydra config whose exact composed mapping becomes ``ctx.config``.

    ``search_path`` is the repository-relative config directory. ``config_name``
    is the primary config name without .yaml.
    Directory components follow Hydra package semantics and may appear in the composed mapping.
    ``overrides`` is the Hydra override dotlist. Block function inputs remain separate.
    """
    if overrides is None or isinstance(overrides, (str, bytes)):
        raise TypeError("overrides must be a sequence of strings")
    return discovery_pb.ConfigRef(
        search_path=search_path, config_name=config_name, overrides=overrides
    )


def ResourceSpec(
    *,
    cpu: str | None = None,
    memory: str | None = None,
    shared_memory: str | None = None,
    ephemeral_storage: str | None = None,
    gpu: int = 0,
    gpu_memory: str | None = None,
    accelerator_class: str | None = None,
) -> discovery_pb.AuthoredResourceSpec:
    """Declare portable resources for one block attempt.

    CPU accepts quantities such as ``500m`` or ``2``. Memory quantities use
    binary units such as ``4Gi``. ``memory`` is total container RAM;
    ``shared_memory`` is an independent /dev/shm ceiling. ``gpu_memory`` is
    per-GPU VRAM. Rust validates quantities and resource combinations.
    """
    if gpu is None:
        raise TypeError("gpu must be an integer")
    if isinstance(gpu, bool):
        raise TypeError("gpu must be an integer, not a boolean")
    return discovery_pb.AuthoredResourceSpec(
        cpu=cpu,
        memory=memory,
        shared_memory=shared_memory,
        ephemeral_storage=ephemeral_storage,
        gpu=gpu,
        gpu_memory=gpu_memory,
        accelerator_class=accelerator_class,
    )


def ImageSpec(
    *,
    kind: Literal["dockerfile"] = "dockerfile",
    dockerfile: str | None = None,
    context: str | None = None,
    target: str | None = None,
    platform: str | None = None,
    build_args: Mapping[str, str] = MappingProxyType({}),
    fingerprint_mode: Literal["context_digest", "commit"] | None = None,
    context_digest: str | None = None,
) -> discovery_pb.DockerfileImageSpec:
    """Declare a Dockerfile-backed image, with paths relative to the repository.

    Rust supplies omitted Dockerfile, context, platform, and fingerprint defaults.
    ``build_args`` contains
    plain Docker build arguments. ``fingerprint_mode``
    selects context-digest or commit identity. The endpoint computes the context
    digest during discovery; a supplied ``context_digest`` is not trusted.
    """
    if kind != "dockerfile":
        raise ValueError(f"unsupported image kind {kind!r}")
    modes = {
        "context_digest": discovery_pb.IMAGE_FINGERPRINT_MODE_CONTEXT_DIGEST,
        "commit": discovery_pb.IMAGE_FINGERPRINT_MODE_COMMIT,
    }
    try:
        wire_mode = modes[fingerprint_mode] if fingerprint_mode is not None else None
    except KeyError as exc:
        raise ValueError(f"unsupported image fingerprint mode {fingerprint_mode!r}") from exc
    return discovery_pb.DockerfileImageSpec(
        dockerfile=dockerfile,
        context=context,
        target=target,
        platform=platform,
        build_arguments=[
            discovery_pb.BuildArgument(name=name, value=value) for name, value in build_args.items()
        ],
        fingerprint_mode=wire_mode,
        context_digest=context_digest,
    )


def BlockEnvironment(
    *,
    image: str | None = None,
    image_spec: discovery_pb.DockerfileImageSpec | Mapping[str, Any] | None = None,
    executable: Sequence[str] = ("python",),
    resources: discovery_pb.AuthoredResourceSpec | Mapping[str, Any] = MappingProxyType({}),
    backends: Sequence[Literal["process", "docker", "kubernetes"]] | _Omitted = OMITTED,
    env: Mapping[str, str] = MappingProxyType({}),
) -> discovery_pb.BlockEnvironment:
    """Declare a block's execution environment.

    Rust selects the process backend when ``backends`` is omitted and rejects
    an explicitly empty selection. The Python
    worker prefix is ``["python"]``. Athena appends ``["-m", "athena.harness"]``. Container execution overrides image
    ENTRYPOINT and CMD. Discovery uses the separate athena.yaml interpreter.
    ``resources`` and ``image_spec`` accept constructors or keyword mappings.
    Each result owns a copy of its nested messages and collections.
    """
    if executable is None or isinstance(executable, (str, bytes)):
        raise TypeError("executable must be a sequence of strings")
    if isinstance(resources, Mapping):
        resources = ResourceSpec(**resources)
    if not isinstance(resources, discovery_pb.AuthoredResourceSpec):
        raise TypeError("resources must be a ResourceSpec or keyword mapping")
    if isinstance(image_spec, Mapping):
        image_spec = ImageSpec(**image_spec)
    backends_by_name = {
        "process": execution_pb.EXECUTION_BACKEND_PROCESS,
        "docker": execution_pb.EXECUTION_BACKEND_DOCKER,
        "kubernetes": execution_pb.EXECUTION_BACKEND_KUBERNETES,
    }
    try:
        wire_backends = (
            None
            if isinstance(backends, _Omitted)
            else discovery_pb.ExecutionBackends(
                values=[backends_by_name[name] for name in backends]
            )
        )
    except KeyError as exc:
        raise ValueError(f"unsupported block execution backend {exc.args[0]!r}") from exc
    return discovery_pb.BlockEnvironment(
        image=image,
        image_spec=image_spec,
        executable=executable,
        resources=resources,
        backends=wire_backends,
        environment_variables=[
            discovery_pb.EnvironmentVariable(name=name, value=value) for name, value in env.items()
        ],
    )


def workflow_value_type_for_source_type(source_type: str) -> workflow_pb.WorkflowValueType:
    """Project a Python annotation spelling into the canonical boundary type."""
    normalized = source_type.replace(" ", "")
    if normalized in {"Any", "typing.Any", "object"}:
        return workflow_pb.WORKFLOW_VALUE_TYPE_ANY
    if normalized in {
        "ArtifactRef",
        "athena.ArtifactRef",
        "athena.types.ArtifactRef",
        "athena.value_types.ArtifactRef",
    }:
        return workflow_pb.WORKFLOW_VALUE_TYPE_ARTIFACT_REF
    if normalized in {
        "BlobRef",
        "athena.BlobRef",
        "athena.types.BlobRef",
        "athena.value_types.BlobRef",
    }:
        return workflow_pb.WORKFLOW_VALUE_TYPE_BLOB_REF
    return workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE
