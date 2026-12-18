from pathlib import Path

import pytest

from athena import BlockEnvironment, ConfigRef, ImageSpec, ResourceSpec, block
from athena._proto.discovery.v1 import discovery_pb2 as discovery_pb
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb
from athena.decorators import get_block_spec
from athena.discovery._scanner import WorkspaceScanner


def test_authoring_preserves_absent_shared_choices_in_proto_round_trip() -> None:
    environment = BlockEnvironment(image_spec=ImageSpec())
    decoded = discovery_pb.BlockEnvironment.FromString(environment.SerializeToString())

    assert list(decoded.executable) == ["python"]
    assert not decoded.HasField("backends")
    assert decoded.HasField("resources")
    assert decoded.resources.gpu == 0
    assert not decoded.resources.HasField("memory")
    assert not decoded.HasField("image")
    for field in ("dockerfile", "context", "platform", "fingerprint_mode"):
        assert not decoded.image_spec.HasField(field)
    assert not decoded.image_spec.HasField("target")
    assert not decoded.image_spec.HasField("context_digest")


def test_authored_metadata_and_scans_own_independent_copies(tmp_path: Path) -> None:
    resources = ResourceSpec(cpu="2", memory="4Gi")
    executable = ["uv", "run", "python"]
    environment = BlockEnvironment(
        executable=executable,
        resources=resources,
        image_spec=ImageSpec(context_digest="author-cannot-attest-this"),
        backends=["docker"],
        env={"MODE": "train"},
    )
    config = ConfigRef(search_path="conf", config_name="train", overrides=["epochs=2"])

    @block(outputs=["result"], environment=environment, config=config)
    def first(ctx, value: str):
        return {"result": value}

    @block(environment=environment, config=config)
    def second(ctx):
        return {}

    executable.append("changed")
    resources.memory = "8Gi"
    environment.resources.memory = "16Gi"
    config.overrides.append("epochs=99")
    declared = get_block_spec(first)
    assert declared is not None
    assert declared.environment.resources.memory == "4Gi"
    assert list(declared.environment.executable) == ["uv", "run", "python"]
    assert list(declared.config_ref.overrides) == ["epochs=2"]
    assert declared.inputs[0].required is True
    assert declared.inputs[0].HasField("required")
    assert declared.inputs[0].value_type == workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE

    scanner = WorkspaceScanner(tmp_path)
    discovered = scanner._extract_block(first, Path("blocks.py"), "first")
    assert discovered is not None
    assert discovered.block_key == "blocks.py:first"
    assert discovered.language == "python"
    assert not discovered.environment.image_spec.HasField("context_digest")
    assert declared.environment.image_spec.context_digest == "author-cannot-attest-this"
    assert declared.block_key == ""
    assert declared.language == ""
    discovered.environment.resources.memory = "32Gi"
    assert declared.environment.resources.memory == "4Gi"
    second_spec = get_block_spec(second)
    assert second_spec is not None
    assert second_spec.environment.resources.memory == "4Gi"


def test_nested_keyword_arguments_use_the_same_constructors() -> None:
    environment = BlockEnvironment(
        resources={"memory": "4Gi"},
        image_spec={"dockerfile": "docker/train.Dockerfile", "build_args": {"MODE": "train"}},
    )
    assert environment.resources == ResourceSpec(memory="4Gi")
    assert environment.image_spec == ImageSpec(
        dockerfile="docker/train.Dockerfile", build_args={"MODE": "train"}
    )


def test_explicit_invalid_domain_values_reach_rust_without_defaults(tmp_path: Path) -> None:
    @block(
        name="",
        outputs=["result"],
        environment=BlockEnvironment(
            executable=[], backends=[], resources=ResourceSpec(memory="banana", gpu_memory="8Gi")
        ),
    )
    def invalid(ctx):
        return {"result": 1}

    discovered = WorkspaceScanner(tmp_path)._extract_block(invalid, Path("blocks.py"), "invalid")
    assert discovered is not None
    assert discovered.name == ""
    assert list(discovered.environment.executable) == []
    assert discovered.environment.HasField("backends")
    assert list(discovered.environment.backends.values) == []
    assert discovered.environment.resources.memory == "banana"
    assert discovered.environment.resources.gpu_memory == "8Gi"
    assert discovered.environment.resources.gpu == 0


def test_default_environments_do_not_share_mutable_messages() -> None:
    first = BlockEnvironment()
    first.resources.memory = "4Gi"
    first.executable.append("changed")
    second = BlockEnvironment()
    assert not second.resources.HasField("memory")
    assert list(second.executable) == ["python"]


def test_constructor_rejects_unrepresentable_arguments() -> None:
    with pytest.raises(TypeError):
        BlockEnvironment(resources=None)
    with pytest.raises(ValueError, match="unsupported block execution backend"):
        BlockEnvironment(backends=["unknown"])
    with pytest.raises(ValueError, match="unsupported image kind"):
        ImageSpec(kind="unknown")
    with pytest.raises(TypeError, match="boolean"):
        ResourceSpec(gpu=True)
    with pytest.raises(TypeError, match="integer"):
        ResourceSpec(gpu=None)
