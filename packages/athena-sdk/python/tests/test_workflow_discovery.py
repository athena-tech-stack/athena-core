"""Tests for code-defined workflow discovery."""

from __future__ import annotations

import json
import subprocess
from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from athena._proto.workflow.v1 import workflow_pb2
from athena.discovery._scanner import WorkspaceScanner
from athena.workflows import Block, Workflow, WorkflowCompileError, compile_workflow


def _workflow_input_schema(item: workflow_pb2.WorkflowInput) -> dict[str, object]:
    assert item.HasField("validation_schema")
    schema = item.validation_schema
    assert schema.codec == "athena.workflow.validation-schema.v1+json"
    assert schema.media_type == "application/schema+json"
    assert schema.schema_uri == "https://json-schema.org/draft/2020-12/schema"
    assert schema.WhichOneof("body") == "inline_bytes"
    return json.loads(schema.inline_bytes)


@pytest.fixture(autouse=True)
def _git_worktree(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "--quiet"], cwd=tmp_path, check=True)


def _scan_workspace(path: Path, *, exclude_paths: tuple[str, ...] | list[str] = ()):
    scanner = WorkspaceScanner(path, exclude_paths=exclude_paths)
    registry = scanner.scan()
    return registry, list(scanner.issues)


def _named(items, name: str):
    return next(item for item in items if item.name == name)


def test_scanner_compiles_static_workflow_ir(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import block, workflow

@block(name="Load", outputs=["item"])
def load_item(ctx, value: str):
    return {"item": value}

@block(name="Score", outputs=["score"])
def score_item(ctx, item):
    return {"score": 1}

@workflow(name="Pipeline")
def pipeline(value: str):
    loaded = load_item(value=value)
    score = score_item(item=loaded.output("item"))
    return {"score": score.output("score")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    assert [workflow.name for workflow in registry.workflows] == ["Pipeline"]
    workflow = registry.workflows[0]
    assert workflow.workflow_key == "workflow_defs.py:pipeline"
    assert [node.id for node in workflow.spec.ir.nodes] == ["load_item", "score_item"]
    output = _named(workflow.spec.ir.outputs, "score").value
    assert output.WhichOneof("expression") == "output"


def test_scanner_preserves_authored_object_field_order(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import workflow

@workflow(name="Ordered")
def ordered():
    return {"value": {"zeta": 10000000000000000000000000000000000000001, "alpha": 2}}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    output = _named(registry.workflows[0].spec.ir.outputs, "value").value
    assert output.WhichOneof("expression") == "literal"
    assert [field.name for field in output.literal.object_value.fields] == ["zeta", "alpha"]
    assert output.literal.object_value.fields[0].value.integer_decimal == (
        "10000000000000000000000000000000000000001"
    )


def test_scanner_projects_resolved_python_annotations_as_workflow_json_schema(
    tmp_path: Path,
) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from __future__ import annotations

from typing import Literal

from athena import workflow

@workflow(name="Typed")
def typed(
    count: int = 26,
    ratio: float = 2.635,
    enabled: bool = True,
    title: str = "candidate",
    mode: Literal["fast", "slow"] = "fast",
    values: list[int] = [1, 2],
    weights: dict[str, float] = {"score": 1.0},
    maybe_count: int | None = None,
):
    return {"count": count}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    inputs = {item.name: item for item in registry.workflows[0].spec.interface.inputs}
    assert _workflow_input_schema(inputs["count"]) == {"type": "integer"}
    assert inputs["count"].validation_schema.inline_bytes == b'{"type":"integer"}'
    assert _workflow_input_schema(inputs["ratio"]) == {"type": "number"}
    assert _workflow_input_schema(inputs["enabled"]) == {"type": "boolean"}
    assert _workflow_input_schema(inputs["title"]) == {"type": "string"}
    assert _workflow_input_schema(inputs["mode"]) == {
        "enum": ["fast", "slow"],
        "type": "string",
    }
    assert _workflow_input_schema(inputs["values"]) == {
        "items": {"type": "integer"},
        "type": "array",
    }
    assert _workflow_input_schema(inputs["weights"]) == {
        "additionalProperties": {"type": "number"},
        "type": "object",
    }
    assert _workflow_input_schema(inputs["maybe_count"]) == {
        "anyOf": [{"type": "integer"}, {"type": "null"}],
    }


def test_scanner_omits_generic_schema_for_non_control_workflow_boundaries(
    tmp_path: Path,
) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from __future__ import annotations

from typing import Any

from athena import ArtifactRef, BlobRef, workflow

@workflow(name="References")
def references(any_value: Any, artifact: ArtifactRef, blob: BlobRef):
    return {"any_value": any_value, "artifact": artifact, "blob": blob}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    inputs = registry.workflows[0].spec.interface.inputs
    assert [item.value_type for item in inputs] == [
        workflow_pb2.WORKFLOW_VALUE_TYPE_ANY,
        workflow_pb2.WORKFLOW_VALUE_TYPE_ARTIFACT_REF,
        workflow_pb2.WORKFLOW_VALUE_TYPE_BLOB_REF,
    ]
    assert all(not item.HasField("validation_schema") for item in inputs)


def test_scanner_projects_canonical_blob_ref_boundary(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import workflow
from athena import BlobRef

@workflow(name="DataPipeline")
def pipeline(source: BlobRef):
    return {"source": source}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    assert (
        registry.workflows[0].spec.interface.inputs[0].value_type
        == workflow_pb2.WORKFLOW_VALUE_TYPE_BLOB_REF
    )


def test_scanner_does_not_guess_blob_semantics_from_a_class_name(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import workflow

class BlobRef:
    pass

@workflow(name="UserType")
def pipeline(source: BlobRef):
    return {"source": source}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    assert (
        registry.workflows[0].spec.interface.inputs[0].value_type
        == workflow_pb2.WORKFLOW_VALUE_TYPE_ANY
    )


def test_scanner_projects_public_artifact_ref_boundary(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from __future__ import annotations

import athena
from athena import workflow

@workflow(name="ArtifactPipeline")
def pipeline(source: athena.ArtifactRef):
    return {"source": source}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    assert (
        registry.workflows[0].spec.interface.inputs[0].value_type
        == workflow_pb2.WORKFLOW_VALUE_TYPE_ARTIFACT_REF
    )


def test_scanner_compiles_named_block_inputs_inside_workflows(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import block, workflow

@block(name="Load", outputs=["item"])
def load_item(ctx, value):
    return {"item": value}

@workflow(name="Pipeline")
def pipeline(value: str):
    loaded = load_item(value=value)
    return {"item": loaded.output("item")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    workflow = registry.workflows[0]
    assert [node.id for node in workflow.spec.ir.nodes] == ["load_item"]
    value = _named(workflow.spec.ir.nodes[0].inputs, "value").value
    assert value.WhichOneof("expression") == "input"
    assert value.input.name == "value"


def test_scanner_preserves_output_reference_for_rust_admission(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import block, workflow

@block(name="Load", outputs=["item"])
def load_item(ctx, value):
    return {"item": value}

@workflow(name="Pipeline")
def pipeline(value: str):
    loaded = load_item(value=value)
    return {"item": loaded.output("missing")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)
    assert issues == []
    assert registry.workflows[0].spec.ir.outputs[0].value.output.output_name == "missing"


def test_map_each_preserves_multi_output_subworkflow_body_outputs(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import map_each, workflow

@workflow(name="Child")
def child(value: int):
    return {"item": value, "double": value}

@workflow(name="Pipeline")
def pipeline(values: list[int]):
    def map_body(item):
        child_outputs = child(value=item)
        return {"item": child_outputs.output("item"), "double": child_outputs.output("double")}

    mapped = map_each(
        collection=values,
        body=map_body,
        name="mapped_items",
    )
    return {"items": mapped.output("item"), "doubles": mapped.output("double")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    workflow = next(
        item for item in registry.workflows if item.workflow_key == "workflow_defs.py:pipeline"
    )
    map_node = workflow.spec.ir.nodes[0]
    assert map_node.WhichOneof("kind") == "map"
    assert not map_node.map.HasField("limits")
    assert {item.name for item in map_node.map.body_ir.outputs} == {"item", "double"}
    item_output = _named(map_node.map.body_ir.outputs, "item").value.output
    double_output = _named(map_node.map.body_ir.outputs, "double").value.output
    assert item_output.node_id == "child"
    assert item_output.output_name == "item"
    assert double_output.node_id == "child"
    assert double_output.output_name == "double"


def test_map_each_emits_the_authored_cardinality_budget(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import map_each, workflow

@workflow(name="Pipeline")
def pipeline(values: list[int]):
    mapped = map_each(
        collection=values,
        body=lambda item: {"item": item},
        max_items=17,
    )
    return {"item": mapped.output("item")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    map_node = registry.workflows[0].spec.ir.nodes[0]
    assert map_node.WhichOneof("kind") == "map"
    assert map_node.map.limits.max_items == 17


def test_scanner_supports_bare_workflow_decorator(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import block, workflow

@block(name="Echo", outputs=["result"])
def echo(ctx, value: str):
    return {"result": value}

@workflow
def pipeline(value: str):
    echoed = echo(value=value)
    return {"result": echoed.output("result")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    assert [workflow.workflow_key for workflow in registry.workflows] == [
        "workflow_defs.py:pipeline"
    ]


def test_scanner_emits_adaptive_block_as_generic_authored_block_call(tmp_path: Path) -> None:
    (tmp_path / "adaptive_defs.py").write_text(
        """
from athena import block, workflow

@block(name="AdaptiveExpand", outputs=["result"])
def adaptive_expand(ctx, items: list[str]):
    return {"result": items}

@workflow(name="AdaptivePipeline")
def pipeline(items: list[str]):
    expanded = adaptive_expand(items=items)
    return {"result": expanded.output("result")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    workflow = registry.workflows[0]
    node = workflow.spec.ir.nodes[0]
    assert node.WhichOneof("kind") == "call"
    assert node.call.source.WhichOneof("source") == "block_key"
    assert node.call.source.block_key == "adaptive_defs.py:adaptive_expand"


def test_scanner_emits_explicit_block_resource_reference(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import Block, workflow

load = Block(
    "blocks/load.py:load",
    repo_url="https://github.com/test/other.git",
    branch_name="feature/demo",
)

@workflow(name="Pipeline")
def pipeline():
    selected = load()
    return {"item": selected.output("item")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    workflow = registry.workflows[0]
    node = workflow.spec.ir.nodes[0]
    assert node.WhichOneof("kind") == "call"
    assert node.id == "load"
    assert node.label == "load"
    assert node.call.source.WhichOneof("source") == "block_key"
    assert node.call.source.block_key == "blocks/load.py:load"
    assert node.call.HasField("code_selector")
    assert node.call.code_selector.repo_url == "https://github.com/test/other.git"
    assert node.call.code_selector.WhichOneof("selection") == "branch_name"
    assert node.call.code_selector.branch_name == "feature/demo"


def test_scanner_emits_explicit_workflow_resource_reference(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import Workflow, workflow

child = Workflow(
    "flows/child.py:child",
    repo_url="https://github.com/test/other.git",
    commit_sha="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
)

@workflow(name="Pipeline")
def pipeline():
    selected = child()
    return {"item": selected.output("item")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    workflow = registry.workflows[0]
    node = workflow.spec.ir.nodes[0]
    assert node.id == "child"
    assert node.WhichOneof("kind") == "call"
    assert node.call.source.WhichOneof("source") == "workflow_key"
    assert node.call.source.workflow_key == "flows/child.py:child"
    assert node.call.HasField("code_selector")
    assert node.call.code_selector.repo_url == "https://github.com/test/other.git"
    assert node.call.code_selector.WhichOneof("selection") == "commit_sha"
    assert node.call.code_selector.commit_sha == "a" * 40


@pytest.mark.parametrize(
    ("resource_type", "key_name"),
    [(Block, "block_key"), (Workflow, "workflow_key")],
)
def test_resource_references_are_frozen_and_require_exact_selectors(
    resource_type: type[Block] | type[Workflow],
    key_name: str,
) -> None:
    branch = resource_type(
        "flows/example.py:entrypoint",
        repo_url=" https://github.com/test/repo.git ",
        branch_name=" feature/demo ",
    )
    assert getattr(branch, key_name) == "flows/example.py:entrypoint"
    assert branch.repo_url == "https://github.com/test/repo.git"
    assert branch.branch_name == "feature/demo"
    assert branch.commit_sha is None
    with pytest.raises(FrozenInstanceError):
        branch.repo_url = "changed"  # type: ignore[misc]

    commit = resource_type(
        "flows/example.py:entrypoint",
        repo_url="https://github.com/test/repo.git",
        commit_sha="a" * 40,
    )
    assert commit.branch_name is None
    assert commit.commit_sha == "a" * 40

    invalid_selectors = [
        {"repo_url": "", "branch_name": "main"},
        {"repo_url": "repo", "branch_name": None, "commit_sha": None},
        {"repo_url": "repo", "branch_name": " ", "commit_sha": None},
        {"repo_url": "repo", "branch_name": "main", "commit_sha": "a" * 40},
        {"repo_url": "repo", "branch_name": " ", "commit_sha": "a" * 40},
        {"repo_url": "repo", "branch_name": "main", "commit_sha": " "},
    ]
    for selector in invalid_selectors:
        with pytest.raises(WorkflowCompileError):
            resource_type("flows/example.py:entrypoint", **selector)  # type: ignore[arg-type]


def test_resource_references_cannot_launch_outside_builder_mode() -> None:
    block_resource = Block("blocks/load.py:load", repo_url="repo", branch_name="main")
    workflow_resource = Workflow("flows/child.py:child", repo_url="repo", commit_sha="a" * 40)

    with pytest.raises(WorkflowCompileError, match=r"\.run\(\)"):
        block_resource(value=1)
    with pytest.raises(WorkflowCompileError, match=r"\.run\(\)"):
        workflow_resource(value=1)


@pytest.mark.parametrize(
    ("resource_type", "key_name"),
    [(Block, "block_key"), (Workflow, "workflow_key")],
)
@pytest.mark.parametrize("resource_key", ["", "not-a-resource-key", ":entrypoint", "path.py:"])
def test_resource_references_require_canonical_discovery_keys(
    resource_type: type[Block] | type[Workflow],
    key_name: str,
    resource_key: str,
) -> None:
    with pytest.raises(WorkflowCompileError, match=key_name):
        resource_type(resource_key, repo_url="repo", branch_name="main")


def test_scanner_admits_omitted_optional_local_workflow_input(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import block, workflow

@block(name="Load", outputs=["item"])
def load(ctx, required):
    return {"item": required}

@workflow(name="Child")
def child(required: str, optional: str = "default"):
    return {"value": required}

@workflow(name="Pipeline")
def pipeline():
    loaded = load(required="value")
    nested = child(required=loaded.output("item"))
    return {"value": nested.output("value")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    pipeline = next(item for item in registry.workflows if item.name == "Pipeline")
    load_node, child_node = pipeline.spec.ir.nodes
    assert {item.name for item in load_node.inputs} == {"required"}
    assert {item.name for item in child_node.inputs} == {"required"}


@pytest.mark.parametrize(
    ("call", "input_names"),
    [
        ('load(unrecognized="value")', ["unrecognized"]),
        ("load()", []),
    ],
)
def test_scanner_preserves_call_inputs_for_rust_admission(
    tmp_path: Path,
    call: str,
    input_names: list[str],
) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        f"""
from athena import block, workflow

@block(name="Load", outputs=["item"])
def load(ctx, required):
    return {{"item": required}}

@workflow(name="Pipeline")
def pipeline():
    loaded = {call}
    return {{"value": loaded.output("item")}}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)
    assert issues == []
    assert [item.name for item in registry.workflows[0].spec.ir.nodes[0].inputs] == input_names


@pytest.mark.parametrize(
    "node_call",
    [
        "local(value)",
        "child(value)",
        "external(value)",
    ],
)
def test_scanner_rejects_positional_authored_node_calls(
    tmp_path: Path,
    node_call: str,
) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        f"""
from athena import Block, block, workflow

@block(outputs=["value"])
def local(ctx, value):
    return {{"value": value}}

@workflow
def child(value):
    return {{"value": value}}

external = Block("blocks/external.py:external", repo_url="repo", branch_name="main")

@workflow
def pipeline(value):
    result = {node_call}
    return {{"value": result.output("value")}}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert any("accepts keyword arguments only" in issue.message for issue in issues)


def test_scanner_rejects_invalid_deferred_output_name_syntax(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import Block, workflow

external = Block("blocks/external.py:external", repo_url="repo", branch_name="main")

@workflow
def pipeline():
    result = external()
    return {"value": result.output("not-valid")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert registry.workflows == []
    assert any("must be a non-private Python identifier" in issue.message for issue in issues)


def test_local_calls_omit_code_selector_from_discovery_proto(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import block, workflow

@block(outputs=["value"])
def local(ctx):
    return {"value": "ok"}

@workflow
def pipeline():
    result = local()
    return {"value": result.output("value")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    node = registry.workflows[0].spec.ir.nodes[0]
    assert node.WhichOneof("kind") == "call"
    assert node.call.source.block_key == "workflow_defs.py:local"
    assert not node.call.HasField("code_selector")


def test_selector_free_decorated_calls_cannot_escape_the_scanned_workspace(
    tmp_path: Path,
) -> None:
    from athena import block, workflow

    @block(outputs=["value"])
    def imported_block(ctx, value):
        return {"value": value}

    @workflow
    def imported_workflow(value):
        return {"value": value}

    @workflow
    def calls_imported_block(value):
        result = imported_block(value=value)
        return {"value": result.output("value")}

    @workflow
    def calls_imported_workflow(value):
        result = imported_workflow(value=value)
        return {"value": result.output("value")}

    for root in [calls_imported_block, calls_imported_workflow]:
        with pytest.raises(
            WorkflowCompileError,
            match=r"explicit Block\(\.\.\.\) or Workflow\(\.\.\.\)",
        ):
            compile_workflow(
                root,
                workspace_path=tmp_path,
                file_path=Path("workflows/root.py"),
                entrypoint=root.__name__,
            )


def test_selector_free_decorated_calls_require_known_source_provenance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from athena import block, workflow

    @block(outputs=["value"])
    def imported_block(ctx, value):
        return {"value": value}

    @workflow
    def imported_workflow(value):
        return {"value": value}

    @workflow
    def calls_imported_block(value):
        result = imported_block(value=value)
        return {"value": result.output("value")}

    @workflow
    def calls_imported_workflow(value):
        result = imported_workflow(value=value)
        return {"value": result.output("value")}

    monkeypatch.setattr(imported_block, "__athena_source_file__", None)
    monkeypatch.setattr(imported_workflow, "__athena_source_file__", None)
    monkeypatch.setattr("athena.workflows.inspect.getsourcefile", lambda _func: None)

    for root in [calls_imported_block, calls_imported_workflow]:
        with pytest.raises(
            WorkflowCompileError,
            match="code with unknown provenance",
        ):
            compile_workflow(
                root,
                workspace_path=tmp_path,
                file_path=Path("workflows/root.py"),
                entrypoint=root.__name__,
            )


def test_resource_node_ids_use_entrypoint_segment_and_existing_collision_suffixes(
    tmp_path: Path,
) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import Block, workflow

first = Block("blocks/a.py:load", repo_url="repo", branch_name="main")
second = Block("blocks/b.py:load", repo_url="repo", commit_sha="abc")

@workflow
def pipeline():
    one = first()
    two = second()
    return {"one": one.output("value"), "two": two.output("value")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    assert [node.id for node in registry.workflows[0].spec.ir.nodes] == ["load", "load_2"]


def test_structural_node_outputs_remain_locally_closed(tmp_path: Path) -> None:
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import map_each, workflow

@workflow
def pipeline(values):
    mapped = map_each(collection=values, body=lambda item: {"value": item})
    return {"value": mapped.output("missing")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert registry.workflows == []
    assert any("does not declare output 'missing'" in issue.message for issue in issues)


def test_nested_workflow_decorator_is_scanner_error(tmp_path: Path) -> None:
    (tmp_path / "nested_defs.py").write_text(
        """
from athena import workflow

def factory():
    @workflow(name="Nested")
    def nested(value: str):
        return {"value": value}
    return nested
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert registry.workflows == []
    assert issues
    assert "must be defined at module scope" in issues[0].message


def test_scanner_preserves_workflow_calls_for_rust_cycle_validation(tmp_path: Path) -> None:
    (tmp_path / "recursive_defs.py").write_text(
        """
from athena import workflow

@workflow(name="Recursive")
def recursive(value: int):
    nested = recursive(value=value)
    return {"value": nested.output("value")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)
    assert issues == []
    workflow = registry.workflows[0]
    assert workflow.spec.ir.nodes[0].call.source.workflow_key == workflow.workflow_key


def test_nested_block_decorator_is_scanner_error(tmp_path: Path) -> None:
    (tmp_path / "nested_block_defs.py").write_text(
        """
from athena import block

def factory():
    @block(name="NestedBlock", outputs=["value"])
    def nested(ctx, value: str):
        return {"value": value}
    return nested
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert registry.blocks == []
    assert issues
    assert "must be defined at module scope" in issues[0].message


def test_scanner_keeps_block_environment_out_of_workflow_nodes(tmp_path: Path) -> None:
    docker_dir = tmp_path / "docker"
    docker_dir.mkdir()
    (docker_dir / "Dockerfile").write_text("FROM python:3.12-slim\nCOPY app.py /app.py\n")
    (docker_dir / "app.py").write_text("print('hello')\n")
    (tmp_path / "workflow_defs.py").write_text(
        """
from athena import BlockEnvironment, block, workflow

@block(
    name="Train",
    outputs=["model"],
    environment=BlockEnvironment(
        backends=["docker"],
        image_spec={"dockerfile": "docker/Dockerfile", "context": "docker"},
    ),
)
def train(ctx):
    return {"model": "ok"}

@workflow(name="Pipeline")
def pipeline():
    model = train()
    return {"model": model.output("model")}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert issues == []
    node = registry.workflows[0].spec.ir.nodes[0]
    assert not registry.blocks[0].environment.image_spec.HasField("context_digest")
    assert "environment" not in node.DESCRIPTOR.fields_by_name
    assert "config" not in node.DESCRIPTOR.fields_by_name


def test_scanner_extracts_image_declarations_without_reading_build_inputs(tmp_path: Path) -> None:
    (tmp_path / "blocks.py").write_text(
        """
from athena import BlockEnvironment, block

@block(
    name="Train",
    environment=BlockEnvironment(
        backends=["docker"],
        image_spec={"dockerfile": "missing.Dockerfile", "context": "."},
    ),
)
def train(ctx):
    return {}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert not registry.blocks[0].environment.image_spec.HasField("context_digest")
    assert issues == []
    assert registry.blocks[0].environment.image_spec.dockerfile == "missing.Dockerfile"


def test_scanner_reports_raw_block_environment_shorthand_as_import_error(tmp_path: Path) -> None:
    (tmp_path / "blocks.py").write_text(
        """
from athena import block

@block(
    name="Train",
    environment={"backends": ["docker"]},
)
def train(ctx):
    return {}
""".strip()
    )

    registry, issues = _scan_workspace(tmp_path)

    assert registry.blocks == []
    assert issues
    assert any(
        "@block environment must be a BlockEnvironment or None; got dict" in error.message
        for error in issues
    )
