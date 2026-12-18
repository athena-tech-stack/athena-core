from __future__ import annotations

import json
from copy import deepcopy

import pytest
from tool_selection import sampled_tools

from athena_runtime_worker import openai_chat_completions, provider_tool_catalog, providers
from athena_runtime_worker._pb import pb
from athena_runtime_worker.anthropic_tool_schema import anthropic_tool_definitions

STABLE_TOOLS = (
    "exec_command",
    "write_stdin",
    "athena_python",
    "apply_patch",
    "athena_web",
    "tool_search",
    "request_user_input",
    "athena_skill",
    "current_time",
    "sleep",
    "athena_get_discovery",
    "athena_run_plan",
    "athena_people",
    "athena_run_get",
    "athena_note",
    "athena_link",
)


def test_provider_catalog_has_the_exact_stable_surface() -> None:
    names = tuple(tool["name"] for tool in provider_tool_catalog.provider_tools(sampled_tools()))
    assert names == STABLE_TOOLS


def test_generated_gate_surface_is_consolidated_to_three_deferred_tools() -> None:
    records = {
        str(record["name"]): record
        for record in provider_tool_catalog.tool_records()
        if "gate" in str(record["name"])
    }
    assert set(records) == {
        "athena_gate_get",
        "athena_create_gate",
        "athena_gate_control",
    }
    assert records["athena_gate_get"]["input_schema"]["properties"]["action"]["enum"] == [
        "list",
        "inspect",
        "firings",
    ]
    assert records["athena_gate_control"]["input_schema"]["properties"]["action"]["enum"] == [
        "set_budget",
        "retire",
    ]
    assert all(record["exposure"] == "deferred" for record in records.values())


def test_every_tool_projects_its_generated_output_contract_to_the_model() -> None:
    records = provider_tool_catalog.tool_records()
    selected = sampled_tools(*(str(record["tool_id"]) for record in records))
    projected_by_name = {
        str(tool["name"]): tool for tool in provider_tool_catalog.provider_tools(selected)
    }
    assert len(projected_by_name) == len(records)
    for record in records:
        output_schema = record["output_schema"]
        assert isinstance(output_schema, dict)
        expected = json.dumps(output_schema, sort_keys=True, separators=(",", ":"))
        projected = projected_by_name[str(record["name"])]
        assert projected["description"].endswith(
            f"Returns a value matching this JSON Schema:\n{expected}"
        )
        assert "output_schema" not in projected


def test_image_build_lifecycle_has_one_provider_tool() -> None:
    records = {
        str(record["name"]): record
        for record in provider_tool_catalog.tool_records()
        if "image" in str(record["name"])
    }
    assert set(records) == {"athena_list_image_specs", "athena_image_build"}
    selected = sampled_tools("athena_image_build")
    tool = next(
        tool
        for tool in provider_tool_catalog.provider_tools(selected)
        if tool["name"] == "athena_image_build"
    )
    assert tool["input_schema"]["properties"]["action"]["enum"] == ["start", "get", "cancel"]
    assert records["athena_image_build"]["exposure"] == "deferred"


def test_apply_patch_guidance_is_complete_and_uniform_across_providers() -> None:
    canonical = next(
        tool
        for tool in provider_tool_catalog.provider_tools(sampled_tools())
        if tool["name"] == "apply_patch"
    )
    description = canonical["description"]
    for syntax in (
        "*** Begin Patch",
        "*** End Patch",
        "*** Add File:",
        "*** Update File:",
        "*** Delete File:",
        "*** Move to:",
        "@@ <anchor>",
        "*** End of File",
        "a line containing only `+` adds an empty line",
        "empty line is empty context",
    ):
        assert syntax in description
    assert "+ready\n+\n+done" in description
    for phrase in ("do not", "don't", "must not", "never", "legacy"):
        assert phrase not in description.lower()
    assert canonical["input_schema"]["properties"]["patch"]["description"].startswith(
        "The complete patch text"
    )

    responses = providers._openai_tool(deepcopy(canonical))
    agent_tool = openai_chat_completions._project_tool(deepcopy(canonical))
    agent = agent_tool["function"]
    anthropic = anthropic_tool_definitions([deepcopy(canonical)])[0]
    assert responses["type"] == "function"
    assert agent_tool["type"] == "function"
    for projected in (responses, agent, anthropic):
        assert projected["name"] == canonical["name"]
        assert projected["description"] == description
    assert responses["parameters"] == canonical["input_schema"]
    assert agent["parameters"] == canonical["input_schema"]
    assert anthropic["input_schema"] == canonical["input_schema"]


def test_prepare_and_start_describes_its_complete_attachment_preparation() -> None:
    run_plan = next(
        tool
        for tool in provider_tool_catalog.provider_tools(sampled_tools())
        if tool["name"] == "athena_run_plan"
    )
    assert "refreshes discovery" in run_plan["description"]
    assert "checkpoints every tracked and untracked non-ignored change" in run_plan["description"]
    assert "publishes the exact commit" in run_plan["description"]


def test_run_get_is_described_as_an_instantaneous_snapshot() -> None:
    run_get = next(
        tool
        for tool in provider_tool_catalog.provider_tools(sampled_tools())
        if tool["name"] == "athena_run_get"
    )
    assert "point-in-time" in run_get["description"]
    assert "instantaneous read" in run_get["description"]
    assert "does not wait for changes" in run_get["description"]


def test_attachment_placement_is_scoped_to_authoring_recovery() -> None:
    placement = next(
        record
        for record in provider_tool_catalog.TOOL_RECORDS
        if record["name"] == "athena_place_session_attachment"
    )
    description = placement["description"]
    assert "Ordinary active-session preparation already initializes" in description
    assert "target endpoint must already be connected" in description
    assert "never changes the selected branch" in description
    assert "currently hostless model step remains hostless" in description

    strategy = placement["input_schema"]["properties"]["strategy"]["description"]
    assert "reuse_existing requires an existing binding" in strategy
    assert "portable requires a durably observed clean source" in strategy
    assert "published_head requires explicit user intent" in strategy
    assert "reject a dirty or diverged target" in strategy


def test_selection_is_exact_including_empty_or_deferred_only_samples() -> None:
    deferred = next(
        record for record in provider_tool_catalog.TOOL_RECORDS if record["exposure"] == "deferred"
    )
    identity = pb.SelectedTool(tool_id=deferred["tool_id"], revision=deferred["revision"])
    assert provider_tool_catalog.provider_tools([]) == []
    assert [tool["name"] for tool in provider_tool_catalog.provider_tools([identity])] == [
        deferred["name"]
    ]
    selected = list(reversed(sampled_tools(deferred["tool_id"])))
    by_id = {record["tool_id"]: record for record in provider_tool_catalog.tool_records()}
    assert [tool["name"] for tool in provider_tool_catalog.provider_tools(selected)] == [
        by_id[identity.tool_id]["name"] for identity in selected
    ]


@pytest.mark.parametrize("invalid", ["unknown", "stale", "duplicate", "wrong_surface"])
def test_invalid_assignment_identity_fails_instead_of_changing_visibility(invalid: str) -> None:
    selected = sampled_tools()
    if invalid == "unknown":
        selected.append(pb.SelectedTool(tool_id="missing", revision="unknown"))
    elif invalid == "stale":
        selected[-1].revision = "sha256:stale"
    elif invalid == "duplicate":
        selected.append(selected[0])
    else:
        record = next(
            record
            for record in provider_tool_catalog.TOOL_RECORDS
            if "session_agent" not in record["surfaces"]
        )
        selected.append(pb.SelectedTool(tool_id=record["tool_id"], revision=record["revision"]))
    with pytest.raises(ValueError, match="Invalid sampled tool identity"):
        provider_tool_catalog.provider_tools(selected)


def test_model_route_listing_is_a_deferred_read_only_capability() -> None:
    route_tool = next(
        record
        for record in provider_tool_catalog.TOOL_RECORDS
        if record["name"] == "athena_list_model_routes"
    )
    assert route_tool["exposure"] == "deferred"
    assert route_tool["input_schema"] == {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
    }


def test_tool_search_guidance_is_explicitly_next_sample_and_non_terminal() -> None:
    guidance = provider_tool_catalog.deferred_tool_guidance()
    assert "next model sample" in guidance
    assert "current request's tool schemas" in guidance
    assert "already present in the current request" in guidance
    assert "not callable yet" not in guidance
    assert "final tool call" not in guidance
