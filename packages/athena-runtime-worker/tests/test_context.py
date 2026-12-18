"""Tests for worker-side context compilation and canonical tool projection."""

from __future__ import annotations

import json
import re
from importlib.resources import files

import pytest
from tool_selection import sampled_tools

from athena_runtime_worker import context, provider_tool_catalog, session_skills
from athena_runtime_worker._generated_tool_catalog import CONTEXT_PRESSURE_PROJECTION
from athena_runtime_worker._pb import pb
from athena_runtime_worker.context_projection import (
    BYTES_PER_ESTIMATED_TOKEN,
    canonical_json_bytes,
)
from athena_runtime_worker.json_objects import encode_json_object


def _payload(item: pb.TurnContextTranscriptItem, value: dict) -> None:
    item.payload.CopyFrom(encode_json_object(value))


def _inputs(**overrides) -> pb.TurnContextInputs:
    inputs = pb.TurnContextInputs(
        selected_tools=sampled_tools(),
    )
    item = inputs.transcript_items.add()
    item.seq = 1
    item.role = "user"
    item.kind = "user_message"
    _payload(item, {"content": [{"type": "text", "text": "hi"}]})
    for key, value in overrides.items():
        if key == "latest_summary":
            inputs.latest_summary.CopyFrom(encode_json_object(value))
        else:
            setattr(inputs, key, value)
    return inputs


def _compile(inputs: pb.TurnContextInputs | None = None, **kwargs) -> context.CompiledContext:
    return context.compile_minimal_context(inputs or _inputs(), model="claude-fable-5", **kwargs)


def test_compile_replays_transcript() -> None:
    pack = _compile()
    assert len(pack.messages) == 1
    assert pack.messages[0] == {
        "role": "user",
        "content": [{"type": "text", "text": "hi"}],
    }
    assert pack.system_prompt  # a non-empty session-profile prompt


@pytest.mark.parametrize(
    ("mode", "policy"),
    [
        (
            "ask",
            "Valid read-only tool calls execute automatically. "
            "Mutating and destructive calls require human confirmation.",
        ),
        (
            "edits",
            "Valid read-only and ordinary mutating tool calls execute automatically. "
            "Destructive calls require human confirmation.",
        ),
        (
            "skip",
            "Every valid tool call, including destructive calls, executes without confirmation.",
        ),
        ("invalid", "The approval mode is invalid, so tool execution must fail closed."),
    ],
)
def test_recorded_permission_update(mode: str, policy: str) -> None:
    inputs = _inputs()
    item = inputs.transcript_items.add(seq=2, role="user", kind="session_context")
    item.session_context_change.updated.CopyFrom(encode_json_object({"permissions": mode}))
    item.session_context_change.removed.append("process/P")
    pack = _compile(inputs)
    text = pack.messages[-1]["content"]
    assert f"Approval mode: {mode}." in text
    assert policy in text
    assert "Removed: process/P" in text
    assert "stale routes" in text
    assert "Approval mode:" not in pack.system_prompt


def test_compile_projects_validated_question_answer_content_to_the_provider() -> None:
    inputs = _inputs()
    response = inputs.transcript_items.add()
    response.seq = 2
    response.role = "user"
    response.kind = "manual_response"
    _payload(
        response,
        {
            "action": "session_question_response",
            "request_id": "question-1",
            "content": "- Plan: Review it\n- API token: provider-secret",
            "public_content": "- Plan: Review it\n- API token: [redacted]",
            "answers": {"plan": "Review it"},
            "secret_answer_ids": ["token"],
        },
    )

    messages = _compile(inputs).messages

    assert messages[-1] == {
        "role": "user",
        "content": "- Plan: Review it\n- API token: provider-secret",
    }
    assert "[redacted]" not in str(messages)


def test_model_visible_system_notice_is_not_silently_discarded() -> None:
    inputs = _inputs()
    notice = inputs.transcript_items.add()
    notice.seq = 2
    notice.role = "system"
    notice.kind = "system_notice"
    _payload(notice, {"content": "The previous provider request failed closed."})

    messages = _compile(inputs).messages

    assert messages[-1] == {
        "role": "user",
        "content": "The previous provider request failed closed.",
    }


def test_compile_includes_the_registry_tools_so_the_model_can_call_them() -> None:
    pack = _compile()
    tool_names = [schema["name"] for schema in pack.tools]
    names = set(tool_names)
    assert len(names) == len(tool_names)
    assert names == {
        schema["name"] for schema in provider_tool_catalog.provider_tools(sampled_tools())
    }
    assert {
        "exec_command",
        "write_stdin",
        "apply_patch",
        "tool_search",
        "request_user_input",
        "athena_skill",
        "athena_get_discovery",
        "athena_run_plan",
        "athena_people",
        "athena_run_get",
    } <= names
    assert "athena_run_control" not in names
    assert "Only tools present in the current request are callable." in pack.system_prompt
    assert "## Athena Workflow Authoring" in pack.system_prompt
    assert (
        'runtime wake with `budget: {"remaining": "1"}` targeting the session context\'s `agent_id`'
        in pack.system_prompt
    )


def test_generated_context_pressure_matches_the_runtime_projection() -> None:
    pack = _compile()
    projection = CONTEXT_PRESSURE_PROJECTION
    assert projection["bytes_per_estimated_token"] == BYTES_PER_ESTIMATED_TOKEN == 4
    stable_bytes = len(pack.system_prompt.encode()) + len(canonical_json_bytes(pack.tools))
    assert projection["static_context_bytes"] == stable_bytes

    generated_costs = {
        (record["name"], record["revision"]): record["context_bytes"]
        for record in projection["deferred_tools"]
    }
    deferred = [
        record
        for record in provider_tool_catalog.tool_records()
        if record["exposure"] == "deferred"
    ]
    assert set(generated_costs) == {(record["name"], record["revision"]) for record in deferred}
    for record in deferred:
        active_tools = provider_tool_catalog.provider_tools(sampled_tools(record["tool_id"]))
        assert len(pack.system_prompt.encode()) + len(canonical_json_bytes(active_tools)) == (
            stable_bytes + generated_costs[(record["name"], record["revision"])]
        )

    all_active = provider_tool_catalog.provider_tools(
        sampled_tools(*(record["tool_id"] for record in deferred))
    )
    assert len(pack.system_prompt.encode()) + len(canonical_json_bytes(all_active)) == (
        stable_bytes + sum(generated_costs.values())
    )


@pytest.mark.parametrize("query_padding", [0, 16_000], ids=["small", "oversized"])
def test_only_assigned_selection_changes_visibility_regardless_of_tool_search_content(
    query_padding: int,
) -> None:
    inputs = _inputs()
    record = next(
        record
        for record in provider_tool_catalog.tool_records()
        if record["name"] == "athena_run_control"
    )
    assert record["name"] not in {schema["name"] for schema in _compile(inputs).tools}
    content = json.dumps(
        {
            "query": "pause a run " + ("x" * query_padding),
            "activated_tools": [
                {
                    "tool_id": record["tool_id"],
                    "name": record["name"],
                    "description": record["description"],
                    "revision": record["revision"],
                    "score": 1.0,
                }
            ],
            "activation_scope": "agent",
            "activation_effect": "next_model_sample",
        }
    )
    if query_padding:
        assert len(content.encode()) > 12_000
    result = inputs.transcript_items.add()
    result.seq = 2
    result.role = "user"
    result.kind = "tool_result"
    _payload(
        result,
        {
            "name": "tool_search",
            "is_error": False,
            "content": content,
        },
    )

    assert record["name"] not in {schema["name"] for schema in _compile(inputs).tools}
    inputs.selected_tools.extend(
        [pb.SelectedTool(tool_id=record["tool_id"], revision=record["revision"])]
    )
    pack = _compile(inputs)
    names = {schema["name"] for schema in pack.tools}

    expected = provider_tool_catalog.provider_tools(sampled_tools(record["tool_id"]))
    assert {tool["name"]: tool for tool in pack.tools} == {tool["name"]: tool for tool in expected}
    assert "athena_run_control" in names
    assert "athena_compute" not in names


def test_every_tool_named_in_the_prompt_is_in_the_provider_catalog() -> None:
    prompt = _compile().system_prompt
    named_tools = set(re.findall(r"\bathena_[a-z0-9_]+\b", prompt))
    assert named_tools
    assert named_tools <= set(provider_tool_catalog.TOOL_NAMES)


def test_session_guidance_describes_permission_and_wake_boundaries() -> None:
    pack = _compile()
    prompt = pack.system_prompt
    assert "Let attachment routing select and materialize the worktree" in prompt
    assert "use\n  attachment-relative paths in `cmd` and `workdir`" in prompt
    assert "do not copy physical `worktree_path` or `workspace_sync_root`" in prompt
    assert "there is no durable current working directory" in prompt
    assert "A successful search changes only later model samples" in prompt
    assert "Delegate tasks to child Agents through `athena_python`" in prompt
    assert "meta `@workflow`" in prompt
    assert "only the user's branch-switch action changes the selected branch" in prompt.lower()
    assert "Reusable policy known before launch?" in prompt
    assert "instantaneous live reads, not a frozen multi-page snapshot" in prompt
    assert "avoid repeating equivalent reads without new" in prompt
    assert "immediate focused follow-up is appropriate" in prompt
    assert "typically for around 30 seconds" in prompt
    assert "wake resumes this Agent -> inspect the exact Run once" in prompt
    assert "Do not combine the paths:" in prompt


def test_repl_guidance_preserves_the_client_and_identifies_the_interpreter() -> None:
    pack = _compile()
    tool = next(tool for tool in pack.tools if tool["name"] == "athena_python")
    for guidance in (pack.system_prompt, tool["description"]):
        assert "Do not run `import athena`" in guidance
        assert "`repl.python.interpreter`" in guidance
    assert "from athena import AgentAuthority, BuiltInLabRole" in pack.system_prompt
    assert "await athena.sessions.current()" in pack.system_prompt


def test_compiled_context_exposes_provider_request_components() -> None:
    pack = _compile()
    assert pack.system_prompt
    assert pack.messages
    assert pack.tools


def test_summary_baseline_precedes_all_retained_updates() -> None:
    inputs = _inputs(
        latest_summary={"summary": "checkpoint", "session_context": {"approval_mode": "ask"}}
    )
    item = inputs.transcript_items.add(seq=3, role="user", kind="session_context")
    item.session_context_change.updated.CopyFrom(encode_json_object({"approval_mode": "edits"}))
    messages = _compile(inputs).messages
    assert 'approval_mode: "ask"' in messages[0]["content"]
    assert 'approval_mode: "edits"' in messages[2]["content"]
    assert len(messages) == 3


def test_summary_is_folded_in_ahead_of_the_transcript() -> None:
    inputs = _inputs(
        latest_summary={
            "summary": "earlier context",
            "loaded_skills": [
                {
                    "skill_id": "athena:python-sdk-reference",
                    "name": "Athena Python SDK Reference",
                    "content": "Use canonical attachment discovery.",
                }
            ],
            "covers_through_seq": 42,
        }
    )
    pack = _compile(inputs)
    assert "Session compaction summary:\nearlier context" in pack.messages[0]["content"]
    assert "Loaded skill Athena Python SDK Reference" not in pack.messages[0]["content"]
    assert "Use canonical attachment discovery." not in pack.messages[0]["content"]
    assert pack.messages[1]["content"][0]["text"] == "hi"


def test_compaction_drops_loaded_skill_body_but_current_skill_can_be_reloaded() -> None:
    skill = session_skills.get_discoverable_skill("athena:python-sdk-reference")
    assert skill is not None
    stale_body = "STALE SKILL BODY THAT MUST NOT SURVIVE THE CHECKPOINT"
    inputs = _inputs(
        latest_summary={
            "summary": "continue the tool-system cutover",
            "covers_through_seq": 40,
            "loaded_skills": [
                {
                    "skill_id": skill.skill_id,
                    "name": skill.name,
                    "content": stale_body,
                }
            ],
        }
    )

    after_compaction = _compile(inputs)
    assert skill.skill_id in after_compaction.system_prompt
    assert stale_body not in json.dumps(after_compaction.messages)
    assert skill.content not in json.dumps(after_compaction.messages)

    call = inputs.transcript_items.add(
        seq=2,
        role="assistant",
        kind="tool_call",
        turn_id="skill-reload-turn",
    )
    _payload(
        call,
        {
            "name": "athena_skill",
            "tool_use_id": "load-current-skill",
            "input": {"action": "load", "skill_id": skill.skill_id},
        },
    )
    result = inputs.transcript_items.add(
        seq=3,
        role="user",
        kind="tool_result",
        turn_id="skill-reload-turn",
    )
    _payload(
        result,
        {
            "name": "athena_skill",
            "tool_use_id": "load-current-skill",
            "is_error": False,
            "content": json.dumps(
                {
                    "skill_id": skill.skill_id,
                    "name": skill.name,
                    "content": skill.content,
                }
            ),
        },
    )

    after_reload = _compile(inputs)
    reloaded_block = after_reload.messages[-1]["content"][0]
    assert reloaded_block["name"] == "athena_skill"
    assert json.loads(reloaded_block["content"])["content"] == skill.content
    assert stale_body not in json.dumps(after_reload.messages)

    second_checkpoint = _inputs(
        latest_summary={
            "summary": "the current skill was used; reload it again if needed",
            "covers_through_seq": 43,
            "loaded_skills": [
                {
                    "skill_id": skill.skill_id,
                    "name": skill.name,
                    "content": skill.content,
                }
            ],
        }
    )
    after_second_compaction = _compile(second_checkpoint)
    assert skill.skill_id in after_second_compaction.system_prompt
    assert skill.content not in json.dumps(after_second_compaction.messages)


@pytest.mark.parametrize(
    "skill_id",
    [
        "athena:python-sdk-reference",
        "athena:inspector-authoring",
        "athena:inspector-visualization",
    ],
)
def test_large_loaded_skill_reaches_the_next_model_call_whole(skill_id: str) -> None:
    skill = session_skills.get_discoverable_skill(skill_id)
    assert skill is not None
    inputs = _inputs()
    call = inputs.transcript_items.add(
        seq=2,
        role="assistant",
        kind="tool_call",
        turn_id="large-skill-turn",
    )
    _payload(
        call,
        {
            "name": "athena_skill",
            "tool_use_id": "load-large-skill",
            "input": {"action": "load", "skill_id": skill.skill_id},
        },
    )
    exact_result = json.dumps(
        {
            "skill_id": skill.skill_id,
            "name": skill.name,
            "description": skill.description,
            "when_to_use": skill.when_to_use,
            "visibility": skill.visibility,
            "capabilities": skill.capabilities,
            "content": skill.content,
        }
    )
    assert len(exact_result.encode()) > 12_000
    result = inputs.transcript_items.add(
        seq=3,
        role="user",
        kind="tool_result",
        turn_id="large-skill-turn",
    )
    _payload(
        result,
        {
            "name": "athena_skill",
            "tool_use_id": "load-large-skill",
            "content": exact_result,
            "is_error": False,
        },
    )

    model_result = _compile(inputs).messages[-1]["content"][0]["content"]

    assert model_result == exact_result
    assert json.loads(model_result)["content"] == skill.content


def test_provider_replay_blocks_survive_context_generation_changes() -> None:
    inputs = _inputs(context_generation=2)
    for seq, generation, ciphertext in (
        (2, 1, "stale"),
        (3, 2, "current"),
    ):
        replay = inputs.transcript_items.add()
        replay.seq = seq
        replay.role = "assistant"
        replay.kind = "model_provider_replay"
        replay.turn_id = "turn-reasoning"
        _payload(
            replay,
            {
                "adapter": "openai_responses",
                "context_generation": generation,
                "provider_payload": {
                    "type": "reasoning",
                    "encrypted_content": ciphertext,
                },
            },
        )

    messages = _compile(inputs).messages
    replay_blocks = [
        block
        for message in messages
        for block in message["content"]
        if isinstance(message.get("content"), list)
        and isinstance(block, dict)
        and block.get("type") == "provider_replay"
    ]

    assert replay_blocks == [
        {
            "type": "provider_replay",
            "adapter": "openai_responses",
            "provider_payload": {
                "type": "reasoning",
                "encrypted_content": "stale",
            },
        },
        {
            "type": "provider_replay",
            "adapter": "openai_responses",
            "provider_payload": {
                "type": "reasoning",
                "encrypted_content": "current",
            },
        },
    ]


def test_replay_uses_row_metadata_and_builds_provider_tool_messages() -> None:
    inputs = _inputs()
    assistant_text = inputs.transcript_items.add()
    assistant_text.seq = 2
    assistant_text.role = "assistant"
    assistant_text.kind = "assistant_text"
    assistant_text.turn_id = "turn-1"
    _payload(assistant_text, {"text": "checking"})
    tool_call = inputs.transcript_items.add()
    tool_call.seq = 3
    tool_call.role = "assistant"
    tool_call.kind = "tool_call"
    tool_call.turn_id = "turn-1"
    _payload(
        tool_call,
        {"tool_use_id": "tool-1", "name": "athena_run_control", "input": {"action": "state"}},
    )
    tool_result = inputs.transcript_items.add()
    tool_result.seq = 4
    tool_result.role = "user"
    tool_result.kind = "tool_result"
    tool_result.turn_id = "turn-1"
    _payload(
        tool_result,
        {
            "tool_use_id": "tool-1",
            "name": "athena_run_control",
            "content": "[]",
            "is_error": False,
        },
    )

    messages = _compile(inputs).messages

    assert messages[1] == {
        "role": "assistant",
        "content": [
            {"type": "text", "text": "checking"},
            {
                "type": "tool_use",
                "id": "tool-1",
                "name": "athena_run_control",
                "input": {"action": "state"},
            },
        ],
    }
    assert messages[2] == {
        "role": "user",
        "content": [
            {
                "type": "tool_result",
                "tool_use_id": "tool-1",
                "name": "athena_run_control",
                "content": "[]",
                "is_error": False,
            }
        ],
    }
    assert messages[2]["content"][0]["type"] == "tool_result"


def test_incomplete_tool_call_is_not_replayed_to_provider() -> None:
    inputs = _inputs()
    tool_call = inputs.transcript_items.add()
    tool_call.seq = 2
    tool_call.role = "assistant"
    tool_call.kind = "tool_call"
    tool_call.turn_id = "turn-pending"
    _payload(tool_call, {"tool_use_id": "pending", "name": "athena_run_control", "input": {}})

    messages = _compile(inputs).messages

    assert messages == [{"role": "user", "content": [{"type": "text", "text": "hi"}]}]


@pytest.mark.parametrize("tool_name", ["exec_command", "write_stdin"])
@pytest.mark.parametrize("call_visible", [True, False])
def test_interrupted_call_metadata_does_not_break_next_provider_request(tool_name, call_visible):
    from athena_runtime_worker.openai_chat_completions import _project_messages

    inputs = _inputs()
    rows = []
    for call_id in ["completed", "interrupted"]:
        if call_id == "completed" or call_visible:
            rows.append(
                (
                    "tool_call",
                    {
                        "tool_use_id": call_id,
                        "name": tool_name,
                        "input": {},
                    },
                )
            )
        rows.append(
            (
                "model_provider_replay",
                {
                    "adapter": "openai_chat_completions",
                    "provider_payload": {
                        "type": "tool_call_extra_content",
                        "tool_call_id": call_id,
                        "extra_content": {"google": {"thought_signature": f"signature-{call_id}"}},
                    },
                },
            )
        )
    rows.append(
        (
            "tool_result",
            {
                "tool_use_id": "completed",
                "name": tool_name,
                "content": "done",
                "is_error": False,
            },
        )
    )
    rows.append(("user_message", {"content": "Are you using uv?"}))
    for seq, (kind, payload) in enumerate(rows, start=2):
        item = inputs.transcript_items.add(seq=seq, kind=kind, turn_id="turn-1")
        _payload(item, payload)
    messages = _project_messages(system="", messages=_compile(inputs).messages)
    calls = [call for message in messages for call in message.get("tool_calls", [])]
    assert len(calls) == 1
    assert calls[0]["id"] == "completed"
    assert calls[0]["extra_content"] == {"google": {"thought_signature": "signature-completed"}}
    assert messages[-1]["role"] == "user"
    assert "Are you using uv?" in json.dumps(messages[-1])
    assert "signature-interrupted" not in json.dumps(messages)


@pytest.mark.parametrize("reason", [None, "Private cancellation details"])
def test_interrupt_separates_old_work_from_the_next_message(reason: str | None) -> None:
    from athena_runtime_worker.openai_chat_completions import _project_messages

    inputs = _inputs()
    for seq, (kind, payload) in enumerate(
        [
            ("user_message", {"content": "Run print(205)"}),
            ("interrupt_requested", {"reason": reason}),
            ("user_message", {"content": "Reply only WAIT-OK"}),
        ],
        start=2,
    ):
        _payload(inputs.transcript_items.add(seq=seq, role="user", kind=kind), payload)
    messages = _project_messages(system="", messages=_compile(inputs).messages)
    rendered = json.dumps(messages)
    marker = "The previous turn was interrupted."
    assert rendered.count(marker) == 1
    assert (
        rendered.index("Run print(205)")
        < rendered.index(marker)
        < rendered.index("Reply only WAIT-OK")
    )
    assert "Private cancellation details" not in rendered
    assert "tool_calls" not in rendered


def test_base_prompt_identifies_sdk_and_project_environment():
    prompt = _compile().system_prompt
    authored = files("athena_runtime_worker").joinpath("base_instructions.md").read_text()
    environment_guidance = authored.split("## Python project environments\n", 1)[1].split(
        "\n## Validation", 1
    )[0]
    assert environment_guidance in prompt
    assert "installed as `buildathena-sdk` and imported as `athena`" in prompt
    assert "standalone CLI does not install it into your project environment" in prompt
    assert "isolated project environment" in prompt


def test_compiled_prompt_injects_the_single_resource_link_guide():
    prompt = _compile().system_prompt
    base = files("athena_runtime_worker").joinpath("base_instructions.md").read_text()
    assert "athena://" not in base
    assert "## Resource links" not in base
    assert prompt.count("## Resource links") == 1
    assert "athena_link" in prompt
    assert "Copy the `url` returned by resource tools" in prompt
    assert "Do not pass `targets` to save" in prompt


def test_replay_preserves_user_attachments_and_canonical_run_wakes() -> None:
    inputs = _inputs()
    _payload(
        inputs.transcript_items[0],
        {
            "content": "Use this workflow",
            "attachments": [
                {
                    "workflow": {
                        "attachmentId": "11111111-1111-4111-8111-111111111111",
                        "workflowKey": "workflows/train.py:training",
                        "workflowName": "training",
                        "nodeCount": 3,
                    }
                }
            ],
        },
    )
    wake = inputs.transcript_items.add()
    wake.seq = 2
    wake.role = "user"
    wake.kind = "run_wake"
    trigger_event = {
        "id": "41",
        "run_sequence": "9",
        "run_id": "aaaaaaaa-2222-3333-4444-555555555555",
        "execution_attempt_id": "dddddddd-2222-3333-4444-555555555555",
        "event_type": "attempt_status",
        "event_name": "failed",
        "node_id": "TrainVAE",
        "payload": {"status": "failed", "error_message": "training failed"},
        "created_at": "2026-07-29T12:00:00Z",
    }
    _payload(
        wake,
        {
            "run_id": "aaaaaaaa-2222-3333-4444-555555555555",
            "gate_firing_id": "bbbbbbbb-2222-3333-4444-555555555555",
            "gate_id": "cccccccc-2222-3333-4444-555555555555",
            "action_index": 0,
            "context": "Inspect the failed training step.",
            "content": "Inspect the failed training step.",
            "summary": "Inspect the failed training step.",
            "trigger_event": trigger_event,
        },
    )

    messages = _compile(inputs).messages

    assert messages[0]["content"] == (
        "Use this workflow\n\n--- Context ---\n"
        '[Workflow: "training" (key: workflows/train.py:training, '
        "source: attachment:11111111-1111-4111-8111-111111111111) -- 3 nodes]"
    )
    event_text, instruction = messages[1]["content"].split("\n", 1)
    assert event_text.startswith("Trigger event: ")
    assert json.loads(event_text.removeprefix("Trigger event: ")) == trigger_event
    assert instruction == (
        "Inspect the failed training step. (Run aaaaaaaa-2222-3333-4444-555555555555)"
    )


def test_replay_projects_only_canonical_children_from_system_event_wrappers() -> None:
    inputs = _inputs()
    wake = inputs.transcript_items.add()
    wake.seq = 2
    wake.role = "user"
    wake.kind = "system_event"
    trigger_event = {
        "id": "41",
        "run_sequence": "9",
        "run_id": "aaaaaaaa-2222-3333-4444-555555555555",
        "execution_attempt_id": None,
        "event_type": "run_status",
        "event_name": "failed",
        "node_id": None,
        "payload": {"status": "failed"},
        "created_at": "2026-07-29T12:00:00Z",
    }
    _payload(
        wake,
        {
            "events": [
                {
                    "kind": "run_status",
                    "payload": {"status": "failed", "summary": "Retired direct wake"},
                },
                {
                    "kind": "run_wake",
                    "payload": {
                        "run_id": "aaaaaaaa-2222-3333-4444-555555555555",
                        "gate_id": "cccccccc-2222-3333-4444-555555555555",
                        "gate_firing_id": "bbbbbbbb-2222-3333-4444-555555555555",
                        "action_index": 0,
                        "context": "Inspect the canonical wake.",
                        "content": "Inspect the canonical wake.",
                        "summary": "Inspect the canonical wake.",
                        "trigger_event": trigger_event,
                    },
                },
            ]
        },
    )

    messages = _compile(inputs).messages

    event_text, instruction = messages[1]["content"].split("\n", 1)
    assert event_text.startswith("Trigger event: ")
    assert json.loads(event_text.removeprefix("Trigger event: ")) == trigger_event
    assert instruction == ("Inspect the canonical wake. (Run aaaaaaaa-2222-3333-4444-555555555555)")


def test_session_context_projects_authority_and_memory_namespaces_into_permissions() -> None:
    inputs = _inputs()
    ctx = inputs.transcript_items.add()
    ctx.seq = 2
    ctx.role = "user"
    ctx.kind = "session_context"
    ctx.session_context_change.initial.CopyFrom(
        encode_json_object(
            {
                "permissions": "edits",
                "authority": "viewer",
                "memory_namespaces": ["experiments", "ablations"],
            }
        )
    )
    upd = inputs.transcript_items.add()
    upd.seq = 3
    upd.role = "user"
    upd.kind = "session_context"
    upd.session_context_change.updated.CopyFrom(
        encode_json_object(
            {
                "authority": "editor",
                "memory_namespaces": [],
            }
        )
    )

    messages = _compile(inputs).messages
    initial_text = messages[1]["content"]
    assert "<permissions>" in initial_text
    assert "Approval mode: edits." in initial_text
    assert "Lab role (authority): viewer." in initial_text
    assert "Memory namespaces: experiments, ablations." in initial_text

    update_text = messages[2]["content"]
    assert "<session_context_update>" in update_text
    assert 'authority: "editor"' in update_text
    assert "memory_namespaces: []" in update_text


def test_session_context_empty_memory_namespaces_reports_disabled_not_all() -> None:
    inputs = _inputs()
    ctx = inputs.transcript_items.add()
    ctx.seq = 2
    ctx.role = "user"
    ctx.kind = "session_context"
    ctx.session_context_change.initial.CopyFrom(
        encode_json_object(
            {
                "permissions": "ask",
                "memory_namespaces": [],
            }
        )
    )

    messages = _compile(inputs).messages
    initial_text = messages[1]["content"]
    assert "Memory namespaces: none (memory access disabled)." in initial_text
    assert "Memory namespaces: all." not in initial_text
