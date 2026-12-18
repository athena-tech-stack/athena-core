"""Behavioral coverage for strict run-profile wire projection."""

from __future__ import annotations

from uuid import UUID

import pytest

from athena import (
    CodeTransportPolicy,
    ExecutionOverride,
    GateDefinition,
    NodeLaunchPolicyInput,
    PauseGateAction,
    PlacementPolicy,
    RunGateActionParams,
    RunResolutionPolicy,
    RunStatusPredicate,
)
from athena._proto.common.v1 import permissions_pb2 as permissions_pb
from athena._proto.execution.v1 import attempt_pb2 as attempt_pb
from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._proto.run.v1 import run_pb2 as run_pb
from athena.policy_types import message_argument, workflow_launch_policy
from athena.run_profiles import profile_message

SOURCE_RUN_ID = UUID("11111111-2222-4333-8444-555555555555")
ARTIFACT_ID = UUID("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
TRANSCRIPT_ID = UUID("99999999-8888-4777-8666-555555555555")
GATE_ID = UUID("12345678-1234-4234-8234-123456789abc")


def test_workflow_launch_policy_projects_every_execution_control() -> None:
    encoded = workflow_launch_policy(
        **{
            "defaults": {
                "pool_ref": {"scope": "personal", "name": "gpu"},
                "resolution_policy": {
                    "mode": "seed",
                    "from_run": str(SOURCE_RUN_ID),
                    "artifacts": {"checkpoint": str(ARTIFACT_ID)},
                },
                "code_transport": {"mode": "code_bundle"},
                "placement": {
                    "priority": 7,
                    "queue_timeout_s": 60,
                    "system_retry_limit": 2,
                    "block_retry_limit": 1,
                    "max_execution_s": 3600,
                    "runner_reconnect_grace_s": 30,
                    "unschedulable_timeout_s": 120,
                    "backends": ["process", "docker", "kubernetes"],
                },
            },
            "overrides": [
                {
                    "node": "evaluate",
                    "pool_ref": {"scope": "lab", "name": "shared"},
                    "resolution_policy": {"mode": "execute", "artifacts": {}},
                }
            ],
        }
    )
    defaults = encoded.defaults
    assert defaults.pool.scope == attempt_pb.COMPUTE_POOL_SCOPE_PERSONAL
    assert defaults.pool.name == "gpu"
    assert defaults.resolution.mode == attempt_pb.RESOLUTION_MODE_SEED
    assert defaults.resolution.source_run_id == str(SOURCE_RUN_ID)
    assert [
        (seed.output_name, seed.artifact_id) for seed in defaults.resolution.artifacts.entries
    ] == [("checkpoint", str(ARTIFACT_ID))]
    assert defaults.code_transport.mode == attempt_pb.CODE_TRANSPORT_MODE_CODE_BUNDLE
    assert defaults.placement.priority == 7
    assert defaults.placement.queue_timeout_seconds == 60
    assert defaults.placement.system_retry_limit == 2
    assert defaults.placement.block_retry_limit == 1
    assert defaults.placement.max_execution_seconds == 3600
    assert defaults.placement.runner_reconnect_grace_seconds == 30
    assert defaults.placement.unschedulable_timeout_seconds == 120
    assert list(defaults.placement.backends.backends) == [
        attempt_pb.EXECUTION_BACKEND_PROCESS,
        attempt_pb.EXECUTION_BACKEND_DOCKER,
        attempt_pb.EXECUTION_BACKEND_KUBERNETES,
    ]
    override = encoded.overrides[0]
    assert override.node == "evaluate"
    assert override.pool.scope == attempt_pb.COMPUTE_POOL_SCOPE_LAB
    assert override.resolution.mode == attempt_pb.RESOLUTION_MODE_EXECUTE


@pytest.mark.parametrize("mode", ["single_use", "reuse_if_supported"])
def test_removed_worker_policy_is_rejected(mode: str) -> None:
    with pytest.raises(TypeError, match="worker_reuse_policy"):
        workflow_launch_policy(defaults={"worker_reuse_policy": {"mode": mode}})


def test_workflow_launch_policy_accepts_public_typed_policy() -> None:
    encoded = workflow_launch_policy(
        **{"defaults": NodeLaunchPolicyInput(placement=PlacementPolicy(priority=7))}
    )
    assert encoded.defaults.placement.priority == 7
    assert not encoded.defaults.placement.HasField("queue_timeout_seconds")
    assert encoded == workflow_launch_policy(**{"defaults": {"placement": {"priority": 7}}})


def test_sparse_policy_preserves_recursive_omission_and_explicit_null() -> None:
    typed = ExecutionOverride(
        node="train",
        placement=PlacementPolicy(priority=7, max_execution_s=None, backends=None),
        resolution_policy=RunResolutionPolicy(from_run=None, artifacts={}),
        code_transport=CodeTransportPolicy(),
    )
    mapping_policy = {
        "node": "train",
        "placement": {"priority": 7, "max_execution_s": None, "backends": None},
        "resolution_policy": {"from_run": None, "artifacts": {}},
        "code_transport": {},
    }
    encoded = profile_message(**{"execution": {"overrides": [typed]}})
    assert encoded == profile_message(**{"execution": {"overrides": [mapping_policy]}})
    policy = encoded.execution.overrides[0]
    assert policy.placement.WhichOneof("max_execution_setting") == "clear_max_execution"
    assert policy.placement.WhichOneof("backend_selection") == "clear_backends"
    assert not policy.placement.HasField("queue_timeout_seconds")
    assert not policy.placement.HasField("unschedulable_timeout_seconds")
    assert policy.resolution.WhichOneof("source_run") == "clear_source_run"
    assert policy.resolution.HasField("artifacts")
    assert not policy.resolution.HasField("mode")
    assert not policy.code_transport.HasField("mode")


@pytest.mark.parametrize(
    ("field", "wire_field", "value"),
    [
        ("priority", "priority", 101),
        ("queue_timeout_s", "queue_timeout_seconds", 0),
        ("queue_timeout_s", "queue_timeout_seconds", 2**31),
        ("system_retry_limit", "system_retry_limit", 101),
        ("block_retry_limit", "block_retry_limit", 101),
        ("max_execution_s", "max_execution_seconds", 0),
        ("max_execution_s", "max_execution_seconds", 2**31),
        ("runner_reconnect_grace_s", "runner_reconnect_grace_seconds", 86401),
        ("unschedulable_timeout_s", "unschedulable_timeout_seconds", 2**32 - 1),
    ],
)
def test_policy_preserves_supplied_numbers_for_rust_admission(field, wire_field, value):
    typed = PlacementPolicy(**{field: value})
    mapping = workflow_launch_policy(defaults={"placement": {field: value}})
    assert mapping.defaults.placement == typed
    assert getattr(typed, wire_field) == value


@pytest.mark.parametrize("field", ["priority", "queue_timeout_s", "block_retry_limit"])
@pytest.mark.parametrize("value", [-1, True, None, 2**32, 1.5])
def test_policy_rejects_values_unrepresentable_by_its_contract(field, value):
    with pytest.raises((TypeError, ValueError)):
        PlacementPolicy(**{field: value})
    with pytest.raises((TypeError, ValueError)):
        workflow_launch_policy(defaults={"placement": {field: value}})


@pytest.mark.parametrize(
    ("policy", "message"),
    [
        ({"unexpected": {}}, "unexpected"),
        ({"defaults": {"pool_ref": []}}, "ComputePoolRef"),
        ({"defaults": {"pool_ref": {"scope": "cluster", "name": "gpu"}}}, "pool scope"),
        ({"defaults": {"code_transport": {"mode": "checkout"}}}, "code transport"),
        ({"defaults": {"placement": {"priority": True}}}, "priority"),
        ({"defaults": {"placement": {"backends": "docker"}}}, "backends"),
    ],
)
def test_policy_rejects_unknown_fields_and_invalid_argument_shapes(policy, message):
    with pytest.raises((TypeError, ValueError), match=message):
        workflow_launch_policy(**policy)


def test_policy_preserves_identifiers_and_empty_backends_for_rust_admission():
    encoded = workflow_launch_policy(
        defaults={"resolution_policy": {"from_run": "invalid"}, "placement": {"backends": []}}
    )
    assert encoded.defaults.resolution.source_run_id == "invalid"
    assert encoded.defaults.placement.WhichOneof("backend_selection") == "backends"
    assert list(encoded.defaults.placement.backends.backends) == []


@pytest.mark.parametrize(
    ("predicate", "field"),
    [
        ({"type": "attempt_status", "status": "running", "node": "train"}, "attempt_status"),
        ({"type": "attempt_status", "status": "any", "node": ".*"}, "attempt_status"),
        ({"type": "run_status", "status": "succeeded"}, "run_status"),
        ({"type": "run_status", "status": "any"}, "run_status"),
        (
            {
                "type": "metric_threshold",
                "metric": "loss",
                "op": "<=",
                "value": 0.25,
                "node": "train",
            },
            "metric_threshold",
        ),
        (
            {
                "type": "metric_window",
                "metric": "loss",
                "window": 5,
                "reducer": "slope",
                "op": ">",
                "value": -0.01,
                "node": "train",
            },
            "metric_window",
        ),
        ({"type": "gate_ref", "gate_id": str(GATE_ID)}, "gate_reference"),
        (
            {
                "type": "compound",
                "operator": "and",
                "predicates": [
                    {"type": "run_status", "status": "failed"},
                    {
                        "type": "not",
                        "when": {"type": "attempt_status", "status": "killed", "node": ".*"},
                    },
                ],
            },
            "compound",
        ),
    ],
)
def test_gate_predicates_project_to_their_exact_wire_variant(
    predicate: dict[str, object], field: str
) -> None:
    encoded = message_argument(
        {
            "name": f"gate-{field}",
            "predicate": predicate,
            "actions": [{"action": "pause", "action_params": {}}],
        },
        profile_pb.GateDefinition,
        GateDefinition,
    )
    assert encoded.predicate.WhichOneof("predicate") == field


def test_gate_projects_actions_description_and_finite_budget() -> None:
    encoded = message_argument(
        {
            "name": "recover",
            "description": "Pause, hold, kill, and wake selected work.",
            "predicate": {"type": "run_status", "status": "failed"},
            "budget": 3,
            "actions": [
                {"action": "pause", "action_params": {}},
                {"action": "hold", "action_params": {"node": "train|eval"}},
                {"action": "kill", "action_params": {}},
                {"action": "kill", "action_params": {"node": "train"}},
                {
                    "action": "wake",
                    "action_params": {
                        "context": "Inspect the failed run.",
                        "agent_id": str(TRANSCRIPT_ID),
                    },
                },
                {
                    "action": "wake",
                    "action_params": {
                        "context": "Start a recovery turn.",
                        "agent_mode": "new_each",
                        "model_selector": {
                            "model_key": "gemini-3.6-flash",
                            "connection": "managed-google",
                        },
                    },
                },
            ],
        },
        profile_pb.GateDefinition,
        GateDefinition,
    )
    assert encoded.description == "Pause, hold, kill, and wake selected work."
    assert encoded.budget.remaining == 3
    assert encoded.actions[1].hold.node == "train|eval"
    assert encoded.actions[2].kill.WhichOneof("target") == "run"
    assert encoded.actions[3].kill.node == "train"
    assert encoded.actions[4].wake.agent_id == str(TRANSCRIPT_ID)
    assert encoded.actions[5].wake.agent_mode == profile_pb.WAKE_AGENT_MODE_NEW_EACH
    assert encoded.actions[5].wake.model_selector.model_key == "gemini-3.6-flash"
    assert encoded.actions[5].wake.model_selector.connection_name == "managed-google"


@pytest.mark.parametrize("mode", ["ask", "edits", "skip"])
@pytest.mark.parametrize("target", ["new_once", "new_each"])
def test_lazy_wake_approval_policy_survives_sdk_encoding(mode: str, target: str) -> None:
    params = {"context": "Inspect", "agent_mode": target, "approval_mode": mode}
    definition = {
        "name": "inspect",
        "predicate": {"type": "run_status", "status": "failed"},
        "actions": [{"action": "wake", "action_params": params}],
    }
    authored = GateDefinition(**definition)
    encoded = message_argument(authored, profile_pb.GateDefinition, GateDefinition)
    assert (
        encoded.actions[0].wake.approval_mode
        == {
            "ask": permissions_pb.AGENT_APPROVAL_MODE_ASK,
            "edits": permissions_pb.AGENT_APPROVAL_MODE_EDITS,
            "skip": permissions_pb.AGENT_APPROVAL_MODE_SKIP,
        }[mode]
    )
    params.pop("agent_mode")
    params["agent_id"] = str(TRANSCRIPT_ID)
    exact = message_argument(definition, profile_pb.GateDefinition, GateDefinition)
    assert exact.actions[0].wake.agent_id == str(TRANSCRIPT_ID)
    assert exact.actions[0].wake.approval_mode == encoded.actions[0].wake.approval_mode


def test_lazy_wake_authority_survives_sdk_encoding() -> None:
    from athena import AgentAuthority, BuiltInLabRole

    custom_role_id = "11111111-2222-3333-4444-555555555555"
    cases = [
        ("owner", lambda msg: msg.WhichOneof("authority") == "owner"),
        (
            "viewer",
            lambda msg: msg.WhichOneof("authority") == "built_in_role"
            and msg.built_in_role == permissions_pb.BUILT_IN_LAB_ROLE_VIEWER,
        ),
        (
            AgentAuthority.built_in(BuiltInLabRole.EDITOR),
            lambda msg: msg.WhichOneof("authority") == "built_in_role"
            and msg.built_in_role == permissions_pb.BUILT_IN_LAB_ROLE_EDITOR,
        ),
        (
            AgentAuthority.custom(custom_role_id),
            lambda msg: msg.WhichOneof("authority") == "custom_role_id"
            and msg.custom_role_id == custom_role_id,
        ),
    ]
    for authority, check in cases:
        authored = GateDefinition(
            name="inspect",
            predicate={"type": "run_status", "status": "failed"},
            actions=[
                {
                    "action": "wake",
                    "action_params": {
                        "context": "Inspect",
                        "agent_mode": "new_each",
                        "authority": authority,
                    },
                }
            ],
        )
        encoded = message_argument(authored, profile_pb.GateDefinition, GateDefinition)
        assert encoded.actions[0].wake.HasField("authority")
        assert check(encoded.actions[0].wake.authority)


def test_gate_explicit_null_budget_projects_unlimited() -> None:
    encoded = message_argument(
        {
            "name": "always",
            "predicate": {"type": "run_status", "status": "any"},
            "budget": None,
            "actions": [{"action": "pause", "action_params": {}}],
        },
        profile_pb.GateDefinition,
        GateDefinition,
    )
    assert encoded.budget.WhichOneof("budget") == "unlimited"


@pytest.mark.parametrize("action", ["start", "resume", "pause", "hold", "kill"])
def test_run_control_targets_survive_typed_and_wire_projection(action: str) -> None:
    targets = [str(SOURCE_RUN_ID), str(GATE_ID)]
    params: dict[str, object] = {"run_ids": [SOURCE_RUN_ID, GATE_ID]}
    if action == "hold":
        params["node"] = "train"
    definition = {
        "name": "control downstream runs",
        "budget": 1,
        "predicate": {"type": "run_status", "status": "succeeded"},
        "actions": [{"action": action, "action_params": params}],
    }
    authored = GateDefinition(**definition)
    encoded = message_argument(authored, profile_pb.GateDefinition, GateDefinition)
    params["run_ids"] = targets
    assert encoded == message_argument(definition, profile_pb.GateDefinition, GateDefinition)
    assert encoded.actions[0].WhichOneof("action") == action
    control = getattr(encoded.actions[0], action)
    assert list(control.runs.run_ids) == targets
    if action == "kill":
        assert control.WhichOneof("target") == "run"
    elif action == "hold":
        assert control.node == "train"


@pytest.mark.parametrize("targets", [None])
def test_explicit_invalid_run_targets_never_become_source_run_control(targets: object) -> None:
    definition = {
        "name": "ambiguous targets",
        "predicate": {"type": "run_status", "status": "succeeded"},
        "actions": [{"action": "start", "action_params": {"run_ids": targets}}],
    }
    with pytest.raises((TypeError, ValueError)):
        message_argument(definition, profile_pb.GateDefinition, GateDefinition)


@pytest.mark.parametrize("action", ["start", "resume", "pause", "hold", "kill"])
def test_run_selection_preserves_omission_and_explicit_empty_for_rust(action: str) -> None:
    def control(params):
        if action == "hold":
            params = {**params, "node": "train"}
        gate = GateDefinition(
            name="selection",
            predicate=RunStatusPredicate(status="succeeded"),
            actions=[{"action": action, "action_params": params}],
        )
        decoded = profile_pb.GateDefinition.FromString(gate.SerializeToString())
        return getattr(decoded.actions[0], action)

    assert not control({}).HasField("runs")
    empty = control({"run_ids": []})
    assert empty.HasField("runs")
    assert list(empty.runs.run_ids) == []
    explicit = control({"run_ids": [str(SOURCE_RUN_ID)]})
    assert list(explicit.runs.run_ids) == [str(SOURCE_RUN_ID)]


def test_gate_accepts_public_typed_definition() -> None:
    encoded = message_argument(
        GateDefinition(
            name="done",
            predicate=RunStatusPredicate(type="run_status", status="succeeded"),
            actions=[PauseGateAction(action="pause", action_params=RunGateActionParams())],
        ),
        profile_pb.GateDefinition,
        GateDefinition,
    )
    assert encoded.name == "done"
    assert encoded.predicate.run_status.status == run_pb.RUN_STATUS_SUCCEEDED
    assert encoded.actions[0].WhichOneof("action") == "pause"


@pytest.mark.parametrize(
    ("gate", "message"),
    [
        (
            {
                "name": "bad",
                "predicate": {"type": "run_status", "status": "failed"},
                "actions": "pause",
            },
            "actions must be a sequence",
        ),
        ({"name": "bad", "predicate": {"type": "unknown"}, "actions": []}, "unsupported predicate"),
        (
            {
                "name": "bad",
                "predicate": {"type": "compound", "operator": "or", "predicates": "bad"},
                "actions": [],
            },
            "predicates must be a sequence",
        ),
        (
            {
                "name": "bad",
                "predicate": {"type": "run_status", "status": "failed"},
                "actions": [
                    {
                        "action": "wake",
                        "action_params": {
                            "context": "x",
                            "agent_id": str(TRANSCRIPT_ID),
                            "model_selector": {"model_key": "x"},
                        },
                    }
                ],
            },
            "requires a lazy wake target",
        ),
        (
            {
                "name": "bad",
                "predicate": {"type": "run_status", "status": "failed"},
                "actions": [{"action": "restart"}],
            },
            "unsupported action",
        ),
        (
            {
                "name": "bad",
                "predicate": {
                    "type": "metric_threshold",
                    "metric": "loss",
                    "op": ">",
                    "value": float("inf"),
                    "node": ".*",
                },
                "actions": [],
            },
            "must be finite",
        ),
        (
            {
                "name": "bad",
                "predicate": {"type": "run_status", "status": "failed"},
                "budget": -1,
                "actions": [],
            },
            "out of range",
        ),
    ],
)
def test_gate_argument_shapes_and_domain_values(gate: dict[str, object], message: str) -> None:
    if message == "requires a lazy wake target":
        encoded = message_argument(gate, profile_pb.GateDefinition, GateDefinition)
        assert encoded.actions[0].wake.agent_id == str(TRANSCRIPT_ID)
        assert encoded.actions[0].wake.model_selector.model_key == "x"
    elif message == "must be finite":
        encoded = message_argument(gate, profile_pb.GateDefinition, GateDefinition)
        assert encoded.predicate.metric_threshold.threshold == float("inf")
    else:
        with pytest.raises((TypeError, ValueError), match=message):
            message_argument(gate, profile_pb.GateDefinition, GateDefinition)


def test_block_rules_preserve_exact_identity_and_sparse_policy() -> None:
    encoded = workflow_launch_policy(
        **{
            "defaults": {"placement": {"queue_timeout_s": 120}},
            "overrides": [
                {
                    "block": {
                        "repo_url": "https://github.com/acme/repo.git",
                        "block_key": "eval.py:evaluate",
                    },
                    "pool_ref": {"scope": "lab", "name": "evaluation"},
                    "placement": {"max_execution_s": None},
                }
            ],
        }
    )
    rule = encoded.overrides[0]
    assert rule.block.repo_url == "https://github.com/acme/repo.git"
    assert rule.block.block_key == "eval.py:evaluate"
    assert rule.pool.name == "evaluation"
    assert not rule.placement.HasField("queue_timeout_seconds")
    assert rule.placement.WhichOneof("max_execution_setting") == "clear_max_execution"
    assert encoded.defaults.placement.queue_timeout_seconds == 120


@pytest.mark.parametrize(
    "rule",
    [
        {},
        {"repo_url": "repo"},
        {"block_key": "eval.py:run"},
        {"node": None},
        {"node": "run", "repo_url": "repo", "block_key": "eval.py:run"},
        {"repo_url": "repo", "policy": {}},
        {"repo_url": "repo", "block_key": "eval.py:run", "polciy": {}},
    ],
)
def test_block_rule_encoding_rejects_incomplete_or_unknown_fields(rule: dict) -> None:
    with pytest.raises((TypeError, ValueError)):
        workflow_launch_policy(**{"overrides": [rule]})


def test_node_patterns_and_document_order_are_preserved() -> None:
    patterns = ["sweep\\[[0-9]+\\]/train", "sweep\\[0\\]/train", "(?x) train "]
    encoded = workflow_launch_policy(
        **{
            "overrides": [
                ExecutionOverride(node=pattern, placement=PlacementPolicy(priority=index))
                for index, pattern in enumerate(patterns)
            ]
        }
    )
    assert [entry.node for entry in encoded.overrides] == patterns
    assert [entry.placement.priority for entry in encoded.overrides] == [0, 1, 2]


def test_retired_execution_nodes_is_rejected() -> None:
    with pytest.raises(TypeError, match="nodes"):
        workflow_launch_policy(**{"nodes": {"train": {}}})


def test_targets_are_the_same_inline_contract_across_domains() -> None:
    from athena import BlockRef, ConfigOverride, HoldGateActionParams

    block = BlockRef(repo_url="github.com/acme/repo", block_key="train.py:train")
    profile = profile_message(
        **{
            "execution": {"overrides": [ExecutionOverride(block=block)]},
            "config": {
                "overrides": [
                    ConfigOverride(
                        block=block, values={"node": "ordinary config key", "budget": None}
                    ),
                    {"node": "sweep\\[3\\]/train", "values": {"epochs": 7}},
                ]
            },
            "gate_policy": {
                "gates": [
                    {
                        "name": "hold calls",
                        "predicate": {"type": "attempt_status", "block": block, "status": "failed"},
                        "actions": [
                            {
                                "action": "hold",
                                "action_params": HoldGateActionParams(block=block),
                            }
                        ],
                    }
                ]
            },
        }
    )
    expected = profile.execution.overrides[0].block
    assert profile.config_overrides[0].block == expected
    assert profile.gate_policy.gates[0].predicate.attempt_status.block == expected
    assert profile.gate_policy.gates[0].actions[0].hold.block == expected
    assert profile.config_overrides[1].node == "sweep\\[3\\]/train"


@pytest.mark.parametrize(
    "target",
    [
        {},
        {"node": None},
        {"node_id": "train"},
        {"node": "train", "block": {"repo_url": "repo", "block_key": "train.py:train"}},
    ],
)
def test_every_targeted_domain_rejects_missing_or_ambiguous_targets(target: dict) -> None:
    for document in [
        {"execution": {"overrides": [target]}},
        {"config": {"overrides": [{**target, "values": {}}]}},
        {
            "gate_policy": {
                "gates": [
                    {
                        "name": "invalid",
                        "predicate": {"type": "attempt_status", "status": "any", **target},
                        "actions": [{"action": "pause", "action_params": {}}],
                    }
                ]
            }
        },
    ]:
        with pytest.raises((TypeError, ValueError)):
            profile_message(**document)


def test_retired_collections_and_action_targets_fail_explicitly() -> None:
    for document in [
        {"execution": {"blocks": []}},
        {"config": {"nodes": {"train": {}}}},
        {
            "gate_policy": {
                "gates": [
                    {
                        "name": "old hold",
                        "predicate": {"type": "run_status", "status": "any"},
                        "actions": [{"action": "hold", "action_params": {"node_ids": ["train"]}}],
                    }
                ]
            }
        },
    ]:
        with pytest.raises((TypeError, ValueError)):
            profile_message(**document)


def test_saved_profile_selection_encodes_optional_inline_overrides() -> None:
    from athena import RunProfileSpec
    from athena._run_wire import _encode_profile
    from athena.runs import RunProfileSelection

    profile_id = UUID("22222222-3333-4444-8555-666666666666")
    plain = _encode_profile(RunProfileSelection.saved(profile_id))
    assert plain.saved_profile.profile_id == str(profile_id)
    assert not plain.saved_profile.HasField("overrides")

    overrides = RunProfileSpec({"execution": {"defaults": {"placement": {"priority": 9}}}})
    merged = _encode_profile(RunProfileSelection.saved(profile_id, overrides=overrides))
    assert merged.saved_profile.profile_id == str(profile_id)
    assert merged.saved_profile.HasField("overrides")
    assert merged.saved_profile.overrides.execution.defaults.placement.priority == 9
