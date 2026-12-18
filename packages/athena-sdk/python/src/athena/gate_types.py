"""Ergonomic constructors for canonical gate declarations."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any, TypedDict, cast
from urllib.parse import urlsplit
from uuid import UUID

from pydantic import BaseModel
from pydantic.json_schema import GenerateJsonSchema, JsonSchemaValue
from pydantic_core import core_schema

from athena._proto.common.v1 import permissions_pb2 as permissions_pb
from athena._proto.execution.v1 import attempt_pb2 as execution_pb
from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._proto.run.v1 import run_pb2 as run_pb
from athena.policy_types import (
    OMITTED,
    _Omitted,
    enum_argument,
    integer_argument,
    message_argument,
    set_target,
)

GateSpec = profile_pb.GateDefinition
GatePredicate = profile_pb.GatePredicate
GateActionDefinition = profile_pb.GateAction


def _kind(value: str, expected: str) -> None:
    if value != expected:
        raise ValueError(f"expected {expected!r}, got {value!r}")


def _sequence(value: Any, name: str) -> Sequence[Any]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        raise TypeError(f"{name} must be a sequence")
    return value


def _comparison(value: str) -> profile_pb.MetricComparisonOperator:
    comparisons = {
        "<": profile_pb.METRIC_COMPARISON_OPERATOR_LESS_THAN,
        "<=": profile_pb.METRIC_COMPARISON_OPERATOR_LESS_THAN_OR_EQUAL,
        ">": profile_pb.METRIC_COMPARISON_OPERATOR_GREATER_THAN,
        ">=": profile_pb.METRIC_COMPARISON_OPERATOR_GREATER_THAN_OR_EQUAL,
        "==": profile_pb.METRIC_COMPARISON_OPERATOR_EQUAL,
        "!=": profile_pb.METRIC_COMPARISON_OPERATOR_NOT_EQUAL,
    }
    return enum_argument(comparisons, value, "comparison")


def _status_name(value: str, prefix: str) -> str:
    if not isinstance(value, str) or value != value.lower():
        raise ValueError(f"unsupported status {value!r}")
    return prefix + value.upper()


def _number(value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("threshold must be a number")
    return value


def AttemptStatusPredicate(
    *, status: str, node: Any = OMITTED, block: Any = OMITTED, type: str = "attempt_status"
) -> profile_pb.GatePredicate:
    """Match an attempt status for a node pattern or block reference."""
    _kind(type, "attempt_status")
    value = profile_pb.AttemptStatusPredicate()
    set_target(value, node=node, block=block)
    if status == "any":
        value.any.SetInParent()
    else:
        value.status = cast(
            execution_pb.AttemptStatus,
            execution_pb.AttemptStatus.Value(_status_name(status, "ATTEMPT_STATUS_")),
        )
    return profile_pb.GatePredicate(attempt_status=value)


def RunStatusPredicate(*, status: str, type: str = "run_status") -> profile_pb.GatePredicate:
    """Match a Run status, or every status with ``any``."""
    _kind(type, "run_status")
    value = profile_pb.RunStatusPredicate()
    if status == "any":
        value.any.SetInParent()
    else:
        value.status = cast(
            run_pb.RunStatus, run_pb.RunStatus.Value(_status_name(status, "RUN_STATUS_"))
        )
    return profile_pb.GatePredicate(run_status=value)


def MetricThresholdPredicate(
    *,
    metric: str,
    op: str,
    value: float,
    node: Any = OMITTED,
    block: Any = OMITTED,
    type: str = "metric_threshold",
) -> profile_pb.GatePredicate:
    """Compare a target's metric sample with a threshold."""
    _kind(type, "metric_threshold")
    predicate = profile_pb.MetricThresholdPredicate(
        metric_name=metric, operator=_comparison(op), threshold=_number(value)
    )
    set_target(predicate, node=node, block=block)
    return profile_pb.GatePredicate(metric_threshold=predicate)


def MetricWindowPredicate(
    *,
    metric: str,
    window: int,
    reducer: str,
    op: str,
    value: float,
    node: Any = OMITTED,
    block: Any = OMITTED,
    type: str = "metric_window",
) -> profile_pb.GatePredicate:
    """Compare a reduction over a bounded metric window with a threshold."""
    _kind(type, "metric_window")
    reducers = {
        "slope": profile_pb.METRIC_REDUCER_SLOPE,
        "mean": profile_pb.METRIC_REDUCER_MEAN,
        "min": profile_pb.METRIC_REDUCER_MIN,
        "max": profile_pb.METRIC_REDUCER_MAX,
        "std": profile_pb.METRIC_REDUCER_STANDARD_DEVIATION,
    }
    predicate = profile_pb.MetricWindowPredicate(
        metric_name=metric,
        window=integer_argument(window, "window"),
        reducer=enum_argument(reducers, reducer, "metric reducer"),
        operator=_comparison(op),
        threshold=_number(value),
    )
    set_target(predicate, node=node, block=block)
    return profile_pb.GatePredicate(metric_window=predicate)


def GateRefPredicate(*, gate_id: UUID | str, type: str = "gate_ref") -> profile_pb.GatePredicate:
    """Reference a gate at the same audit sequence; Rust admits valid runtime uses."""
    _kind(type, "gate_ref")
    return profile_pb.GatePredicate(
        gate_reference=profile_pb.GateReferencePredicate(gate_id=str(gate_id))
    )


def CompoundPredicate(
    *,
    operator: str,
    predicates: Sequence[profile_pb.GatePredicate | Mapping[str, Any]],
    type: str = "compound",
) -> profile_pb.GatePredicate:
    """Combine child predicates with ``and`` or ``or``."""
    _kind(type, "compound")
    operators = {"and": profile_pb.COMPOUND_OPERATOR_AND, "or": profile_pb.COMPOUND_OPERATOR_OR}
    return profile_pb.GatePredicate(
        compound=profile_pb.CompoundPredicate(
            operator=enum_argument(operators, operator, "compound operator"),
            predicates=[gate_predicate(item) for item in _sequence(predicates, "predicates")],
        )
    )


def NotPredicate(
    *, when: profile_pb.GatePredicate | Mapping[str, Any], type: str = "not"
) -> profile_pb.GatePredicate:
    """Negate one predicate."""
    _kind(type, "not")
    result = profile_pb.GatePredicate()
    getattr(result, "not").predicate.CopyFrom(gate_predicate(when))
    return result


def gate_predicate(value: profile_pb.GatePredicate | Mapping[str, Any]) -> profile_pb.GatePredicate:
    if isinstance(value, profile_pb.GatePredicate):
        return value
    if not isinstance(value, Mapping):
        raise TypeError("predicate must be a GatePredicate or keyword mapping")
    constructors = {
        "attempt_status": AttemptStatusPredicate,
        "run_status": RunStatusPredicate,
        "metric_threshold": MetricThresholdPredicate,
        "metric_window": MetricWindowPredicate,
        "gate_ref": GateRefPredicate,
        "compound": CompoundPredicate,
        "not": NotPredicate,
    }
    kind = value.get("type")
    if kind not in constructors:
        raise ValueError(f"unsupported predicate {kind!r}")
    return constructors[kind](**value)


class RunGateActionParams(TypedDict, total=False):
    """Select Run IDs, or omit them to target the source Run."""

    run_ids: Sequence[UUID | str]


def _run_targets(
    *, run_ids: Sequence[UUID | str] | _Omitted = OMITTED
) -> profile_pb.GateRunTargets | None:
    if isinstance(run_ids, _Omitted):
        return None
    return profile_pb.GateRunTargets(run_ids=[str(item) for item in _sequence(run_ids, "run_ids")])


def HoldGateActionParams(
    *,
    node: Any = OMITTED,
    block: Any = OMITTED,
    run_ids: Sequence[UUID | str] | _Omitted = OMITTED,
) -> profile_pb.HoldGateAction:
    """Hold matching nodes materialized when the gate fires."""
    result = profile_pb.HoldGateAction(runs=_run_targets(run_ids=run_ids))
    set_target(result, node=node, block=block)
    return result


def KillGateActionParams(
    *,
    node: Any = OMITTED,
    block: Any = OMITTED,
    run_ids: Sequence[UUID | str] | _Omitted = OMITTED,
) -> profile_pb.KillGateAction:
    """Kill a Run or its matching materialized nodes."""
    result = profile_pb.KillGateAction(runs=_run_targets(run_ids=run_ids))
    if isinstance(node, _Omitted) and isinstance(block, _Omitted):
        result.run.SetInParent()
    else:
        set_target(result, node=node, block=block)
    return result


def WakeModelSelector(
    *, model_key: str, connection: str | None = None
) -> profile_pb.WakeModelSelector:
    """Select a semantic model and optional serving connection for a lazy wake."""
    return profile_pb.WakeModelSelector(model_key=model_key, connection_name=connection)


def _wake_authority(value: Any) -> permissions_pb.AgentAuthority:
    if isinstance(value, permissions_pb.AgentAuthority):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized == "owner":
            return permissions_pb.AgentAuthority(owner=permissions_pb.AgentOwnerAuthority())
        roles = {
            "admin": permissions_pb.BUILT_IN_LAB_ROLE_ADMIN,
            "editor": permissions_pb.BUILT_IN_LAB_ROLE_EDITOR,
            "viewer": permissions_pb.BUILT_IN_LAB_ROLE_VIEWER,
        }
        return permissions_pb.AgentAuthority(
            built_in_role=enum_argument(roles, normalized, "wake Agent role")
        )
    kind = getattr(value, "kind", None)
    if kind == "owner":
        return permissions_pb.AgentAuthority(owner=permissions_pb.AgentOwnerAuthority())
    if kind in ("built_in_role", "built_in"):
        built_in = getattr(value, "built_in_role", None)
        return _wake_authority(getattr(built_in, "value", built_in))
    if kind in ("custom_role", "custom"):
        custom_id = getattr(value, "custom_role_id", None)
        if custom_id is None:
            raise ValueError("custom AgentAuthority requires custom_role_id")
        return permissions_pb.AgentAuthority(custom_role_id=str(custom_id))
    if isinstance(value, Mapping):
        mapping_kind = value.get("kind")
        if mapping_kind == "owner":
            return permissions_pb.AgentAuthority(owner=permissions_pb.AgentOwnerAuthority())
        if mapping_kind == "lab_role":
            role = value.get("role")
            if isinstance(role, Mapping):
                if role.get("kind") == "built_in":
                    return _wake_authority(role.get("role"))
                if role.get("kind") == "custom" and role.get("role_id") is not None:
                    return permissions_pb.AgentAuthority(custom_role_id=str(role["role_id"]))
        raise ValueError(f"unsupported wake Agent authority mapping: {value!r}")
    raise TypeError(f"unsupported wake Agent authority: {value!r}")


class _ReviewSchema(GenerateJsonSchema):
    def model_fields_schema(self, schema: core_schema.ModelFieldsSchema) -> JsonSchemaValue:
        # Check each nested model at schema generation, before a pause can become durable.
        for name, field in schema["fields"].items():
            if field.get("validation_alias", name) != field.get("serialization_alias", name):
                raise ValueError(
                    f"Review field {name!r} requires matching validation and serialization aliases"
                )
        return super().model_fields_schema(schema)


def _encode_exact_json(value: Any) -> str:
    """Serialize JSON values with finite Decimals emitted as exact JSON numbers."""
    if value is None or isinstance(value, (bool, int, str)):
        return json.dumps(value, allow_nan=False)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Out of range float values are not JSON compliant")
        return json.dumps(value, allow_nan=False)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Out of range Decimal values are not JSON compliant")
        return str(value)
    if isinstance(value, Mapping):
        for key in value:
            if not isinstance(key, str):
                raise TypeError(f"JSON object keys must be str, not {type(key).__name__}")
        parts = [f"{json.dumps(key)}:{_encode_exact_json(value[key])}" for key in sorted(value)]
        return "{" + ",".join(parts) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(_encode_exact_json(item) for item in value) + "]"
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def _require_finite_numbers(value: Any) -> None:
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Out of range float values are not JSON compliant")
    elif isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Out of range Decimal values are not JSON compliant")
    elif isinstance(value, Mapping):
        for item in value.values():
            _require_finite_numbers(item)
    elif isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            _require_finite_numbers(item)


def serialize_review_input(value: Mapping[str, Any] | BaseModel | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, BaseModel):
        _require_finite_numbers(value.model_dump(mode="python"))
        return value.model_dump_json(by_alias=True, round_trip=True)
    if isinstance(value, Mapping):
        return _encode_exact_json(value)
    raise TypeError("input must be a mapping, Pydantic BaseModel, or None")


def serialize_input_schema(
    input_schema: Mapping[str, Any] | type[BaseModel] | None,
) -> str | None:
    """Serialize a JSON Schema mapping or Pydantic BaseModel subclass to canonical JSON."""
    if input_schema is None:
        return None
    if isinstance(input_schema, type) and issubclass(input_schema, BaseModel):
        schema_dict: Mapping[str, Any] = input_schema.model_json_schema(
            mode="validation", by_alias=True, schema_generator=_ReviewSchema
        )
    elif isinstance(input_schema, Mapping):
        schema_dict = input_schema
    else:
        raise TypeError(
            "input_schema must be a JSON Schema mapping, a Pydantic BaseModel subclass, or None"
        )
    return _encode_exact_json(schema_dict)


def WakeGateActionParams(
    *,
    context: str,
    agent_id: UUID | str | None = None,
    agent_mode: str | None = None,
    model_selector: profile_pb.WakeModelSelector | Mapping[str, Any] | None = None,
    approval_mode: str | None = None,
    authority: Any | None = None,
    memory_namespaces: Sequence[str] | None = None,
) -> profile_pb.WakeGateAction:
    """Declare an exact or lazy Agent wake; Rust owns admission and privacy rules."""
    if agent_id is not None and agent_mode is not None:
        raise ValueError("supply exactly one agent_id or agent_mode")
    normalized_namespaces: list[str] = []
    for item in _sequence(
        () if memory_namespaces is None else memory_namespaces, "memory_namespaces"
    ):
        if not isinstance(item, str) or not item.strip() or item != item.strip():
            raise ValueError("memory_namespaces entries must be non-empty trimmed strings")
        normalized_namespaces.append(item)
    result = profile_pb.WakeGateAction(
        context=context,
        model_selector=message_argument(
            model_selector, profile_pb.WakeModelSelector, WakeModelSelector
        )
        if model_selector is not None
        else None,
        memory_namespaces=permissions_pb.MemoryNamespaces(names=normalized_namespaces)
        if memory_namespaces is not None
        else None,
    )
    if agent_id is not None:
        result.agent_id = str(agent_id)
    if agent_mode is not None:
        modes = {
            "new_once": profile_pb.WAKE_AGENT_MODE_NEW_ONCE,
            "new_each": profile_pb.WAKE_AGENT_MODE_NEW_EACH,
        }
        result.agent_mode = enum_argument(modes, agent_mode, "wake Agent mode")
    if approval_mode is not None:
        result.approval_mode = cast(
            permissions_pb.AgentApprovalMode,
            permissions_pb.AgentApprovalMode.Value(
                _status_name(approval_mode, "AGENT_APPROVAL_MODE_")
            ),
        )
    if authority is not None:
        result.authority.CopyFrom(_wake_authority(authority))
    return result


def StartGateAction(
    *, action: str = "start", action_params: RunGateActionParams | _Omitted = OMITTED
) -> profile_pb.GateAction:
    """Start the source Run or an explicitly supplied set of Runs."""
    _kind(action, "start")
    return profile_pb.GateAction(
        start=profile_pb.StartGateAction(runs=_control_targets(action_params))
    )


def ResumeGateAction(
    *, action: str = "resume", action_params: RunGateActionParams | _Omitted = OMITTED
) -> profile_pb.GateAction:
    """Resume the source Run or an explicitly supplied set of Runs."""
    _kind(action, "resume")
    return profile_pb.GateAction(
        resume=profile_pb.ResumeGateAction(runs=_control_targets(action_params))
    )


def PauseGateAction(
    *, action: str = "pause", action_params: RunGateActionParams | _Omitted = OMITTED
) -> profile_pb.GateAction:
    """Pause the source Run or an explicitly supplied set of Runs."""
    _kind(action, "pause")
    return profile_pb.GateAction(
        pause=profile_pb.PauseGateAction(runs=_control_targets(action_params))
    )


def _control_targets(params: RunGateActionParams | _Omitted) -> profile_pb.GateRunTargets | None:
    if isinstance(params, _Omitted):
        return None
    if not isinstance(params, Mapping):
        raise TypeError("action_params must be keyword arguments")
    unknown = set(params) - {"run_ids"}
    if unknown:
        raise TypeError(f"unknown Run action arguments: {sorted(unknown)}")
    return _run_targets(**params)


def HoldGateAction(
    *, action_params: profile_pb.HoldGateAction | Mapping[str, Any], action: str = "hold"
) -> profile_pb.GateAction:
    """Hold matching nodes in the selected Runs."""
    _kind(action, "hold")
    return profile_pb.GateAction(
        hold=message_argument(action_params, profile_pb.HoldGateAction, HoldGateActionParams)
    )


def KillGateAction(
    *,
    action_params: profile_pb.KillGateAction | Mapping[str, Any] | _Omitted = OMITTED,
    action: str = "kill",
) -> profile_pb.GateAction:
    """Kill the selected Runs or matching nodes."""
    _kind(action, "kill")
    return profile_pb.GateAction(
        kill=KillGateActionParams()
        if isinstance(action_params, _Omitted)
        else message_argument(action_params, profile_pb.KillGateAction, KillGateActionParams)
    )


def WakeGateAction(
    *, action_params: profile_pb.WakeGateAction | Mapping[str, Any], action: str = "wake"
) -> profile_pb.GateAction:
    """Enqueue private Agent work through the server's wake authority."""
    _kind(action, "wake")
    return profile_pb.GateAction(
        wake=message_argument(action_params, profile_pb.WakeGateAction, WakeGateActionParams)
    )


def WebhookGateAction(
    url: str | None = None,
    secret_ref: str | None = None,
    *,
    action: str = "webhook",
    action_params: profile_pb.WebhookGateAction | Mapping[str, Any] | _Omitted = OMITTED,
) -> profile_pb.GateAction:
    """Deliver a webhook notification when the gate fires."""
    _kind(action, "webhook")
    if not isinstance(action_params, _Omitted):
        if url is not None or secret_ref is not None:
            raise ValueError("pass either url/secret_ref or action_params, not both")
        if isinstance(action_params, profile_pb.WebhookGateAction):
            webhook = action_params
        elif isinstance(action_params, Mapping):
            unknown = set(action_params) - {"url", "secret_ref"}
            if unknown:
                raise TypeError(f"unknown webhook action arguments: {sorted(unknown)}")
            raw_url = action_params.get("url")
            if not isinstance(raw_url, str) or not raw_url.strip():
                raise ValueError("webhook url must be a non-empty string")
            raw_secret = action_params.get("secret_ref")
            if raw_secret is not None and (
                not isinstance(raw_secret, str) or not raw_secret.strip()
            ):
                raise ValueError("webhook secret_ref must be a non-empty string")
            webhook = profile_pb.WebhookGateAction(url=raw_url, secret_ref=raw_secret)
        else:
            raise TypeError("action_params must be a WebhookGateAction or keyword mapping")
    else:
        if not isinstance(url, str) or not url.strip():
            raise ValueError("webhook url must be a non-empty string")
        if secret_ref is not None and (not isinstance(secret_ref, str) or not secret_ref.strip()):
            raise ValueError("webhook secret_ref must be a non-empty string")
        webhook = profile_pb.WebhookGateAction(url=url, secret_ref=secret_ref)
    destination = urlsplit(webhook.url.strip())
    if destination.scheme != "https" or not destination.hostname:
        raise ValueError("webhook URL must be an absolute HTTPS URL")
    if webhook.HasField("secret_ref") and not webhook.secret_ref.strip():
        raise ValueError("webhook secret_ref must be a non-empty string")
    return profile_pb.GateAction(webhook=webhook)


def gate_action(value: profile_pb.GateAction | Mapping[str, Any]) -> profile_pb.GateAction:
    if isinstance(value, profile_pb.GateAction):
        return value
    if not isinstance(value, Mapping):
        raise TypeError("action must be a GateAction or keyword mapping")
    constructors = {
        "start": StartGateAction,
        "resume": ResumeGateAction,
        "pause": PauseGateAction,
        "hold": HoldGateAction,
        "kill": KillGateAction,
        "wake": WakeGateAction,
        "webhook": WebhookGateAction,
    }
    kind = value.get("action")
    if kind not in constructors:
        raise ValueError(f"unsupported action {kind!r}")
    return constructors[kind](**value)


def GateDefinition(
    *,
    name: str,
    predicate: profile_pb.GatePredicate | Mapping[str, Any],
    actions: Sequence[profile_pb.GateAction | Mapping[str, Any]],
    description: str | None = None,
    budget: int | None | _Omitted = OMITTED,
    input_schema: Mapping[str, Any] | type[BaseModel] | None = None,
) -> GateSpec:
    """Declare a gate. Omitted budget uses the server default; ``None`` is unlimited."""
    result = profile_pb.GateDefinition(
        name=name,
        description=description,
        predicate=gate_predicate(predicate),
        actions=[gate_action(value) for value in _sequence(actions, "actions")],
    )
    if not isinstance(budget, _Omitted):
        if budget is None:
            result.budget.unlimited.SetInParent()
        else:
            result.budget.remaining = integer_argument(budget, "budget")
    schema_json = serialize_input_schema(input_schema)
    if schema_json is not None:
        result.input_schema_json = schema_json
    return result
