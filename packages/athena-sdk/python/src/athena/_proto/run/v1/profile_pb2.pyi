import datetime

from athena._proto.common.v1 import permissions_pb2 as _permissions_pb2
from athena._proto.execution.v1 import attempt_pb2 as _attempt_pb2
from athena._proto.run.v1 import run_pb2 as _run_pb2
from athena._proto.value.v1 import value_pb2 as _value_pb2
from athena._proto.workflow.v1 import workflow_pb2 as _workflow_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class GateActionKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    GATE_ACTION_KIND_UNSPECIFIED: _ClassVar[GateActionKind]
    GATE_ACTION_KIND_PAUSE: _ClassVar[GateActionKind]
    GATE_ACTION_KIND_HOLD: _ClassVar[GateActionKind]
    GATE_ACTION_KIND_KILL: _ClassVar[GateActionKind]
    GATE_ACTION_KIND_WAKE: _ClassVar[GateActionKind]
    GATE_ACTION_KIND_START: _ClassVar[GateActionKind]
    GATE_ACTION_KIND_RESUME: _ClassVar[GateActionKind]
    GATE_ACTION_KIND_WEBHOOK: _ClassVar[GateActionKind]

class GateSource(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    GATE_SOURCE_UNSPECIFIED: _ClassVar[GateSource]
    GATE_SOURCE_PROFILE: _ClassVar[GateSource]
    GATE_SOURCE_RUNTIME: _ClassVar[GateSource]

class WakeAgentMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    WAKE_AGENT_MODE_UNSPECIFIED: _ClassVar[WakeAgentMode]
    WAKE_AGENT_MODE_EXACT: _ClassVar[WakeAgentMode]
    WAKE_AGENT_MODE_NEW_ONCE: _ClassVar[WakeAgentMode]
    WAKE_AGENT_MODE_NEW_EACH: _ClassVar[WakeAgentMode]

class MetricComparisonOperator(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    METRIC_COMPARISON_OPERATOR_UNSPECIFIED: _ClassVar[MetricComparisonOperator]
    METRIC_COMPARISON_OPERATOR_LESS_THAN: _ClassVar[MetricComparisonOperator]
    METRIC_COMPARISON_OPERATOR_LESS_THAN_OR_EQUAL: _ClassVar[MetricComparisonOperator]
    METRIC_COMPARISON_OPERATOR_GREATER_THAN: _ClassVar[MetricComparisonOperator]
    METRIC_COMPARISON_OPERATOR_GREATER_THAN_OR_EQUAL: _ClassVar[MetricComparisonOperator]
    METRIC_COMPARISON_OPERATOR_EQUAL: _ClassVar[MetricComparisonOperator]
    METRIC_COMPARISON_OPERATOR_NOT_EQUAL: _ClassVar[MetricComparisonOperator]

class MetricReducer(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    METRIC_REDUCER_UNSPECIFIED: _ClassVar[MetricReducer]
    METRIC_REDUCER_SLOPE: _ClassVar[MetricReducer]
    METRIC_REDUCER_MEAN: _ClassVar[MetricReducer]
    METRIC_REDUCER_MIN: _ClassVar[MetricReducer]
    METRIC_REDUCER_MAX: _ClassVar[MetricReducer]
    METRIC_REDUCER_STANDARD_DEVIATION: _ClassVar[MetricReducer]

class CompoundOperator(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COMPOUND_OPERATOR_UNSPECIFIED: _ClassVar[CompoundOperator]
    COMPOUND_OPERATOR_AND: _ClassVar[CompoundOperator]
    COMPOUND_OPERATOR_OR: _ClassVar[CompoundOperator]
GATE_ACTION_KIND_UNSPECIFIED: GateActionKind
GATE_ACTION_KIND_PAUSE: GateActionKind
GATE_ACTION_KIND_HOLD: GateActionKind
GATE_ACTION_KIND_KILL: GateActionKind
GATE_ACTION_KIND_WAKE: GateActionKind
GATE_ACTION_KIND_START: GateActionKind
GATE_ACTION_KIND_RESUME: GateActionKind
GATE_ACTION_KIND_WEBHOOK: GateActionKind
GATE_SOURCE_UNSPECIFIED: GateSource
GATE_SOURCE_PROFILE: GateSource
GATE_SOURCE_RUNTIME: GateSource
WAKE_AGENT_MODE_UNSPECIFIED: WakeAgentMode
WAKE_AGENT_MODE_EXACT: WakeAgentMode
WAKE_AGENT_MODE_NEW_ONCE: WakeAgentMode
WAKE_AGENT_MODE_NEW_EACH: WakeAgentMode
METRIC_COMPARISON_OPERATOR_UNSPECIFIED: MetricComparisonOperator
METRIC_COMPARISON_OPERATOR_LESS_THAN: MetricComparisonOperator
METRIC_COMPARISON_OPERATOR_LESS_THAN_OR_EQUAL: MetricComparisonOperator
METRIC_COMPARISON_OPERATOR_GREATER_THAN: MetricComparisonOperator
METRIC_COMPARISON_OPERATOR_GREATER_THAN_OR_EQUAL: MetricComparisonOperator
METRIC_COMPARISON_OPERATOR_EQUAL: MetricComparisonOperator
METRIC_COMPARISON_OPERATOR_NOT_EQUAL: MetricComparisonOperator
METRIC_REDUCER_UNSPECIFIED: MetricReducer
METRIC_REDUCER_SLOPE: MetricReducer
METRIC_REDUCER_MEAN: MetricReducer
METRIC_REDUCER_MIN: MetricReducer
METRIC_REDUCER_MAX: MetricReducer
METRIC_REDUCER_STANDARD_DEVIATION: MetricReducer
COMPOUND_OPERATOR_UNSPECIFIED: CompoundOperator
COMPOUND_OPERATOR_AND: CompoundOperator
COMPOUND_OPERATOR_OR: CompoundOperator

class AnyStatus(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AttemptStatusPredicate(_message.Message):
    __slots__ = ("status", "any", "node", "block")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    ANY_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    status: _attempt_pb2.AttemptStatus
    any: AnyStatus
    node: str
    block: _workflow_pb2.BlockRef
    def __init__(self, status: _Optional[_Union[_attempt_pb2.AttemptStatus, str]] = ..., any: _Optional[_Union[AnyStatus, _Mapping]] = ..., node: _Optional[str] = ..., block: _Optional[_Union[_workflow_pb2.BlockRef, _Mapping]] = ...) -> None: ...

class RunStatusPredicate(_message.Message):
    __slots__ = ("status", "any")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    ANY_FIELD_NUMBER: _ClassVar[int]
    status: _run_pb2.RunStatus
    any: AnyStatus
    def __init__(self, status: _Optional[_Union[_run_pb2.RunStatus, str]] = ..., any: _Optional[_Union[AnyStatus, _Mapping]] = ...) -> None: ...

class MetricThresholdPredicate(_message.Message):
    __slots__ = ("metric_name", "operator", "threshold", "node", "block")
    METRIC_NAME_FIELD_NUMBER: _ClassVar[int]
    OPERATOR_FIELD_NUMBER: _ClassVar[int]
    THRESHOLD_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    metric_name: str
    operator: MetricComparisonOperator
    threshold: float
    node: str
    block: _workflow_pb2.BlockRef
    def __init__(self, metric_name: _Optional[str] = ..., operator: _Optional[_Union[MetricComparisonOperator, str]] = ..., threshold: _Optional[float] = ..., node: _Optional[str] = ..., block: _Optional[_Union[_workflow_pb2.BlockRef, _Mapping]] = ...) -> None: ...

class MetricWindowPredicate(_message.Message):
    __slots__ = ("metric_name", "window", "reducer", "operator", "threshold", "node", "block")
    METRIC_NAME_FIELD_NUMBER: _ClassVar[int]
    WINDOW_FIELD_NUMBER: _ClassVar[int]
    REDUCER_FIELD_NUMBER: _ClassVar[int]
    OPERATOR_FIELD_NUMBER: _ClassVar[int]
    THRESHOLD_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    metric_name: str
    window: int
    reducer: MetricReducer
    operator: MetricComparisonOperator
    threshold: float
    node: str
    block: _workflow_pb2.BlockRef
    def __init__(self, metric_name: _Optional[str] = ..., window: _Optional[int] = ..., reducer: _Optional[_Union[MetricReducer, str]] = ..., operator: _Optional[_Union[MetricComparisonOperator, str]] = ..., threshold: _Optional[float] = ..., node: _Optional[str] = ..., block: _Optional[_Union[_workflow_pb2.BlockRef, _Mapping]] = ...) -> None: ...

class GateReferencePredicate(_message.Message):
    __slots__ = ("gate_id",)
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    gate_id: str
    def __init__(self, gate_id: _Optional[str] = ...) -> None: ...

class CompoundPredicate(_message.Message):
    __slots__ = ("operator", "predicates")
    OPERATOR_FIELD_NUMBER: _ClassVar[int]
    PREDICATES_FIELD_NUMBER: _ClassVar[int]
    operator: CompoundOperator
    predicates: _containers.RepeatedCompositeFieldContainer[GatePredicate]
    def __init__(self, operator: _Optional[_Union[CompoundOperator, str]] = ..., predicates: _Optional[_Iterable[_Union[GatePredicate, _Mapping]]] = ...) -> None: ...

class NotPredicate(_message.Message):
    __slots__ = ("predicate",)
    PREDICATE_FIELD_NUMBER: _ClassVar[int]
    predicate: GatePredicate
    def __init__(self, predicate: _Optional[_Union[GatePredicate, _Mapping]] = ...) -> None: ...

class GatePredicate(_message.Message):
    __slots__ = ("attempt_status", "run_status", "metric_threshold", "metric_window", "gate_reference", "compound")
    ATTEMPT_STATUS_FIELD_NUMBER: _ClassVar[int]
    RUN_STATUS_FIELD_NUMBER: _ClassVar[int]
    METRIC_THRESHOLD_FIELD_NUMBER: _ClassVar[int]
    METRIC_WINDOW_FIELD_NUMBER: _ClassVar[int]
    GATE_REFERENCE_FIELD_NUMBER: _ClassVar[int]
    COMPOUND_FIELD_NUMBER: _ClassVar[int]
    NOT_FIELD_NUMBER: _ClassVar[int]
    attempt_status: AttemptStatusPredicate
    run_status: RunStatusPredicate
    metric_threshold: MetricThresholdPredicate
    metric_window: MetricWindowPredicate
    gate_reference: GateReferencePredicate
    compound: CompoundPredicate
    def __init__(self, attempt_status: _Optional[_Union[AttemptStatusPredicate, _Mapping]] = ..., run_status: _Optional[_Union[RunStatusPredicate, _Mapping]] = ..., metric_threshold: _Optional[_Union[MetricThresholdPredicate, _Mapping]] = ..., metric_window: _Optional[_Union[MetricWindowPredicate, _Mapping]] = ..., gate_reference: _Optional[_Union[GateReferencePredicate, _Mapping]] = ..., compound: _Optional[_Union[CompoundPredicate, _Mapping]] = ..., **kwargs) -> None: ...

class GateRunTargets(_message.Message):
    __slots__ = ("run_ids",)
    RUN_IDS_FIELD_NUMBER: _ClassVar[int]
    run_ids: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, run_ids: _Optional[_Iterable[str]] = ...) -> None: ...

class StartGateAction(_message.Message):
    __slots__ = ("runs",)
    RUNS_FIELD_NUMBER: _ClassVar[int]
    runs: GateRunTargets
    def __init__(self, runs: _Optional[_Union[GateRunTargets, _Mapping]] = ...) -> None: ...

class ResumeGateAction(_message.Message):
    __slots__ = ("runs",)
    RUNS_FIELD_NUMBER: _ClassVar[int]
    runs: GateRunTargets
    def __init__(self, runs: _Optional[_Union[GateRunTargets, _Mapping]] = ...) -> None: ...

class PauseGateAction(_message.Message):
    __slots__ = ("runs",)
    RUNS_FIELD_NUMBER: _ClassVar[int]
    runs: GateRunTargets
    def __init__(self, runs: _Optional[_Union[GateRunTargets, _Mapping]] = ...) -> None: ...

class HoldGateAction(_message.Message):
    __slots__ = ("runs", "node", "block")
    RUNS_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    runs: GateRunTargets
    node: str
    block: _workflow_pb2.BlockRef
    def __init__(self, runs: _Optional[_Union[GateRunTargets, _Mapping]] = ..., node: _Optional[str] = ..., block: _Optional[_Union[_workflow_pb2.BlockRef, _Mapping]] = ...) -> None: ...

class KillGateAction(_message.Message):
    __slots__ = ("runs", "run", "node", "block")
    RUNS_FIELD_NUMBER: _ClassVar[int]
    RUN_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    runs: GateRunTargets
    run: KillRun
    node: str
    block: _workflow_pb2.BlockRef
    def __init__(self, runs: _Optional[_Union[GateRunTargets, _Mapping]] = ..., run: _Optional[_Union[KillRun, _Mapping]] = ..., node: _Optional[str] = ..., block: _Optional[_Union[_workflow_pb2.BlockRef, _Mapping]] = ...) -> None: ...

class KillRun(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class WakeModelSelector(_message.Message):
    __slots__ = ("model_key", "connection_name")
    MODEL_KEY_FIELD_NUMBER: _ClassVar[int]
    CONNECTION_NAME_FIELD_NUMBER: _ClassVar[int]
    model_key: str
    connection_name: str
    def __init__(self, model_key: _Optional[str] = ..., connection_name: _Optional[str] = ...) -> None: ...

class WakeGateAction(_message.Message):
    __slots__ = ("context", "agent_id", "agent_mode", "model_selector", "approval_mode", "authority", "memory_namespaces")
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_MODE_FIELD_NUMBER: _ClassVar[int]
    MODEL_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    APPROVAL_MODE_FIELD_NUMBER: _ClassVar[int]
    AUTHORITY_FIELD_NUMBER: _ClassVar[int]
    MEMORY_NAMESPACES_FIELD_NUMBER: _ClassVar[int]
    context: str
    agent_id: str
    agent_mode: WakeAgentMode
    model_selector: WakeModelSelector
    approval_mode: _permissions_pb2.AgentApprovalMode
    authority: _permissions_pb2.AgentAuthority
    memory_namespaces: _permissions_pb2.MemoryNamespaces
    def __init__(self, context: _Optional[str] = ..., agent_id: _Optional[str] = ..., agent_mode: _Optional[_Union[WakeAgentMode, str]] = ..., model_selector: _Optional[_Union[WakeModelSelector, _Mapping]] = ..., approval_mode: _Optional[_Union[_permissions_pb2.AgentApprovalMode, str]] = ..., authority: _Optional[_Union[_permissions_pb2.AgentAuthority, _Mapping]] = ..., memory_namespaces: _Optional[_Union[_permissions_pb2.MemoryNamespaces, _Mapping]] = ...) -> None: ...

class WebhookGateAction(_message.Message):
    __slots__ = ("url", "secret_ref")
    URL_FIELD_NUMBER: _ClassVar[int]
    SECRET_REF_FIELD_NUMBER: _ClassVar[int]
    url: str
    secret_ref: str
    def __init__(self, url: _Optional[str] = ..., secret_ref: _Optional[str] = ...) -> None: ...

class GateAction(_message.Message):
    __slots__ = ("pause", "hold", "kill", "wake", "start", "resume", "webhook")
    PAUSE_FIELD_NUMBER: _ClassVar[int]
    HOLD_FIELD_NUMBER: _ClassVar[int]
    KILL_FIELD_NUMBER: _ClassVar[int]
    WAKE_FIELD_NUMBER: _ClassVar[int]
    START_FIELD_NUMBER: _ClassVar[int]
    RESUME_FIELD_NUMBER: _ClassVar[int]
    WEBHOOK_FIELD_NUMBER: _ClassVar[int]
    pause: PauseGateAction
    hold: HoldGateAction
    kill: KillGateAction
    wake: WakeGateAction
    start: StartGateAction
    resume: ResumeGateAction
    webhook: WebhookGateAction
    def __init__(self, pause: _Optional[_Union[PauseGateAction, _Mapping]] = ..., hold: _Optional[_Union[HoldGateAction, _Mapping]] = ..., kill: _Optional[_Union[KillGateAction, _Mapping]] = ..., wake: _Optional[_Union[WakeGateAction, _Mapping]] = ..., start: _Optional[_Union[StartGateAction, _Mapping]] = ..., resume: _Optional[_Union[ResumeGateAction, _Mapping]] = ..., webhook: _Optional[_Union[WebhookGateAction, _Mapping]] = ...) -> None: ...

class UnlimitedGateBudget(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class GateBudget(_message.Message):
    __slots__ = ("unlimited", "remaining")
    UNLIMITED_FIELD_NUMBER: _ClassVar[int]
    REMAINING_FIELD_NUMBER: _ClassVar[int]
    unlimited: UnlimitedGateBudget
    remaining: int
    def __init__(self, unlimited: _Optional[_Union[UnlimitedGateBudget, _Mapping]] = ..., remaining: _Optional[int] = ...) -> None: ...

class GateDefinition(_message.Message):
    __slots__ = ("name", "description", "predicate", "actions", "budget", "input_schema_json")
    NAME_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    PREDICATE_FIELD_NUMBER: _ClassVar[int]
    ACTIONS_FIELD_NUMBER: _ClassVar[int]
    BUDGET_FIELD_NUMBER: _ClassVar[int]
    INPUT_SCHEMA_JSON_FIELD_NUMBER: _ClassVar[int]
    name: str
    description: str
    predicate: GatePredicate
    actions: _containers.RepeatedCompositeFieldContainer[GateAction]
    budget: GateBudget
    input_schema_json: str
    def __init__(self, name: _Optional[str] = ..., description: _Optional[str] = ..., predicate: _Optional[_Union[GatePredicate, _Mapping]] = ..., actions: _Optional[_Iterable[_Union[GateAction, _Mapping]]] = ..., budget: _Optional[_Union[GateBudget, _Mapping]] = ..., input_schema_json: _Optional[str] = ...) -> None: ...

class ConfigOverride(_message.Message):
    __slots__ = ("node", "block", "values")
    NODE_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    node: str
    block: _workflow_pb2.BlockRef
    values: _value_pb2.Value
    def __init__(self, node: _Optional[str] = ..., block: _Optional[_Union[_workflow_pb2.BlockRef, _Mapping]] = ..., values: _Optional[_Union[_value_pb2.Value, _Mapping]] = ...) -> None: ...

class GatePolicy(_message.Message):
    __slots__ = ("gates",)
    GATES_FIELD_NUMBER: _ClassVar[int]
    gates: _containers.RepeatedCompositeFieldContainer[GateDefinition]
    def __init__(self, gates: _Optional[_Iterable[_Union[GateDefinition, _Mapping]]] = ...) -> None: ...

class RunProfileSpec(_message.Message):
    __slots__ = ("config_overrides", "execution", "gate_policy")
    CONFIG_OVERRIDES_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_FIELD_NUMBER: _ClassVar[int]
    GATE_POLICY_FIELD_NUMBER: _ClassVar[int]
    config_overrides: _containers.RepeatedCompositeFieldContainer[ConfigOverride]
    execution: _attempt_pb2.WorkflowLaunchPolicy
    gate_policy: GatePolicy
    def __init__(self, config_overrides: _Optional[_Iterable[_Union[ConfigOverride, _Mapping]]] = ..., execution: _Optional[_Union[_attempt_pb2.WorkflowLaunchPolicy, _Mapping]] = ..., gate_policy: _Optional[_Union[GatePolicy, _Mapping]] = ...) -> None: ...

class DefaultRunProfile(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class NoRunProfile(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class SavedRunProfile(_message.Message):
    __slots__ = ("profile_id", "overrides")
    PROFILE_ID_FIELD_NUMBER: _ClassVar[int]
    OVERRIDES_FIELD_NUMBER: _ClassVar[int]
    profile_id: str
    overrides: RunProfileSpec
    def __init__(self, profile_id: _Optional[str] = ..., overrides: _Optional[_Union[RunProfileSpec, _Mapping]] = ...) -> None: ...

class InlineRunProfile(_message.Message):
    __slots__ = ("spec",)
    SPEC_FIELD_NUMBER: _ClassVar[int]
    spec: RunProfileSpec
    def __init__(self, spec: _Optional[_Union[RunProfileSpec, _Mapping]] = ...) -> None: ...

class RunProfileSelection(_message.Message):
    __slots__ = ("default_profile", "no_profile", "saved_profile", "inline_profile")
    DEFAULT_PROFILE_FIELD_NUMBER: _ClassVar[int]
    NO_PROFILE_FIELD_NUMBER: _ClassVar[int]
    SAVED_PROFILE_FIELD_NUMBER: _ClassVar[int]
    INLINE_PROFILE_FIELD_NUMBER: _ClassVar[int]
    default_profile: DefaultRunProfile
    no_profile: NoRunProfile
    saved_profile: SavedRunProfile
    inline_profile: InlineRunProfile
    def __init__(self, default_profile: _Optional[_Union[DefaultRunProfile, _Mapping]] = ..., no_profile: _Optional[_Union[NoRunProfile, _Mapping]] = ..., saved_profile: _Optional[_Union[SavedRunProfile, _Mapping]] = ..., inline_profile: _Optional[_Union[InlineRunProfile, _Mapping]] = ...) -> None: ...

class RunProfile(_message.Message):
    __slots__ = ("profile_id", "lab_id", "name", "spec", "created_at", "read_only_yaml")
    PROFILE_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    SPEC_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    READ_ONLY_YAML_FIELD_NUMBER: _ClassVar[int]
    profile_id: str
    lab_id: str
    name: str
    spec: RunProfileSpec
    created_at: _timestamp_pb2.Timestamp
    read_only_yaml: str
    def __init__(self, profile_id: _Optional[str] = ..., lab_id: _Optional[str] = ..., name: _Optional[str] = ..., spec: _Optional[_Union[RunProfileSpec, _Mapping]] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., read_only_yaml: _Optional[str] = ...) -> None: ...

class RunProfileSummary(_message.Message):
    __slots__ = ("profile_id", "name", "created_at")
    PROFILE_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    profile_id: str
    name: str
    created_at: _timestamp_pb2.Timestamp
    def __init__(self, profile_id: _Optional[str] = ..., name: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...
