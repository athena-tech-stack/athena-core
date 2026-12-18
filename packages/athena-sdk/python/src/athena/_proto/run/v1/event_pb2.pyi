import datetime

from athena._proto.common.v1 import errors_pb2 as _errors_pb2
from athena._proto.common.v1 import pagination_pb2 as _pagination_pb2
from athena._proto.execution.v1 import attempt_pb2 as _attempt_pb2
from athena._proto.execution.v1 import output_pb2 as _output_pb2
from athena._proto.run.v1 import profile_pb2 as _profile_pb2
from athena._proto.run.v1 import run_pb2 as _run_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class RunEventType(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RUN_EVENT_TYPE_UNSPECIFIED: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_METRIC: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_PROGRESS: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_ARTIFACT_WRITTEN: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_ATTEMPT_STATUS: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_RUN_STATUS: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_LOG: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_PLACEMENT_QUEUE_DEPTH: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_NODES_HELD: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_NODES_RELEASED: _ClassVar[RunEventType]
    RUN_EVENT_TYPE_GATE: _ClassVar[RunEventType]

class RunEventOrder(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RUN_EVENT_ORDER_UNSPECIFIED: _ClassVar[RunEventOrder]
    RUN_EVENT_ORDER_ASCENDING: _ClassVar[RunEventOrder]
    RUN_EVENT_ORDER_DESCENDING: _ClassVar[RunEventOrder]

class LogLevel(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    LOG_LEVEL_UNSPECIFIED: _ClassVar[LogLevel]
    LOG_LEVEL_DEBUG: _ClassVar[LogLevel]
    LOG_LEVEL_INFO: _ClassVar[LogLevel]
    LOG_LEVEL_WARNING: _ClassVar[LogLevel]
    LOG_LEVEL_ERROR: _ClassVar[LogLevel]

class GateActionStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    GATE_ACTION_STATUS_UNSPECIFIED: _ClassVar[GateActionStatus]
    GATE_ACTION_STATUS_PENDING: _ClassVar[GateActionStatus]
    GATE_ACTION_STATUS_SUCCEEDED: _ClassVar[GateActionStatus]
    GATE_ACTION_STATUS_SKIPPED: _ClassVar[GateActionStatus]
    GATE_ACTION_STATUS_FAILED: _ClassVar[GateActionStatus]

class RunEventDisplaySeverity(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RUN_EVENT_DISPLAY_SEVERITY_UNSPECIFIED: _ClassVar[RunEventDisplaySeverity]
    RUN_EVENT_DISPLAY_SEVERITY_DEBUG: _ClassVar[RunEventDisplaySeverity]
    RUN_EVENT_DISPLAY_SEVERITY_INFO: _ClassVar[RunEventDisplaySeverity]
    RUN_EVENT_DISPLAY_SEVERITY_SUCCESS: _ClassVar[RunEventDisplaySeverity]
    RUN_EVENT_DISPLAY_SEVERITY_WARNING: _ClassVar[RunEventDisplaySeverity]
    RUN_EVENT_DISPLAY_SEVERITY_ERROR: _ClassVar[RunEventDisplaySeverity]

class OutputValueKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    OUTPUT_VALUE_KIND_UNSPECIFIED: _ClassVar[OutputValueKind]
    OUTPUT_VALUE_KIND_BLOB: _ClassVar[OutputValueKind]
    OUTPUT_VALUE_KIND_ARTIFACT: _ClassVar[OutputValueKind]

class RunEventWatchStart(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RUN_EVENT_WATCH_START_UNSPECIFIED: _ClassVar[RunEventWatchStart]
    RUN_EVENT_WATCH_START_LATEST: _ClassVar[RunEventWatchStart]
    RUN_EVENT_WATCH_START_BEGINNING: _ClassVar[RunEventWatchStart]
RUN_EVENT_TYPE_UNSPECIFIED: RunEventType
RUN_EVENT_TYPE_METRIC: RunEventType
RUN_EVENT_TYPE_PROGRESS: RunEventType
RUN_EVENT_TYPE_ARTIFACT_WRITTEN: RunEventType
RUN_EVENT_TYPE_ATTEMPT_STATUS: RunEventType
RUN_EVENT_TYPE_RUN_STATUS: RunEventType
RUN_EVENT_TYPE_LOG: RunEventType
RUN_EVENT_TYPE_PLACEMENT_QUEUE_DEPTH: RunEventType
RUN_EVENT_TYPE_NODES_HELD: RunEventType
RUN_EVENT_TYPE_NODES_RELEASED: RunEventType
RUN_EVENT_TYPE_GATE: RunEventType
RUN_EVENT_ORDER_UNSPECIFIED: RunEventOrder
RUN_EVENT_ORDER_ASCENDING: RunEventOrder
RUN_EVENT_ORDER_DESCENDING: RunEventOrder
LOG_LEVEL_UNSPECIFIED: LogLevel
LOG_LEVEL_DEBUG: LogLevel
LOG_LEVEL_INFO: LogLevel
LOG_LEVEL_WARNING: LogLevel
LOG_LEVEL_ERROR: LogLevel
GATE_ACTION_STATUS_UNSPECIFIED: GateActionStatus
GATE_ACTION_STATUS_PENDING: GateActionStatus
GATE_ACTION_STATUS_SUCCEEDED: GateActionStatus
GATE_ACTION_STATUS_SKIPPED: GateActionStatus
GATE_ACTION_STATUS_FAILED: GateActionStatus
RUN_EVENT_DISPLAY_SEVERITY_UNSPECIFIED: RunEventDisplaySeverity
RUN_EVENT_DISPLAY_SEVERITY_DEBUG: RunEventDisplaySeverity
RUN_EVENT_DISPLAY_SEVERITY_INFO: RunEventDisplaySeverity
RUN_EVENT_DISPLAY_SEVERITY_SUCCESS: RunEventDisplaySeverity
RUN_EVENT_DISPLAY_SEVERITY_WARNING: RunEventDisplaySeverity
RUN_EVENT_DISPLAY_SEVERITY_ERROR: RunEventDisplaySeverity
OUTPUT_VALUE_KIND_UNSPECIFIED: OutputValueKind
OUTPUT_VALUE_KIND_BLOB: OutputValueKind
OUTPUT_VALUE_KIND_ARTIFACT: OutputValueKind
RUN_EVENT_WATCH_START_UNSPECIFIED: RunEventWatchStart
RUN_EVENT_WATCH_START_LATEST: RunEventWatchStart
RUN_EVENT_WATCH_START_BEGINNING: RunEventWatchStart

class RunEventDisplay(_message.Message):
    __slots__ = ("category", "severity", "summary", "detail")
    CATEGORY_FIELD_NUMBER: _ClassVar[int]
    SEVERITY_FIELD_NUMBER: _ClassVar[int]
    SUMMARY_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    category: str
    severity: RunEventDisplaySeverity
    summary: str
    detail: str
    def __init__(self, category: _Optional[str] = ..., severity: _Optional[_Union[RunEventDisplaySeverity, str]] = ..., summary: _Optional[str] = ..., detail: _Optional[str] = ...) -> None: ...

class MetricEvent(_message.Message):
    __slots__ = ("value", "step")
    VALUE_FIELD_NUMBER: _ClassVar[int]
    STEP_FIELD_NUMBER: _ClassVar[int]
    value: float
    step: float
    def __init__(self, value: _Optional[float] = ..., step: _Optional[float] = ...) -> None: ...

class ProgressEvent(_message.Message):
    __slots__ = ("current", "total", "message")
    CURRENT_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    current: int
    total: int
    message: str
    def __init__(self, current: _Optional[int] = ..., total: _Optional[int] = ..., message: _Optional[str] = ...) -> None: ...

class ArtifactWrittenEvent(_message.Message):
    __slots__ = ("artifact_id", "tags")
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    TAGS_FIELD_NUMBER: _ClassVar[int]
    artifact_id: str
    tags: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, artifact_id: _Optional[str] = ..., tags: _Optional[_Iterable[str]] = ...) -> None: ...

class AttemptOutput(_message.Message):
    __slots__ = ("output_name", "execution_output_id", "value_kind")
    OUTPUT_NAME_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    VALUE_KIND_FIELD_NUMBER: _ClassVar[int]
    output_name: str
    execution_output_id: str
    value_kind: OutputValueKind
    def __init__(self, output_name: _Optional[str] = ..., execution_output_id: _Optional[str] = ..., value_kind: _Optional[_Union[OutputValueKind, str]] = ...) -> None: ...

class AttemptStatusEvent(_message.Message):
    __slots__ = ("status", "message", "resolution_origin", "effective_cache_key", "outputs")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    RESOLUTION_ORIGIN_FIELD_NUMBER: _ClassVar[int]
    EFFECTIVE_CACHE_KEY_FIELD_NUMBER: _ClassVar[int]
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    status: _attempt_pb2.AttemptStatus
    message: str
    resolution_origin: _output_pb2.OutputResolutionOrigin
    effective_cache_key: str
    outputs: _containers.RepeatedCompositeFieldContainer[AttemptOutput]
    def __init__(self, status: _Optional[_Union[_attempt_pb2.AttemptStatus, str]] = ..., message: _Optional[str] = ..., resolution_origin: _Optional[_Union[_output_pb2.OutputResolutionOrigin, str]] = ..., effective_cache_key: _Optional[str] = ..., outputs: _Optional[_Iterable[_Union[AttemptOutput, _Mapping]]] = ...) -> None: ...

class PauseGateRef(_message.Message):
    __slots__ = ("gate_id", "gate_firing_id")
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_FIRING_ID_FIELD_NUMBER: _ClassVar[int]
    gate_id: str
    gate_firing_id: str
    def __init__(self, gate_id: _Optional[str] = ..., gate_firing_id: _Optional[str] = ...) -> None: ...

class RunStatusEvent(_message.Message):
    __slots__ = ("status", "message", "is_terminal", "held_node_ids", "pause_gate", "capabilities", "pause_input_schema_json", "pause_review_id")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    IS_TERMINAL_FIELD_NUMBER: _ClassVar[int]
    HELD_NODE_IDS_FIELD_NUMBER: _ClassVar[int]
    PAUSE_GATE_FIELD_NUMBER: _ClassVar[int]
    CAPABILITIES_FIELD_NUMBER: _ClassVar[int]
    PAUSE_INPUT_SCHEMA_JSON_FIELD_NUMBER: _ClassVar[int]
    PAUSE_REVIEW_ID_FIELD_NUMBER: _ClassVar[int]
    status: _run_pb2.RunStatus
    message: str
    is_terminal: bool
    held_node_ids: _containers.RepeatedScalarFieldContainer[str]
    pause_gate: PauseGateRef
    capabilities: _run_pb2.RunCapabilities
    pause_input_schema_json: str
    pause_review_id: str
    def __init__(self, status: _Optional[_Union[_run_pb2.RunStatus, str]] = ..., message: _Optional[str] = ..., is_terminal: _Optional[bool] = ..., held_node_ids: _Optional[_Iterable[str]] = ..., pause_gate: _Optional[_Union[PauseGateRef, _Mapping]] = ..., capabilities: _Optional[_Union[_run_pb2.RunCapabilities, _Mapping]] = ..., pause_input_schema_json: _Optional[str] = ..., pause_review_id: _Optional[str] = ...) -> None: ...

class LogEvent(_message.Message):
    __slots__ = ("message", "level", "source", "traceback")
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    LEVEL_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    TRACEBACK_FIELD_NUMBER: _ClassVar[int]
    message: str
    level: LogLevel
    source: str
    traceback: str
    def __init__(self, message: _Optional[str] = ..., level: _Optional[_Union[LogLevel, str]] = ..., source: _Optional[str] = ..., traceback: _Optional[str] = ...) -> None: ...

class GateActionResult(_message.Message):
    __slots__ = ("action", "status", "outcome", "delivery", "reason", "node_ids", "agent_id", "target_count")
    ACTION_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    NODE_IDS_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_COUNT_FIELD_NUMBER: _ClassVar[int]
    action: _profile_pb2.GateActionKind
    status: GateActionStatus
    outcome: str
    delivery: str
    reason: str
    node_ids: _containers.RepeatedScalarFieldContainer[str]
    agent_id: str
    target_count: int
    def __init__(self, action: _Optional[_Union[_profile_pb2.GateActionKind, str]] = ..., status: _Optional[_Union[GateActionStatus, str]] = ..., outcome: _Optional[str] = ..., delivery: _Optional[str] = ..., reason: _Optional[str] = ..., node_ids: _Optional[_Iterable[str]] = ..., agent_id: _Optional[str] = ..., target_count: _Optional[int] = ...) -> None: ...

class GateFiredEvent(_message.Message):
    __slots__ = ("gate_id", "gate_firing_id", "gate_name", "trigger_event_id", "trigger_run_sequence", "budget_before", "budget_after", "actions")
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_FIRING_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_NAME_FIELD_NUMBER: _ClassVar[int]
    TRIGGER_EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    TRIGGER_RUN_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    BUDGET_BEFORE_FIELD_NUMBER: _ClassVar[int]
    BUDGET_AFTER_FIELD_NUMBER: _ClassVar[int]
    ACTIONS_FIELD_NUMBER: _ClassVar[int]
    gate_id: str
    gate_firing_id: str
    gate_name: str
    trigger_event_id: int
    trigger_run_sequence: int
    budget_before: _profile_pb2.GateBudget
    budget_after: _profile_pb2.GateBudget
    actions: _containers.RepeatedCompositeFieldContainer[GateActionResult]
    def __init__(self, gate_id: _Optional[str] = ..., gate_firing_id: _Optional[str] = ..., gate_name: _Optional[str] = ..., trigger_event_id: _Optional[int] = ..., trigger_run_sequence: _Optional[int] = ..., budget_before: _Optional[_Union[_profile_pb2.GateBudget, _Mapping]] = ..., budget_after: _Optional[_Union[_profile_pb2.GateBudget, _Mapping]] = ..., actions: _Optional[_Iterable[_Union[GateActionResult, _Mapping]]] = ...) -> None: ...

class BackendDepth(_message.Message):
    __slots__ = ("backend", "depth")
    BACKEND_FIELD_NUMBER: _ClassVar[int]
    DEPTH_FIELD_NUMBER: _ClassVar[int]
    backend: _attempt_pb2.ExecutionBackend
    depth: int
    def __init__(self, backend: _Optional[_Union[_attempt_pb2.ExecutionBackend, str]] = ..., depth: _Optional[int] = ...) -> None: ...

class PlacementQueueDepthEvent(_message.Message):
    __slots__ = ("compute_pool_id", "attempt_id", "resource_class", "backends", "queue_depth", "pool_depth", "depth_by_backend", "enqueued_at", "queue_expires_at")
    COMPUTE_POOL_ID_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_ID_FIELD_NUMBER: _ClassVar[int]
    RESOURCE_CLASS_FIELD_NUMBER: _ClassVar[int]
    BACKENDS_FIELD_NUMBER: _ClassVar[int]
    QUEUE_DEPTH_FIELD_NUMBER: _ClassVar[int]
    POOL_DEPTH_FIELD_NUMBER: _ClassVar[int]
    DEPTH_BY_BACKEND_FIELD_NUMBER: _ClassVar[int]
    ENQUEUED_AT_FIELD_NUMBER: _ClassVar[int]
    QUEUE_EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    compute_pool_id: str
    attempt_id: str
    resource_class: str
    backends: _containers.RepeatedScalarFieldContainer[_attempt_pb2.ExecutionBackend]
    queue_depth: int
    pool_depth: int
    depth_by_backend: _containers.RepeatedCompositeFieldContainer[BackendDepth]
    enqueued_at: _timestamp_pb2.Timestamp
    queue_expires_at: _timestamp_pb2.Timestamp
    def __init__(self, compute_pool_id: _Optional[str] = ..., attempt_id: _Optional[str] = ..., resource_class: _Optional[str] = ..., backends: _Optional[_Iterable[_Union[_attempt_pb2.ExecutionBackend, str]]] = ..., queue_depth: _Optional[int] = ..., pool_depth: _Optional[int] = ..., depth_by_backend: _Optional[_Iterable[_Union[BackendDepth, _Mapping]]] = ..., enqueued_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., queue_expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class GateCreatedEvent(_message.Message):
    __slots__ = ("gate_id", "gate_name", "source", "budget", "actions")
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_NAME_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    BUDGET_FIELD_NUMBER: _ClassVar[int]
    ACTIONS_FIELD_NUMBER: _ClassVar[int]
    gate_id: str
    gate_name: str
    source: _profile_pb2.GateSource
    budget: _profile_pb2.GateBudget
    actions: _containers.RepeatedCompositeFieldContainer[_profile_pb2.GateAction]
    def __init__(self, gate_id: _Optional[str] = ..., gate_name: _Optional[str] = ..., source: _Optional[_Union[_profile_pb2.GateSource, str]] = ..., budget: _Optional[_Union[_profile_pb2.GateBudget, _Mapping]] = ..., actions: _Optional[_Iterable[_Union[_profile_pb2.GateAction, _Mapping]]] = ...) -> None: ...

class GateBudgetSetEvent(_message.Message):
    __slots__ = ("gate_id", "gate_name", "budget_before", "budget_after", "active_from_sequence")
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_NAME_FIELD_NUMBER: _ClassVar[int]
    BUDGET_BEFORE_FIELD_NUMBER: _ClassVar[int]
    BUDGET_AFTER_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_FROM_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    gate_id: str
    gate_name: str
    budget_before: _profile_pb2.GateBudget
    budget_after: _profile_pb2.GateBudget
    active_from_sequence: int
    def __init__(self, gate_id: _Optional[str] = ..., gate_name: _Optional[str] = ..., budget_before: _Optional[_Union[_profile_pb2.GateBudget, _Mapping]] = ..., budget_after: _Optional[_Union[_profile_pb2.GateBudget, _Mapping]] = ..., active_from_sequence: _Optional[int] = ...) -> None: ...

class GateRetiredEvent(_message.Message):
    __slots__ = ("gate_id", "gate_name", "effective_through_sequence", "retired_from_sequence")
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_NAME_FIELD_NUMBER: _ClassVar[int]
    EFFECTIVE_THROUGH_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    RETIRED_FROM_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    gate_id: str
    gate_name: str
    effective_through_sequence: int
    retired_from_sequence: int
    def __init__(self, gate_id: _Optional[str] = ..., gate_name: _Optional[str] = ..., effective_through_sequence: _Optional[int] = ..., retired_from_sequence: _Optional[int] = ...) -> None: ...

class NodesHeldEvent(_message.Message):
    __slots__ = ("node_ids", "gate_id", "gate_firing_id", "gate_name")
    NODE_IDS_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_FIRING_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_NAME_FIELD_NUMBER: _ClassVar[int]
    node_ids: _containers.RepeatedScalarFieldContainer[str]
    gate_id: str
    gate_firing_id: str
    gate_name: str
    def __init__(self, node_ids: _Optional[_Iterable[str]] = ..., gate_id: _Optional[str] = ..., gate_firing_id: _Optional[str] = ..., gate_name: _Optional[str] = ...) -> None: ...

class NodesReleasedEvent(_message.Message):
    __slots__ = ("node_ids", "released_by_user_id", "source")
    NODE_IDS_FIELD_NUMBER: _ClassVar[int]
    RELEASED_BY_USER_ID_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    node_ids: _containers.RepeatedScalarFieldContainer[str]
    released_by_user_id: str
    source: str
    def __init__(self, node_ids: _Optional[_Iterable[str]] = ..., released_by_user_id: _Optional[str] = ..., source: _Optional[str] = ...) -> None: ...

class GateErrorEvent(_message.Message):
    __slots__ = ("trigger_event_id", "gate_ids", "failure")
    TRIGGER_EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_IDS_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    trigger_event_id: int
    gate_ids: _containers.RepeatedScalarFieldContainer[str]
    failure: _errors_pb2.Failure
    def __init__(self, trigger_event_id: _Optional[int] = ..., gate_ids: _Optional[_Iterable[str]] = ..., failure: _Optional[_Union[_errors_pb2.Failure, _Mapping]] = ...) -> None: ...

class GateResolvedEvent(_message.Message):
    __slots__ = ("gate_id", "gate_firing_id", "gate_name", "payload_json")
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_FIRING_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_NAME_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_JSON_FIELD_NUMBER: _ClassVar[int]
    gate_id: str
    gate_firing_id: str
    gate_name: str
    payload_json: str
    def __init__(self, gate_id: _Optional[str] = ..., gate_firing_id: _Optional[str] = ..., gate_name: _Optional[str] = ..., payload_json: _Optional[str] = ...) -> None: ...

class GateEvent(_message.Message):
    __slots__ = ("created", "budget_set", "fired", "retired", "error", "resolved")
    CREATED_FIELD_NUMBER: _ClassVar[int]
    BUDGET_SET_FIELD_NUMBER: _ClassVar[int]
    FIRED_FIELD_NUMBER: _ClassVar[int]
    RETIRED_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    RESOLVED_FIELD_NUMBER: _ClassVar[int]
    created: GateCreatedEvent
    budget_set: GateBudgetSetEvent
    fired: GateFiredEvent
    retired: GateRetiredEvent
    error: GateErrorEvent
    resolved: GateResolvedEvent
    def __init__(self, created: _Optional[_Union[GateCreatedEvent, _Mapping]] = ..., budget_set: _Optional[_Union[GateBudgetSetEvent, _Mapping]] = ..., fired: _Optional[_Union[GateFiredEvent, _Mapping]] = ..., retired: _Optional[_Union[GateRetiredEvent, _Mapping]] = ..., error: _Optional[_Union[GateErrorEvent, _Mapping]] = ..., resolved: _Optional[_Union[GateResolvedEvent, _Mapping]] = ...) -> None: ...

class RunEvent(_message.Message):
    __slots__ = ("event_id", "run_id", "run_sequence", "execution_attempt_id", "event_name", "node_id", "created_at", "metric", "progress", "artifact_written", "attempt_status", "run_status", "log", "placement_queue_depth", "nodes_held", "nodes_released", "gate", "display")
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ATTEMPT_ID_FIELD_NUMBER: _ClassVar[int]
    EVENT_NAME_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    METRIC_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_WRITTEN_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_STATUS_FIELD_NUMBER: _ClassVar[int]
    RUN_STATUS_FIELD_NUMBER: _ClassVar[int]
    LOG_FIELD_NUMBER: _ClassVar[int]
    PLACEMENT_QUEUE_DEPTH_FIELD_NUMBER: _ClassVar[int]
    NODES_HELD_FIELD_NUMBER: _ClassVar[int]
    NODES_RELEASED_FIELD_NUMBER: _ClassVar[int]
    GATE_FIELD_NUMBER: _ClassVar[int]
    DISPLAY_FIELD_NUMBER: _ClassVar[int]
    event_id: int
    run_id: str
    run_sequence: int
    execution_attempt_id: str
    event_name: str
    node_id: str
    created_at: _timestamp_pb2.Timestamp
    metric: MetricEvent
    progress: ProgressEvent
    artifact_written: ArtifactWrittenEvent
    attempt_status: AttemptStatusEvent
    run_status: RunStatusEvent
    log: LogEvent
    placement_queue_depth: PlacementQueueDepthEvent
    nodes_held: NodesHeldEvent
    nodes_released: NodesReleasedEvent
    gate: GateEvent
    display: RunEventDisplay
    def __init__(self, event_id: _Optional[int] = ..., run_id: _Optional[str] = ..., run_sequence: _Optional[int] = ..., execution_attempt_id: _Optional[str] = ..., event_name: _Optional[str] = ..., node_id: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., metric: _Optional[_Union[MetricEvent, _Mapping]] = ..., progress: _Optional[_Union[ProgressEvent, _Mapping]] = ..., artifact_written: _Optional[_Union[ArtifactWrittenEvent, _Mapping]] = ..., attempt_status: _Optional[_Union[AttemptStatusEvent, _Mapping]] = ..., run_status: _Optional[_Union[RunStatusEvent, _Mapping]] = ..., log: _Optional[_Union[LogEvent, _Mapping]] = ..., placement_queue_depth: _Optional[_Union[PlacementQueueDepthEvent, _Mapping]] = ..., nodes_held: _Optional[_Union[NodesHeldEvent, _Mapping]] = ..., nodes_released: _Optional[_Union[NodesReleasedEvent, _Mapping]] = ..., gate: _Optional[_Union[GateEvent, _Mapping]] = ..., display: _Optional[_Union[RunEventDisplay, _Mapping]] = ...) -> None: ...

class QueryRunEventsRequest(_message.Message):
    __slots__ = ("run_ids", "event_types", "event_name", "node_id", "order", "page")
    RUN_IDS_FIELD_NUMBER: _ClassVar[int]
    EVENT_TYPES_FIELD_NUMBER: _ClassVar[int]
    EVENT_NAME_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    ORDER_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    run_ids: _containers.RepeatedScalarFieldContainer[str]
    event_types: _containers.RepeatedScalarFieldContainer[RunEventType]
    event_name: str
    node_id: str
    order: RunEventOrder
    page: _pagination_pb2.PageRequest
    def __init__(self, run_ids: _Optional[_Iterable[str]] = ..., event_types: _Optional[_Iterable[_Union[RunEventType, str]]] = ..., event_name: _Optional[str] = ..., node_id: _Optional[str] = ..., order: _Optional[_Union[RunEventOrder, str]] = ..., page: _Optional[_Union[_pagination_pb2.PageRequest, _Mapping]] = ...) -> None: ...

class RunEventPage(_message.Message):
    __slots__ = ("events", "page")
    EVENTS_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    events: _containers.RepeatedCompositeFieldContainer[RunEvent]
    page: _pagination_pb2.PageResponse
    def __init__(self, events: _Optional[_Iterable[_Union[RunEvent, _Mapping]]] = ..., page: _Optional[_Union[_pagination_pb2.PageResponse, _Mapping]] = ...) -> None: ...

class WatchRunEventsRequest(_message.Message):
    __slots__ = ("run_ids", "event_types", "event_name", "node_id", "resume_token", "start")
    RUN_IDS_FIELD_NUMBER: _ClassVar[int]
    EVENT_TYPES_FIELD_NUMBER: _ClassVar[int]
    EVENT_NAME_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    RESUME_TOKEN_FIELD_NUMBER: _ClassVar[int]
    START_FIELD_NUMBER: _ClassVar[int]
    run_ids: _containers.RepeatedScalarFieldContainer[str]
    event_types: _containers.RepeatedScalarFieldContainer[RunEventType]
    event_name: str
    node_id: str
    resume_token: str
    start: RunEventWatchStart
    def __init__(self, run_ids: _Optional[_Iterable[str]] = ..., event_types: _Optional[_Iterable[_Union[RunEventType, str]]] = ..., event_name: _Optional[str] = ..., node_id: _Optional[str] = ..., resume_token: _Optional[str] = ..., start: _Optional[_Union[RunEventWatchStart, str]] = ...) -> None: ...

class WatchRunEventsResponse(_message.Message):
    __slots__ = ("event", "resume_token")
    EVENT_FIELD_NUMBER: _ClassVar[int]
    RESUME_TOKEN_FIELD_NUMBER: _ClassVar[int]
    event: RunEvent
    resume_token: str
    def __init__(self, event: _Optional[_Union[RunEvent, _Mapping]] = ..., resume_token: _Optional[str] = ...) -> None: ...
