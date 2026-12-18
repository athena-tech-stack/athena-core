import datetime

from athena._proto.run.v1 import event_pb2 as _event_pb2
from athena._proto.run.v1 import profile_pb2 as _profile_pb2
from athena._proto.workflow.v1 import workflow_pb2 as _workflow_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class GatePredicateDisplayNode(_message.Message):
    __slots__ = ("label", "detail", "block", "gate_id", "children")
    LABEL_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    CHILDREN_FIELD_NUMBER: _ClassVar[int]
    label: str
    detail: str
    block: _workflow_pb2.BlockRef
    gate_id: str
    children: _containers.RepeatedCompositeFieldContainer[GatePredicateDisplayNode]
    def __init__(self, label: _Optional[str] = ..., detail: _Optional[str] = ..., block: _Optional[_Union[_workflow_pb2.BlockRef, _Mapping]] = ..., gate_id: _Optional[str] = ..., children: _Optional[_Iterable[_Union[GatePredicateDisplayNode, _Mapping]]] = ...) -> None: ...

class Gate(_message.Message):
    __slots__ = ("id", "run_id", "definition", "source", "active_from_sequence", "retired_from_sequence", "created_at", "updated_at", "created_by", "predicate_summary", "predicate_display", "resolved_wake_agent_id")
    ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    DEFINITION_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_FROM_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    RETIRED_FROM_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    CREATED_BY_FIELD_NUMBER: _ClassVar[int]
    PREDICATE_SUMMARY_FIELD_NUMBER: _ClassVar[int]
    PREDICATE_DISPLAY_FIELD_NUMBER: _ClassVar[int]
    RESOLVED_WAKE_AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    id: str
    run_id: str
    definition: _profile_pb2.GateDefinition
    source: _profile_pb2.GateSource
    active_from_sequence: int
    retired_from_sequence: int
    created_at: _timestamp_pb2.Timestamp
    updated_at: _timestamp_pb2.Timestamp
    created_by: str
    predicate_summary: str
    predicate_display: GatePredicateDisplayNode
    resolved_wake_agent_id: str
    def __init__(self, id: _Optional[str] = ..., run_id: _Optional[str] = ..., definition: _Optional[_Union[_profile_pb2.GateDefinition, _Mapping]] = ..., source: _Optional[_Union[_profile_pb2.GateSource, str]] = ..., active_from_sequence: _Optional[int] = ..., retired_from_sequence: _Optional[int] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., updated_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., created_by: _Optional[str] = ..., predicate_summary: _Optional[str] = ..., predicate_display: _Optional[_Union[GatePredicateDisplayNode, _Mapping]] = ..., resolved_wake_agent_id: _Optional[str] = ...) -> None: ...

class GateList(_message.Message):
    __slots__ = ("gates", "total", "has_more")
    GATES_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    HAS_MORE_FIELD_NUMBER: _ClassVar[int]
    gates: _containers.RepeatedCompositeFieldContainer[Gate]
    total: int
    has_more: bool
    def __init__(self, gates: _Optional[_Iterable[_Union[Gate, _Mapping]]] = ..., total: _Optional[int] = ..., has_more: _Optional[bool] = ...) -> None: ...

class RunOverlay(_message.Message):
    __slots__ = ("run_id", "gates")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    GATES_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    gates: _containers.RepeatedCompositeFieldContainer[Gate]
    def __init__(self, run_id: _Optional[str] = ..., gates: _Optional[_Iterable[_Union[Gate, _Mapping]]] = ...) -> None: ...

class GateRunActionResult(_message.Message):
    __slots__ = ("run_id", "result")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    result: _event_pb2.GateActionResult
    def __init__(self, run_id: _Optional[str] = ..., result: _Optional[_Union[_event_pb2.GateActionResult, _Mapping]] = ...) -> None: ...

class GateFiringAction(_message.Message):
    __slots__ = ("action_index", "result", "run_results")
    ACTION_INDEX_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    RUN_RESULTS_FIELD_NUMBER: _ClassVar[int]
    action_index: int
    result: _event_pb2.GateActionResult
    run_results: _containers.RepeatedCompositeFieldContainer[GateRunActionResult]
    def __init__(self, action_index: _Optional[int] = ..., result: _Optional[_Union[_event_pb2.GateActionResult, _Mapping]] = ..., run_results: _Optional[_Iterable[_Union[GateRunActionResult, _Mapping]]] = ...) -> None: ...

class GateFiring(_message.Message):
    __slots__ = ("firing_id", "gate_id", "trigger_event", "budget_before", "budget_after", "fired_at", "actions", "resolved_at", "decisions", "has_open_reviews")
    FIRING_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    TRIGGER_EVENT_FIELD_NUMBER: _ClassVar[int]
    BUDGET_BEFORE_FIELD_NUMBER: _ClassVar[int]
    BUDGET_AFTER_FIELD_NUMBER: _ClassVar[int]
    FIRED_AT_FIELD_NUMBER: _ClassVar[int]
    ACTIONS_FIELD_NUMBER: _ClassVar[int]
    RESOLVED_AT_FIELD_NUMBER: _ClassVar[int]
    DECISIONS_FIELD_NUMBER: _ClassVar[int]
    HAS_OPEN_REVIEWS_FIELD_NUMBER: _ClassVar[int]
    firing_id: str
    gate_id: str
    trigger_event: _event_pb2.RunEvent
    budget_before: _profile_pb2.GateBudget
    budget_after: _profile_pb2.GateBudget
    fired_at: _timestamp_pb2.Timestamp
    actions: _containers.RepeatedCompositeFieldContainer[GateFiringAction]
    resolved_at: _timestamp_pb2.Timestamp
    decisions: _containers.RepeatedCompositeFieldContainer[GateFiringDecision]
    has_open_reviews: bool
    def __init__(self, firing_id: _Optional[str] = ..., gate_id: _Optional[str] = ..., trigger_event: _Optional[_Union[_event_pb2.RunEvent, _Mapping]] = ..., budget_before: _Optional[_Union[_profile_pb2.GateBudget, _Mapping]] = ..., budget_after: _Optional[_Union[_profile_pb2.GateBudget, _Mapping]] = ..., fired_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., actions: _Optional[_Iterable[_Union[GateFiringAction, _Mapping]]] = ..., resolved_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., decisions: _Optional[_Iterable[_Union[GateFiringDecision, _Mapping]]] = ..., has_open_reviews: _Optional[bool] = ...) -> None: ...

class GateFiringDecision(_message.Message):
    __slots__ = ("run_id", "node_ids", "input_json", "resolved_at")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_IDS_FIELD_NUMBER: _ClassVar[int]
    INPUT_JSON_FIELD_NUMBER: _ClassVar[int]
    RESOLVED_AT_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_ids: _containers.RepeatedScalarFieldContainer[str]
    input_json: str
    resolved_at: _timestamp_pb2.Timestamp
    def __init__(self, run_id: _Optional[str] = ..., node_ids: _Optional[_Iterable[str]] = ..., input_json: _Optional[str] = ..., resolved_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class GateFiringList(_message.Message):
    __slots__ = ("firings", "has_more", "next_before_sequence")
    FIRINGS_FIELD_NUMBER: _ClassVar[int]
    HAS_MORE_FIELD_NUMBER: _ClassVar[int]
    NEXT_BEFORE_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    firings: _containers.RepeatedCompositeFieldContainer[GateFiring]
    has_more: bool
    next_before_sequence: int
    def __init__(self, firings: _Optional[_Iterable[_Union[GateFiring, _Mapping]]] = ..., has_more: _Optional[bool] = ..., next_before_sequence: _Optional[int] = ...) -> None: ...
