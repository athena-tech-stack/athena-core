import datetime

from athena._proto.execution.v1 import output_pb2 as _output_pb2
from athena._proto.run.v1 import event_pb2 as _event_pb2
from athena._proto.run.v1 import gate_pb2 as _gate_pb2
from athena._proto.run.v1 import profile_pb2 as _profile_pb2
from athena._proto.run.v1 import run_pb2 as _run_pb2
from athena._proto.value.v1 import artifact_pb2 as _artifact_pb2
from athena._proto.value.v1 import value_pb2 as _value_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class PrepareRunInputUploadRequest(_message.Message):
    __slots__ = ("lab_id", "value")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    value: _artifact_pb2.BlobRef
    def __init__(self, lab_id: _Optional[str] = ..., value: _Optional[_Union[_artifact_pb2.BlobRef, _Mapping]] = ...) -> None: ...

class PrepareRunInputUploadResponse(_message.Message):
    __slots__ = ("upload_required", "target")
    UPLOAD_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    upload_required: bool
    target: _artifact_pb2.TransferCapability
    def __init__(self, upload_required: _Optional[bool] = ..., target: _Optional[_Union[_artifact_pb2.TransferCapability, _Mapping]] = ...) -> None: ...

class CommitRunInputUploadRequest(_message.Message):
    __slots__ = ("lab_id", "value")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    value: _artifact_pb2.BlobRef
    def __init__(self, lab_id: _Optional[str] = ..., value: _Optional[_Union[_artifact_pb2.BlobRef, _Mapping]] = ...) -> None: ...

class LaunchRunRequest(_message.Message):
    __slots__ = ("lab_id", "workflow_key", "source", "inputs", "profile", "idempotency_key")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    INPUTS_FIELD_NUMBER: _ClassVar[int]
    PROFILE_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    workflow_key: str
    source: _run_pb2.RequestedRunSource
    inputs: _containers.RepeatedCompositeFieldContainer[_output_pb2.NamedRuntimeInput]
    profile: _profile_pb2.RunProfileSelection
    idempotency_key: str
    def __init__(self, lab_id: _Optional[str] = ..., workflow_key: _Optional[str] = ..., source: _Optional[_Union[_run_pb2.RequestedRunSource, _Mapping]] = ..., inputs: _Optional[_Iterable[_Union[_output_pb2.NamedRuntimeInput, _Mapping]]] = ..., profile: _Optional[_Union[_profile_pb2.RunProfileSelection, _Mapping]] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class GetRunRequest(_message.Message):
    __slots__ = ("run_id",)
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    def __init__(self, run_id: _Optional[str] = ...) -> None: ...

class WatchRunsRequest(_message.Message):
    __slots__ = ("run_ids",)
    RUN_IDS_FIELD_NUMBER: _ClassVar[int]
    run_ids: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, run_ids: _Optional[_Iterable[str]] = ...) -> None: ...

class GetRunOutputRequest(_message.Message):
    __slots__ = ("run_id", "name")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    name: str
    def __init__(self, run_id: _Optional[str] = ..., name: _Optional[str] = ...) -> None: ...

class ListRunOutputsRequest(_message.Message):
    __slots__ = ("run_id", "page_size", "page_token")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    page_size: int
    page_token: str
    def __init__(self, run_id: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class AcquireOutputDownloadRequest(_message.Message):
    __slots__ = ("execution_output_id", "blob_id", "value_path")
    EXECUTION_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    BLOB_ID_FIELD_NUMBER: _ClassVar[int]
    VALUE_PATH_FIELD_NUMBER: _ClassVar[int]
    execution_output_id: str
    blob_id: str
    value_path: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, execution_output_id: _Optional[str] = ..., blob_id: _Optional[str] = ..., value_path: _Optional[_Iterable[str]] = ...) -> None: ...

class ReadOutputListPageRequest(_message.Message):
    __slots__ = ("execution_output_id", "value_path", "item_index")
    EXECUTION_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    VALUE_PATH_FIELD_NUMBER: _ClassVar[int]
    ITEM_INDEX_FIELD_NUMBER: _ClassVar[int]
    execution_output_id: str
    value_path: _containers.RepeatedScalarFieldContainer[str]
    item_index: int
    def __init__(self, execution_output_id: _Optional[str] = ..., value_path: _Optional[_Iterable[str]] = ..., item_index: _Optional[int] = ...) -> None: ...

class GetRunMetricRequest(_message.Message):
    __slots__ = ("run_id", "name")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    name: str
    def __init__(self, run_id: _Optional[str] = ..., name: _Optional[str] = ...) -> None: ...

class PauseRunRequest(_message.Message):
    __slots__ = ("run_id", "idempotency_key", "reason")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    idempotency_key: str
    reason: str
    def __init__(self, run_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class ResumeRunRequest(_message.Message):
    __slots__ = ("run_id", "idempotency_key", "input_json", "expected_review_id")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    INPUT_JSON_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_REVIEW_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    idempotency_key: str
    input_json: str
    expected_review_id: str
    def __init__(self, run_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., input_json: _Optional[str] = ..., expected_review_id: _Optional[str] = ...) -> None: ...

class KillRunRequest(_message.Message):
    __slots__ = ("run_id", "idempotency_key")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    idempotency_key: str
    def __init__(self, run_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class KillNodesRequest(_message.Message):
    __slots__ = ("run_id", "idempotency_key", "node_ids")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    NODE_IDS_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    idempotency_key: str
    node_ids: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, run_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., node_ids: _Optional[_Iterable[str]] = ...) -> None: ...

class ReleaseHeldNodesRequest(_message.Message):
    __slots__ = ("run_id", "idempotency_key", "node_ids", "input_json", "expected_review_ids")
    class ExpectedReviewIdsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    NODE_IDS_FIELD_NUMBER: _ClassVar[int]
    INPUT_JSON_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_REVIEW_IDS_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    idempotency_key: str
    node_ids: _containers.RepeatedScalarFieldContainer[str]
    input_json: str
    expected_review_ids: _containers.ScalarMap[str, str]
    def __init__(self, run_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., node_ids: _Optional[_Iterable[str]] = ..., input_json: _Optional[str] = ..., expected_review_ids: _Optional[_Mapping[str, str]] = ...) -> None: ...

class GetRunProfileRequest(_message.Message):
    __slots__ = ("profile_id",)
    PROFILE_ID_FIELD_NUMBER: _ClassVar[int]
    profile_id: str
    def __init__(self, profile_id: _Optional[str] = ...) -> None: ...

class ListRunProfilesRequest(_message.Message):
    __slots__ = ("lab_id",)
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    def __init__(self, lab_id: _Optional[str] = ...) -> None: ...

class ListRunProfilesResponse(_message.Message):
    __slots__ = ("profiles",)
    PROFILES_FIELD_NUMBER: _ClassVar[int]
    profiles: _containers.RepeatedCompositeFieldContainer[_profile_pb2.RunProfileSummary]
    def __init__(self, profiles: _Optional[_Iterable[_Union[_profile_pb2.RunProfileSummary, _Mapping]]] = ...) -> None: ...

class CreateRunProfileRequest(_message.Message):
    __slots__ = ("lab_id", "name", "spec")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    SPEC_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    name: str
    spec: _profile_pb2.RunProfileSpec
    def __init__(self, lab_id: _Optional[str] = ..., name: _Optional[str] = ..., spec: _Optional[_Union[_profile_pb2.RunProfileSpec, _Mapping]] = ...) -> None: ...

class RunProfileImport(_message.Message):
    __slots__ = ("name", "spec")
    NAME_FIELD_NUMBER: _ClassVar[int]
    SPEC_FIELD_NUMBER: _ClassVar[int]
    name: str
    spec: _profile_pb2.RunProfileSpec
    def __init__(self, name: _Optional[str] = ..., spec: _Optional[_Union[_profile_pb2.RunProfileSpec, _Mapping]] = ...) -> None: ...

class ImportRunProfilesRequest(_message.Message):
    __slots__ = ("lab_id", "profiles")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    PROFILES_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    profiles: _containers.RepeatedCompositeFieldContainer[RunProfileImport]
    def __init__(self, lab_id: _Optional[str] = ..., profiles: _Optional[_Iterable[_Union[RunProfileImport, _Mapping]]] = ...) -> None: ...

class ImportRunProfilesResponse(_message.Message):
    __slots__ = ("profiles",)
    PROFILES_FIELD_NUMBER: _ClassVar[int]
    profiles: _containers.RepeatedCompositeFieldContainer[_profile_pb2.RunProfile]
    def __init__(self, profiles: _Optional[_Iterable[_Union[_profile_pb2.RunProfile, _Mapping]]] = ...) -> None: ...

class CreateRunProfileFromRunRequest(_message.Message):
    __slots__ = ("lab_id", "run_id", "name")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    run_id: str
    name: str
    def __init__(self, lab_id: _Optional[str] = ..., run_id: _Optional[str] = ..., name: _Optional[str] = ...) -> None: ...

class DeleteRunProfileRequest(_message.Message):
    __slots__ = ("profile_id",)
    PROFILE_ID_FIELD_NUMBER: _ClassVar[int]
    profile_id: str
    def __init__(self, profile_id: _Optional[str] = ...) -> None: ...

class DeleteRunProfileResponse(_message.Message):
    __slots__ = ("profile_id",)
    PROFILE_ID_FIELD_NUMBER: _ClassVar[int]
    profile_id: str
    def __init__(self, profile_id: _Optional[str] = ...) -> None: ...

class ListRunsRequest(_message.Message):
    __slots__ = ("lab_id", "session_id", "status", "limit", "offset")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    session_id: str
    status: str
    limit: int
    offset: int
    def __init__(self, lab_id: _Optional[str] = ..., session_id: _Optional[str] = ..., status: _Optional[str] = ..., limit: _Optional[int] = ..., offset: _Optional[int] = ...) -> None: ...

class RunSummary(_message.Message):
    __slots__ = ("run_id", "lab_id", "run_number", "name", "workflow_key", "status", "is_terminal", "session_id", "created_at", "started_at", "completed_at")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_NUMBER_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    IS_TERMINAL_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    STARTED_AT_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_AT_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    lab_id: str
    run_number: int
    name: str
    workflow_key: str
    status: _run_pb2.RunStatus
    is_terminal: bool
    session_id: str
    created_at: _timestamp_pb2.Timestamp
    started_at: _timestamp_pb2.Timestamp
    completed_at: _timestamp_pb2.Timestamp
    def __init__(self, run_id: _Optional[str] = ..., lab_id: _Optional[str] = ..., run_number: _Optional[int] = ..., name: _Optional[str] = ..., workflow_key: _Optional[str] = ..., status: _Optional[_Union[_run_pb2.RunStatus, str]] = ..., is_terminal: _Optional[bool] = ..., session_id: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., started_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., completed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class ListRunsResponse(_message.Message):
    __slots__ = ("runs", "total", "has_more")
    RUNS_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    HAS_MORE_FIELD_NUMBER: _ClassVar[int]
    runs: _containers.RepeatedCompositeFieldContainer[RunSummary]
    total: int
    has_more: bool
    def __init__(self, runs: _Optional[_Iterable[_Union[RunSummary, _Mapping]]] = ..., total: _Optional[int] = ..., has_more: _Optional[bool] = ...) -> None: ...

class FailRunRequest(_message.Message):
    __slots__ = ("run_id", "idempotency_key", "error_message")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    ERROR_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    idempotency_key: str
    error_message: str
    def __init__(self, run_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., error_message: _Optional[str] = ...) -> None: ...

class DeleteRunRequest(_message.Message):
    __slots__ = ("run_id", "idempotency_key", "lab_id")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    idempotency_key: str
    lab_id: str
    def __init__(self, run_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., lab_id: _Optional[str] = ...) -> None: ...

class DeleteRunResponse(_message.Message):
    __slots__ = ("run_id",)
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    def __init__(self, run_id: _Optional[str] = ...) -> None: ...

class CreateGateRequest(_message.Message):
    __slots__ = ("run_id", "idempotency_key", "definition")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    DEFINITION_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    idempotency_key: str
    definition: _profile_pb2.GateDefinition
    def __init__(self, run_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., definition: _Optional[_Union[_profile_pb2.GateDefinition, _Mapping]] = ...) -> None: ...

class ListGatesRequest(_message.Message):
    __slots__ = ("run_id", "include_retired", "limit", "offset")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    INCLUDE_RETIRED_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    include_retired: bool
    limit: int
    offset: int
    def __init__(self, run_id: _Optional[str] = ..., include_retired: _Optional[bool] = ..., limit: _Optional[int] = ..., offset: _Optional[int] = ...) -> None: ...

class GetGateRequest(_message.Message):
    __slots__ = ("run_id", "gate_id")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    gate_id: str
    def __init__(self, run_id: _Optional[str] = ..., gate_id: _Optional[str] = ...) -> None: ...

class SetGateBudgetRequest(_message.Message):
    __slots__ = ("run_id", "gate_id", "idempotency_key", "budget")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    BUDGET_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    gate_id: str
    idempotency_key: str
    budget: _profile_pb2.GateBudget
    def __init__(self, run_id: _Optional[str] = ..., gate_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., budget: _Optional[_Union[_profile_pb2.GateBudget, _Mapping]] = ...) -> None: ...

class RetireGateRequest(_message.Message):
    __slots__ = ("run_id", "gate_id", "idempotency_key")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    gate_id: str
    idempotency_key: str
    def __init__(self, run_id: _Optional[str] = ..., gate_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class ListGateFiringsRequest(_message.Message):
    __slots__ = ("run_id", "gate_id", "limit", "before_sequence")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    BEFORE_SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    gate_id: str
    limit: int
    before_sequence: int
    def __init__(self, run_id: _Optional[str] = ..., gate_id: _Optional[str] = ..., limit: _Optional[int] = ..., before_sequence: _Optional[int] = ...) -> None: ...

class ListMetricSeriesRequest(_message.Message):
    __slots__ = ("run_ids", "node_id", "name", "limit")
    RUN_IDS_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    run_ids: _containers.RepeatedScalarFieldContainer[str]
    node_id: str
    name: str
    limit: int
    def __init__(self, run_ids: _Optional[_Iterable[str]] = ..., node_id: _Optional[str] = ..., name: _Optional[str] = ..., limit: _Optional[int] = ...) -> None: ...

class MetricSeriesItem(_message.Message):
    __slots__ = ("run_id", "node_id", "name", "point_count", "latest_value", "latest_step", "latest_at")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    POINT_COUNT_FIELD_NUMBER: _ClassVar[int]
    LATEST_VALUE_FIELD_NUMBER: _ClassVar[int]
    LATEST_STEP_FIELD_NUMBER: _ClassVar[int]
    LATEST_AT_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_id: str
    name: str
    point_count: int
    latest_value: float
    latest_step: float
    latest_at: _timestamp_pb2.Timestamp
    def __init__(self, run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., name: _Optional[str] = ..., point_count: _Optional[int] = ..., latest_value: _Optional[float] = ..., latest_step: _Optional[float] = ..., latest_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class ListMetricSeriesResponse(_message.Message):
    __slots__ = ("series",)
    SERIES_FIELD_NUMBER: _ClassVar[int]
    series: _containers.RepeatedCompositeFieldContainer[MetricSeriesItem]
    def __init__(self, series: _Optional[_Iterable[_Union[MetricSeriesItem, _Mapping]]] = ...) -> None: ...

class QueryMetricPointsRequest(_message.Message):
    __slots__ = ("run_ids", "name", "node_id", "min_step", "max_step", "limit", "page_token")
    RUN_IDS_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    MIN_STEP_FIELD_NUMBER: _ClassVar[int]
    MAX_STEP_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    run_ids: _containers.RepeatedScalarFieldContainer[str]
    name: str
    node_id: str
    min_step: float
    max_step: float
    limit: int
    page_token: str
    def __init__(self, run_ids: _Optional[_Iterable[str]] = ..., name: _Optional[str] = ..., node_id: _Optional[str] = ..., min_step: _Optional[float] = ..., max_step: _Optional[float] = ..., limit: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class MetricPointItem(_message.Message):
    __slots__ = ("run_id", "node_id", "name", "value", "step", "created_at")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    STEP_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_id: str
    name: str
    value: float
    step: float
    created_at: _timestamp_pb2.Timestamp
    def __init__(self, run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., name: _Optional[str] = ..., value: _Optional[float] = ..., step: _Optional[float] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class QueryMetricPointsResponse(_message.Message):
    __slots__ = ("points", "truncated", "next_page_token")
    POINTS_FIELD_NUMBER: _ClassVar[int]
    TRUNCATED_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    points: _containers.RepeatedCompositeFieldContainer[MetricPointItem]
    truncated: bool
    next_page_token: str
    def __init__(self, points: _Optional[_Iterable[_Union[MetricPointItem, _Mapping]]] = ..., truncated: _Optional[bool] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class GetLatestProgressRequest(_message.Message):
    __slots__ = ("run_id", "node_id")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_id: str
    def __init__(self, run_id: _Optional[str] = ..., node_id: _Optional[str] = ...) -> None: ...

class NodeProgressItem(_message.Message):
    __slots__ = ("run_id", "node_id", "current", "total", "message", "updated_at")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    CURRENT_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_id: str
    current: int
    total: int
    message: str
    updated_at: _timestamp_pb2.Timestamp
    def __init__(self, run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., current: _Optional[int] = ..., total: _Optional[int] = ..., message: _Optional[str] = ..., updated_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class GetLatestProgressResponse(_message.Message):
    __slots__ = ("progress",)
    PROGRESS_FIELD_NUMBER: _ClassVar[int]
    progress: _containers.RepeatedCompositeFieldContainer[NodeProgressItem]
    def __init__(self, progress: _Optional[_Iterable[_Union[NodeProgressItem, _Mapping]]] = ...) -> None: ...

class ListArtifactsRequest(_message.Message):
    __slots__ = ("lab_id", "run_id", "node_id", "kind", "query", "limit", "offset")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    QUERY_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    run_id: str
    node_id: str
    kind: str
    query: str
    limit: int
    offset: int
    def __init__(self, lab_id: _Optional[str] = ..., run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., kind: _Optional[str] = ..., query: _Optional[str] = ..., limit: _Optional[int] = ..., offset: _Optional[int] = ...) -> None: ...

class LabArtifact(_message.Message):
    __slots__ = ("artifact_id", "lab_id", "kind", "name", "media_type", "size_bytes", "content_hash", "external_uri", "producer_run_id", "producer_node_id", "metadata_json", "created_at")
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    CONTENT_HASH_FIELD_NUMBER: _ClassVar[int]
    EXTERNAL_URI_FIELD_NUMBER: _ClassVar[int]
    PRODUCER_RUN_ID_FIELD_NUMBER: _ClassVar[int]
    PRODUCER_NODE_ID_FIELD_NUMBER: _ClassVar[int]
    METADATA_JSON_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    artifact_id: str
    lab_id: str
    kind: str
    name: str
    media_type: str
    size_bytes: int
    content_hash: str
    external_uri: str
    producer_run_id: str
    producer_node_id: str
    metadata_json: str
    created_at: _timestamp_pb2.Timestamp
    def __init__(self, artifact_id: _Optional[str] = ..., lab_id: _Optional[str] = ..., kind: _Optional[str] = ..., name: _Optional[str] = ..., media_type: _Optional[str] = ..., size_bytes: _Optional[int] = ..., content_hash: _Optional[str] = ..., external_uri: _Optional[str] = ..., producer_run_id: _Optional[str] = ..., producer_node_id: _Optional[str] = ..., metadata_json: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class ListArtifactsResponse(_message.Message):
    __slots__ = ("artifacts", "total", "has_more")
    ARTIFACTS_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    HAS_MORE_FIELD_NUMBER: _ClassVar[int]
    artifacts: _containers.RepeatedCompositeFieldContainer[LabArtifact]
    total: int
    has_more: bool
    def __init__(self, artifacts: _Optional[_Iterable[_Union[LabArtifact, _Mapping]]] = ..., total: _Optional[int] = ..., has_more: _Optional[bool] = ...) -> None: ...

class GetArtifactMetadataRequest(_message.Message):
    __slots__ = ("lab_id", "artifact_id", "content_hash")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    CONTENT_HASH_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    artifact_id: str
    content_hash: str
    def __init__(self, lab_id: _Optional[str] = ..., artifact_id: _Optional[str] = ..., content_hash: _Optional[str] = ...) -> None: ...

class GetArtifactLineageRequest(_message.Message):
    __slots__ = ("lab_id", "artifact_id")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    artifact_id: str
    def __init__(self, lab_id: _Optional[str] = ..., artifact_id: _Optional[str] = ...) -> None: ...

class ArtifactLineageEdge(_message.Message):
    __slots__ = ("source_artifact_id", "target_artifact_id", "run_id", "node_id", "relation")
    SOURCE_ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    RELATION_FIELD_NUMBER: _ClassVar[int]
    source_artifact_id: str
    target_artifact_id: str
    run_id: str
    node_id: str
    relation: str
    def __init__(self, source_artifact_id: _Optional[str] = ..., target_artifact_id: _Optional[str] = ..., run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., relation: _Optional[str] = ...) -> None: ...

class GetArtifactLineageResponse(_message.Message):
    __slots__ = ("artifact", "upstream", "downstream", "edges")
    ARTIFACT_FIELD_NUMBER: _ClassVar[int]
    UPSTREAM_FIELD_NUMBER: _ClassVar[int]
    DOWNSTREAM_FIELD_NUMBER: _ClassVar[int]
    EDGES_FIELD_NUMBER: _ClassVar[int]
    artifact: LabArtifact
    upstream: _containers.RepeatedCompositeFieldContainer[LabArtifact]
    downstream: _containers.RepeatedCompositeFieldContainer[LabArtifact]
    edges: _containers.RepeatedCompositeFieldContainer[ArtifactLineageEdge]
    def __init__(self, artifact: _Optional[_Union[LabArtifact, _Mapping]] = ..., upstream: _Optional[_Iterable[_Union[LabArtifact, _Mapping]]] = ..., downstream: _Optional[_Iterable[_Union[LabArtifact, _Mapping]]] = ..., edges: _Optional[_Iterable[_Union[ArtifactLineageEdge, _Mapping]]] = ...) -> None: ...

class AcquireArtifactDownloadRequest(_message.Message):
    __slots__ = ("lab_id", "artifact_id")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    artifact_id: str
    def __init__(self, lab_id: _Optional[str] = ..., artifact_id: _Optional[str] = ...) -> None: ...

class ListNotesRequest(_message.Message):
    __slots__ = ("lab_id", "query", "namespaces", "limit", "cursor")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    QUERY_FIELD_NUMBER: _ClassVar[int]
    NAMESPACES_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    CURSOR_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    query: str
    namespaces: _containers.RepeatedScalarFieldContainer[str]
    limit: int
    cursor: str
    def __init__(self, lab_id: _Optional[str] = ..., query: _Optional[str] = ..., namespaces: _Optional[_Iterable[str]] = ..., limit: _Optional[int] = ..., cursor: _Optional[str] = ...) -> None: ...

class NoteRecord(_message.Message):
    __slots__ = ("note_id", "lab_id", "title", "body", "namespace", "revision", "created_by", "created_at", "updated_at", "targets")
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    BODY_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    CREATED_BY_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    TARGETS_FIELD_NUMBER: _ClassVar[int]
    note_id: str
    lab_id: str
    title: str
    body: str
    namespace: str
    revision: int
    created_by: str
    created_at: _timestamp_pb2.Timestamp
    updated_at: _timestamp_pb2.Timestamp
    targets: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, note_id: _Optional[str] = ..., lab_id: _Optional[str] = ..., title: _Optional[str] = ..., body: _Optional[str] = ..., namespace: _Optional[str] = ..., revision: _Optional[int] = ..., created_by: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., updated_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., targets: _Optional[_Iterable[str]] = ...) -> None: ...

class NotePreview(_message.Message):
    __slots__ = ("note_id", "lab_id", "title", "body", "namespace", "body_truncated", "updated_at", "targets")
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    BODY_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    BODY_TRUNCATED_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    TARGETS_FIELD_NUMBER: _ClassVar[int]
    note_id: str
    lab_id: str
    title: str
    body: str
    namespace: str
    body_truncated: bool
    updated_at: _timestamp_pb2.Timestamp
    targets: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, note_id: _Optional[str] = ..., lab_id: _Optional[str] = ..., title: _Optional[str] = ..., body: _Optional[str] = ..., namespace: _Optional[str] = ..., body_truncated: _Optional[bool] = ..., updated_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., targets: _Optional[_Iterable[str]] = ...) -> None: ...

class ListNotesResponse(_message.Message):
    __slots__ = ("notes", "next_cursor")
    NOTES_FIELD_NUMBER: _ClassVar[int]
    NEXT_CURSOR_FIELD_NUMBER: _ClassVar[int]
    notes: _containers.RepeatedCompositeFieldContainer[NotePreview]
    next_cursor: str
    def __init__(self, notes: _Optional[_Iterable[_Union[NotePreview, _Mapping]]] = ..., next_cursor: _Optional[str] = ...) -> None: ...

class GetNoteRequest(_message.Message):
    __slots__ = ("lab_id", "note_id", "revision")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    note_id: str
    revision: int
    def __init__(self, lab_id: _Optional[str] = ..., note_id: _Optional[str] = ..., revision: _Optional[int] = ...) -> None: ...

class SaveNoteRequest(_message.Message):
    __slots__ = ("lab_id", "note_id", "title", "body", "namespace", "idempotency_key")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    BODY_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    note_id: str
    title: str
    body: str
    namespace: str
    idempotency_key: str
    def __init__(self, lab_id: _Optional[str] = ..., note_id: _Optional[str] = ..., title: _Optional[str] = ..., body: _Optional[str] = ..., namespace: _Optional[str] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class DeleteNoteRequest(_message.Message):
    __slots__ = ("lab_id", "note_id", "idempotency_key")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    note_id: str
    idempotency_key: str
    def __init__(self, lab_id: _Optional[str] = ..., note_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class DeleteNoteResponse(_message.Message):
    __slots__ = ("note_id",)
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    note_id: str
    def __init__(self, note_id: _Optional[str] = ...) -> None: ...

class ListNoteHistoryRequest(_message.Message):
    __slots__ = ("lab_id", "note_id", "limit", "cursor")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    CURSOR_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    note_id: str
    limit: int
    cursor: str
    def __init__(self, lab_id: _Optional[str] = ..., note_id: _Optional[str] = ..., limit: _Optional[int] = ..., cursor: _Optional[str] = ...) -> None: ...

class NoteRevisionSummary(_message.Message):
    __slots__ = ("note_id", "revision", "title", "namespace", "edited_by", "created_at")
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    EDITED_BY_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    note_id: str
    revision: int
    title: str
    namespace: str
    edited_by: str
    created_at: _timestamp_pb2.Timestamp
    def __init__(self, note_id: _Optional[str] = ..., revision: _Optional[int] = ..., title: _Optional[str] = ..., namespace: _Optional[str] = ..., edited_by: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class ListNoteHistoryResponse(_message.Message):
    __slots__ = ("revisions", "next_cursor")
    REVISIONS_FIELD_NUMBER: _ClassVar[int]
    NEXT_CURSOR_FIELD_NUMBER: _ClassVar[int]
    revisions: _containers.RepeatedCompositeFieldContainer[NoteRevisionSummary]
    next_cursor: str
    def __init__(self, revisions: _Optional[_Iterable[_Union[NoteRevisionSummary, _Mapping]]] = ..., next_cursor: _Optional[str] = ...) -> None: ...

class GetNoteGraphRequest(_message.Message):
    __slots__ = ("lab_id", "namespaces")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACES_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    namespaces: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, lab_id: _Optional[str] = ..., namespaces: _Optional[_Iterable[str]] = ...) -> None: ...

class NoteGraphNode(_message.Message):
    __slots__ = ("note_id", "lab_id", "title", "namespace")
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    note_id: str
    lab_id: str
    title: str
    namespace: str
    def __init__(self, note_id: _Optional[str] = ..., lab_id: _Optional[str] = ..., title: _Optional[str] = ..., namespace: _Optional[str] = ...) -> None: ...

class NoteGraphEdge(_message.Message):
    __slots__ = ("source_note_id", "target_kind", "target_id")
    SOURCE_NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_KIND_FIELD_NUMBER: _ClassVar[int]
    TARGET_ID_FIELD_NUMBER: _ClassVar[int]
    source_note_id: str
    target_kind: str
    target_id: str
    def __init__(self, source_note_id: _Optional[str] = ..., target_kind: _Optional[str] = ..., target_id: _Optional[str] = ...) -> None: ...

class GetNoteGraphResponse(_message.Message):
    __slots__ = ("nodes", "edges", "partial")
    NODES_FIELD_NUMBER: _ClassVar[int]
    EDGES_FIELD_NUMBER: _ClassVar[int]
    PARTIAL_FIELD_NUMBER: _ClassVar[int]
    nodes: _containers.RepeatedCompositeFieldContainer[NoteGraphNode]
    edges: _containers.RepeatedCompositeFieldContainer[NoteGraphEdge]
    partial: bool
    def __init__(self, nodes: _Optional[_Iterable[_Union[NoteGraphNode, _Mapping]]] = ..., edges: _Optional[_Iterable[_Union[NoteGraphEdge, _Mapping]]] = ..., partial: _Optional[bool] = ...) -> None: ...

class ListNoteNamespacesRequest(_message.Message):
    __slots__ = ("lab_id",)
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    def __init__(self, lab_id: _Optional[str] = ...) -> None: ...

class ListNoteNamespacesResponse(_message.Message):
    __slots__ = ("namespaces",)
    NAMESPACES_FIELD_NUMBER: _ClassVar[int]
    namespaces: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, namespaces: _Optional[_Iterable[str]] = ...) -> None: ...
