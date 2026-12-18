import datetime

from athena._proto.common.v1 import errors_pb2 as _errors_pb2
from athena._proto.execution.v1 import output_pb2 as _output_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class RunStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RUN_STATUS_UNSPECIFIED: _ClassVar[RunStatus]
    RUN_STATUS_PREPARING: _ClassVar[RunStatus]
    RUN_STATUS_CREATED: _ClassVar[RunStatus]
    RUN_STATUS_RUNNING: _ClassVar[RunStatus]
    RUN_STATUS_PAUSED: _ClassVar[RunStatus]
    RUN_STATUS_KILLING: _ClassVar[RunStatus]
    RUN_STATUS_SUCCEEDED: _ClassVar[RunStatus]
    RUN_STATUS_FAILED: _ClassVar[RunStatus]
    RUN_STATUS_KILLED: _ClassVar[RunStatus]
RUN_STATUS_UNSPECIFIED: RunStatus
RUN_STATUS_PREPARING: RunStatus
RUN_STATUS_CREATED: RunStatus
RUN_STATUS_RUNNING: RunStatus
RUN_STATUS_PAUSED: RunStatus
RUN_STATUS_KILLING: RunStatus
RUN_STATUS_SUCCEEDED: RunStatus
RUN_STATUS_FAILED: RunStatus
RUN_STATUS_KILLED: RunStatus

class RequestedRunSource(_message.Message):
    __slots__ = ("attachment", "published_branch", "published_commit")
    ATTACHMENT_FIELD_NUMBER: _ClassVar[int]
    PUBLISHED_BRANCH_FIELD_NUMBER: _ClassVar[int]
    PUBLISHED_COMMIT_FIELD_NUMBER: _ClassVar[int]
    attachment: AttachmentSelector
    published_branch: PublishedBranchSelector
    published_commit: PublishedCommitSelector
    def __init__(self, attachment: _Optional[_Union[AttachmentSelector, _Mapping]] = ..., published_branch: _Optional[_Union[PublishedBranchSelector, _Mapping]] = ..., published_commit: _Optional[_Union[PublishedCommitSelector, _Mapping]] = ...) -> None: ...

class AttachmentSelector(_message.Message):
    __slots__ = ("source_id", "selection_version")
    SOURCE_ID_FIELD_NUMBER: _ClassVar[int]
    SELECTION_VERSION_FIELD_NUMBER: _ClassVar[int]
    source_id: str
    selection_version: int
    def __init__(self, source_id: _Optional[str] = ..., selection_version: _Optional[int] = ...) -> None: ...

class PublishedBranchSelector(_message.Message):
    __slots__ = ("repo_url", "branch_name")
    REPO_URL_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    repo_url: str
    branch_name: str
    def __init__(self, repo_url: _Optional[str] = ..., branch_name: _Optional[str] = ...) -> None: ...

class PublishedCommitSelector(_message.Message):
    __slots__ = ("repo_url", "commit_sha")
    REPO_URL_FIELD_NUMBER: _ClassVar[int]
    COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    repo_url: str
    commit_sha: str
    def __init__(self, repo_url: _Optional[str] = ..., commit_sha: _Optional[str] = ...) -> None: ...

class RunLaunchSource(_message.Message):
    __slots__ = ("published", "attachment")
    PUBLISHED_FIELD_NUMBER: _ClassVar[int]
    ATTACHMENT_FIELD_NUMBER: _ClassVar[int]
    published: PublishedRunLaunchSource
    attachment: AttachmentRunLaunchSource
    def __init__(self, published: _Optional[_Union[PublishedRunLaunchSource, _Mapping]] = ..., attachment: _Optional[_Union[AttachmentRunLaunchSource, _Mapping]] = ...) -> None: ...

class PublishedRunLaunchSource(_message.Message):
    __slots__ = ("repo_id", "repo_url", "branch_name", "requested_commit_sha", "resolved_commit_sha")
    REPO_ID_FIELD_NUMBER: _ClassVar[int]
    REPO_URL_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    REQUESTED_COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    RESOLVED_COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    repo_id: str
    repo_url: str
    branch_name: str
    requested_commit_sha: str
    resolved_commit_sha: str
    def __init__(self, repo_id: _Optional[str] = ..., repo_url: _Optional[str] = ..., branch_name: _Optional[str] = ..., requested_commit_sha: _Optional[str] = ..., resolved_commit_sha: _Optional[str] = ...) -> None: ...

class PreparingAttachmentRevision(_message.Message):
    __slots__ = ("observed_head_sha", "is_dirty")
    OBSERVED_HEAD_SHA_FIELD_NUMBER: _ClassVar[int]
    IS_DIRTY_FIELD_NUMBER: _ClassVar[int]
    observed_head_sha: str
    is_dirty: bool
    def __init__(self, observed_head_sha: _Optional[str] = ..., is_dirty: _Optional[bool] = ...) -> None: ...

class PublishedAttachmentRevision(_message.Message):
    __slots__ = ("commit_sha",)
    COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    commit_sha: str
    def __init__(self, commit_sha: _Optional[str] = ...) -> None: ...

class AttachmentRunLaunchSource(_message.Message):
    __slots__ = ("attachment_id", "workspace_id", "authoring_context_id", "repo_id", "repo_url", "branch_name", "preparing", "published")
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    WORKSPACE_ID_FIELD_NUMBER: _ClassVar[int]
    AUTHORING_CONTEXT_ID_FIELD_NUMBER: _ClassVar[int]
    REPO_ID_FIELD_NUMBER: _ClassVar[int]
    REPO_URL_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    PREPARING_FIELD_NUMBER: _ClassVar[int]
    PUBLISHED_FIELD_NUMBER: _ClassVar[int]
    attachment_id: str
    workspace_id: str
    authoring_context_id: str
    repo_id: str
    repo_url: str
    branch_name: str
    preparing: PreparingAttachmentRevision
    published: PublishedAttachmentRevision
    def __init__(self, attachment_id: _Optional[str] = ..., workspace_id: _Optional[str] = ..., authoring_context_id: _Optional[str] = ..., repo_id: _Optional[str] = ..., repo_url: _Optional[str] = ..., branch_name: _Optional[str] = ..., preparing: _Optional[_Union[PreparingAttachmentRevision, _Mapping]] = ..., published: _Optional[_Union[PublishedAttachmentRevision, _Mapping]] = ...) -> None: ...

class RunCapabilities(_message.Message):
    __slots__ = ("can_start", "can_pause", "can_resume", "can_kill")
    CAN_START_FIELD_NUMBER: _ClassVar[int]
    CAN_PAUSE_FIELD_NUMBER: _ClassVar[int]
    CAN_RESUME_FIELD_NUMBER: _ClassVar[int]
    CAN_KILL_FIELD_NUMBER: _ClassVar[int]
    can_start: bool
    can_pause: bool
    can_resume: bool
    can_kill: bool
    def __init__(self, can_start: _Optional[bool] = ..., can_pause: _Optional[bool] = ..., can_resume: _Optional[bool] = ..., can_kill: _Optional[bool] = ...) -> None: ...

class RunSnapshot(_message.Message):
    __slots__ = ("run_id", "lab_id", "workflow_key", "launch_source", "resource_version", "status", "is_terminal", "failure", "held_node_ids", "created_at", "started_at", "completed_at", "capabilities", "pause_input_schema_json", "pause_review_id", "held_review_ids", "held_input_schemas_json")
    class HeldReviewIdsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    class HeldInputSchemasJsonEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    LAUNCH_SOURCE_FIELD_NUMBER: _ClassVar[int]
    RESOURCE_VERSION_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    IS_TERMINAL_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    HELD_NODE_IDS_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    STARTED_AT_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_AT_FIELD_NUMBER: _ClassVar[int]
    CAPABILITIES_FIELD_NUMBER: _ClassVar[int]
    PAUSE_INPUT_SCHEMA_JSON_FIELD_NUMBER: _ClassVar[int]
    PAUSE_REVIEW_ID_FIELD_NUMBER: _ClassVar[int]
    HELD_REVIEW_IDS_FIELD_NUMBER: _ClassVar[int]
    HELD_INPUT_SCHEMAS_JSON_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    lab_id: str
    workflow_key: str
    launch_source: RunLaunchSource
    resource_version: int
    status: RunStatus
    is_terminal: bool
    failure: _errors_pb2.Failure
    held_node_ids: _containers.RepeatedScalarFieldContainer[str]
    created_at: _timestamp_pb2.Timestamp
    started_at: _timestamp_pb2.Timestamp
    completed_at: _timestamp_pb2.Timestamp
    capabilities: RunCapabilities
    pause_input_schema_json: str
    pause_review_id: str
    held_review_ids: _containers.ScalarMap[str, str]
    held_input_schemas_json: _containers.ScalarMap[str, str]
    def __init__(self, run_id: _Optional[str] = ..., lab_id: _Optional[str] = ..., workflow_key: _Optional[str] = ..., launch_source: _Optional[_Union[RunLaunchSource, _Mapping]] = ..., resource_version: _Optional[int] = ..., status: _Optional[_Union[RunStatus, str]] = ..., is_terminal: _Optional[bool] = ..., failure: _Optional[_Union[_errors_pb2.Failure, _Mapping]] = ..., held_node_ids: _Optional[_Iterable[str]] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., started_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., completed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., capabilities: _Optional[_Union[RunCapabilities, _Mapping]] = ..., pause_input_schema_json: _Optional[str] = ..., pause_review_id: _Optional[str] = ..., held_review_ids: _Optional[_Mapping[str, str]] = ..., held_input_schemas_json: _Optional[_Mapping[str, str]] = ...) -> None: ...

class SnapshotComplete(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class RunDeleted(_message.Message):
    __slots__ = ("run_id",)
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    def __init__(self, run_id: _Optional[str] = ...) -> None: ...

class WatchRunsResponse(_message.Message):
    __slots__ = ("snapshot", "snapshot_complete", "run_deleted")
    SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_COMPLETE_FIELD_NUMBER: _ClassVar[int]
    RUN_DELETED_FIELD_NUMBER: _ClassVar[int]
    snapshot: RunSnapshot
    snapshot_complete: SnapshotComplete
    run_deleted: RunDeleted
    def __init__(self, snapshot: _Optional[_Union[RunSnapshot, _Mapping]] = ..., snapshot_complete: _Optional[_Union[SnapshotComplete, _Mapping]] = ..., run_deleted: _Optional[_Union[RunDeleted, _Mapping]] = ...) -> None: ...

class RunOutputPage(_message.Message):
    __slots__ = ("outputs", "error")
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    outputs: _output_pb2.ExecutionOutputPage
    error: TerminalRunError
    def __init__(self, outputs: _Optional[_Union[_output_pb2.ExecutionOutputPage, _Mapping]] = ..., error: _Optional[_Union[TerminalRunError, _Mapping]] = ...) -> None: ...

class TerminalRunError(_message.Message):
    __slots__ = ("status", "failure")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    status: RunStatus
    failure: _errors_pb2.Failure
    def __init__(self, status: _Optional[_Union[RunStatus, str]] = ..., failure: _Optional[_Union[_errors_pb2.Failure, _Mapping]] = ...) -> None: ...

class RunMetric(_message.Message):
    __slots__ = ("value",)
    VALUE_FIELD_NUMBER: _ClassVar[int]
    value: float
    def __init__(self, value: _Optional[float] = ...) -> None: ...
