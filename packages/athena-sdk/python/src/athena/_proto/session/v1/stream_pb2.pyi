import datetime

from athena._proto.session.v1 import agent_pb2 as _agent_pb2
from athena._proto.session.v1 import message_pb2 as _message_pb2
from athena._proto.session.v1 import session_pb2 as _session_pb2
from google.protobuf import empty_pb2 as _empty_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class SessionActivityStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SESSION_ACTIVITY_STATUS_UNSPECIFIED: _ClassVar[SessionActivityStatus]
    SESSION_ACTIVITY_STATUS_IDLE: _ClassVar[SessionActivityStatus]
    SESSION_ACTIVITY_STATUS_PROCESSING: _ClassVar[SessionActivityStatus]
    SESSION_ACTIVITY_STATUS_ERROR: _ClassVar[SessionActivityStatus]
    SESSION_ACTIVITY_STATUS_ARCHIVED: _ClassVar[SessionActivityStatus]
    SESSION_ACTIVITY_STATUS_WAITING: _ClassVar[SessionActivityStatus]

class PendingRequestState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PENDING_REQUEST_STATE_UNSPECIFIED: _ClassVar[PendingRequestState]
    PENDING_REQUEST_STATE_PENDING: _ClassVar[PendingRequestState]
    PENDING_REQUEST_STATE_RESPONSE_QUEUED: _ClassVar[PendingRequestState]
    PENDING_REQUEST_STATE_RESOLVED: _ClassVar[PendingRequestState]
    PENDING_REQUEST_STATE_CANCELLED: _ClassVar[PendingRequestState]

class DirectiveDeliveryMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DIRECTIVE_DELIVERY_MODE_UNSPECIFIED: _ClassVar[DirectiveDeliveryMode]
    DIRECTIVE_DELIVERY_MODE_MANUAL: _ClassVar[DirectiveDeliveryMode]
    DIRECTIVE_DELIVERY_MODE_AUTO: _ClassVar[DirectiveDeliveryMode]
SESSION_ACTIVITY_STATUS_UNSPECIFIED: SessionActivityStatus
SESSION_ACTIVITY_STATUS_IDLE: SessionActivityStatus
SESSION_ACTIVITY_STATUS_PROCESSING: SessionActivityStatus
SESSION_ACTIVITY_STATUS_ERROR: SessionActivityStatus
SESSION_ACTIVITY_STATUS_ARCHIVED: SessionActivityStatus
SESSION_ACTIVITY_STATUS_WAITING: SessionActivityStatus
PENDING_REQUEST_STATE_UNSPECIFIED: PendingRequestState
PENDING_REQUEST_STATE_PENDING: PendingRequestState
PENDING_REQUEST_STATE_RESPONSE_QUEUED: PendingRequestState
PENDING_REQUEST_STATE_RESOLVED: PendingRequestState
PENDING_REQUEST_STATE_CANCELLED: PendingRequestState
DIRECTIVE_DELIVERY_MODE_UNSPECIFIED: DirectiveDeliveryMode
DIRECTIVE_DELIVERY_MODE_MANUAL: DirectiveDeliveryMode
DIRECTIVE_DELIVERY_MODE_AUTO: DirectiveDeliveryMode

class ActivePendingRequest(_message.Message):
    __slots__ = ("state", "approval", "question")
    STATE_FIELD_NUMBER: _ClassVar[int]
    APPROVAL_FIELD_NUMBER: _ClassVar[int]
    QUESTION_FIELD_NUMBER: _ClassVar[int]
    state: PendingRequestState
    approval: _agent_pb2.AgentApprovalRequest
    question: _agent_pb2.AgentQuestionRequest
    def __init__(self, state: _Optional[_Union[PendingRequestState, str]] = ..., approval: _Optional[_Union[_agent_pb2.AgentApprovalRequest, _Mapping]] = ..., question: _Optional[_Union[_agent_pb2.AgentQuestionRequest, _Mapping]] = ...) -> None: ...

class ActiveToolCall(_message.Message):
    __slots__ = ("turn_call_id", "tool_index", "tool_use_id", "tool_name", "state")
    TURN_CALL_ID_FIELD_NUMBER: _ClassVar[int]
    TOOL_INDEX_FIELD_NUMBER: _ClassVar[int]
    TOOL_USE_ID_FIELD_NUMBER: _ClassVar[int]
    TOOL_NAME_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    turn_call_id: str
    tool_index: int
    tool_use_id: str
    tool_name: str
    state: str
    def __init__(self, turn_call_id: _Optional[str] = ..., tool_index: _Optional[int] = ..., tool_use_id: _Optional[str] = ..., tool_name: _Optional[str] = ..., state: _Optional[str] = ...) -> None: ...

class ActiveRuntime(_message.Message):
    __slots__ = ("turn_id", "turn_index", "turn_phase", "pending_request", "tool_calls")
    TURN_ID_FIELD_NUMBER: _ClassVar[int]
    TURN_INDEX_FIELD_NUMBER: _ClassVar[int]
    TURN_PHASE_FIELD_NUMBER: _ClassVar[int]
    PENDING_REQUEST_FIELD_NUMBER: _ClassVar[int]
    TOOL_CALLS_FIELD_NUMBER: _ClassVar[int]
    turn_id: str
    turn_index: int
    turn_phase: str
    pending_request: ActivePendingRequest
    tool_calls: _containers.RepeatedCompositeFieldContainer[ActiveToolCall]
    def __init__(self, turn_id: _Optional[str] = ..., turn_index: _Optional[int] = ..., turn_phase: _Optional[str] = ..., pending_request: _Optional[_Union[ActivePendingRequest, _Mapping]] = ..., tool_calls: _Optional[_Iterable[_Union[ActiveToolCall, _Mapping]]] = ...) -> None: ...

class SessionSummary(_message.Message):
    __slots__ = ("session", "created_by_user_id", "status", "pending_directive_count", "open_agent_id", "active_runtime", "created_at", "last_activity", "can_use_session")
    SESSION_FIELD_NUMBER: _ClassVar[int]
    CREATED_BY_USER_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PENDING_DIRECTIVE_COUNT_FIELD_NUMBER: _ClassVar[int]
    OPEN_AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_RUNTIME_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    LAST_ACTIVITY_FIELD_NUMBER: _ClassVar[int]
    CAN_USE_SESSION_FIELD_NUMBER: _ClassVar[int]
    session: _session_pb2.Session
    created_by_user_id: str
    status: SessionActivityStatus
    pending_directive_count: int
    open_agent_id: str
    active_runtime: ActiveRuntime
    created_at: _timestamp_pb2.Timestamp
    last_activity: _timestamp_pb2.Timestamp
    can_use_session: bool
    def __init__(self, session: _Optional[_Union[_session_pb2.Session, _Mapping]] = ..., created_by_user_id: _Optional[str] = ..., status: _Optional[_Union[SessionActivityStatus, str]] = ..., pending_directive_count: _Optional[int] = ..., open_agent_id: _Optional[str] = ..., active_runtime: _Optional[_Union[ActiveRuntime, _Mapping]] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., last_activity: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., can_use_session: _Optional[bool] = ...) -> None: ...

class DelegatedRequest(_message.Message):
    __slots__ = ("agent_id", "agent_name", "session_id", "session_title", "pending", "repo_id", "branch_name", "worktree_path", "agent_ordinal", "agent_starter_preview")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_NAME_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_TITLE_FIELD_NUMBER: _ClassVar[int]
    PENDING_FIELD_NUMBER: _ClassVar[int]
    REPO_ID_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    WORKTREE_PATH_FIELD_NUMBER: _ClassVar[int]
    AGENT_ORDINAL_FIELD_NUMBER: _ClassVar[int]
    AGENT_STARTER_PREVIEW_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    agent_name: str
    session_id: str
    session_title: str
    pending: ActivePendingRequest
    repo_id: str
    branch_name: str
    worktree_path: str
    agent_ordinal: int
    agent_starter_preview: str
    def __init__(self, agent_id: _Optional[str] = ..., agent_name: _Optional[str] = ..., session_id: _Optional[str] = ..., session_title: _Optional[str] = ..., pending: _Optional[_Union[ActivePendingRequest, _Mapping]] = ..., repo_id: _Optional[str] = ..., branch_name: _Optional[str] = ..., worktree_path: _Optional[str] = ..., agent_ordinal: _Optional[int] = ..., agent_starter_preview: _Optional[str] = ...) -> None: ...

class AgentSummary(_message.Message):
    __slots__ = ("agent", "ordinal", "display_name", "starter_preview", "status", "pending_directive_count", "active_runtime", "can_interact", "delegated_requests", "children")
    AGENT_FIELD_NUMBER: _ClassVar[int]
    ORDINAL_FIELD_NUMBER: _ClassVar[int]
    DISPLAY_NAME_FIELD_NUMBER: _ClassVar[int]
    STARTER_PREVIEW_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PENDING_DIRECTIVE_COUNT_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_RUNTIME_FIELD_NUMBER: _ClassVar[int]
    CAN_INTERACT_FIELD_NUMBER: _ClassVar[int]
    DELEGATED_REQUESTS_FIELD_NUMBER: _ClassVar[int]
    CHILDREN_FIELD_NUMBER: _ClassVar[int]
    agent: _agent_pb2.Agent
    ordinal: int
    display_name: str
    starter_preview: str
    status: SessionActivityStatus
    pending_directive_count: int
    active_runtime: ActiveRuntime
    can_interact: bool
    delegated_requests: _containers.RepeatedCompositeFieldContainer[DelegatedRequest]
    children: _containers.RepeatedCompositeFieldContainer[_agent_pb2.AgentRelative]
    def __init__(self, agent: _Optional[_Union[_agent_pb2.Agent, _Mapping]] = ..., ordinal: _Optional[int] = ..., display_name: _Optional[str] = ..., starter_preview: _Optional[str] = ..., status: _Optional[_Union[SessionActivityStatus, str]] = ..., pending_directive_count: _Optional[int] = ..., active_runtime: _Optional[_Union[ActiveRuntime, _Mapping]] = ..., can_interact: _Optional[bool] = ..., delegated_requests: _Optional[_Iterable[_Union[DelegatedRequest, _Mapping]]] = ..., children: _Optional[_Iterable[_Union[_agent_pb2.AgentRelative, _Mapping]]] = ...) -> None: ...

class QueueDirectivePreview(_message.Message):
    __slots__ = ("directive_id", "kind", "delivery_mode", "source_event_id", "source_run_id", "coalescing_key", "created_at", "preview_text", "attachments")
    DIRECTIVE_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_MODE_FIELD_NUMBER: _ClassVar[int]
    SOURCE_EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    SOURCE_RUN_ID_FIELD_NUMBER: _ClassVar[int]
    COALESCING_KEY_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    PREVIEW_TEXT_FIELD_NUMBER: _ClassVar[int]
    ATTACHMENTS_FIELD_NUMBER: _ClassVar[int]
    directive_id: str
    kind: str
    delivery_mode: DirectiveDeliveryMode
    source_event_id: str
    source_run_id: str
    coalescing_key: str
    created_at: _timestamp_pb2.Timestamp
    preview_text: str
    attachments: _containers.RepeatedCompositeFieldContainer[_message_pb2.MessageAttachment]
    def __init__(self, directive_id: _Optional[str] = ..., kind: _Optional[str] = ..., delivery_mode: _Optional[_Union[DirectiveDeliveryMode, str]] = ..., source_event_id: _Optional[str] = ..., source_run_id: _Optional[str] = ..., coalescing_key: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., preview_text: _Optional[str] = ..., attachments: _Optional[_Iterable[_Union[_message_pb2.MessageAttachment, _Mapping]]] = ...) -> None: ...

class QueueGroupSummary(_message.Message):
    __slots__ = ("delivery_mode", "kind", "source_run_id", "coalescing_key", "count", "directive_count", "latest_summary", "oldest_created_at", "newest_created_at", "directives")
    DELIVERY_MODE_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    SOURCE_RUN_ID_FIELD_NUMBER: _ClassVar[int]
    COALESCING_KEY_FIELD_NUMBER: _ClassVar[int]
    COUNT_FIELD_NUMBER: _ClassVar[int]
    DIRECTIVE_COUNT_FIELD_NUMBER: _ClassVar[int]
    LATEST_SUMMARY_FIELD_NUMBER: _ClassVar[int]
    OLDEST_CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    NEWEST_CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    DIRECTIVES_FIELD_NUMBER: _ClassVar[int]
    delivery_mode: DirectiveDeliveryMode
    kind: str
    source_run_id: str
    coalescing_key: str
    count: int
    directive_count: int
    latest_summary: str
    oldest_created_at: _timestamp_pb2.Timestamp
    newest_created_at: _timestamp_pb2.Timestamp
    directives: _containers.RepeatedCompositeFieldContainer[QueueDirectivePreview]
    def __init__(self, delivery_mode: _Optional[_Union[DirectiveDeliveryMode, str]] = ..., kind: _Optional[str] = ..., source_run_id: _Optional[str] = ..., coalescing_key: _Optional[str] = ..., count: _Optional[int] = ..., directive_count: _Optional[int] = ..., latest_summary: _Optional[str] = ..., oldest_created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., newest_created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., directives: _Optional[_Iterable[_Union[QueueDirectivePreview, _Mapping]]] = ...) -> None: ...

class SessionQueueSummary(_message.Message):
    __slots__ = ("pending_count", "manual_pending_count", "auto_pending_count", "groups")
    PENDING_COUNT_FIELD_NUMBER: _ClassVar[int]
    MANUAL_PENDING_COUNT_FIELD_NUMBER: _ClassVar[int]
    AUTO_PENDING_COUNT_FIELD_NUMBER: _ClassVar[int]
    GROUPS_FIELD_NUMBER: _ClassVar[int]
    pending_count: int
    manual_pending_count: int
    auto_pending_count: int
    groups: _containers.RepeatedCompositeFieldContainer[QueueGroupSummary]
    def __init__(self, pending_count: _Optional[int] = ..., manual_pending_count: _Optional[int] = ..., auto_pending_count: _Optional[int] = ..., groups: _Optional[_Iterable[_Union[QueueGroupSummary, _Mapping]]] = ...) -> None: ...

class SessionClearResponse(_message.Message):
    __slots__ = ("open_agent_id", "archived_entry_count", "cleared_pending_directive_count")
    OPEN_AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    ARCHIVED_ENTRY_COUNT_FIELD_NUMBER: _ClassVar[int]
    CLEARED_PENDING_DIRECTIVE_COUNT_FIELD_NUMBER: _ClassVar[int]
    open_agent_id: str
    archived_entry_count: int
    cleared_pending_directive_count: int
    def __init__(self, open_agent_id: _Optional[str] = ..., archived_entry_count: _Optional[int] = ..., cleared_pending_directive_count: _Optional[int] = ...) -> None: ...

class SessionMutationStateResponse(_message.Message):
    __slots__ = ("status", "session", "agent")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    SESSION_FIELD_NUMBER: _ClassVar[int]
    AGENT_FIELD_NUMBER: _ClassVar[int]
    status: str
    session: SessionSummary
    agent: AgentSummary
    def __init__(self, status: _Optional[str] = ..., session: _Optional[_Union[SessionSummary, _Mapping]] = ..., agent: _Optional[_Union[AgentSummary, _Mapping]] = ...) -> None: ...

class SessionStateEvent(_message.Message):
    __slots__ = ("session", "agent")
    SESSION_FIELD_NUMBER: _ClassVar[int]
    AGENT_FIELD_NUMBER: _ClassVar[int]
    session: SessionSummary
    agent: AgentSummary
    def __init__(self, session: _Optional[_Union[SessionSummary, _Mapping]] = ..., agent: _Optional[_Union[AgentSummary, _Mapping]] = ...) -> None: ...

class SessionStreamControl(_message.Message):
    __slots__ = ("agent_id",)
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    def __init__(self, agent_id: _Optional[str] = ...) -> None: ...

class AssistantTextDelta(_message.Message):
    __slots__ = ("directive_id", "stream_id", "delta")
    DIRECTIVE_ID_FIELD_NUMBER: _ClassVar[int]
    STREAM_ID_FIELD_NUMBER: _ClassVar[int]
    DELTA_FIELD_NUMBER: _ClassVar[int]
    directive_id: str
    stream_id: str
    delta: str
    def __init__(self, directive_id: _Optional[str] = ..., stream_id: _Optional[str] = ..., delta: _Optional[str] = ...) -> None: ...

class AssistantTextCommit(_message.Message):
    __slots__ = ("directive_id", "stream_id", "entry")
    DIRECTIVE_ID_FIELD_NUMBER: _ClassVar[int]
    STREAM_ID_FIELD_NUMBER: _ClassVar[int]
    ENTRY_FIELD_NUMBER: _ClassVar[int]
    directive_id: str
    stream_id: str
    entry: _agent_pb2.AgentItem
    def __init__(self, directive_id: _Optional[str] = ..., stream_id: _Optional[str] = ..., entry: _Optional[_Union[_agent_pb2.AgentItem, _Mapping]] = ...) -> None: ...

class AssistantTextReset(_message.Message):
    __slots__ = ("directive_id",)
    DIRECTIVE_ID_FIELD_NUMBER: _ClassVar[int]
    directive_id: str
    def __init__(self, directive_id: _Optional[str] = ...) -> None: ...

class SessionStreamPayload(_message.Message):
    __slots__ = ("connected", "resync_required", "deleted", "session", "entry", "directive", "assistant_text_delta", "assistant_text_reset", "assistant_text_commit", "compaction_notice", "cleared")
    CONNECTED_FIELD_NUMBER: _ClassVar[int]
    RESYNC_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    DELETED_FIELD_NUMBER: _ClassVar[int]
    SESSION_FIELD_NUMBER: _ClassVar[int]
    ENTRY_FIELD_NUMBER: _ClassVar[int]
    DIRECTIVE_FIELD_NUMBER: _ClassVar[int]
    ASSISTANT_TEXT_DELTA_FIELD_NUMBER: _ClassVar[int]
    ASSISTANT_TEXT_RESET_FIELD_NUMBER: _ClassVar[int]
    ASSISTANT_TEXT_COMMIT_FIELD_NUMBER: _ClassVar[int]
    COMPACTION_NOTICE_FIELD_NUMBER: _ClassVar[int]
    CLEARED_FIELD_NUMBER: _ClassVar[int]
    connected: SessionStreamControl
    resync_required: SessionStreamControl
    deleted: SessionStreamControl
    session: SessionStateEvent
    entry: _agent_pb2.AgentItem
    directive: QueueDirectivePreview
    assistant_text_delta: AssistantTextDelta
    assistant_text_reset: AssistantTextReset
    assistant_text_commit: AssistantTextCommit
    compaction_notice: _empty_pb2.Empty
    cleared: SessionClearResponse
    def __init__(self, connected: _Optional[_Union[SessionStreamControl, _Mapping]] = ..., resync_required: _Optional[_Union[SessionStreamControl, _Mapping]] = ..., deleted: _Optional[_Union[SessionStreamControl, _Mapping]] = ..., session: _Optional[_Union[SessionStateEvent, _Mapping]] = ..., entry: _Optional[_Union[_agent_pb2.AgentItem, _Mapping]] = ..., directive: _Optional[_Union[QueueDirectivePreview, _Mapping]] = ..., assistant_text_delta: _Optional[_Union[AssistantTextDelta, _Mapping]] = ..., assistant_text_reset: _Optional[_Union[AssistantTextReset, _Mapping]] = ..., assistant_text_commit: _Optional[_Union[AssistantTextCommit, _Mapping]] = ..., compaction_notice: _Optional[_Union[_empty_pb2.Empty, _Mapping]] = ..., cleared: _Optional[_Union[SessionClearResponse, _Mapping]] = ...) -> None: ...

class WatchAgentRequest(_message.Message):
    __slots__ = ("agent_id", "resume_token")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    RESUME_TOKEN_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    resume_token: str
    def __init__(self, agent_id: _Optional[str] = ..., resume_token: _Optional[str] = ...) -> None: ...

class WatchAgentResponse(_message.Message):
    __slots__ = ("event", "resume_token")
    EVENT_FIELD_NUMBER: _ClassVar[int]
    RESUME_TOKEN_FIELD_NUMBER: _ClassVar[int]
    event: SessionStreamPayload
    resume_token: str
    def __init__(self, event: _Optional[_Union[SessionStreamPayload, _Mapping]] = ..., resume_token: _Optional[str] = ...) -> None: ...
