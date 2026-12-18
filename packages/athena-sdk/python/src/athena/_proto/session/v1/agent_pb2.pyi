import datetime

from athena._proto.common.v1 import inference_pb2 as _inference_pb2
from athena._proto.common.v1 import permissions_pb2 as _permissions_pb2
from athena._proto.session.v1 import message_pb2 as _message_pb2
from athena._proto.value.v1 import value_pb2 as _value_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class AgentTurnStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    AGENT_TURN_STATUS_UNSPECIFIED: _ClassVar[AgentTurnStatus]
    AGENT_TURN_STATUS_COMPLETED: _ClassVar[AgentTurnStatus]
    AGENT_TURN_STATUS_FAILED: _ClassVar[AgentTurnStatus]
    AGENT_TURN_STATUS_INTERRUPTED: _ClassVar[AgentTurnStatus]
    AGENT_TURN_STATUS_WAITING_FOR_APPROVAL: _ClassVar[AgentTurnStatus]
    AGENT_TURN_STATUS_WAITING_FOR_INPUT: _ClassVar[AgentTurnStatus]

class AgentItemPageAnchor(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    AGENT_ITEM_PAGE_ANCHOR_UNSPECIFIED: _ClassVar[AgentItemPageAnchor]
    AGENT_ITEM_PAGE_ANCHOR_BEGINNING: _ClassVar[AgentItemPageAnchor]
    AGENT_ITEM_PAGE_ANCHOR_LATEST: _ClassVar[AgentItemPageAnchor]

class AgentApprovalRequestKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    AGENT_APPROVAL_REQUEST_KIND_UNSPECIFIED: _ClassVar[AgentApprovalRequestKind]
    AGENT_APPROVAL_REQUEST_KIND_COMMAND: _ClassVar[AgentApprovalRequestKind]
    AGENT_APPROVAL_REQUEST_KIND_FILE_CHANGE: _ClassVar[AgentApprovalRequestKind]
    AGENT_APPROVAL_REQUEST_KIND_TOOL: _ClassVar[AgentApprovalRequestKind]
AGENT_TURN_STATUS_UNSPECIFIED: AgentTurnStatus
AGENT_TURN_STATUS_COMPLETED: AgentTurnStatus
AGENT_TURN_STATUS_FAILED: AgentTurnStatus
AGENT_TURN_STATUS_INTERRUPTED: AgentTurnStatus
AGENT_TURN_STATUS_WAITING_FOR_APPROVAL: AgentTurnStatus
AGENT_TURN_STATUS_WAITING_FOR_INPUT: AgentTurnStatus
AGENT_ITEM_PAGE_ANCHOR_UNSPECIFIED: AgentItemPageAnchor
AGENT_ITEM_PAGE_ANCHOR_BEGINNING: AgentItemPageAnchor
AGENT_ITEM_PAGE_ANCHOR_LATEST: AgentItemPageAnchor
AGENT_APPROVAL_REQUEST_KIND_UNSPECIFIED: AgentApprovalRequestKind
AGENT_APPROVAL_REQUEST_KIND_COMMAND: AgentApprovalRequestKind
AGENT_APPROVAL_REQUEST_KIND_FILE_CHANGE: AgentApprovalRequestKind
AGENT_APPROVAL_REQUEST_KIND_TOOL: AgentApprovalRequestKind

class Agent(_message.Message):
    __slots__ = ("id", "session_id", "approval_mode", "created_at", "model_route_id", "closed_at", "thinking", "authority", "memory_namespaces", "parent_agent_id", "status", "activity", "active_tools", "effective_approval_mode")
    ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    APPROVAL_MODE_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    MODEL_ROUTE_ID_FIELD_NUMBER: _ClassVar[int]
    CLOSED_AT_FIELD_NUMBER: _ClassVar[int]
    THINKING_FIELD_NUMBER: _ClassVar[int]
    AUTHORITY_FIELD_NUMBER: _ClassVar[int]
    MEMORY_NAMESPACES_FIELD_NUMBER: _ClassVar[int]
    PARENT_AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    ACTIVITY_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_TOOLS_FIELD_NUMBER: _ClassVar[int]
    EFFECTIVE_APPROVAL_MODE_FIELD_NUMBER: _ClassVar[int]
    id: str
    session_id: str
    approval_mode: _permissions_pb2.AgentApprovalMode
    created_at: _timestamp_pb2.Timestamp
    model_route_id: str
    closed_at: _timestamp_pb2.Timestamp
    thinking: _inference_pb2.ThinkingChoice
    authority: _permissions_pb2.AgentAuthority
    memory_namespaces: _permissions_pb2.MemoryNamespaces
    parent_agent_id: str
    status: str
    activity: str
    active_tools: _containers.RepeatedScalarFieldContainer[str]
    effective_approval_mode: _permissions_pb2.AgentApprovalMode
    def __init__(self, id: _Optional[str] = ..., session_id: _Optional[str] = ..., approval_mode: _Optional[_Union[_permissions_pb2.AgentApprovalMode, str]] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., model_route_id: _Optional[str] = ..., closed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., thinking: _Optional[_Union[_inference_pb2.ThinkingChoice, _Mapping]] = ..., authority: _Optional[_Union[_permissions_pb2.AgentAuthority, _Mapping]] = ..., memory_namespaces: _Optional[_Union[_permissions_pb2.MemoryNamespaces, _Mapping]] = ..., parent_agent_id: _Optional[str] = ..., status: _Optional[str] = ..., activity: _Optional[str] = ..., active_tools: _Optional[_Iterable[str]] = ..., effective_approval_mode: _Optional[_Union[_permissions_pb2.AgentApprovalMode, str]] = ...) -> None: ...

class AgentRelative(_message.Message):
    __slots__ = ("id", "session_id", "parent_agent_id", "display_name", "status", "pending_count", "activity", "active_tools", "ordinal", "starter_preview")
    ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    PARENT_AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    DISPLAY_NAME_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PENDING_COUNT_FIELD_NUMBER: _ClassVar[int]
    ACTIVITY_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_TOOLS_FIELD_NUMBER: _ClassVar[int]
    ORDINAL_FIELD_NUMBER: _ClassVar[int]
    STARTER_PREVIEW_FIELD_NUMBER: _ClassVar[int]
    id: str
    session_id: str
    parent_agent_id: str
    display_name: str
    status: str
    pending_count: int
    activity: str
    active_tools: _containers.RepeatedScalarFieldContainer[str]
    ordinal: int
    starter_preview: str
    def __init__(self, id: _Optional[str] = ..., session_id: _Optional[str] = ..., parent_agent_id: _Optional[str] = ..., display_name: _Optional[str] = ..., status: _Optional[str] = ..., pending_count: _Optional[int] = ..., activity: _Optional[str] = ..., active_tools: _Optional[_Iterable[str]] = ..., ordinal: _Optional[int] = ..., starter_preview: _Optional[str] = ...) -> None: ...

class AgentContext(_message.Message):
    __slots__ = ("current", "parent", "siblings", "children")
    CURRENT_FIELD_NUMBER: _ClassVar[int]
    PARENT_FIELD_NUMBER: _ClassVar[int]
    SIBLINGS_FIELD_NUMBER: _ClassVar[int]
    CHILDREN_FIELD_NUMBER: _ClassVar[int]
    current: Agent
    parent: AgentRelative
    siblings: _containers.RepeatedCompositeFieldContainer[AgentRelative]
    children: _containers.RepeatedCompositeFieldContainer[AgentRelative]
    def __init__(self, current: _Optional[_Union[Agent, _Mapping]] = ..., parent: _Optional[_Union[AgentRelative, _Mapping]] = ..., siblings: _Optional[_Iterable[_Union[AgentRelative, _Mapping]]] = ..., children: _Optional[_Iterable[_Union[AgentRelative, _Mapping]]] = ...) -> None: ...

class HumanAgentSubmission(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ActionAgentSubmission(_message.Message):
    __slots__ = ("run_id", "node_id", "execution_attempt_id")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ATTEMPT_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_id: str
    execution_attempt_id: str
    def __init__(self, run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., execution_attempt_id: _Optional[str] = ...) -> None: ...

class ManagedAgentSubmission(_message.Message):
    __slots__ = ("agent_id", "session_id")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    session_id: str
    def __init__(self, agent_id: _Optional[str] = ..., session_id: _Optional[str] = ...) -> None: ...

class AgentSubmissionOrigin(_message.Message):
    __slots__ = ("principal_user_id", "human", "action", "managed_agent")
    PRINCIPAL_USER_ID_FIELD_NUMBER: _ClassVar[int]
    HUMAN_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    MANAGED_AGENT_FIELD_NUMBER: _ClassVar[int]
    principal_user_id: str
    human: HumanAgentSubmission
    action: ActionAgentSubmission
    managed_agent: ManagedAgentSubmission
    def __init__(self, principal_user_id: _Optional[str] = ..., human: _Optional[_Union[HumanAgentSubmission, _Mapping]] = ..., action: _Optional[_Union[ActionAgentSubmission, _Mapping]] = ..., managed_agent: _Optional[_Union[ManagedAgentSubmission, _Mapping]] = ...) -> None: ...

class AgentMessageReceipt(_message.Message):
    __slots__ = ("id", "agent_id", "accepted_at", "origin")
    ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_AT_FIELD_NUMBER: _ClassVar[int]
    ORIGIN_FIELD_NUMBER: _ClassVar[int]
    id: str
    agent_id: str
    accepted_at: _timestamp_pb2.Timestamp
    origin: AgentSubmissionOrigin
    def __init__(self, id: _Optional[str] = ..., agent_id: _Optional[str] = ..., accepted_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., origin: _Optional[_Union[AgentSubmissionOrigin, _Mapping]] = ...) -> None: ...

class AgentStopReceipt(_message.Message):
    __slots__ = ("agent_id", "accepted_at", "had_active_work")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_AT_FIELD_NUMBER: _ClassVar[int]
    HAD_ACTIVE_WORK_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    accepted_at: _timestamp_pb2.Timestamp
    had_active_work: bool
    def __init__(self, agent_id: _Optional[str] = ..., accepted_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., had_active_work: _Optional[bool] = ...) -> None: ...

class AgentLifecycleReceipt(_message.Message):
    __slots__ = ("agent_id",)
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    def __init__(self, agent_id: _Optional[str] = ...) -> None: ...

class AgentApprovalFileChange(_message.Message):
    __slots__ = ("path", "kind")
    PATH_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    path: str
    kind: str
    def __init__(self, path: _Optional[str] = ..., kind: _Optional[str] = ...) -> None: ...

class AgentApprovalRequest(_message.Message):
    __slots__ = ("request_id", "kind", "summary", "reason", "tool_name", "parameters", "command", "cwd", "file_changes", "ordinal", "total")
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    SUMMARY_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    TOOL_NAME_FIELD_NUMBER: _ClassVar[int]
    PARAMETERS_FIELD_NUMBER: _ClassVar[int]
    COMMAND_FIELD_NUMBER: _ClassVar[int]
    CWD_FIELD_NUMBER: _ClassVar[int]
    FILE_CHANGES_FIELD_NUMBER: _ClassVar[int]
    ORDINAL_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    request_id: str
    kind: AgentApprovalRequestKind
    summary: str
    reason: str
    tool_name: str
    parameters: _value_pb2.Value
    command: _containers.RepeatedScalarFieldContainer[str]
    cwd: str
    file_changes: _containers.RepeatedCompositeFieldContainer[AgentApprovalFileChange]
    ordinal: int
    total: int
    def __init__(self, request_id: _Optional[str] = ..., kind: _Optional[_Union[AgentApprovalRequestKind, str]] = ..., summary: _Optional[str] = ..., reason: _Optional[str] = ..., tool_name: _Optional[str] = ..., parameters: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., command: _Optional[_Iterable[str]] = ..., cwd: _Optional[str] = ..., file_changes: _Optional[_Iterable[_Union[AgentApprovalFileChange, _Mapping]]] = ..., ordinal: _Optional[int] = ..., total: _Optional[int] = ...) -> None: ...

class AgentQuestionOption(_message.Message):
    __slots__ = ("label", "description")
    LABEL_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    label: str
    description: str
    def __init__(self, label: _Optional[str] = ..., description: _Optional[str] = ...) -> None: ...

class AgentQuestion(_message.Message):
    __slots__ = ("question_id", "question", "header", "options", "multi_select", "allow_other", "secret")
    QUESTION_ID_FIELD_NUMBER: _ClassVar[int]
    QUESTION_FIELD_NUMBER: _ClassVar[int]
    HEADER_FIELD_NUMBER: _ClassVar[int]
    OPTIONS_FIELD_NUMBER: _ClassVar[int]
    MULTI_SELECT_FIELD_NUMBER: _ClassVar[int]
    ALLOW_OTHER_FIELD_NUMBER: _ClassVar[int]
    SECRET_FIELD_NUMBER: _ClassVar[int]
    question_id: str
    question: str
    header: str
    options: _containers.RepeatedCompositeFieldContainer[AgentQuestionOption]
    multi_select: bool
    allow_other: bool
    secret: bool
    def __init__(self, question_id: _Optional[str] = ..., question: _Optional[str] = ..., header: _Optional[str] = ..., options: _Optional[_Iterable[_Union[AgentQuestionOption, _Mapping]]] = ..., multi_select: _Optional[bool] = ..., allow_other: _Optional[bool] = ..., secret: _Optional[bool] = ...) -> None: ...

class AgentQuestionRequest(_message.Message):
    __slots__ = ("request_id", "questions", "ordinal", "total")
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    QUESTIONS_FIELD_NUMBER: _ClassVar[int]
    ORDINAL_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    request_id: str
    questions: _containers.RepeatedCompositeFieldContainer[AgentQuestion]
    ordinal: int
    total: int
    def __init__(self, request_id: _Optional[str] = ..., questions: _Optional[_Iterable[_Union[AgentQuestion, _Mapping]]] = ..., ordinal: _Optional[int] = ..., total: _Optional[int] = ...) -> None: ...

class AgentTurn(_message.Message):
    __slots__ = ("receipt_id", "agent_id", "turn_id", "status", "final_text", "approval", "question")
    RECEIPT_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    TURN_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    FINAL_TEXT_FIELD_NUMBER: _ClassVar[int]
    APPROVAL_FIELD_NUMBER: _ClassVar[int]
    QUESTION_FIELD_NUMBER: _ClassVar[int]
    receipt_id: str
    agent_id: str
    turn_id: str
    status: AgentTurnStatus
    final_text: str
    approval: AgentApprovalRequest
    question: AgentQuestionRequest
    def __init__(self, receipt_id: _Optional[str] = ..., agent_id: _Optional[str] = ..., turn_id: _Optional[str] = ..., status: _Optional[_Union[AgentTurnStatus, str]] = ..., final_text: _Optional[str] = ..., approval: _Optional[_Union[AgentApprovalRequest, _Mapping]] = ..., question: _Optional[_Union[AgentQuestionRequest, _Mapping]] = ...) -> None: ...

class ApproveAgentRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class RejectAgentRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AgentQuestionAnswerList(_message.Message):
    __slots__ = ("values",)
    VALUES_FIELD_NUMBER: _ClassVar[int]
    values: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, values: _Optional[_Iterable[str]] = ...) -> None: ...

class AgentQuestionAnswer(_message.Message):
    __slots__ = ("question_id", "single", "multiple")
    QUESTION_ID_FIELD_NUMBER: _ClassVar[int]
    SINGLE_FIELD_NUMBER: _ClassVar[int]
    MULTIPLE_FIELD_NUMBER: _ClassVar[int]
    question_id: str
    single: str
    multiple: AgentQuestionAnswerList
    def __init__(self, question_id: _Optional[str] = ..., single: _Optional[str] = ..., multiple: _Optional[_Union[AgentQuestionAnswerList, _Mapping]] = ...) -> None: ...

class AnswerAgentQuestions(_message.Message):
    __slots__ = ("answers",)
    ANSWERS_FIELD_NUMBER: _ClassVar[int]
    answers: _containers.RepeatedCompositeFieldContainer[AgentQuestionAnswer]
    def __init__(self, answers: _Optional[_Iterable[_Union[AgentQuestionAnswer, _Mapping]]] = ...) -> None: ...

class AgentRequestResponseReceipt(_message.Message):
    __slots__ = ("id", "agent_id", "request_id", "accepted_at")
    ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_AT_FIELD_NUMBER: _ClassVar[int]
    id: str
    agent_id: str
    request_id: str
    accepted_at: _timestamp_pb2.Timestamp
    def __init__(self, id: _Optional[str] = ..., agent_id: _Optional[str] = ..., request_id: _Optional[str] = ..., accepted_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class AgentUserMessage(_message.Message):
    __slots__ = ("text", "attachments", "receipt_id", "idempotency_key", "sender")
    TEXT_FIELD_NUMBER: _ClassVar[int]
    ATTACHMENTS_FIELD_NUMBER: _ClassVar[int]
    RECEIPT_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    SENDER_FIELD_NUMBER: _ClassVar[int]
    text: str
    attachments: _containers.RepeatedCompositeFieldContainer[_message_pb2.MessageAttachment]
    receipt_id: str
    idempotency_key: str
    sender: AgentMessageSender
    def __init__(self, text: _Optional[str] = ..., attachments: _Optional[_Iterable[_Union[_message_pb2.MessageAttachment, _Mapping]]] = ..., receipt_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., sender: _Optional[_Union[AgentMessageSender, _Mapping]] = ...) -> None: ...

class AgentMessageSender(_message.Message):
    __slots__ = ("agent_id", "session_id", "display_name")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    DISPLAY_NAME_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    session_id: str
    display_name: str
    def __init__(self, agent_id: _Optional[str] = ..., session_id: _Optional[str] = ..., display_name: _Optional[str] = ...) -> None: ...

class AgentAssistantMessage(_message.Message):
    __slots__ = ("text", "stream_id")
    TEXT_FIELD_NUMBER: _ClassVar[int]
    STREAM_ID_FIELD_NUMBER: _ClassVar[int]
    text: str
    stream_id: str
    def __init__(self, text: _Optional[str] = ..., stream_id: _Optional[str] = ...) -> None: ...

class AgentToolCall(_message.Message):
    __slots__ = ("call_id", "provider_call_id", "tool_name", "input", "state")
    CALL_ID_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_CALL_ID_FIELD_NUMBER: _ClassVar[int]
    TOOL_NAME_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    call_id: str
    provider_call_id: str
    tool_name: str
    input: _value_pb2.Value
    state: str
    def __init__(self, call_id: _Optional[str] = ..., provider_call_id: _Optional[str] = ..., tool_name: _Optional[str] = ..., input: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., state: _Optional[str] = ...) -> None: ...

class AgentToolResult(_message.Message):
    __slots__ = ("call_id", "provider_call_id", "tool_name", "content", "is_error", "output", "status", "run_target_id")
    CALL_ID_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_CALL_ID_FIELD_NUMBER: _ClassVar[int]
    TOOL_NAME_FIELD_NUMBER: _ClassVar[int]
    CONTENT_FIELD_NUMBER: _ClassVar[int]
    IS_ERROR_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    RUN_TARGET_ID_FIELD_NUMBER: _ClassVar[int]
    call_id: str
    provider_call_id: str
    tool_name: str
    content: str
    is_error: bool
    output: _value_pb2.Value
    status: str
    run_target_id: str
    def __init__(self, call_id: _Optional[str] = ..., provider_call_id: _Optional[str] = ..., tool_name: _Optional[str] = ..., content: _Optional[str] = ..., is_error: _Optional[bool] = ..., output: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., status: _Optional[str] = ..., run_target_id: _Optional[str] = ...) -> None: ...

class AgentApprovalResponse(_message.Message):
    __slots__ = ("request_id", "approved")
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    APPROVED_FIELD_NUMBER: _ClassVar[int]
    request_id: str
    approved: bool
    def __init__(self, request_id: _Optional[str] = ..., approved: _Optional[bool] = ...) -> None: ...

class AgentApprovalInteraction(_message.Message):
    __slots__ = ("request", "response", "call_id", "call_state")
    REQUEST_FIELD_NUMBER: _ClassVar[int]
    RESPONSE_FIELD_NUMBER: _ClassVar[int]
    CALL_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_STATE_FIELD_NUMBER: _ClassVar[int]
    request: AgentApprovalRequest
    response: AgentApprovalResponse
    call_id: str
    call_state: str
    def __init__(self, request: _Optional[_Union[AgentApprovalRequest, _Mapping]] = ..., response: _Optional[_Union[AgentApprovalResponse, _Mapping]] = ..., call_id: _Optional[str] = ..., call_state: _Optional[str] = ...) -> None: ...

class AgentQuestionResponse(_message.Message):
    __slots__ = ("request_id", "answers", "redacted_question_ids", "public_text")
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    ANSWERS_FIELD_NUMBER: _ClassVar[int]
    REDACTED_QUESTION_IDS_FIELD_NUMBER: _ClassVar[int]
    PUBLIC_TEXT_FIELD_NUMBER: _ClassVar[int]
    request_id: str
    answers: _containers.RepeatedCompositeFieldContainer[AgentQuestionAnswer]
    redacted_question_ids: _containers.RepeatedScalarFieldContainer[str]
    public_text: str
    def __init__(self, request_id: _Optional[str] = ..., answers: _Optional[_Iterable[_Union[AgentQuestionAnswer, _Mapping]]] = ..., redacted_question_ids: _Optional[_Iterable[str]] = ..., public_text: _Optional[str] = ...) -> None: ...

class AgentInputInteraction(_message.Message):
    __slots__ = ("request", "response", "call_id", "request_state")
    REQUEST_FIELD_NUMBER: _ClassVar[int]
    RESPONSE_FIELD_NUMBER: _ClassVar[int]
    CALL_ID_FIELD_NUMBER: _ClassVar[int]
    REQUEST_STATE_FIELD_NUMBER: _ClassVar[int]
    request: AgentQuestionRequest
    response: AgentQuestionResponse
    call_id: str
    request_state: str
    def __init__(self, request: _Optional[_Union[AgentQuestionRequest, _Mapping]] = ..., response: _Optional[_Union[AgentQuestionResponse, _Mapping]] = ..., call_id: _Optional[str] = ..., request_state: _Optional[str] = ...) -> None: ...

class AgentSystemMessage(_message.Message):
    __slots__ = ("text",)
    TEXT_FIELD_NUMBER: _ClassVar[int]
    text: str
    def __init__(self, text: _Optional[str] = ...) -> None: ...

class AgentInterrupt(_message.Message):
    __slots__ = ("reason",)
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: str
    def __init__(self, reason: _Optional[str] = ...) -> None: ...

class AgentItem(_message.Message):
    __slots__ = ("id", "agent_id", "sequence", "turn_id", "created_at", "user_message", "assistant_message", "tool_call", "tool_result", "approval", "input", "system_message", "interrupt")
    ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    TURN_ID_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    USER_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ASSISTANT_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    TOOL_CALL_FIELD_NUMBER: _ClassVar[int]
    TOOL_RESULT_FIELD_NUMBER: _ClassVar[int]
    APPROVAL_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    SYSTEM_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    INTERRUPT_FIELD_NUMBER: _ClassVar[int]
    id: str
    agent_id: str
    sequence: int
    turn_id: str
    created_at: _timestamp_pb2.Timestamp
    user_message: AgentUserMessage
    assistant_message: AgentAssistantMessage
    tool_call: AgentToolCall
    tool_result: AgentToolResult
    approval: AgentApprovalInteraction
    input: AgentInputInteraction
    system_message: AgentSystemMessage
    interrupt: AgentInterrupt
    def __init__(self, id: _Optional[str] = ..., agent_id: _Optional[str] = ..., sequence: _Optional[int] = ..., turn_id: _Optional[str] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., user_message: _Optional[_Union[AgentUserMessage, _Mapping]] = ..., assistant_message: _Optional[_Union[AgentAssistantMessage, _Mapping]] = ..., tool_call: _Optional[_Union[AgentToolCall, _Mapping]] = ..., tool_result: _Optional[_Union[AgentToolResult, _Mapping]] = ..., approval: _Optional[_Union[AgentApprovalInteraction, _Mapping]] = ..., input: _Optional[_Union[AgentInputInteraction, _Mapping]] = ..., system_message: _Optional[_Union[AgentSystemMessage, _Mapping]] = ..., interrupt: _Optional[_Union[AgentInterrupt, _Mapping]] = ...) -> None: ...
