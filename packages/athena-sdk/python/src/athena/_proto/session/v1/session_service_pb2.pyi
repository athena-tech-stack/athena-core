import datetime

from athena._proto.common.v1 import inference_pb2 as _inference_pb2
from athena._proto.common.v1 import pagination_pb2 as _pagination_pb2
from athena._proto.common.v1 import permissions_pb2 as _permissions_pb2
from athena._proto.execution.v1 import attempt_pb2 as _attempt_pb2
from athena._proto.session.v1 import agent_pb2 as _agent_pb2
from athena._proto.session.v1 import message_pb2 as _message_pb2
from athena._proto.session.v1 import repo_pb2 as _repo_pb2
from athena._proto.session.v1 import session_pb2 as _session_pb2
from athena._proto.session.v1 import stream_pb2 as _stream_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class SessionRepoReconcileMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SESSION_REPO_RECONCILE_MODE_UNSPECIFIED: _ClassVar[SessionRepoReconcileMode]
    SESSION_REPO_RECONCILE_MODE_FF_ONLY: _ClassVar[SessionRepoReconcileMode]
    SESSION_REPO_RECONCILE_MODE_MERGE: _ClassVar[SessionRepoReconcileMode]
    SESSION_REPO_RECONCILE_MODE_REBASE: _ClassVar[SessionRepoReconcileMode]
SESSION_REPO_RECONCILE_MODE_UNSPECIFIED: SessionRepoReconcileMode
SESSION_REPO_RECONCILE_MODE_FF_ONLY: SessionRepoReconcileMode
SESSION_REPO_RECONCILE_MODE_MERGE: SessionRepoReconcileMode
SESSION_REPO_RECONCILE_MODE_REBASE: SessionRepoReconcileMode

class ListReposRequest(_message.Message):
    __slots__ = ("lab_id",)
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    def __init__(self, lab_id: _Optional[str] = ...) -> None: ...

class ListReposResponse(_message.Message):
    __slots__ = ("repos",)
    REPOS_FIELD_NUMBER: _ClassVar[int]
    repos: _containers.RepeatedCompositeFieldContainer[_repo_pb2.Repo]
    def __init__(self, repos: _Optional[_Iterable[_Union[_repo_pb2.Repo, _Mapping]]] = ...) -> None: ...

class GetRepoRequest(_message.Message):
    __slots__ = ("lab_id", "canonical_ref")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    CANONICAL_REF_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    canonical_ref: str
    def __init__(self, lab_id: _Optional[str] = ..., canonical_ref: _Optional[str] = ...) -> None: ...

class ListRepoBranchesRequest(_message.Message):
    __slots__ = ("lab_id", "canonical_ref", "source")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    CANONICAL_REF_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    canonical_ref: str
    source: _repo_pb2.RepoBranchSource
    def __init__(self, lab_id: _Optional[str] = ..., canonical_ref: _Optional[str] = ..., source: _Optional[_Union[_repo_pb2.RepoBranchSource, str]] = ...) -> None: ...

class CreateRepoBranchRequest(_message.Message):
    __slots__ = ("lab_id", "canonical_ref", "name", "from_commit", "idempotency_key", "from_branch")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    CANONICAL_REF_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    FROM_COMMIT_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    FROM_BRANCH_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    canonical_ref: str
    name: str
    from_commit: str
    idempotency_key: str
    from_branch: str
    def __init__(self, lab_id: _Optional[str] = ..., canonical_ref: _Optional[str] = ..., name: _Optional[str] = ..., from_commit: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., from_branch: _Optional[str] = ...) -> None: ...

class RetireRepoBranchRequest(_message.Message):
    __slots__ = ("lab_id", "canonical_ref", "branch_name", "idempotency_key")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    CANONICAL_REF_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    canonical_ref: str
    branch_name: str
    idempotency_key: str
    def __init__(self, lab_id: _Optional[str] = ..., canonical_ref: _Optional[str] = ..., branch_name: _Optional[str] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class CreateSessionRequest(_message.Message):
    __slots__ = ("lab_id", "title", "repos", "idempotency_key", "authoring_pool")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    REPOS_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    AUTHORING_POOL_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    title: str
    repos: _containers.RepeatedCompositeFieldContainer[_repo_pb2.RequestedRepoSelection]
    idempotency_key: str
    authoring_pool: _attempt_pb2.ComputePoolRef
    def __init__(self, lab_id: _Optional[str] = ..., title: _Optional[str] = ..., repos: _Optional[_Iterable[_Union[_repo_pb2.RequestedRepoSelection, _Mapping]]] = ..., idempotency_key: _Optional[str] = ..., authoring_pool: _Optional[_Union[_attempt_pb2.ComputePoolRef, _Mapping]] = ...) -> None: ...

class GetSessionRequest(_message.Message):
    __slots__ = ("session_id",)
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    def __init__(self, session_id: _Optional[str] = ...) -> None: ...

class ListSessionsRequest(_message.Message):
    __slots__ = ("lab_id", "include_archived", "include_unlisted")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    INCLUDE_ARCHIVED_FIELD_NUMBER: _ClassVar[int]
    INCLUDE_UNLISTED_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    include_archived: bool
    include_unlisted: bool
    def __init__(self, lab_id: _Optional[str] = ..., include_archived: _Optional[bool] = ..., include_unlisted: _Optional[bool] = ...) -> None: ...

class SessionListItem(_message.Message):
    __slots__ = ("session_id", "lab_id", "title", "archived", "unlisted", "run_count", "created_at", "updated_at")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    ARCHIVED_FIELD_NUMBER: _ClassVar[int]
    UNLISTED_FIELD_NUMBER: _ClassVar[int]
    RUN_COUNT_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    lab_id: str
    title: str
    archived: bool
    unlisted: bool
    run_count: int
    created_at: _timestamp_pb2.Timestamp
    updated_at: _timestamp_pb2.Timestamp
    def __init__(self, session_id: _Optional[str] = ..., lab_id: _Optional[str] = ..., title: _Optional[str] = ..., archived: _Optional[bool] = ..., unlisted: _Optional[bool] = ..., run_count: _Optional[int] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., updated_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class ListSessionsResponse(_message.Message):
    __slots__ = ("sessions",)
    SESSIONS_FIELD_NUMBER: _ClassVar[int]
    sessions: _containers.RepeatedCompositeFieldContainer[SessionListItem]
    def __init__(self, sessions: _Optional[_Iterable[_Union[SessionListItem, _Mapping]]] = ...) -> None: ...

class ArchiveSessionRequest(_message.Message):
    __slots__ = ("session_id", "operation_id", "lab_id")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    operation_id: str
    lab_id: str
    def __init__(self, session_id: _Optional[str] = ..., operation_id: _Optional[str] = ..., lab_id: _Optional[str] = ...) -> None: ...

class ArchiveSessionResponse(_message.Message):
    __slots__ = ("session_id",)
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    def __init__(self, session_id: _Optional[str] = ...) -> None: ...

class RemoveSessionRepoRequest(_message.Message):
    __slots__ = ("session_id", "attachment_id", "operation_id")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    attachment_id: str
    operation_id: str
    def __init__(self, session_id: _Optional[str] = ..., attachment_id: _Optional[str] = ..., operation_id: _Optional[str] = ...) -> None: ...

class RemoveSessionRepoResponse(_message.Message):
    __slots__ = ("attachment_id",)
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    attachment_id: str
    def __init__(self, attachment_id: _Optional[str] = ...) -> None: ...

class GetOriginSessionRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AddSessionReposRequest(_message.Message):
    __slots__ = ("session_id", "repos", "idempotency_key")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    REPOS_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    repos: _containers.RepeatedCompositeFieldContainer[_repo_pb2.RequestedRepoSelection]
    idempotency_key: str
    def __init__(self, session_id: _Optional[str] = ..., repos: _Optional[_Iterable[_Union[_repo_pb2.RequestedRepoSelection, _Mapping]]] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class SetSessionAuthoringPoolRequest(_message.Message):
    __slots__ = ("session_id", "authoring_pool", "expected_version", "idempotency_key")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    AUTHORING_POOL_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_VERSION_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    authoring_pool: _attempt_pb2.ComputePoolRef
    expected_version: int
    idempotency_key: str
    def __init__(self, session_id: _Optional[str] = ..., authoring_pool: _Optional[_Union[_attempt_pb2.ComputePoolRef, _Mapping]] = ..., expected_version: _Optional[int] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class PrepareSessionRequest(_message.Message):
    __slots__ = ("session_id",)
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    def __init__(self, session_id: _Optional[str] = ...) -> None: ...

class PrepareSessionRepoRequest(_message.Message):
    __slots__ = ("session_id", "attachment_id", "expected_selection_version")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_SELECTION_VERSION_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    attachment_id: str
    expected_selection_version: int
    def __init__(self, session_id: _Optional[str] = ..., attachment_id: _Optional[str] = ..., expected_selection_version: _Optional[int] = ...) -> None: ...

class ReconcileSessionRepoRequest(_message.Message):
    __slots__ = ("session_id", "attachment_id", "expected_selection_version", "mode", "expected_remote_head_sha")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_SELECTION_VERSION_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_REMOTE_HEAD_SHA_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    attachment_id: str
    expected_selection_version: int
    mode: SessionRepoReconcileMode
    expected_remote_head_sha: str
    def __init__(self, session_id: _Optional[str] = ..., attachment_id: _Optional[str] = ..., expected_selection_version: _Optional[int] = ..., mode: _Optional[_Union[SessionRepoReconcileMode, str]] = ..., expected_remote_head_sha: _Optional[str] = ...) -> None: ...

class PublishSessionRepoRequest(_message.Message):
    __slots__ = ("session_id", "attachment_id", "expected_selection_version", "expected_published_head_sha", "upload_code_bundle")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_SELECTION_VERSION_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_PUBLISHED_HEAD_SHA_FIELD_NUMBER: _ClassVar[int]
    UPLOAD_CODE_BUNDLE_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    attachment_id: str
    expected_selection_version: int
    expected_published_head_sha: str
    upload_code_bundle: bool
    def __init__(self, session_id: _Optional[str] = ..., attachment_id: _Optional[str] = ..., expected_selection_version: _Optional[int] = ..., expected_published_head_sha: _Optional[str] = ..., upload_code_bundle: _Optional[bool] = ...) -> None: ...

class AgentModelSelector(_message.Message):
    __slots__ = ("model_key", "connection_name")
    MODEL_KEY_FIELD_NUMBER: _ClassVar[int]
    CONNECTION_NAME_FIELD_NUMBER: _ClassVar[int]
    model_key: str
    connection_name: str
    def __init__(self, model_key: _Optional[str] = ..., connection_name: _Optional[str] = ...) -> None: ...

class CreateAgentRequest(_message.Message):
    __slots__ = ("session_id", "idempotency_key", "approval_mode", "model_route_id", "model_selector", "thinking", "authority", "memory_namespaces", "title")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    APPROVAL_MODE_FIELD_NUMBER: _ClassVar[int]
    MODEL_ROUTE_ID_FIELD_NUMBER: _ClassVar[int]
    MODEL_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    THINKING_FIELD_NUMBER: _ClassVar[int]
    AUTHORITY_FIELD_NUMBER: _ClassVar[int]
    MEMORY_NAMESPACES_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    idempotency_key: str
    approval_mode: _permissions_pb2.AgentApprovalMode
    model_route_id: str
    model_selector: AgentModelSelector
    thinking: _inference_pb2.ThinkingChoice
    authority: _permissions_pb2.AgentAuthority
    memory_namespaces: _permissions_pb2.MemoryNamespaces
    title: str
    def __init__(self, session_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., approval_mode: _Optional[_Union[_permissions_pb2.AgentApprovalMode, str]] = ..., model_route_id: _Optional[str] = ..., model_selector: _Optional[_Union[AgentModelSelector, _Mapping]] = ..., thinking: _Optional[_Union[_inference_pb2.ThinkingChoice, _Mapping]] = ..., authority: _Optional[_Union[_permissions_pb2.AgentAuthority, _Mapping]] = ..., memory_namespaces: _Optional[_Union[_permissions_pb2.MemoryNamespaces, _Mapping]] = ..., title: _Optional[str] = ...) -> None: ...

class GetAgentContextRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class GetAgentRequest(_message.Message):
    __slots__ = ("agent_id",)
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    def __init__(self, agent_id: _Optional[str] = ...) -> None: ...

class ListAgentsRequest(_message.Message):
    __slots__ = ("include_unlisted", "session_id", "page")
    INCLUDE_UNLISTED_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    include_unlisted: bool
    session_id: str
    page: _pagination_pb2.PageRequest
    def __init__(self, include_unlisted: _Optional[bool] = ..., session_id: _Optional[str] = ..., page: _Optional[_Union[_pagination_pb2.PageRequest, _Mapping]] = ...) -> None: ...

class ListAgentsResponse(_message.Message):
    __slots__ = ("agents", "page")
    AGENTS_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    agents: _containers.RepeatedCompositeFieldContainer[_agent_pb2.Agent]
    page: _pagination_pb2.PageResponse
    def __init__(self, agents: _Optional[_Iterable[_Union[_agent_pb2.Agent, _Mapping]]] = ..., page: _Optional[_Union[_pagination_pb2.PageResponse, _Mapping]] = ...) -> None: ...

class SetAgentModelRequest(_message.Message):
    __slots__ = ("agent_id", "idempotency_key", "model_route_id", "model_selector", "thinking")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    MODEL_ROUTE_ID_FIELD_NUMBER: _ClassVar[int]
    MODEL_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    THINKING_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    idempotency_key: str
    model_route_id: str
    model_selector: AgentModelSelector
    thinking: _inference_pb2.ThinkingChoice
    def __init__(self, agent_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., model_route_id: _Optional[str] = ..., model_selector: _Optional[_Union[AgentModelSelector, _Mapping]] = ..., thinking: _Optional[_Union[_inference_pb2.ThinkingChoice, _Mapping]] = ...) -> None: ...

class SetAgentApprovalModeRequest(_message.Message):
    __slots__ = ("agent_id", "approval_mode", "idempotency_key")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    APPROVAL_MODE_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    approval_mode: _permissions_pb2.AgentApprovalMode
    idempotency_key: str
    def __init__(self, agent_id: _Optional[str] = ..., approval_mode: _Optional[_Union[_permissions_pb2.AgentApprovalMode, str]] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class SetAgentRoleRequest(_message.Message):
    __slots__ = ("agent_id", "authority", "idempotency_key")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    AUTHORITY_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    authority: _permissions_pb2.AgentAuthority
    idempotency_key: str
    def __init__(self, agent_id: _Optional[str] = ..., authority: _Optional[_Union[_permissions_pb2.AgentAuthority, _Mapping]] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class SetAgentMemoryNamespacesRequest(_message.Message):
    __slots__ = ("agent_id", "memory_namespaces", "idempotency_key")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    MEMORY_NAMESPACES_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    memory_namespaces: _permissions_pb2.MemoryNamespaces
    idempotency_key: str
    def __init__(self, agent_id: _Optional[str] = ..., memory_namespaces: _Optional[_Union[_permissions_pb2.MemoryNamespaces, _Mapping]] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class SendMessageRequest(_message.Message):
    __slots__ = ("agent_id", "text", "idempotency_key", "attachments")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    TEXT_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    ATTACHMENTS_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    text: str
    idempotency_key: str
    attachments: _containers.RepeatedCompositeFieldContainer[_message_pb2.MessageAttachmentInput]
    def __init__(self, agent_id: _Optional[str] = ..., text: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., attachments: _Optional[_Iterable[_Union[_message_pb2.MessageAttachmentInput, _Mapping]]] = ...) -> None: ...

class StopAgentRequest(_message.Message):
    __slots__ = ("agent_id", "reason", "idempotency_key")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    reason: str
    idempotency_key: str
    def __init__(self, agent_id: _Optional[str] = ..., reason: _Optional[str] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class CloseAgentRequest(_message.Message):
    __slots__ = ("agent_id", "idempotency_key")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    idempotency_key: str
    def __init__(self, agent_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class ResumeAgentRequest(_message.Message):
    __slots__ = ("agent_id", "idempotency_key")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    idempotency_key: str
    def __init__(self, agent_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class WaitForTurnRequest(_message.Message):
    __slots__ = ("receipt_id",)
    RECEIPT_ID_FIELD_NUMBER: _ClassVar[int]
    receipt_id: str
    def __init__(self, receipt_id: _Optional[str] = ...) -> None: ...

class RespondToAgentRequestRequest(_message.Message):
    __slots__ = ("agent_id", "request_id", "approve", "reject", "answers", "idempotency_key")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    APPROVE_FIELD_NUMBER: _ClassVar[int]
    REJECT_FIELD_NUMBER: _ClassVar[int]
    ANSWERS_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    request_id: str
    approve: _agent_pb2.ApproveAgentRequest
    reject: _agent_pb2.RejectAgentRequest
    answers: _agent_pb2.AnswerAgentQuestions
    idempotency_key: str
    def __init__(self, agent_id: _Optional[str] = ..., request_id: _Optional[str] = ..., approve: _Optional[_Union[_agent_pb2.ApproveAgentRequest, _Mapping]] = ..., reject: _Optional[_Union[_agent_pb2.RejectAgentRequest, _Mapping]] = ..., answers: _Optional[_Union[_agent_pb2.AnswerAgentQuestions, _Mapping]] = ..., idempotency_key: _Optional[str] = ...) -> None: ...

class ListAgentItemsRequest(_message.Message):
    __slots__ = ("agent_id", "turn_id", "page", "page_anchor")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    TURN_ID_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    PAGE_ANCHOR_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    turn_id: str
    page: _pagination_pb2.PageRequest
    page_anchor: _agent_pb2.AgentItemPageAnchor
    def __init__(self, agent_id: _Optional[str] = ..., turn_id: _Optional[str] = ..., page: _Optional[_Union[_pagination_pb2.PageRequest, _Mapping]] = ..., page_anchor: _Optional[_Union[_agent_pb2.AgentItemPageAnchor, str]] = ...) -> None: ...

class ListAgentItemsResponse(_message.Message):
    __slots__ = ("items", "page", "stream_cursor")
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    STREAM_CURSOR_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[_agent_pb2.AgentItem]
    page: _pagination_pb2.PageResponse
    stream_cursor: str
    def __init__(self, items: _Optional[_Iterable[_Union[_agent_pb2.AgentItem, _Mapping]]] = ..., page: _Optional[_Union[_pagination_pb2.PageResponse, _Mapping]] = ..., stream_cursor: _Optional[str] = ...) -> None: ...

class RegisterConnectionRequest(_message.Message):
    __slots__ = ("lab_id", "idempotency_key", "name", "endpoint_url", "model_key", "adapter", "auth_mode", "auth_header_name", "credential", "context_window_tokens", "auto_compact_input_tokens", "thinking_options")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    ENDPOINT_URL_FIELD_NUMBER: _ClassVar[int]
    MODEL_KEY_FIELD_NUMBER: _ClassVar[int]
    ADAPTER_FIELD_NUMBER: _ClassVar[int]
    AUTH_MODE_FIELD_NUMBER: _ClassVar[int]
    AUTH_HEADER_NAME_FIELD_NUMBER: _ClassVar[int]
    CREDENTIAL_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_WINDOW_TOKENS_FIELD_NUMBER: _ClassVar[int]
    AUTO_COMPACT_INPUT_TOKENS_FIELD_NUMBER: _ClassVar[int]
    THINKING_OPTIONS_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    idempotency_key: str
    name: str
    endpoint_url: str
    model_key: str
    adapter: str
    auth_mode: str
    auth_header_name: str
    credential: str
    context_window_tokens: int
    auto_compact_input_tokens: int
    thinking_options: _containers.RepeatedCompositeFieldContainer[_inference_pb2.ThinkingChoice]
    def __init__(self, lab_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., name: _Optional[str] = ..., endpoint_url: _Optional[str] = ..., model_key: _Optional[str] = ..., adapter: _Optional[str] = ..., auth_mode: _Optional[str] = ..., auth_header_name: _Optional[str] = ..., credential: _Optional[str] = ..., context_window_tokens: _Optional[int] = ..., auto_compact_input_tokens: _Optional[int] = ..., thinking_options: _Optional[_Iterable[_Union[_inference_pb2.ThinkingChoice, _Mapping]]] = ...) -> None: ...

class RegisteredInferenceConnection(_message.Message):
    __slots__ = ("connection_id", "model_route_id", "thinking_options")
    CONNECTION_ID_FIELD_NUMBER: _ClassVar[int]
    MODEL_ROUTE_ID_FIELD_NUMBER: _ClassVar[int]
    THINKING_OPTIONS_FIELD_NUMBER: _ClassVar[int]
    connection_id: str
    model_route_id: str
    thinking_options: _containers.RepeatedCompositeFieldContainer[_inference_pb2.ThinkingChoice]
    def __init__(self, connection_id: _Optional[str] = ..., model_route_id: _Optional[str] = ..., thinking_options: _Optional[_Iterable[_Union[_inference_pb2.ThinkingChoice, _Mapping]]] = ...) -> None: ...

class DisableConnectionRequest(_message.Message):
    __slots__ = ("lab_id", "connection_id")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    CONNECTION_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    connection_id: str
    def __init__(self, lab_id: _Optional[str] = ..., connection_id: _Optional[str] = ...) -> None: ...

class DisableInferenceConnectionResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...
