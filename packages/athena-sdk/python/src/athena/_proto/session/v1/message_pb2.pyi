from athena._proto.execution.v1 import attempt_pb2 as _attempt_pb2
from athena._proto.run.v1 import run_pb2 as _run_pb2
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class MessagePastedContentInput(_message.Message):
    __slots__ = ("content",)
    CONTENT_FIELD_NUMBER: _ClassVar[int]
    content: str
    def __init__(self, content: _Optional[str] = ...) -> None: ...

class MessageNodeInput(_message.Message):
    __slots__ = ("attachment_id", "workflow_key", "node_id")
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    attachment_id: str
    workflow_key: str
    node_id: str
    def __init__(self, attachment_id: _Optional[str] = ..., workflow_key: _Optional[str] = ..., node_id: _Optional[str] = ...) -> None: ...

class MessageRunInput(_message.Message):
    __slots__ = ("run_id",)
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    def __init__(self, run_id: _Optional[str] = ...) -> None: ...

class MessageRunNodeInput(_message.Message):
    __slots__ = ("run_id", "node_id")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_id: str
    def __init__(self, run_id: _Optional[str] = ..., node_id: _Optional[str] = ...) -> None: ...

class MessageArtifactInput(_message.Message):
    __slots__ = ("artifact_id",)
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    artifact_id: str
    def __init__(self, artifact_id: _Optional[str] = ...) -> None: ...

class MessageWorkflowInput(_message.Message):
    __slots__ = ("attachment_id", "workflow_key")
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    attachment_id: str
    workflow_key: str
    def __init__(self, attachment_id: _Optional[str] = ..., workflow_key: _Optional[str] = ...) -> None: ...

class MessageAttachmentInput(_message.Message):
    __slots__ = ("pasted_content", "node", "run", "run_node", "artifact", "workflow")
    PASTED_CONTENT_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    RUN_FIELD_NUMBER: _ClassVar[int]
    RUN_NODE_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_FIELD_NUMBER: _ClassVar[int]
    pasted_content: MessagePastedContentInput
    node: MessageNodeInput
    run: MessageRunInput
    run_node: MessageRunNodeInput
    artifact: MessageArtifactInput
    workflow: MessageWorkflowInput
    def __init__(self, pasted_content: _Optional[_Union[MessagePastedContentInput, _Mapping]] = ..., node: _Optional[_Union[MessageNodeInput, _Mapping]] = ..., run: _Optional[_Union[MessageRunInput, _Mapping]] = ..., run_node: _Optional[_Union[MessageRunNodeInput, _Mapping]] = ..., artifact: _Optional[_Union[MessageArtifactInput, _Mapping]] = ..., workflow: _Optional[_Union[MessageWorkflowInput, _Mapping]] = ...) -> None: ...

class MessagePastedContentAttachment(_message.Message):
    __slots__ = ("content", "preview", "line_count", "char_count")
    CONTENT_FIELD_NUMBER: _ClassVar[int]
    PREVIEW_FIELD_NUMBER: _ClassVar[int]
    LINE_COUNT_FIELD_NUMBER: _ClassVar[int]
    CHAR_COUNT_FIELD_NUMBER: _ClassVar[int]
    content: str
    preview: str
    line_count: int
    char_count: int
    def __init__(self, content: _Optional[str] = ..., preview: _Optional[str] = ..., line_count: _Optional[int] = ..., char_count: _Optional[int] = ...) -> None: ...

class MessageNodeAttachment(_message.Message):
    __slots__ = ("attachment_id", "workflow_key", "node_id", "label", "block_key", "status")
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    BLOCK_KEY_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    attachment_id: str
    workflow_key: str
    node_id: str
    label: str
    block_key: str
    status: _attempt_pb2.AttemptStatus
    def __init__(self, attachment_id: _Optional[str] = ..., workflow_key: _Optional[str] = ..., node_id: _Optional[str] = ..., label: _Optional[str] = ..., block_key: _Optional[str] = ..., status: _Optional[_Union[_attempt_pb2.AttemptStatus, str]] = ...) -> None: ...

class MessageRunNodeAttachment(_message.Message):
    __slots__ = ("run_id", "node_id", "label", "block_key", "status")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    BLOCK_KEY_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_id: str
    label: str
    block_key: str
    status: _attempt_pb2.AttemptStatus
    def __init__(self, run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., label: _Optional[str] = ..., block_key: _Optional[str] = ..., status: _Optional[_Union[_attempt_pb2.AttemptStatus, str]] = ...) -> None: ...

class MessageRunAttachment(_message.Message):
    __slots__ = ("run_id", "run_name", "run_number", "status", "node_count", "error_message", "failed_node")
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_NAME_FIELD_NUMBER: _ClassVar[int]
    RUN_NUMBER_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    NODE_COUNT_FIELD_NUMBER: _ClassVar[int]
    ERROR_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    FAILED_NODE_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    run_name: str
    run_number: int
    status: _run_pb2.RunStatus
    node_count: int
    error_message: str
    failed_node: str
    def __init__(self, run_id: _Optional[str] = ..., run_name: _Optional[str] = ..., run_number: _Optional[int] = ..., status: _Optional[_Union[_run_pb2.RunStatus, str]] = ..., node_count: _Optional[int] = ..., error_message: _Optional[str] = ..., failed_node: _Optional[str] = ...) -> None: ...

class MessageArtifactAttachment(_message.Message):
    __slots__ = ("artifact_id", "artifact_name", "content_hash", "size_bytes", "node_id", "run_id")
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_NAME_FIELD_NUMBER: _ClassVar[int]
    CONTENT_HASH_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    artifact_id: str
    artifact_name: str
    content_hash: str
    size_bytes: int
    node_id: str
    run_id: str
    def __init__(self, artifact_id: _Optional[str] = ..., artifact_name: _Optional[str] = ..., content_hash: _Optional[str] = ..., size_bytes: _Optional[int] = ..., node_id: _Optional[str] = ..., run_id: _Optional[str] = ...) -> None: ...

class MessageWorkflowAttachment(_message.Message):
    __slots__ = ("attachment_id", "workflow_key", "workflow_name", "node_count")
    ATTACHMENT_ID_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_NAME_FIELD_NUMBER: _ClassVar[int]
    NODE_COUNT_FIELD_NUMBER: _ClassVar[int]
    attachment_id: str
    workflow_key: str
    workflow_name: str
    node_count: int
    def __init__(self, attachment_id: _Optional[str] = ..., workflow_key: _Optional[str] = ..., workflow_name: _Optional[str] = ..., node_count: _Optional[int] = ...) -> None: ...

class MessageAttachment(_message.Message):
    __slots__ = ("pasted_content", "node", "run", "run_node", "artifact", "workflow")
    PASTED_CONTENT_FIELD_NUMBER: _ClassVar[int]
    NODE_FIELD_NUMBER: _ClassVar[int]
    RUN_FIELD_NUMBER: _ClassVar[int]
    RUN_NODE_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_FIELD_NUMBER: _ClassVar[int]
    pasted_content: MessagePastedContentAttachment
    node: MessageNodeAttachment
    run: MessageRunAttachment
    run_node: MessageRunNodeAttachment
    artifact: MessageArtifactAttachment
    workflow: MessageWorkflowAttachment
    def __init__(self, pasted_content: _Optional[_Union[MessagePastedContentAttachment, _Mapping]] = ..., node: _Optional[_Union[MessageNodeAttachment, _Mapping]] = ..., run: _Optional[_Union[MessageRunAttachment, _Mapping]] = ..., run_node: _Optional[_Union[MessageRunNodeAttachment, _Mapping]] = ..., artifact: _Optional[_Union[MessageArtifactAttachment, _Mapping]] = ..., workflow: _Optional[_Union[MessageWorkflowAttachment, _Mapping]] = ...) -> None: ...
