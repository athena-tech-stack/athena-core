import datetime

from athena._proto.common.v1 import errors_pb2 as _errors_pb2
from athena._proto.execution.v1 import output_pb2 as _output_pb2
from athena._proto.value.v1 import artifact_pb2 as _artifact_pb2
from athena._proto.value.v1 import value_pb2 as _value_pb2
from athena._proto.workflow.v1 import workflow_pb2 as _workflow_pb2
from google.protobuf import empty_pb2 as _empty_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class BlockWorkerProtocolRevision(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    BLOCK_WORKER_PROTOCOL_REVISION_UNSPECIFIED: _ClassVar[BlockWorkerProtocolRevision]
    BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18: _ClassVar[BlockWorkerProtocolRevision]

class TaskInputKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    TASK_INPUT_KIND_UNSPECIFIED: _ClassVar[TaskInputKind]
    TASK_INPUT_KIND_CONFIG: _ClassVar[TaskInputKind]
    TASK_INPUT_KIND_INPUT: _ClassVar[TaskInputKind]
    TASK_INPUT_KIND_SECRET: _ClassVar[TaskInputKind]
    TASK_INPUT_KIND_SECRET_ENVIRONMENT: _ClassVar[TaskInputKind]
    TASK_INPUT_KIND_SECRET_FILE: _ClassVar[TaskInputKind]

class OutputKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    OUTPUT_KIND_UNSPECIFIED: _ClassVar[OutputKind]
    OUTPUT_KIND_VALUE: _ClassVar[OutputKind]
    OUTPUT_KIND_ARTIFACT: _ClassVar[OutputKind]

class ArtifactByteDelivery(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ARTIFACT_BYTE_DELIVERY_UNSPECIFIED: _ClassVar[ArtifactByteDelivery]
    ARTIFACT_BYTE_DELIVERY_MANAGED: _ClassVar[ArtifactByteDelivery]
    ARTIFACT_BYTE_DELIVERY_REFERENCE_ONLY: _ClassVar[ArtifactByteDelivery]

class RuntimeCallState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RUNTIME_CALL_STATE_UNSPECIFIED: _ClassVar[RuntimeCallState]
    RUNTIME_CALL_STATE_PENDING: _ClassVar[RuntimeCallState]
    RUNTIME_CALL_STATE_RUNNING: _ClassVar[RuntimeCallState]
    RUNTIME_CALL_STATE_SUCCEEDED: _ClassVar[RuntimeCallState]
    RUNTIME_CALL_STATE_FAILED: _ClassVar[RuntimeCallState]
    RUNTIME_CALL_STATE_KILLED: _ClassVar[RuntimeCallState]

class FinishDisposition(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    FINISH_DISPOSITION_UNSPECIFIED: _ClassVar[FinishDisposition]
    FINISH_DISPOSITION_APPLIED: _ClassVar[FinishDisposition]
    FINISH_DISPOSITION_ALREADY_APPLIED: _ClassVar[FinishDisposition]
    FINISH_DISPOSITION_STALE_REJECTED: _ClassVar[FinishDisposition]

class WorkerLogLevel(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    WORKER_LOG_LEVEL_UNSPECIFIED: _ClassVar[WorkerLogLevel]
    WORKER_LOG_LEVEL_DEBUG: _ClassVar[WorkerLogLevel]
    WORKER_LOG_LEVEL_INFO: _ClassVar[WorkerLogLevel]
    WORKER_LOG_LEVEL_WARNING: _ClassVar[WorkerLogLevel]
    WORKER_LOG_LEVEL_ERROR: _ClassVar[WorkerLogLevel]
BLOCK_WORKER_PROTOCOL_REVISION_UNSPECIFIED: BlockWorkerProtocolRevision
BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18: BlockWorkerProtocolRevision
TASK_INPUT_KIND_UNSPECIFIED: TaskInputKind
TASK_INPUT_KIND_CONFIG: TaskInputKind
TASK_INPUT_KIND_INPUT: TaskInputKind
TASK_INPUT_KIND_SECRET: TaskInputKind
TASK_INPUT_KIND_SECRET_ENVIRONMENT: TaskInputKind
TASK_INPUT_KIND_SECRET_FILE: TaskInputKind
OUTPUT_KIND_UNSPECIFIED: OutputKind
OUTPUT_KIND_VALUE: OutputKind
OUTPUT_KIND_ARTIFACT: OutputKind
ARTIFACT_BYTE_DELIVERY_UNSPECIFIED: ArtifactByteDelivery
ARTIFACT_BYTE_DELIVERY_MANAGED: ArtifactByteDelivery
ARTIFACT_BYTE_DELIVERY_REFERENCE_ONLY: ArtifactByteDelivery
RUNTIME_CALL_STATE_UNSPECIFIED: RuntimeCallState
RUNTIME_CALL_STATE_PENDING: RuntimeCallState
RUNTIME_CALL_STATE_RUNNING: RuntimeCallState
RUNTIME_CALL_STATE_SUCCEEDED: RuntimeCallState
RUNTIME_CALL_STATE_FAILED: RuntimeCallState
RUNTIME_CALL_STATE_KILLED: RuntimeCallState
FINISH_DISPOSITION_UNSPECIFIED: FinishDisposition
FINISH_DISPOSITION_APPLIED: FinishDisposition
FINISH_DISPOSITION_ALREADY_APPLIED: FinishDisposition
FINISH_DISPOSITION_STALE_REJECTED: FinishDisposition
WORKER_LOG_LEVEL_UNSPECIFIED: WorkerLogLevel
WORKER_LOG_LEVEL_DEBUG: WorkerLogLevel
WORKER_LOG_LEVEL_INFO: WorkerLogLevel
WORKER_LOG_LEVEL_WARNING: WorkerLogLevel
WORKER_LOG_LEVEL_ERROR: WorkerLogLevel

class WorkerFence(_message.Message):
    __slots__ = ("worker_id", "worker_session_id")
    WORKER_ID_FIELD_NUMBER: _ClassVar[int]
    WORKER_SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    worker_id: str
    worker_session_id: str
    def __init__(self, worker_id: _Optional[str] = ..., worker_session_id: _Optional[str] = ...) -> None: ...

class OpenWorkerRequest(_message.Message):
    __slots__ = ("worker_id", "worker_version", "protocol_revision", "process_id")
    WORKER_ID_FIELD_NUMBER: _ClassVar[int]
    WORKER_VERSION_FIELD_NUMBER: _ClassVar[int]
    PROTOCOL_REVISION_FIELD_NUMBER: _ClassVar[int]
    PROCESS_ID_FIELD_NUMBER: _ClassVar[int]
    worker_id: str
    worker_version: str
    protocol_revision: BlockWorkerProtocolRevision
    process_id: int
    def __init__(self, worker_id: _Optional[str] = ..., worker_version: _Optional[str] = ..., protocol_revision: _Optional[_Union[BlockWorkerProtocolRevision, str]] = ..., process_id: _Optional[int] = ...) -> None: ...

class OpenWorkerResponse(_message.Message):
    __slots__ = ("worker_session_id", "protocol_revision", "max_input_descriptors_per_page", "max_event_bytes", "heartbeat_interval_ms")
    WORKER_SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    PROTOCOL_REVISION_FIELD_NUMBER: _ClassVar[int]
    MAX_INPUT_DESCRIPTORS_PER_PAGE_FIELD_NUMBER: _ClassVar[int]
    MAX_EVENT_BYTES_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_INTERVAL_MS_FIELD_NUMBER: _ClassVar[int]
    worker_session_id: str
    protocol_revision: BlockWorkerProtocolRevision
    max_input_descriptors_per_page: int
    max_event_bytes: int
    heartbeat_interval_ms: int
    def __init__(self, worker_session_id: _Optional[str] = ..., protocol_revision: _Optional[_Union[BlockWorkerProtocolRevision, str]] = ..., max_input_descriptors_per_page: _Optional[int] = ..., max_event_bytes: _Optional[int] = ..., heartbeat_interval_ms: _Optional[int] = ...) -> None: ...

class AttemptBinding(_message.Message):
    __slots__ = ("execution_attempt_id", "dispatch_id", "dispatch_token", "compute_endpoint_id", "compute_endpoint_backend_id")
    EXECUTION_ATTEMPT_ID_FIELD_NUMBER: _ClassVar[int]
    DISPATCH_ID_FIELD_NUMBER: _ClassVar[int]
    DISPATCH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    COMPUTE_ENDPOINT_ID_FIELD_NUMBER: _ClassVar[int]
    COMPUTE_ENDPOINT_BACKEND_ID_FIELD_NUMBER: _ClassVar[int]
    execution_attempt_id: str
    dispatch_id: str
    dispatch_token: str
    compute_endpoint_id: str
    compute_endpoint_backend_id: str
    def __init__(self, execution_attempt_id: _Optional[str] = ..., dispatch_id: _Optional[str] = ..., dispatch_token: _Optional[str] = ..., compute_endpoint_id: _Optional[str] = ..., compute_endpoint_backend_id: _Optional[str] = ...) -> None: ...

class BlockTaskDescriptor(_message.Message):
    __slots__ = ("task_id", "run_id", "node_id", "file_path", "entrypoint", "attempt", "code_ref", "runner_reconnect_grace_seconds", "lab_id")
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    FILE_PATH_FIELD_NUMBER: _ClassVar[int]
    ENTRYPOINT_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    CODE_REF_FIELD_NUMBER: _ClassVar[int]
    RUNNER_RECONNECT_GRACE_SECONDS_FIELD_NUMBER: _ClassVar[int]
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    run_id: str
    node_id: str
    file_path: str
    entrypoint: str
    attempt: AttemptBinding
    code_ref: _workflow_pb2.CodeRef
    runner_reconnect_grace_seconds: int
    lab_id: str
    def __init__(self, task_id: _Optional[str] = ..., run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., file_path: _Optional[str] = ..., entrypoint: _Optional[str] = ..., attempt: _Optional[_Union[AttemptBinding, _Mapping]] = ..., code_ref: _Optional[_Union[_workflow_pb2.CodeRef, _Mapping]] = ..., runner_reconnect_grace_seconds: _Optional[int] = ..., lab_id: _Optional[str] = ...) -> None: ...

class TaskInputDescriptor(_message.Message):
    __slots__ = ("kind", "name", "value")
    KIND_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    kind: TaskInputKind
    name: str
    value: _value_pb2.Value
    def __init__(self, kind: _Optional[_Union[TaskInputKind, str]] = ..., name: _Optional[str] = ..., value: _Optional[_Union[_value_pb2.Value, _Mapping]] = ...) -> None: ...

class ReadTaskInputsRequest(_message.Message):
    __slots__ = ("fence", "task_id", "page_size", "page_token")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    page_size: int
    page_token: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ReadTaskInputsResponse(_message.Message):
    __slots__ = ("descriptors", "next_page_token")
    DESCRIPTORS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    descriptors: _containers.RepeatedCompositeFieldContainer[TaskInputDescriptor]
    next_page_token: str
    def __init__(self, descriptors: _Optional[_Iterable[_Union[TaskInputDescriptor, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class AcquireInputDownloadRequest(_message.Message):
    __slots__ = ("fence", "task_id", "blob_id", "value_path")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    BLOB_ID_FIELD_NUMBER: _ClassVar[int]
    VALUE_PATH_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    blob_id: str
    value_path: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., blob_id: _Optional[str] = ..., value_path: _Optional[_Iterable[str]] = ...) -> None: ...

class ReadInputListPageRequest(_message.Message):
    __slots__ = ("fence", "task_id", "value_path", "item_index")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    VALUE_PATH_FIELD_NUMBER: _ClassVar[int]
    ITEM_INDEX_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    value_path: _containers.RepeatedScalarFieldContainer[str]
    item_index: int
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., value_path: _Optional[_Iterable[str]] = ..., item_index: _Optional[int] = ...) -> None: ...

class GetTaskReadinessRequest(_message.Message):
    __slots__ = ("fence", "task_id", "pause_request_id")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    PAUSE_REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    pause_request_id: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., pause_request_id: _Optional[str] = ...) -> None: ...

class GetTaskReadinessResponse(_message.Message):
    __slots__ = ("run_id", "node_id", "runnable", "waiting", "resolution_payload_json")
    class Waiting(_message.Message):
        __slots__ = ("poll_after_ms",)
        POLL_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
        poll_after_ms: int
        def __init__(self, poll_after_ms: _Optional[int] = ...) -> None: ...
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    RUNNABLE_FIELD_NUMBER: _ClassVar[int]
    WAITING_FIELD_NUMBER: _ClassVar[int]
    RESOLUTION_PAYLOAD_JSON_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    node_id: str
    runnable: _empty_pb2.Empty
    waiting: GetTaskReadinessResponse.Waiting
    resolution_payload_json: str
    def __init__(self, run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., runnable: _Optional[_Union[_empty_pb2.Empty, _Mapping]] = ..., waiting: _Optional[_Union[GetTaskReadinessResponse.Waiting, _Mapping]] = ..., resolution_payload_json: _Optional[str] = ...) -> None: ...

class RequestPauseRequest(_message.Message):
    __slots__ = ("fence", "task_id", "reason", "input_schema_json", "request_id")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    INPUT_SCHEMA_JSON_FIELD_NUMBER: _ClassVar[int]
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    reason: str
    input_schema_json: str
    request_id: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., reason: _Optional[str] = ..., input_schema_json: _Optional[str] = ..., request_id: _Optional[str] = ...) -> None: ...

class RequestPauseResponse(_message.Message):
    __slots__ = ("run_id",)
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    def __init__(self, run_id: _Optional[str] = ...) -> None: ...

class PrepareOutputRequest(_message.Message):
    __slots__ = ("fence", "task_id", "output_name", "kind", "byte_length", "sha256", "media_type", "codec", "source_artifact_id")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_NAME_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    BYTE_LENGTH_FIELD_NUMBER: _ClassVar[int]
    SHA256_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    CODEC_FIELD_NUMBER: _ClassVar[int]
    SOURCE_ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    output_name: str
    kind: OutputKind
    byte_length: int
    sha256: bytes
    media_type: str
    codec: str
    source_artifact_id: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., output_name: _Optional[str] = ..., kind: _Optional[_Union[OutputKind, str]] = ..., byte_length: _Optional[int] = ..., sha256: _Optional[bytes] = ..., media_type: _Optional[str] = ..., codec: _Optional[str] = ..., source_artifact_id: _Optional[str] = ...) -> None: ...

class LocalOutputTarget(_message.Message):
    __slots__ = ("path",)
    PATH_FIELD_NUMBER: _ClassVar[int]
    path: str
    def __init__(self, path: _Optional[str] = ...) -> None: ...

class SignedOutputTarget(_message.Message):
    __slots__ = ("url", "headers", "expires_unix_ms")
    URL_FIELD_NUMBER: _ClassVar[int]
    HEADERS_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_UNIX_MS_FIELD_NUMBER: _ClassVar[int]
    url: str
    headers: _containers.RepeatedCompositeFieldContainer[OutputRequestHeader]
    expires_unix_ms: int
    def __init__(self, url: _Optional[str] = ..., headers: _Optional[_Iterable[_Union[OutputRequestHeader, _Mapping]]] = ..., expires_unix_ms: _Optional[int] = ...) -> None: ...

class OutputRequestHeader(_message.Message):
    __slots__ = ("name", "value")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: str
    def __init__(self, name: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...

class PrepareOutputResponse(_message.Message):
    __slots__ = ("output_upload_id", "upload_required", "local", "signed")
    OUTPUT_UPLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    UPLOAD_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    LOCAL_FIELD_NUMBER: _ClassVar[int]
    SIGNED_FIELD_NUMBER: _ClassVar[int]
    output_upload_id: str
    upload_required: bool
    local: LocalOutputTarget
    signed: SignedOutputTarget
    def __init__(self, output_upload_id: _Optional[str] = ..., upload_required: _Optional[bool] = ..., local: _Optional[_Union[LocalOutputTarget, _Mapping]] = ..., signed: _Optional[_Union[SignedOutputTarget, _Mapping]] = ...) -> None: ...

class CommitOutputRequest(_message.Message):
    __slots__ = ("fence", "task_id", "output_upload_id", "byte_length", "sha256")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_UPLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    BYTE_LENGTH_FIELD_NUMBER: _ClassVar[int]
    SHA256_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    output_upload_id: str
    byte_length: int
    sha256: bytes
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., output_upload_id: _Optional[str] = ..., byte_length: _Optional[int] = ..., sha256: _Optional[bytes] = ...) -> None: ...

class CommitOutputResponse(_message.Message):
    __slots__ = ("output_name", "value", "artifact")
    OUTPUT_NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_FIELD_NUMBER: _ClassVar[int]
    output_name: str
    value: _value_pb2.Value
    artifact: _artifact_pb2.ArtifactRef
    def __init__(self, output_name: _Optional[str] = ..., value: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., artifact: _Optional[_Union[_artifact_pb2.ArtifactRef, _Mapping]] = ...) -> None: ...

class PrepareArtifactUploadRequest(_message.Message):
    __slots__ = ("fence", "task_id", "sha256", "byte_length", "media_type", "artifact_upload_id")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    SHA256_FIELD_NUMBER: _ClassVar[int]
    BYTE_LENGTH_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_UPLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    sha256: bytes
    byte_length: int
    media_type: str
    artifact_upload_id: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., sha256: _Optional[bytes] = ..., byte_length: _Optional[int] = ..., media_type: _Optional[str] = ..., artifact_upload_id: _Optional[str] = ...) -> None: ...

class PrepareArtifactUploadResponse(_message.Message):
    __slots__ = ("artifact_upload_id", "upload_required", "local", "signed")
    ARTIFACT_UPLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    UPLOAD_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    LOCAL_FIELD_NUMBER: _ClassVar[int]
    SIGNED_FIELD_NUMBER: _ClassVar[int]
    artifact_upload_id: str
    upload_required: bool
    local: LocalOutputTarget
    signed: SignedOutputTarget
    def __init__(self, artifact_upload_id: _Optional[str] = ..., upload_required: _Optional[bool] = ..., local: _Optional[_Union[LocalOutputTarget, _Mapping]] = ..., signed: _Optional[_Union[SignedOutputTarget, _Mapping]] = ...) -> None: ...

class ArtifactRegistration(_message.Message):
    __slots__ = ("name", "format", "media_type", "tags", "metadata", "code_sha")
    NAME_FIELD_NUMBER: _ClassVar[int]
    FORMAT_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    TAGS_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    CODE_SHA_FIELD_NUMBER: _ClassVar[int]
    name: str
    format: str
    media_type: str
    tags: _containers.RepeatedScalarFieldContainer[str]
    metadata: _value_pb2.Value
    code_sha: str
    def __init__(self, name: _Optional[str] = ..., format: _Optional[str] = ..., media_type: _Optional[str] = ..., tags: _Optional[_Iterable[str]] = ..., metadata: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., code_sha: _Optional[str] = ...) -> None: ...

class CommitArtifactUploadRequest(_message.Message):
    __slots__ = ("fence", "task_id", "artifact_upload_id", "registration")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_UPLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    REGISTRATION_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    artifact_upload_id: str
    registration: ArtifactRegistration
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., artifact_upload_id: _Optional[str] = ..., registration: _Optional[_Union[ArtifactRegistration, _Mapping]] = ...) -> None: ...

class RegisterExternalArtifactRequest(_message.Message):
    __slots__ = ("fence", "task_id", "uri", "provider_connection_name", "registration")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    URI_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_CONNECTION_NAME_FIELD_NUMBER: _ClassVar[int]
    REGISTRATION_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    uri: str
    provider_connection_name: str
    registration: ArtifactRegistration
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., uri: _Optional[str] = ..., provider_connection_name: _Optional[str] = ..., registration: _Optional[_Union[ArtifactRegistration, _Mapping]] = ...) -> None: ...

class ArtifactMetadata(_message.Message):
    __slots__ = ("artifact", "format", "media_type", "tags", "metadata", "byte_delivery")
    ARTIFACT_FIELD_NUMBER: _ClassVar[int]
    FORMAT_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    TAGS_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    BYTE_DELIVERY_FIELD_NUMBER: _ClassVar[int]
    artifact: _artifact_pb2.ArtifactRef
    format: str
    media_type: str
    tags: _containers.RepeatedScalarFieldContainer[str]
    metadata: _value_pb2.Value
    byte_delivery: ArtifactByteDelivery
    def __init__(self, artifact: _Optional[_Union[_artifact_pb2.ArtifactRef, _Mapping]] = ..., format: _Optional[str] = ..., media_type: _Optional[str] = ..., tags: _Optional[_Iterable[str]] = ..., metadata: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., byte_delivery: _Optional[_Union[ArtifactByteDelivery, str]] = ...) -> None: ...

class GetArtifactRequest(_message.Message):
    __slots__ = ("fence", "task_id", "artifact_id")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    artifact_id: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., artifact_id: _Optional[str] = ...) -> None: ...

class AcquireArtifactDownloadRequest(_message.Message):
    __slots__ = ("fence", "task_id", "artifact_id")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    artifact_id: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., artifact_id: _Optional[str] = ...) -> None: ...

class PrepareRuntimeCallInputUploadRequest(_message.Message):
    __slots__ = ("fence", "task_id", "call_key", "input_name", "sha256", "byte_length", "media_type", "codec")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    INPUT_NAME_FIELD_NUMBER: _ClassVar[int]
    SHA256_FIELD_NUMBER: _ClassVar[int]
    BYTE_LENGTH_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    CODEC_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    call_key: str
    input_name: str
    sha256: bytes
    byte_length: int
    media_type: str
    codec: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., call_key: _Optional[str] = ..., input_name: _Optional[str] = ..., sha256: _Optional[bytes] = ..., byte_length: _Optional[int] = ..., media_type: _Optional[str] = ..., codec: _Optional[str] = ...) -> None: ...

class PrepareRuntimeCallInputUploadResponse(_message.Message):
    __slots__ = ("input_upload_id", "upload_required", "local", "signed", "committed_input")
    INPUT_UPLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    UPLOAD_REQUIRED_FIELD_NUMBER: _ClassVar[int]
    LOCAL_FIELD_NUMBER: _ClassVar[int]
    SIGNED_FIELD_NUMBER: _ClassVar[int]
    COMMITTED_INPUT_FIELD_NUMBER: _ClassVar[int]
    input_upload_id: str
    upload_required: bool
    local: LocalOutputTarget
    signed: SignedOutputTarget
    committed_input: _output_pb2.RuntimeInput
    def __init__(self, input_upload_id: _Optional[str] = ..., upload_required: _Optional[bool] = ..., local: _Optional[_Union[LocalOutputTarget, _Mapping]] = ..., signed: _Optional[_Union[SignedOutputTarget, _Mapping]] = ..., committed_input: _Optional[_Union[_output_pb2.RuntimeInput, _Mapping]] = ...) -> None: ...

class CommitRuntimeCallInputUploadRequest(_message.Message):
    __slots__ = ("fence", "task_id", "call_key", "input_name", "input_upload_id")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    INPUT_NAME_FIELD_NUMBER: _ClassVar[int]
    INPUT_UPLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    call_key: str
    input_name: str
    input_upload_id: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., call_key: _Optional[str] = ..., input_name: _Optional[str] = ..., input_upload_id: _Optional[str] = ...) -> None: ...

class CreateRuntimeCallRequest(_message.Message):
    __slots__ = ("fence", "task_id", "call_key", "source", "code_selector", "inputs")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    CODE_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    INPUTS_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    call_key: str
    source: _workflow_pb2.CallSource
    code_selector: _workflow_pb2.CodeSelector
    inputs: _containers.RepeatedCompositeFieldContainer[_output_pb2.NamedRuntimeInput]
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., call_key: _Optional[str] = ..., source: _Optional[_Union[_workflow_pb2.CallSource, _Mapping]] = ..., code_selector: _Optional[_Union[_workflow_pb2.CodeSelector, _Mapping]] = ..., inputs: _Optional[_Iterable[_Union[_output_pb2.NamedRuntimeInput, _Mapping]]] = ...) -> None: ...

class GetRuntimeCallRequest(_message.Message):
    __slots__ = ("fence", "task_id", "call_key")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    call_key: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., call_key: _Optional[str] = ...) -> None: ...

class ConsumeRuntimeCallRequest(_message.Message):
    __slots__ = ("fence", "task_id", "call_key")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    call_key: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., call_key: _Optional[str] = ...) -> None: ...

class CancelRuntimeCallRequest(_message.Message):
    __slots__ = ("fence", "task_id", "call_key")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    call_key: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., call_key: _Optional[str] = ...) -> None: ...

class GetRuntimeCallOutputRequest(_message.Message):
    __slots__ = ("fence", "task_id", "call_key", "name")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    call_key: str
    name: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., call_key: _Optional[str] = ..., name: _Optional[str] = ...) -> None: ...

class ListRuntimeCallOutputsRequest(_message.Message):
    __slots__ = ("fence", "task_id", "call_key", "page_size", "page_token")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    call_key: str
    page_size: int
    page_token: str
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., call_key: _Optional[str] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class RuntimeCallError(_message.Message):
    __slots__ = ("code", "message")
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    code: str
    message: str
    def __init__(self, code: _Optional[str] = ..., message: _Optional[str] = ...) -> None: ...

class RuntimeCallSnapshot(_message.Message):
    __slots__ = ("runtime_call_id", "call_key", "state", "version", "source", "exact_code_ref", "child_root_node_id", "error", "cancel_requested_at", "result_consumed_at")
    RUNTIME_CALL_ID_FIELD_NUMBER: _ClassVar[int]
    CALL_KEY_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    EXACT_CODE_REF_FIELD_NUMBER: _ClassVar[int]
    CHILD_ROOT_NODE_ID_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    CANCEL_REQUESTED_AT_FIELD_NUMBER: _ClassVar[int]
    RESULT_CONSUMED_AT_FIELD_NUMBER: _ClassVar[int]
    runtime_call_id: str
    call_key: str
    state: RuntimeCallState
    version: int
    source: _workflow_pb2.CallSource
    exact_code_ref: _workflow_pb2.CodeRef
    child_root_node_id: str
    error: RuntimeCallError
    cancel_requested_at: _timestamp_pb2.Timestamp
    result_consumed_at: _timestamp_pb2.Timestamp
    def __init__(self, runtime_call_id: _Optional[str] = ..., call_key: _Optional[str] = ..., state: _Optional[_Union[RuntimeCallState, str]] = ..., version: _Optional[int] = ..., source: _Optional[_Union[_workflow_pb2.CallSource, _Mapping]] = ..., exact_code_ref: _Optional[_Union[_workflow_pb2.CodeRef, _Mapping]] = ..., child_root_node_id: _Optional[str] = ..., error: _Optional[_Union[RuntimeCallError, _Mapping]] = ..., cancel_requested_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., result_consumed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class NamedBlockOutput(_message.Message):
    __slots__ = ("name", "value")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: _value_pb2.Value
    def __init__(self, name: _Optional[str] = ..., value: _Optional[_Union[_value_pb2.Value, _Mapping]] = ...) -> None: ...

class BlockOutputs(_message.Message):
    __slots__ = ("outputs",)
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    outputs: _containers.RepeatedCompositeFieldContainer[NamedBlockOutput]
    def __init__(self, outputs: _Optional[_Iterable[_Union[NamedBlockOutput, _Mapping]]] = ...) -> None: ...

class BlockExpansion(_message.Message):
    __slots__ = ("ir",)
    IR_FIELD_NUMBER: _ClassVar[int]
    ir: _workflow_pb2.WorkflowIr
    def __init__(self, ir: _Optional[_Union[_workflow_pb2.WorkflowIr, _Mapping]] = ...) -> None: ...

class BlockCompletion(_message.Message):
    __slots__ = ("outputs", "expansion")
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    EXPANSION_FIELD_NUMBER: _ClassVar[int]
    outputs: BlockOutputs
    expansion: BlockExpansion
    def __init__(self, outputs: _Optional[_Union[BlockOutputs, _Mapping]] = ..., expansion: _Optional[_Union[BlockExpansion, _Mapping]] = ...) -> None: ...

class BlockFailure(_message.Message):
    __slots__ = ("failure", "traceback")
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    TRACEBACK_FIELD_NUMBER: _ClassVar[int]
    failure: _errors_pb2.Failure
    traceback: str
    def __init__(self, failure: _Optional[_Union[_errors_pb2.Failure, _Mapping]] = ..., traceback: _Optional[str] = ...) -> None: ...

class BlockCancelled(_message.Message):
    __slots__ = ("reason",)
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: str
    def __init__(self, reason: _Optional[str] = ...) -> None: ...

class EventDeliveryDiagnostic(_message.Message):
    __slots__ = ("unconfirmed_count", "first_event_id", "last_event_id", "last_error")
    UNCONFIRMED_COUNT_FIELD_NUMBER: _ClassVar[int]
    FIRST_EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    LAST_EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    LAST_ERROR_FIELD_NUMBER: _ClassVar[int]
    unconfirmed_count: int
    first_event_id: str
    last_event_id: str
    last_error: str
    def __init__(self, unconfirmed_count: _Optional[int] = ..., first_event_id: _Optional[str] = ..., last_event_id: _Optional[str] = ..., last_error: _Optional[str] = ...) -> None: ...

class FinishAttemptRequest(_message.Message):
    __slots__ = ("fence", "task_id", "completed", "failed", "cancelled", "event_delivery_diagnostic")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_FIELD_NUMBER: _ClassVar[int]
    FAILED_FIELD_NUMBER: _ClassVar[int]
    CANCELLED_FIELD_NUMBER: _ClassVar[int]
    EVENT_DELIVERY_DIAGNOSTIC_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    task_id: str
    completed: BlockCompletion
    failed: BlockFailure
    cancelled: BlockCancelled
    event_delivery_diagnostic: EventDeliveryDiagnostic
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., task_id: _Optional[str] = ..., completed: _Optional[_Union[BlockCompletion, _Mapping]] = ..., failed: _Optional[_Union[BlockFailure, _Mapping]] = ..., cancelled: _Optional[_Union[BlockCancelled, _Mapping]] = ..., event_delivery_diagnostic: _Optional[_Union[EventDeliveryDiagnostic, _Mapping]] = ...) -> None: ...

class FinishAttemptResponse(_message.Message):
    __slots__ = ("disposition",)
    DISPOSITION_FIELD_NUMBER: _ClassVar[int]
    disposition: FinishDisposition
    def __init__(self, disposition: _Optional[_Union[FinishDisposition, str]] = ...) -> None: ...

class AssignmentControlRequest(_message.Message):
    __slots__ = ("fence",)
    FENCE_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ...) -> None: ...

class AssignBlockTask(_message.Message):
    __slots__ = ("task",)
    TASK_FIELD_NUMBER: _ClassVar[int]
    task: BlockTaskDescriptor
    def __init__(self, task: _Optional[_Union[BlockTaskDescriptor, _Mapping]] = ...) -> None: ...

class CancelBlockTask(_message.Message):
    __slots__ = ("task_id", "reason")
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    reason: str
    def __init__(self, task_id: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class DrainBlockWorker(_message.Message):
    __slots__ = ("grace_seconds",)
    GRACE_SECONDS_FIELD_NUMBER: _ClassVar[int]
    grace_seconds: int
    def __init__(self, grace_seconds: _Optional[int] = ...) -> None: ...

class AssignmentControlResponse(_message.Message):
    __slots__ = ("assign_task", "cancel_task", "drain")
    ASSIGN_TASK_FIELD_NUMBER: _ClassVar[int]
    CANCEL_TASK_FIELD_NUMBER: _ClassVar[int]
    DRAIN_FIELD_NUMBER: _ClassVar[int]
    assign_task: AssignBlockTask
    cancel_task: CancelBlockTask
    drain: DrainBlockWorker
    def __init__(self, assign_task: _Optional[_Union[AssignBlockTask, _Mapping]] = ..., cancel_task: _Optional[_Union[CancelBlockTask, _Mapping]] = ..., drain: _Optional[_Union[DrainBlockWorker, _Mapping]] = ...) -> None: ...

class WorkerLogEvent(_message.Message):
    __slots__ = ("level", "message", "target")
    LEVEL_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    level: WorkerLogLevel
    message: str
    target: str
    def __init__(self, level: _Optional[_Union[WorkerLogLevel, str]] = ..., message: _Optional[str] = ..., target: _Optional[str] = ...) -> None: ...

class WorkerProgressEvent(_message.Message):
    __slots__ = ("name", "completed", "total", "message")
    NAME_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    name: str
    completed: int
    total: int
    message: str
    def __init__(self, name: _Optional[str] = ..., completed: _Optional[int] = ..., total: _Optional[int] = ..., message: _Optional[str] = ...) -> None: ...

class WorkerMetricEvent(_message.Message):
    __slots__ = ("name", "value", "step")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    STEP_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: float
    step: float
    def __init__(self, name: _Optional[str] = ..., value: _Optional[float] = ..., step: _Optional[float] = ...) -> None: ...

class PublishEventsRequest(_message.Message):
    __slots__ = ("fence", "event_id", "task_id", "log", "progress", "metric")
    FENCE_FIELD_NUMBER: _ClassVar[int]
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    LOG_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_FIELD_NUMBER: _ClassVar[int]
    METRIC_FIELD_NUMBER: _ClassVar[int]
    fence: WorkerFence
    event_id: str
    task_id: str
    log: WorkerLogEvent
    progress: WorkerProgressEvent
    metric: WorkerMetricEvent
    def __init__(self, fence: _Optional[_Union[WorkerFence, _Mapping]] = ..., event_id: _Optional[str] = ..., task_id: _Optional[str] = ..., log: _Optional[_Union[WorkerLogEvent, _Mapping]] = ..., progress: _Optional[_Union[WorkerProgressEvent, _Mapping]] = ..., metric: _Optional[_Union[WorkerMetricEvent, _Mapping]] = ...) -> None: ...

class PublishEventsResponse(_message.Message):
    __slots__ = ("event_id",)
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    event_id: str
    def __init__(self, event_id: _Optional[str] = ...) -> None: ...
