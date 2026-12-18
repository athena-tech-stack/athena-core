import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class WorkspaceConnectionStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    WORKSPACE_CONNECTION_STATUS_UNSPECIFIED: _ClassVar[WorkspaceConnectionStatus]
    WORKSPACE_CONNECTION_STATUS_CONNECTED: _ClassVar[WorkspaceConnectionStatus]
    WORKSPACE_CONNECTION_STATUS_RECONNECTING: _ClassVar[WorkspaceConnectionStatus]
    WORKSPACE_CONNECTION_STATUS_DISCONNECTED: _ClassVar[WorkspaceConnectionStatus]
WORKSPACE_CONNECTION_STATUS_UNSPECIFIED: WorkspaceConnectionStatus
WORKSPACE_CONNECTION_STATUS_CONNECTED: WorkspaceConnectionStatus
WORKSPACE_CONNECTION_STATUS_RECONNECTING: WorkspaceConnectionStatus
WORKSPACE_CONNECTION_STATUS_DISCONNECTED: WorkspaceConnectionStatus

class WatchNotificationsRequest(_message.Message):
    __slots__ = ("lab_id",)
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    def __init__(self, lab_id: _Optional[str] = ...) -> None: ...

class WatchNotificationsResponse(_message.Message):
    __slots__ = ("notification",)
    NOTIFICATION_FIELD_NUMBER: _ClassVar[int]
    notification: LiveNotification
    def __init__(self, notification: _Optional[_Union[LiveNotification, _Mapping]] = ...) -> None: ...

class WorkspaceHost(_message.Message):
    __slots__ = ("compute_endpoint_id", "compute_pool_id", "connection_generation", "name", "machine_id", "local_path", "current_branch", "last_commit_sha", "is_dirty", "is_selected_surface", "is_preferred_host", "is_active_host")
    COMPUTE_ENDPOINT_ID_FIELD_NUMBER: _ClassVar[int]
    COMPUTE_POOL_ID_FIELD_NUMBER: _ClassVar[int]
    CONNECTION_GENERATION_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    MACHINE_ID_FIELD_NUMBER: _ClassVar[int]
    LOCAL_PATH_FIELD_NUMBER: _ClassVar[int]
    CURRENT_BRANCH_FIELD_NUMBER: _ClassVar[int]
    LAST_COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    IS_DIRTY_FIELD_NUMBER: _ClassVar[int]
    IS_SELECTED_SURFACE_FIELD_NUMBER: _ClassVar[int]
    IS_PREFERRED_HOST_FIELD_NUMBER: _ClassVar[int]
    IS_ACTIVE_HOST_FIELD_NUMBER: _ClassVar[int]
    compute_endpoint_id: str
    compute_pool_id: str
    connection_generation: int
    name: str
    machine_id: str
    local_path: str
    current_branch: str
    last_commit_sha: str
    is_dirty: bool
    is_selected_surface: bool
    is_preferred_host: bool
    is_active_host: bool
    def __init__(self, compute_endpoint_id: _Optional[str] = ..., compute_pool_id: _Optional[str] = ..., connection_generation: _Optional[int] = ..., name: _Optional[str] = ..., machine_id: _Optional[str] = ..., local_path: _Optional[str] = ..., current_branch: _Optional[str] = ..., last_commit_sha: _Optional[str] = ..., is_dirty: _Optional[bool] = ..., is_selected_surface: _Optional[bool] = ..., is_preferred_host: _Optional[bool] = ..., is_active_host: _Optional[bool] = ...) -> None: ...

class WorkspaceReadiness(_message.Message):
    __slots__ = ("has_active_host", "status_label")
    HAS_ACTIVE_HOST_FIELD_NUMBER: _ClassVar[int]
    STATUS_LABEL_FIELD_NUMBER: _ClassVar[int]
    has_active_host: bool
    status_label: str
    def __init__(self, has_active_host: _Optional[bool] = ..., status_label: _Optional[str] = ...) -> None: ...

class WorkspaceStatus(_message.Message):
    __slots__ = ("lab_id", "workspace_id", "status", "last_seen_at", "is_dirty", "last_commit_sha", "branch_name", "connected_daemons", "readiness")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    WORKSPACE_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    LAST_SEEN_AT_FIELD_NUMBER: _ClassVar[int]
    IS_DIRTY_FIELD_NUMBER: _ClassVar[int]
    LAST_COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    CONNECTED_DAEMONS_FIELD_NUMBER: _ClassVar[int]
    READINESS_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    workspace_id: str
    status: WorkspaceConnectionStatus
    last_seen_at: _timestamp_pb2.Timestamp
    is_dirty: bool
    last_commit_sha: str
    branch_name: str
    connected_daemons: _containers.RepeatedCompositeFieldContainer[WorkspaceHost]
    readiness: WorkspaceReadiness
    def __init__(self, lab_id: _Optional[str] = ..., workspace_id: _Optional[str] = ..., status: _Optional[_Union[WorkspaceConnectionStatus, str]] = ..., last_seen_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., is_dirty: _Optional[bool] = ..., last_commit_sha: _Optional[str] = ..., branch_name: _Optional[str] = ..., connected_daemons: _Optional[_Iterable[_Union[WorkspaceHost, _Mapping]]] = ..., readiness: _Optional[_Union[WorkspaceReadiness, _Mapping]] = ...) -> None: ...

class WorkspaceStatusInvalidated(_message.Message):
    __slots__ = ("lab_id", "workspace_id")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    WORKSPACE_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    workspace_id: str
    def __init__(self, lab_id: _Optional[str] = ..., workspace_id: _Optional[str] = ...) -> None: ...

class SessionCollectionInvalidated(_message.Message):
    __slots__ = ("lab_id", "session_id")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    session_id: str
    def __init__(self, lab_id: _Optional[str] = ..., session_id: _Optional[str] = ...) -> None: ...

class DiscoveryProjectionUpdated(_message.Message):
    __slots__ = ("lab_id", "source_id")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    SOURCE_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    source_id: str
    def __init__(self, lab_id: _Optional[str] = ..., source_id: _Optional[str] = ...) -> None: ...

class NotesInvalidated(_message.Message):
    __slots__ = ("lab_id", "note_id")
    LAB_ID_FIELD_NUMBER: _ClassVar[int]
    NOTE_ID_FIELD_NUMBER: _ClassVar[int]
    lab_id: str
    note_id: str
    def __init__(self, lab_id: _Optional[str] = ..., note_id: _Optional[str] = ...) -> None: ...

class ComputeStatus(_message.Message):
    __slots__ = ("compute_pool_id", "compute_endpoint_id")
    COMPUTE_POOL_ID_FIELD_NUMBER: _ClassVar[int]
    COMPUTE_ENDPOINT_ID_FIELD_NUMBER: _ClassVar[int]
    compute_pool_id: str
    compute_endpoint_id: str
    def __init__(self, compute_pool_id: _Optional[str] = ..., compute_endpoint_id: _Optional[str] = ...) -> None: ...

class RunInvalidation(_message.Message):
    __slots__ = ("run_id",)
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    run_id: str
    def __init__(self, run_id: _Optional[str] = ...) -> None: ...

class LiveNotification(_message.Message):
    __slots__ = ("workspace_status", "workspace_status_invalidated", "session_collection_invalidated", "discovery_projection_updated", "notes_invalidated", "compute_status", "run_created", "run_status", "run_deleted")
    WORKSPACE_STATUS_FIELD_NUMBER: _ClassVar[int]
    WORKSPACE_STATUS_INVALIDATED_FIELD_NUMBER: _ClassVar[int]
    SESSION_COLLECTION_INVALIDATED_FIELD_NUMBER: _ClassVar[int]
    DISCOVERY_PROJECTION_UPDATED_FIELD_NUMBER: _ClassVar[int]
    NOTES_INVALIDATED_FIELD_NUMBER: _ClassVar[int]
    COMPUTE_STATUS_FIELD_NUMBER: _ClassVar[int]
    RUN_CREATED_FIELD_NUMBER: _ClassVar[int]
    RUN_STATUS_FIELD_NUMBER: _ClassVar[int]
    RUN_DELETED_FIELD_NUMBER: _ClassVar[int]
    workspace_status: WorkspaceStatus
    workspace_status_invalidated: WorkspaceStatusInvalidated
    session_collection_invalidated: SessionCollectionInvalidated
    discovery_projection_updated: DiscoveryProjectionUpdated
    notes_invalidated: NotesInvalidated
    compute_status: ComputeStatus
    run_created: RunInvalidation
    run_status: RunInvalidation
    run_deleted: RunInvalidation
    def __init__(self, workspace_status: _Optional[_Union[WorkspaceStatus, _Mapping]] = ..., workspace_status_invalidated: _Optional[_Union[WorkspaceStatusInvalidated, _Mapping]] = ..., session_collection_invalidated: _Optional[_Union[SessionCollectionInvalidated, _Mapping]] = ..., discovery_projection_updated: _Optional[_Union[DiscoveryProjectionUpdated, _Mapping]] = ..., notes_invalidated: _Optional[_Union[NotesInvalidated, _Mapping]] = ..., compute_status: _Optional[_Union[ComputeStatus, _Mapping]] = ..., run_created: _Optional[_Union[RunInvalidation, _Mapping]] = ..., run_status: _Optional[_Union[RunInvalidation, _Mapping]] = ..., run_deleted: _Optional[_Union[RunInvalidation, _Mapping]] = ...) -> None: ...
