from athena._proto.value.v1 import value_pb2 as _value_pb2
from athena._proto.workflow.v1 import workflow_pb2 as _workflow_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class AttemptStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ATTEMPT_STATUS_UNSPECIFIED: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_PENDING: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_PENDING_PLACEMENT: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_CONTEXT_PENDING: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_DISPATCHED: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_RUNNING: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_KILLING: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_SUCCEEDED: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_FAILED: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_SKIPPED: _ClassVar[AttemptStatus]
    ATTEMPT_STATUS_KILLED: _ClassVar[AttemptStatus]

class ExecutionBackend(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    EXECUTION_BACKEND_UNSPECIFIED: _ClassVar[ExecutionBackend]
    EXECUTION_BACKEND_PROCESS: _ClassVar[ExecutionBackend]
    EXECUTION_BACKEND_DOCKER: _ClassVar[ExecutionBackend]
    EXECUTION_BACKEND_KUBERNETES: _ClassVar[ExecutionBackend]

class ComputePoolScope(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COMPUTE_POOL_SCOPE_UNSPECIFIED: _ClassVar[ComputePoolScope]
    COMPUTE_POOL_SCOPE_PERSONAL: _ClassVar[ComputePoolScope]
    COMPUTE_POOL_SCOPE_LAB: _ClassVar[ComputePoolScope]

class ResolutionMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RESOLUTION_MODE_UNSPECIFIED: _ClassVar[ResolutionMode]
    RESOLUTION_MODE_CACHE: _ClassVar[ResolutionMode]
    RESOLUTION_MODE_EXECUTE: _ClassVar[ResolutionMode]
    RESOLUTION_MODE_SEED: _ClassVar[ResolutionMode]

class CodeTransportMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CODE_TRANSPORT_MODE_UNSPECIFIED: _ClassVar[CodeTransportMode]
    CODE_TRANSPORT_MODE_CODE_BUNDLE: _ClassVar[CodeTransportMode]
ATTEMPT_STATUS_UNSPECIFIED: AttemptStatus
ATTEMPT_STATUS_PENDING: AttemptStatus
ATTEMPT_STATUS_PENDING_PLACEMENT: AttemptStatus
ATTEMPT_STATUS_CONTEXT_PENDING: AttemptStatus
ATTEMPT_STATUS_DISPATCHED: AttemptStatus
ATTEMPT_STATUS_RUNNING: AttemptStatus
ATTEMPT_STATUS_KILLING: AttemptStatus
ATTEMPT_STATUS_SUCCEEDED: AttemptStatus
ATTEMPT_STATUS_FAILED: AttemptStatus
ATTEMPT_STATUS_SKIPPED: AttemptStatus
ATTEMPT_STATUS_KILLED: AttemptStatus
EXECUTION_BACKEND_UNSPECIFIED: ExecutionBackend
EXECUTION_BACKEND_PROCESS: ExecutionBackend
EXECUTION_BACKEND_DOCKER: ExecutionBackend
EXECUTION_BACKEND_KUBERNETES: ExecutionBackend
COMPUTE_POOL_SCOPE_UNSPECIFIED: ComputePoolScope
COMPUTE_POOL_SCOPE_PERSONAL: ComputePoolScope
COMPUTE_POOL_SCOPE_LAB: ComputePoolScope
RESOLUTION_MODE_UNSPECIFIED: ResolutionMode
RESOLUTION_MODE_CACHE: ResolutionMode
RESOLUTION_MODE_EXECUTE: ResolutionMode
RESOLUTION_MODE_SEED: ResolutionMode
CODE_TRANSPORT_MODE_UNSPECIFIED: CodeTransportMode
CODE_TRANSPORT_MODE_CODE_BUNDLE: CodeTransportMode

class ComputePoolRef(_message.Message):
    __slots__ = ("scope", "name")
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    scope: ComputePoolScope
    name: str
    def __init__(self, scope: _Optional[_Union[ComputePoolScope, str]] = ..., name: _Optional[str] = ...) -> None: ...

class NamedArtifactSeed(_message.Message):
    __slots__ = ("output_name", "artifact_id")
    OUTPUT_NAME_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_ID_FIELD_NUMBER: _ClassVar[int]
    output_name: str
    artifact_id: str
    def __init__(self, output_name: _Optional[str] = ..., artifact_id: _Optional[str] = ...) -> None: ...

class ResolutionPolicy(_message.Message):
    __slots__ = ("mode", "source_run_id", "clear_source_run", "artifacts")
    MODE_FIELD_NUMBER: _ClassVar[int]
    SOURCE_RUN_ID_FIELD_NUMBER: _ClassVar[int]
    CLEAR_SOURCE_RUN_FIELD_NUMBER: _ClassVar[int]
    ARTIFACTS_FIELD_NUMBER: _ClassVar[int]
    mode: ResolutionMode
    source_run_id: str
    clear_source_run: _value_pb2.NullValue
    artifacts: ArtifactSeeds
    def __init__(self, mode: _Optional[_Union[ResolutionMode, str]] = ..., source_run_id: _Optional[str] = ..., clear_source_run: _Optional[_Union[_value_pb2.NullValue, _Mapping]] = ..., artifacts: _Optional[_Union[ArtifactSeeds, _Mapping]] = ...) -> None: ...

class ArtifactSeeds(_message.Message):
    __slots__ = ("entries",)
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    entries: _containers.RepeatedCompositeFieldContainer[NamedArtifactSeed]
    def __init__(self, entries: _Optional[_Iterable[_Union[NamedArtifactSeed, _Mapping]]] = ...) -> None: ...

class BackendPreference(_message.Message):
    __slots__ = ("backends",)
    BACKENDS_FIELD_NUMBER: _ClassVar[int]
    backends: _containers.RepeatedScalarFieldContainer[ExecutionBackend]
    def __init__(self, backends: _Optional[_Iterable[_Union[ExecutionBackend, str]]] = ...) -> None: ...

class PlacementPolicy(_message.Message):
    __slots__ = ("priority", "queue_timeout_seconds", "backends", "clear_backends", "system_retry_limit", "block_retry_limit", "max_execution_seconds", "clear_max_execution", "runner_reconnect_grace_seconds", "unschedulable_timeout_seconds", "clear_unschedulable_timeout")
    PRIORITY_FIELD_NUMBER: _ClassVar[int]
    QUEUE_TIMEOUT_SECONDS_FIELD_NUMBER: _ClassVar[int]
    BACKENDS_FIELD_NUMBER: _ClassVar[int]
    CLEAR_BACKENDS_FIELD_NUMBER: _ClassVar[int]
    SYSTEM_RETRY_LIMIT_FIELD_NUMBER: _ClassVar[int]
    BLOCK_RETRY_LIMIT_FIELD_NUMBER: _ClassVar[int]
    MAX_EXECUTION_SECONDS_FIELD_NUMBER: _ClassVar[int]
    CLEAR_MAX_EXECUTION_FIELD_NUMBER: _ClassVar[int]
    RUNNER_RECONNECT_GRACE_SECONDS_FIELD_NUMBER: _ClassVar[int]
    UNSCHEDULABLE_TIMEOUT_SECONDS_FIELD_NUMBER: _ClassVar[int]
    CLEAR_UNSCHEDULABLE_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    priority: int
    queue_timeout_seconds: int
    backends: BackendPreference
    clear_backends: _value_pb2.NullValue
    system_retry_limit: int
    block_retry_limit: int
    max_execution_seconds: int
    clear_max_execution: _value_pb2.NullValue
    runner_reconnect_grace_seconds: int
    unschedulable_timeout_seconds: int
    clear_unschedulable_timeout: _value_pb2.NullValue
    def __init__(self, priority: _Optional[int] = ..., queue_timeout_seconds: _Optional[int] = ..., backends: _Optional[_Union[BackendPreference, _Mapping]] = ..., clear_backends: _Optional[_Union[_value_pb2.NullValue, _Mapping]] = ..., system_retry_limit: _Optional[int] = ..., block_retry_limit: _Optional[int] = ..., max_execution_seconds: _Optional[int] = ..., clear_max_execution: _Optional[_Union[_value_pb2.NullValue, _Mapping]] = ..., runner_reconnect_grace_seconds: _Optional[int] = ..., unschedulable_timeout_seconds: _Optional[int] = ..., clear_unschedulable_timeout: _Optional[_Union[_value_pb2.NullValue, _Mapping]] = ...) -> None: ...

class CodeTransportPolicy(_message.Message):
    __slots__ = ("mode",)
    MODE_FIELD_NUMBER: _ClassVar[int]
    mode: CodeTransportMode
    def __init__(self, mode: _Optional[_Union[CodeTransportMode, str]] = ...) -> None: ...

class NodeLaunchPolicy(_message.Message):
    __slots__ = ("pool", "resolution", "code_transport", "placement")
    POOL_FIELD_NUMBER: _ClassVar[int]
    RESOLUTION_FIELD_NUMBER: _ClassVar[int]
    CODE_TRANSPORT_FIELD_NUMBER: _ClassVar[int]
    PLACEMENT_FIELD_NUMBER: _ClassVar[int]
    pool: ComputePoolRef
    resolution: ResolutionPolicy
    code_transport: CodeTransportPolicy
    placement: PlacementPolicy
    def __init__(self, pool: _Optional[_Union[ComputePoolRef, _Mapping]] = ..., resolution: _Optional[_Union[ResolutionPolicy, _Mapping]] = ..., code_transport: _Optional[_Union[CodeTransportPolicy, _Mapping]] = ..., placement: _Optional[_Union[PlacementPolicy, _Mapping]] = ...) -> None: ...

class ExecutionOverride(_message.Message):
    __slots__ = ("node", "block", "pool", "resolution", "code_transport", "placement")
    NODE_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    POOL_FIELD_NUMBER: _ClassVar[int]
    RESOLUTION_FIELD_NUMBER: _ClassVar[int]
    CODE_TRANSPORT_FIELD_NUMBER: _ClassVar[int]
    PLACEMENT_FIELD_NUMBER: _ClassVar[int]
    node: str
    block: _workflow_pb2.BlockRef
    pool: ComputePoolRef
    resolution: ResolutionPolicy
    code_transport: CodeTransportPolicy
    placement: PlacementPolicy
    def __init__(self, node: _Optional[str] = ..., block: _Optional[_Union[_workflow_pb2.BlockRef, _Mapping]] = ..., pool: _Optional[_Union[ComputePoolRef, _Mapping]] = ..., resolution: _Optional[_Union[ResolutionPolicy, _Mapping]] = ..., code_transport: _Optional[_Union[CodeTransportPolicy, _Mapping]] = ..., placement: _Optional[_Union[PlacementPolicy, _Mapping]] = ...) -> None: ...

class WorkflowLaunchPolicy(_message.Message):
    __slots__ = ("defaults", "overrides")
    DEFAULTS_FIELD_NUMBER: _ClassVar[int]
    OVERRIDES_FIELD_NUMBER: _ClassVar[int]
    defaults: NodeLaunchPolicy
    overrides: _containers.RepeatedCompositeFieldContainer[ExecutionOverride]
    def __init__(self, defaults: _Optional[_Union[NodeLaunchPolicy, _Mapping]] = ..., overrides: _Optional[_Iterable[_Union[ExecutionOverride, _Mapping]]] = ...) -> None: ...

class ExecutionAttempt(_message.Message):
    __slots__ = ("execution_attempt_id", "run_id", "node_id", "attempt_number", "status", "failure_message")
    EXECUTION_ATTEMPT_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_NUMBER_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    FAILURE_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    execution_attempt_id: str
    run_id: str
    node_id: str
    attempt_number: int
    status: AttemptStatus
    failure_message: str
    def __init__(self, execution_attempt_id: _Optional[str] = ..., run_id: _Optional[str] = ..., node_id: _Optional[str] = ..., attempt_number: _Optional[int] = ..., status: _Optional[_Union[AttemptStatus, str]] = ..., failure_message: _Optional[str] = ...) -> None: ...
