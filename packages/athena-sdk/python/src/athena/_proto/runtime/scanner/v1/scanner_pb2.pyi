from athena._proto.common.v1 import errors_pb2 as _errors_pb2
from athena._proto.discovery.v1 import discovery_pb2 as _discovery_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ScannerFrame(_message.Message):
    __slots__ = ("hello", "request", "result", "failed")
    HELLO_FIELD_NUMBER: _ClassVar[int]
    REQUEST_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    FAILED_FIELD_NUMBER: _ClassVar[int]
    hello: ScannerHello
    request: ScanRequest
    result: ScanResult
    failed: ScanFailed
    def __init__(self, hello: _Optional[_Union[ScannerHello, _Mapping]] = ..., request: _Optional[_Union[ScanRequest, _Mapping]] = ..., result: _Optional[_Union[ScanResult, _Mapping]] = ..., failed: _Optional[_Union[ScanFailed, _Mapping]] = ...) -> None: ...

class ScannerHello(_message.Message):
    __slots__ = ("protocol_revision", "language", "sdk_version")
    PROTOCOL_REVISION_FIELD_NUMBER: _ClassVar[int]
    LANGUAGE_FIELD_NUMBER: _ClassVar[int]
    SDK_VERSION_FIELD_NUMBER: _ClassVar[int]
    protocol_revision: int
    language: str
    sdk_version: str
    def __init__(self, protocol_revision: _Optional[int] = ..., language: _Optional[str] = ..., sdk_version: _Optional[str] = ...) -> None: ...

class ScanRequest(_message.Message):
    __slots__ = ("request_id", "workspace_path", "scan_paths", "extensions", "exclude_paths", "candidate_paths")
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    WORKSPACE_PATH_FIELD_NUMBER: _ClassVar[int]
    SCAN_PATHS_FIELD_NUMBER: _ClassVar[int]
    EXTENSIONS_FIELD_NUMBER: _ClassVar[int]
    EXCLUDE_PATHS_FIELD_NUMBER: _ClassVar[int]
    CANDIDATE_PATHS_FIELD_NUMBER: _ClassVar[int]
    request_id: str
    workspace_path: str
    scan_paths: _containers.RepeatedScalarFieldContainer[str]
    extensions: _containers.RepeatedScalarFieldContainer[str]
    exclude_paths: _containers.RepeatedScalarFieldContainer[str]
    candidate_paths: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, request_id: _Optional[str] = ..., workspace_path: _Optional[str] = ..., scan_paths: _Optional[_Iterable[str]] = ..., extensions: _Optional[_Iterable[str]] = ..., exclude_paths: _Optional[_Iterable[str]] = ..., candidate_paths: _Optional[_Iterable[str]] = ...) -> None: ...

class ScanResult(_message.Message):
    __slots__ = ("request_id", "block_configs", "issues", "block_registry")
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    BLOCK_CONFIGS_FIELD_NUMBER: _ClassVar[int]
    ISSUES_FIELD_NUMBER: _ClassVar[int]
    BLOCK_REGISTRY_FIELD_NUMBER: _ClassVar[int]
    request_id: str
    block_configs: _containers.RepeatedCompositeFieldContainer[_discovery_pb2.BlockConfigEntry]
    issues: _containers.RepeatedCompositeFieldContainer[_discovery_pb2.DiscoveryIssue]
    block_registry: _discovery_pb2.BlockRegistry
    def __init__(self, request_id: _Optional[str] = ..., block_configs: _Optional[_Iterable[_Union[_discovery_pb2.BlockConfigEntry, _Mapping]]] = ..., issues: _Optional[_Iterable[_Union[_discovery_pb2.DiscoveryIssue, _Mapping]]] = ..., block_registry: _Optional[_Union[_discovery_pb2.BlockRegistry, _Mapping]] = ...) -> None: ...

class ScanFailed(_message.Message):
    __slots__ = ("request_id", "failure")
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    request_id: str
    failure: _errors_pb2.Failure
    def __init__(self, request_id: _Optional[str] = ..., failure: _Optional[_Union[_errors_pb2.Failure, _Mapping]] = ...) -> None: ...
