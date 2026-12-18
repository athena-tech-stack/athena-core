from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class RepoBranchSource(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    REPO_BRANCH_SOURCE_UNSPECIFIED: _ClassVar[RepoBranchSource]
    REPO_BRANCH_SOURCE_PUBLISHED: _ClassVar[RepoBranchSource]
    REPO_BRANCH_SOURCE_ORIGIN: _ClassVar[RepoBranchSource]
REPO_BRANCH_SOURCE_UNSPECIFIED: RepoBranchSource
REPO_BRANCH_SOURCE_PUBLISHED: RepoBranchSource
REPO_BRANCH_SOURCE_ORIGIN: RepoBranchSource

class Repo(_message.Message):
    __slots__ = ("canonical_ref", "name")
    CANONICAL_REF_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    canonical_ref: str
    name: str
    def __init__(self, canonical_ref: _Optional[str] = ..., name: _Optional[str] = ...) -> None: ...

class RequestedRepoSelection(_message.Message):
    __slots__ = ("canonical_ref", "branch_name")
    CANONICAL_REF_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    canonical_ref: str
    branch_name: str
    def __init__(self, canonical_ref: _Optional[str] = ..., branch_name: _Optional[str] = ...) -> None: ...

class RepoBranch(_message.Message):
    __slots__ = ("name", "commit_sha")
    NAME_FIELD_NUMBER: _ClassVar[int]
    COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    name: str
    commit_sha: str
    def __init__(self, name: _Optional[str] = ..., commit_sha: _Optional[str] = ...) -> None: ...

class RepoBranches(_message.Message):
    __slots__ = ("source", "branches")
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    BRANCHES_FIELD_NUMBER: _ClassVar[int]
    source: RepoBranchSource
    branches: _containers.RepeatedCompositeFieldContainer[RepoBranch]
    def __init__(self, source: _Optional[_Union[RepoBranchSource, str]] = ..., branches: _Optional[_Iterable[_Union[RepoBranch, _Mapping]]] = ...) -> None: ...

class RepoBranchRetirement(_message.Message):
    __slots__ = ("operation_id", "cleanup")
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    CLEANUP_FIELD_NUMBER: _ClassVar[int]
    operation_id: str
    cleanup: RepoBranchRetirementCleanup
    def __init__(self, operation_id: _Optional[str] = ..., cleanup: _Optional[_Union[RepoBranchRetirementCleanup, _Mapping]] = ...) -> None: ...

class RepoBranchRetirementCleanup(_message.Message):
    __slots__ = ("pending", "completed", "retained_repository_roots")
    PENDING_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_FIELD_NUMBER: _ClassVar[int]
    RETAINED_REPOSITORY_ROOTS_FIELD_NUMBER: _ClassVar[int]
    pending: int
    completed: int
    retained_repository_roots: int
    def __init__(self, pending: _Optional[int] = ..., completed: _Optional[int] = ..., retained_repository_roots: _Optional[int] = ...) -> None: ...
