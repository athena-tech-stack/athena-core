from athena._proto.common.v1 import errors_pb2 as _errors_pb2
from athena._proto.session.v1 import agent_pb2 as _agent_pb2
from athena._proto.session.v1 import repo_pb2 as _repo_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class SessionRepoAuthoringState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SESSION_REPO_AUTHORING_STATE_UNSPECIFIED: _ClassVar[SessionRepoAuthoringState]
    SESSION_REPO_AUTHORING_STATE_UNKNOWN: _ClassVar[SessionRepoAuthoringState]
    SESSION_REPO_AUTHORING_STATE_AVAILABLE: _ClassVar[SessionRepoAuthoringState]
    SESSION_REPO_AUTHORING_STATE_UNAVAILABLE: _ClassVar[SessionRepoAuthoringState]
SESSION_REPO_AUTHORING_STATE_UNSPECIFIED: SessionRepoAuthoringState
SESSION_REPO_AUTHORING_STATE_UNKNOWN: SessionRepoAuthoringState
SESSION_REPO_AUTHORING_STATE_AVAILABLE: SessionRepoAuthoringState
SESSION_REPO_AUTHORING_STATE_UNAVAILABLE: SessionRepoAuthoringState

class SessionRepoAuthoringProjection(_message.Message):
    __slots__ = ("state", "head_sha", "dirty", "preparation_failure")
    STATE_FIELD_NUMBER: _ClassVar[int]
    HEAD_SHA_FIELD_NUMBER: _ClassVar[int]
    DIRTY_FIELD_NUMBER: _ClassVar[int]
    PREPARATION_FAILURE_FIELD_NUMBER: _ClassVar[int]
    state: SessionRepoAuthoringState
    head_sha: str
    dirty: bool
    preparation_failure: _errors_pb2.Failure
    def __init__(self, state: _Optional[_Union[SessionRepoAuthoringState, str]] = ..., head_sha: _Optional[str] = ..., dirty: _Optional[bool] = ..., preparation_failure: _Optional[_Union[_errors_pb2.Failure, _Mapping]] = ...) -> None: ...

class SessionRepo(_message.Message):
    __slots__ = ("id", "position", "repo", "branch_name", "seed_branch_name", "selection_version", "authoring")
    ID_FIELD_NUMBER: _ClassVar[int]
    POSITION_FIELD_NUMBER: _ClassVar[int]
    REPO_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    SEED_BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    SELECTION_VERSION_FIELD_NUMBER: _ClassVar[int]
    AUTHORING_FIELD_NUMBER: _ClassVar[int]
    id: str
    position: int
    repo: _repo_pb2.Repo
    branch_name: str
    seed_branch_name: str
    selection_version: int
    authoring: SessionRepoAuthoringProjection
    def __init__(self, id: _Optional[str] = ..., position: _Optional[int] = ..., repo: _Optional[_Union[_repo_pb2.Repo, _Mapping]] = ..., branch_name: _Optional[str] = ..., seed_branch_name: _Optional[str] = ..., selection_version: _Optional[int] = ..., authoring: _Optional[_Union[SessionRepoAuthoringProjection, _Mapping]] = ...) -> None: ...

class Session(_message.Message):
    __slots__ = ("id", "title", "repos", "authoring_compute_pool_id", "authoring_pool_version")
    ID_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    REPOS_FIELD_NUMBER: _ClassVar[int]
    AUTHORING_COMPUTE_POOL_ID_FIELD_NUMBER: _ClassVar[int]
    AUTHORING_POOL_VERSION_FIELD_NUMBER: _ClassVar[int]
    id: str
    title: str
    repos: _containers.RepeatedCompositeFieldContainer[SessionRepo]
    authoring_compute_pool_id: str
    authoring_pool_version: int
    def __init__(self, id: _Optional[str] = ..., title: _Optional[str] = ..., repos: _Optional[_Iterable[_Union[SessionRepo, _Mapping]]] = ..., authoring_compute_pool_id: _Optional[str] = ..., authoring_pool_version: _Optional[int] = ...) -> None: ...

class SessionOrigin(_message.Message):
    __slots__ = ("session", "agent")
    SESSION_FIELD_NUMBER: _ClassVar[int]
    AGENT_FIELD_NUMBER: _ClassVar[int]
    session: Session
    agent: _agent_pb2.Agent
    def __init__(self, session: _Optional[_Union[Session, _Mapping]] = ..., agent: _Optional[_Union[_agent_pb2.Agent, _Mapping]] = ...) -> None: ...
