from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class AgentApprovalMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    AGENT_APPROVAL_MODE_UNSPECIFIED: _ClassVar[AgentApprovalMode]
    AGENT_APPROVAL_MODE_ASK: _ClassVar[AgentApprovalMode]
    AGENT_APPROVAL_MODE_SKIP: _ClassVar[AgentApprovalMode]
    AGENT_APPROVAL_MODE_EDITS: _ClassVar[AgentApprovalMode]

class BuiltInLabRole(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    BUILT_IN_LAB_ROLE_UNSPECIFIED: _ClassVar[BuiltInLabRole]
    BUILT_IN_LAB_ROLE_ADMIN: _ClassVar[BuiltInLabRole]
    BUILT_IN_LAB_ROLE_EDITOR: _ClassVar[BuiltInLabRole]
    BUILT_IN_LAB_ROLE_VIEWER: _ClassVar[BuiltInLabRole]
AGENT_APPROVAL_MODE_UNSPECIFIED: AgentApprovalMode
AGENT_APPROVAL_MODE_ASK: AgentApprovalMode
AGENT_APPROVAL_MODE_SKIP: AgentApprovalMode
AGENT_APPROVAL_MODE_EDITS: AgentApprovalMode
BUILT_IN_LAB_ROLE_UNSPECIFIED: BuiltInLabRole
BUILT_IN_LAB_ROLE_ADMIN: BuiltInLabRole
BUILT_IN_LAB_ROLE_EDITOR: BuiltInLabRole
BUILT_IN_LAB_ROLE_VIEWER: BuiltInLabRole

class AgentOwnerAuthority(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AgentAuthority(_message.Message):
    __slots__ = ("owner", "built_in_role", "custom_role_id")
    OWNER_FIELD_NUMBER: _ClassVar[int]
    BUILT_IN_ROLE_FIELD_NUMBER: _ClassVar[int]
    CUSTOM_ROLE_ID_FIELD_NUMBER: _ClassVar[int]
    owner: AgentOwnerAuthority
    built_in_role: BuiltInLabRole
    custom_role_id: str
    def __init__(self, owner: _Optional[_Union[AgentOwnerAuthority, _Mapping]] = ..., built_in_role: _Optional[_Union[BuiltInLabRole, str]] = ..., custom_role_id: _Optional[str] = ...) -> None: ...

class MemoryNamespaces(_message.Message):
    __slots__ = ("names",)
    NAMES_FIELD_NUMBER: _ClassVar[int]
    names: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, names: _Optional[_Iterable[str]] = ...) -> None: ...
