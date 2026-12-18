from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class FailureKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    FAILURE_KIND_UNSPECIFIED: _ClassVar[FailureKind]
    FAILURE_KIND_INVALID_ARGUMENT: _ClassVar[FailureKind]
    FAILURE_KIND_UNAUTHENTICATED: _ClassVar[FailureKind]
    FAILURE_KIND_PERMISSION_DENIED: _ClassVar[FailureKind]
    FAILURE_KIND_NOT_FOUND: _ClassVar[FailureKind]
    FAILURE_KIND_CONFLICT: _ClassVar[FailureKind]
    FAILURE_KIND_FAILED_PRECONDITION: _ClassVar[FailureKind]
    FAILURE_KIND_RESOURCE_EXHAUSTED: _ClassVar[FailureKind]
    FAILURE_KIND_UNAVAILABLE: _ClassVar[FailureKind]
    FAILURE_KIND_INTERNAL: _ClassVar[FailureKind]

class FailureCertainty(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    FAILURE_CERTAINTY_UNSPECIFIED: _ClassVar[FailureCertainty]
    FAILURE_CERTAINTY_KNOWN: _ClassVar[FailureCertainty]
    FAILURE_CERTAINTY_UNKNOWN: _ClassVar[FailureCertainty]

class CursorFailureReason(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CURSOR_FAILURE_REASON_UNSPECIFIED: _ClassVar[CursorFailureReason]
    CURSOR_FAILURE_REASON_INVALID: _ClassVar[CursorFailureReason]
    CURSOR_FAILURE_REASON_SCOPE_MISMATCH: _ClassVar[CursorFailureReason]
    CURSOR_FAILURE_REASON_STATE_MISMATCH: _ClassVar[CursorFailureReason]
    CURSOR_FAILURE_REASON_OUTSIDE_RETENTION: _ClassVar[CursorFailureReason]
FAILURE_KIND_UNSPECIFIED: FailureKind
FAILURE_KIND_INVALID_ARGUMENT: FailureKind
FAILURE_KIND_UNAUTHENTICATED: FailureKind
FAILURE_KIND_PERMISSION_DENIED: FailureKind
FAILURE_KIND_NOT_FOUND: FailureKind
FAILURE_KIND_CONFLICT: FailureKind
FAILURE_KIND_FAILED_PRECONDITION: FailureKind
FAILURE_KIND_RESOURCE_EXHAUSTED: FailureKind
FAILURE_KIND_UNAVAILABLE: FailureKind
FAILURE_KIND_INTERNAL: FailureKind
FAILURE_CERTAINTY_UNSPECIFIED: FailureCertainty
FAILURE_CERTAINTY_KNOWN: FailureCertainty
FAILURE_CERTAINTY_UNKNOWN: FailureCertainty
CURSOR_FAILURE_REASON_UNSPECIFIED: CursorFailureReason
CURSOR_FAILURE_REASON_INVALID: CursorFailureReason
CURSOR_FAILURE_REASON_SCOPE_MISMATCH: CursorFailureReason
CURSOR_FAILURE_REASON_STATE_MISMATCH: CursorFailureReason
CURSOR_FAILURE_REASON_OUTSIDE_RETENTION: CursorFailureReason

class Failure(_message.Message):
    __slots__ = ("code", "message", "retryable", "kind", "certainty")
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    RETRYABLE_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    CERTAINTY_FIELD_NUMBER: _ClassVar[int]
    code: str
    message: str
    retryable: bool
    kind: FailureKind
    certainty: FailureCertainty
    def __init__(self, code: _Optional[str] = ..., message: _Optional[str] = ..., retryable: _Optional[bool] = ..., kind: _Optional[_Union[FailureKind, str]] = ..., certainty: _Optional[_Union[FailureCertainty, str]] = ...) -> None: ...

class CursorFailure(_message.Message):
    __slots__ = ("reason",)
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: CursorFailureReason
    def __init__(self, reason: _Optional[_Union[CursorFailureReason, str]] = ...) -> None: ...
