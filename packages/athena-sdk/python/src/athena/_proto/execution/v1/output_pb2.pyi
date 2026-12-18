from athena._proto.value.v1 import value_pb2 as _value_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class OutputResolutionOrigin(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    OUTPUT_RESOLUTION_ORIGIN_UNSPECIFIED: _ClassVar[OutputResolutionOrigin]
    OUTPUT_RESOLUTION_ORIGIN_EXECUTED: _ClassVar[OutputResolutionOrigin]
    OUTPUT_RESOLUTION_ORIGIN_CACHED: _ClassVar[OutputResolutionOrigin]
    OUTPUT_RESOLUTION_ORIGIN_SEEDED: _ClassVar[OutputResolutionOrigin]
    OUTPUT_RESOLUTION_ORIGIN_RUN_PROJECTION: _ClassVar[OutputResolutionOrigin]
OUTPUT_RESOLUTION_ORIGIN_UNSPECIFIED: OutputResolutionOrigin
OUTPUT_RESOLUTION_ORIGIN_EXECUTED: OutputResolutionOrigin
OUTPUT_RESOLUTION_ORIGIN_CACHED: OutputResolutionOrigin
OUTPUT_RESOLUTION_ORIGIN_SEEDED: OutputResolutionOrigin
OUTPUT_RESOLUTION_ORIGIN_RUN_PROJECTION: OutputResolutionOrigin

class RuntimeInputList(_message.Message):
    __slots__ = ("items",)
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[RuntimeInput]
    def __init__(self, items: _Optional[_Iterable[_Union[RuntimeInput, _Mapping]]] = ...) -> None: ...

class NamedRuntimeInput(_message.Message):
    __slots__ = ("name", "value")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: RuntimeInput
    def __init__(self, name: _Optional[str] = ..., value: _Optional[_Union[RuntimeInput, _Mapping]] = ...) -> None: ...

class RuntimeInputObject(_message.Message):
    __slots__ = ("fields",)
    FIELDS_FIELD_NUMBER: _ClassVar[int]
    fields: _containers.RepeatedCompositeFieldContainer[NamedRuntimeInput]
    def __init__(self, fields: _Optional[_Iterable[_Union[NamedRuntimeInput, _Mapping]]] = ...) -> None: ...

class RuntimeInput(_message.Message):
    __slots__ = ("new_value", "execution_output_id", "list", "object")
    NEW_VALUE_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    LIST_FIELD_NUMBER: _ClassVar[int]
    OBJECT_FIELD_NUMBER: _ClassVar[int]
    new_value: _value_pb2.Value
    execution_output_id: str
    list: RuntimeInputList
    object: RuntimeInputObject
    def __init__(self, new_value: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., execution_output_id: _Optional[str] = ..., list: _Optional[_Union[RuntimeInputList, _Mapping]] = ..., object: _Optional[_Union[RuntimeInputObject, _Mapping]] = ...) -> None: ...

class ExecutionOutput(_message.Message):
    __slots__ = ("execution_output_id", "run_id", "execution_attempt_id", "node_id", "output_name", "resolution_origin", "value", "source_execution_output_id")
    EXECUTION_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ATTEMPT_ID_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_NAME_FIELD_NUMBER: _ClassVar[int]
    RESOLUTION_ORIGIN_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    SOURCE_EXECUTION_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    execution_output_id: str
    run_id: str
    execution_attempt_id: str
    node_id: str
    output_name: str
    resolution_origin: OutputResolutionOrigin
    value: _value_pb2.Value
    source_execution_output_id: str
    def __init__(self, execution_output_id: _Optional[str] = ..., run_id: _Optional[str] = ..., execution_attempt_id: _Optional[str] = ..., node_id: _Optional[str] = ..., output_name: _Optional[str] = ..., resolution_origin: _Optional[_Union[OutputResolutionOrigin, str]] = ..., value: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., source_execution_output_id: _Optional[str] = ...) -> None: ...

class NamedExecutionOutput(_message.Message):
    __slots__ = ("name", "output")
    NAME_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_FIELD_NUMBER: _ClassVar[int]
    name: str
    output: ExecutionOutput
    def __init__(self, name: _Optional[str] = ..., output: _Optional[_Union[ExecutionOutput, _Mapping]] = ...) -> None: ...

class ExecutionOutputPage(_message.Message):
    __slots__ = ("outputs", "next_page_token")
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    outputs: _containers.RepeatedCompositeFieldContainer[NamedExecutionOutput]
    next_page_token: str
    def __init__(self, outputs: _Optional[_Iterable[_Union[NamedExecutionOutput, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...
