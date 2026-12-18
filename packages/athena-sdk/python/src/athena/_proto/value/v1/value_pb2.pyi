from athena._proto.value.v1 import artifact_pb2 as _artifact_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ExecutionValueLimit(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    EXECUTION_VALUE_LIMIT_UNSPECIFIED: _ClassVar[ExecutionValueLimit]
    EXECUTION_VALUE_LIMIT_INLINE_BYTES: _ClassVar[ExecutionValueLimit]
    EXECUTION_VALUE_LIMIT_MESSAGE_BYTES: _ClassVar[ExecutionValueLimit]
EXECUTION_VALUE_LIMIT_UNSPECIFIED: ExecutionValueLimit
EXECUTION_VALUE_LIMIT_INLINE_BYTES: ExecutionValueLimit
EXECUTION_VALUE_LIMIT_MESSAGE_BYTES: ExecutionValueLimit

class NullValue(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class InlineBytes(_message.Message):
    __slots__ = ("data", "media_type")
    DATA_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    data: bytes
    media_type: str
    def __init__(self, data: _Optional[bytes] = ..., media_type: _Optional[str] = ...) -> None: ...

class EncodedValue(_message.Message):
    __slots__ = ("codec", "inline_bytes", "blob", "media_type", "schema_uri")
    CODEC_FIELD_NUMBER: _ClassVar[int]
    INLINE_BYTES_FIELD_NUMBER: _ClassVar[int]
    BLOB_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_URI_FIELD_NUMBER: _ClassVar[int]
    codec: str
    inline_bytes: bytes
    blob: _artifact_pb2.BlobRef
    media_type: str
    schema_uri: str
    def __init__(self, codec: _Optional[str] = ..., inline_bytes: _Optional[bytes] = ..., blob: _Optional[_Union[_artifact_pb2.BlobRef, _Mapping]] = ..., media_type: _Optional[str] = ..., schema_uri: _Optional[str] = ...) -> None: ...

class ListValue(_message.Message):
    __slots__ = ("items",)
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[Value]
    def __init__(self, items: _Optional[_Iterable[_Union[Value, _Mapping]]] = ...) -> None: ...

class ListRef(_message.Message):
    __slots__ = ("execution_output_id", "item_count")
    EXECUTION_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    ITEM_COUNT_FIELD_NUMBER: _ClassVar[int]
    execution_output_id: str
    item_count: int
    def __init__(self, execution_output_id: _Optional[str] = ..., item_count: _Optional[int] = ...) -> None: ...

class ListPage(_message.Message):
    __slots__ = ("start_index", "item_count", "value", "page_output_id")
    START_INDEX_FIELD_NUMBER: _ClassVar[int]
    ITEM_COUNT_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    PAGE_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    start_index: int
    item_count: int
    value: Value
    page_output_id: str
    def __init__(self, start_index: _Optional[int] = ..., item_count: _Optional[int] = ..., value: _Optional[_Union[Value, _Mapping]] = ..., page_output_id: _Optional[str] = ...) -> None: ...

class ObjectField(_message.Message):
    __slots__ = ("name", "value")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: Value
    def __init__(self, name: _Optional[str] = ..., value: _Optional[_Union[Value, _Mapping]] = ...) -> None: ...

class ObjectValue(_message.Message):
    __slots__ = ("fields",)
    FIELDS_FIELD_NUMBER: _ClassVar[int]
    fields: _containers.RepeatedCompositeFieldContainer[ObjectField]
    def __init__(self, fields: _Optional[_Iterable[_Union[ObjectField, _Mapping]]] = ...) -> None: ...

class Value(_message.Message):
    __slots__ = ("null_value", "bool_value", "string_value", "integer_decimal", "float_value", "inline_bytes", "blob_ref", "artifact_ref", "list_value", "object_value", "encoded_value", "list_ref")
    NULL_VALUE_FIELD_NUMBER: _ClassVar[int]
    BOOL_VALUE_FIELD_NUMBER: _ClassVar[int]
    STRING_VALUE_FIELD_NUMBER: _ClassVar[int]
    INTEGER_DECIMAL_FIELD_NUMBER: _ClassVar[int]
    FLOAT_VALUE_FIELD_NUMBER: _ClassVar[int]
    INLINE_BYTES_FIELD_NUMBER: _ClassVar[int]
    BLOB_REF_FIELD_NUMBER: _ClassVar[int]
    ARTIFACT_REF_FIELD_NUMBER: _ClassVar[int]
    LIST_VALUE_FIELD_NUMBER: _ClassVar[int]
    OBJECT_VALUE_FIELD_NUMBER: _ClassVar[int]
    ENCODED_VALUE_FIELD_NUMBER: _ClassVar[int]
    LIST_REF_FIELD_NUMBER: _ClassVar[int]
    null_value: NullValue
    bool_value: bool
    string_value: str
    integer_decimal: str
    float_value: float
    inline_bytes: InlineBytes
    blob_ref: _artifact_pb2.BlobRef
    artifact_ref: _artifact_pb2.ArtifactRef
    list_value: ListValue
    object_value: ObjectValue
    encoded_value: EncodedValue
    list_ref: ListRef
    def __init__(self, null_value: _Optional[_Union[NullValue, _Mapping]] = ..., bool_value: _Optional[bool] = ..., string_value: _Optional[str] = ..., integer_decimal: _Optional[str] = ..., float_value: _Optional[float] = ..., inline_bytes: _Optional[_Union[InlineBytes, _Mapping]] = ..., blob_ref: _Optional[_Union[_artifact_pb2.BlobRef, _Mapping]] = ..., artifact_ref: _Optional[_Union[_artifact_pb2.ArtifactRef, _Mapping]] = ..., list_value: _Optional[_Union[ListValue, _Mapping]] = ..., object_value: _Optional[_Union[ObjectValue, _Mapping]] = ..., encoded_value: _Optional[_Union[EncodedValue, _Mapping]] = ..., list_ref: _Optional[_Union[ListRef, _Mapping]] = ...) -> None: ...

class NamedValue(_message.Message):
    __slots__ = ("name", "value")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: Value
    def __init__(self, name: _Optional[str] = ..., value: _Optional[_Union[Value, _Mapping]] = ...) -> None: ...
