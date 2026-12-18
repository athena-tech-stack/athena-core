from athena._proto.value.v1 import value_pb2 as _value_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class WorkflowValueType(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    WORKFLOW_VALUE_TYPE_UNSPECIFIED: _ClassVar[WorkflowValueType]
    WORKFLOW_VALUE_TYPE_ANY: _ClassVar[WorkflowValueType]
    WORKFLOW_VALUE_TYPE_CONTROL_VALUE: _ClassVar[WorkflowValueType]
    WORKFLOW_VALUE_TYPE_ARTIFACT_REF: _ClassVar[WorkflowValueType]
    WORKFLOW_VALUE_TYPE_BLOB_REF: _ClassVar[WorkflowValueType]

class WorkflowExpressionOperator(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    WORKFLOW_EXPRESSION_OPERATOR_UNSPECIFIED: _ClassVar[WorkflowExpressionOperator]
    WORKFLOW_EXPRESSION_OPERATOR_EQUAL: _ClassVar[WorkflowExpressionOperator]
    WORKFLOW_EXPRESSION_OPERATOR_NOT_EQUAL: _ClassVar[WorkflowExpressionOperator]
    WORKFLOW_EXPRESSION_OPERATOR_LESS_THAN: _ClassVar[WorkflowExpressionOperator]
    WORKFLOW_EXPRESSION_OPERATOR_LESS_THAN_OR_EQUAL: _ClassVar[WorkflowExpressionOperator]
    WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN: _ClassVar[WorkflowExpressionOperator]
    WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN_OR_EQUAL: _ClassVar[WorkflowExpressionOperator]
WORKFLOW_VALUE_TYPE_UNSPECIFIED: WorkflowValueType
WORKFLOW_VALUE_TYPE_ANY: WorkflowValueType
WORKFLOW_VALUE_TYPE_CONTROL_VALUE: WorkflowValueType
WORKFLOW_VALUE_TYPE_ARTIFACT_REF: WorkflowValueType
WORKFLOW_VALUE_TYPE_BLOB_REF: WorkflowValueType
WORKFLOW_EXPRESSION_OPERATOR_UNSPECIFIED: WorkflowExpressionOperator
WORKFLOW_EXPRESSION_OPERATOR_EQUAL: WorkflowExpressionOperator
WORKFLOW_EXPRESSION_OPERATOR_NOT_EQUAL: WorkflowExpressionOperator
WORKFLOW_EXPRESSION_OPERATOR_LESS_THAN: WorkflowExpressionOperator
WORKFLOW_EXPRESSION_OPERATOR_LESS_THAN_OR_EQUAL: WorkflowExpressionOperator
WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN: WorkflowExpressionOperator
WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN_OR_EQUAL: WorkflowExpressionOperator

class BlockRef(_message.Message):
    __slots__ = ("repo_url", "block_key")
    REPO_URL_FIELD_NUMBER: _ClassVar[int]
    BLOCK_KEY_FIELD_NUMBER: _ClassVar[int]
    repo_url: str
    block_key: str
    def __init__(self, repo_url: _Optional[str] = ..., block_key: _Optional[str] = ...) -> None: ...

class NodeTarget(_message.Message):
    __slots__ = ("node", "block")
    NODE_FIELD_NUMBER: _ClassVar[int]
    BLOCK_FIELD_NUMBER: _ClassVar[int]
    node: str
    block: BlockRef
    def __init__(self, node: _Optional[str] = ..., block: _Optional[_Union[BlockRef, _Mapping]] = ...) -> None: ...

class CodeRef(_message.Message):
    __slots__ = ("repo_url", "commit_sha")
    REPO_URL_FIELD_NUMBER: _ClassVar[int]
    COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    repo_url: str
    commit_sha: str
    def __init__(self, repo_url: _Optional[str] = ..., commit_sha: _Optional[str] = ...) -> None: ...

class CodeSelector(_message.Message):
    __slots__ = ("repo_url", "branch_name", "commit_sha")
    REPO_URL_FIELD_NUMBER: _ClassVar[int]
    BRANCH_NAME_FIELD_NUMBER: _ClassVar[int]
    COMMIT_SHA_FIELD_NUMBER: _ClassVar[int]
    repo_url: str
    branch_name: str
    commit_sha: str
    def __init__(self, repo_url: _Optional[str] = ..., branch_name: _Optional[str] = ..., commit_sha: _Optional[str] = ...) -> None: ...

class CallSource(_message.Message):
    __slots__ = ("block_key", "workflow_key")
    BLOCK_KEY_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    block_key: str
    workflow_key: str
    def __init__(self, block_key: _Optional[str] = ..., workflow_key: _Optional[str] = ...) -> None: ...

class InputReference(_message.Message):
    __slots__ = ("name",)
    NAME_FIELD_NUMBER: _ClassVar[int]
    name: str
    def __init__(self, name: _Optional[str] = ...) -> None: ...

class OutputReference(_message.Message):
    __slots__ = ("node_id", "output_name")
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_NAME_FIELD_NUMBER: _ClassVar[int]
    node_id: str
    output_name: str
    def __init__(self, node_id: _Optional[str] = ..., output_name: _Optional[str] = ...) -> None: ...

class ExecutionOutputReference(_message.Message):
    __slots__ = ("execution_output_id",)
    EXECUTION_OUTPUT_ID_FIELD_NUMBER: _ClassVar[int]
    execution_output_id: str
    def __init__(self, execution_output_id: _Optional[str] = ...) -> None: ...

class OperationExpression(_message.Message):
    __slots__ = ("operator", "arguments")
    OPERATOR_FIELD_NUMBER: _ClassVar[int]
    ARGUMENTS_FIELD_NUMBER: _ClassVar[int]
    operator: WorkflowExpressionOperator
    arguments: _containers.RepeatedCompositeFieldContainer[ValueExpression]
    def __init__(self, operator: _Optional[_Union[WorkflowExpressionOperator, str]] = ..., arguments: _Optional[_Iterable[_Union[ValueExpression, _Mapping]]] = ...) -> None: ...

class ExpressionList(_message.Message):
    __slots__ = ("items",)
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[ValueExpression]
    def __init__(self, items: _Optional[_Iterable[_Union[ValueExpression, _Mapping]]] = ...) -> None: ...

class NamedValueExpression(_message.Message):
    __slots__ = ("name", "value")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: ValueExpression
    def __init__(self, name: _Optional[str] = ..., value: _Optional[_Union[ValueExpression, _Mapping]] = ...) -> None: ...

class ExpressionObject(_message.Message):
    __slots__ = ("fields",)
    FIELDS_FIELD_NUMBER: _ClassVar[int]
    fields: _containers.RepeatedCompositeFieldContainer[NamedValueExpression]
    def __init__(self, fields: _Optional[_Iterable[_Union[NamedValueExpression, _Mapping]]] = ...) -> None: ...

class ValueExpression(_message.Message):
    __slots__ = ("literal", "input", "output", "operation", "list", "object", "execution_output")
    LITERAL_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_FIELD_NUMBER: _ClassVar[int]
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    LIST_FIELD_NUMBER: _ClassVar[int]
    OBJECT_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_OUTPUT_FIELD_NUMBER: _ClassVar[int]
    literal: _value_pb2.Value
    input: InputReference
    output: OutputReference
    operation: OperationExpression
    list: ExpressionList
    object: ExpressionObject
    execution_output: ExecutionOutputReference
    def __init__(self, literal: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., input: _Optional[_Union[InputReference, _Mapping]] = ..., output: _Optional[_Union[OutputReference, _Mapping]] = ..., operation: _Optional[_Union[OperationExpression, _Mapping]] = ..., list: _Optional[_Union[ExpressionList, _Mapping]] = ..., object: _Optional[_Union[ExpressionObject, _Mapping]] = ..., execution_output: _Optional[_Union[ExecutionOutputReference, _Mapping]] = ...) -> None: ...

class CallNode(_message.Message):
    __slots__ = ("source", "code_selector", "allow_failure")
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    CODE_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    ALLOW_FAILURE_FIELD_NUMBER: _ClassVar[int]
    source: CallSource
    code_selector: CodeSelector
    allow_failure: bool
    def __init__(self, source: _Optional[_Union[CallSource, _Mapping]] = ..., code_selector: _Optional[_Union[CodeSelector, _Mapping]] = ..., allow_failure: _Optional[bool] = ...) -> None: ...

class BranchNode(_message.Message):
    __slots__ = ("condition", "then_ir", "else_ir")
    CONDITION_FIELD_NUMBER: _ClassVar[int]
    THEN_IR_FIELD_NUMBER: _ClassVar[int]
    ELSE_IR_FIELD_NUMBER: _ClassVar[int]
    condition: ValueExpression
    then_ir: WorkflowIr
    else_ir: WorkflowIr
    def __init__(self, condition: _Optional[_Union[ValueExpression, _Mapping]] = ..., then_ir: _Optional[_Union[WorkflowIr, _Mapping]] = ..., else_ir: _Optional[_Union[WorkflowIr, _Mapping]] = ...) -> None: ...

class MapLimits(_message.Message):
    __slots__ = ("max_items",)
    MAX_ITEMS_FIELD_NUMBER: _ClassVar[int]
    max_items: int
    def __init__(self, max_items: _Optional[int] = ...) -> None: ...

class MapNode(_message.Message):
    __slots__ = ("item_argument", "collection", "body_ir", "limits", "min_success_ratio")
    ITEM_ARGUMENT_FIELD_NUMBER: _ClassVar[int]
    COLLECTION_FIELD_NUMBER: _ClassVar[int]
    BODY_IR_FIELD_NUMBER: _ClassVar[int]
    LIMITS_FIELD_NUMBER: _ClassVar[int]
    MIN_SUCCESS_RATIO_FIELD_NUMBER: _ClassVar[int]
    item_argument: str
    collection: ValueExpression
    body_ir: WorkflowIr
    limits: MapLimits
    min_success_ratio: float
    def __init__(self, item_argument: _Optional[str] = ..., collection: _Optional[_Union[ValueExpression, _Mapping]] = ..., body_ir: _Optional[_Union[WorkflowIr, _Mapping]] = ..., limits: _Optional[_Union[MapLimits, _Mapping]] = ..., min_success_ratio: _Optional[float] = ...) -> None: ...

class LoopBindings(_message.Message):
    __slots__ = ("bindings",)
    BINDINGS_FIELD_NUMBER: _ClassVar[int]
    bindings: _containers.RepeatedCompositeFieldContainer[NamedValueExpression]
    def __init__(self, bindings: _Optional[_Iterable[_Union[NamedValueExpression, _Mapping]]] = ...) -> None: ...

class LoopLimits(_message.Message):
    __slots__ = ("max_iterations",)
    MAX_ITERATIONS_FIELD_NUMBER: _ClassVar[int]
    max_iterations: int
    def __init__(self, max_iterations: _Optional[int] = ...) -> None: ...

class LoopNode(_message.Message):
    __slots__ = ("initial_state", "body_ir", "next_state", "continue_condition", "limits")
    INITIAL_STATE_FIELD_NUMBER: _ClassVar[int]
    BODY_IR_FIELD_NUMBER: _ClassVar[int]
    NEXT_STATE_FIELD_NUMBER: _ClassVar[int]
    CONTINUE_CONDITION_FIELD_NUMBER: _ClassVar[int]
    LIMITS_FIELD_NUMBER: _ClassVar[int]
    initial_state: LoopBindings
    body_ir: WorkflowIr
    next_state: LoopBindings
    continue_condition: ValueExpression
    limits: LoopLimits
    def __init__(self, initial_state: _Optional[_Union[LoopBindings, _Mapping]] = ..., body_ir: _Optional[_Union[WorkflowIr, _Mapping]] = ..., next_state: _Optional[_Union[LoopBindings, _Mapping]] = ..., continue_condition: _Optional[_Union[ValueExpression, _Mapping]] = ..., limits: _Optional[_Union[LoopLimits, _Mapping]] = ...) -> None: ...

class WorkflowNode(_message.Message):
    __slots__ = ("id", "label", "call", "branch", "map", "loop", "inputs")
    ID_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    CALL_FIELD_NUMBER: _ClassVar[int]
    BRANCH_FIELD_NUMBER: _ClassVar[int]
    MAP_FIELD_NUMBER: _ClassVar[int]
    LOOP_FIELD_NUMBER: _ClassVar[int]
    INPUTS_FIELD_NUMBER: _ClassVar[int]
    id: str
    label: str
    call: CallNode
    branch: BranchNode
    map: MapNode
    loop: LoopNode
    inputs: _containers.RepeatedCompositeFieldContainer[NamedValueExpression]
    def __init__(self, id: _Optional[str] = ..., label: _Optional[str] = ..., call: _Optional[_Union[CallNode, _Mapping]] = ..., branch: _Optional[_Union[BranchNode, _Mapping]] = ..., map: _Optional[_Union[MapNode, _Mapping]] = ..., loop: _Optional[_Union[LoopNode, _Mapping]] = ..., inputs: _Optional[_Iterable[_Union[NamedValueExpression, _Mapping]]] = ...) -> None: ...

class WorkflowIr(_message.Message):
    __slots__ = ("nodes", "outputs")
    NODES_FIELD_NUMBER: _ClassVar[int]
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    nodes: _containers.RepeatedCompositeFieldContainer[WorkflowNode]
    outputs: _containers.RepeatedCompositeFieldContainer[NamedValueExpression]
    def __init__(self, nodes: _Optional[_Iterable[_Union[WorkflowNode, _Mapping]]] = ..., outputs: _Optional[_Iterable[_Union[NamedValueExpression, _Mapping]]] = ...) -> None: ...

class WorkflowInput(_message.Message):
    __slots__ = ("name", "value_type", "required", "default_value", "description", "validation_schema")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_TYPE_FIELD_NUMBER: _ClassVar[int]
    REQUIRED_FIELD_NUMBER: _ClassVar[int]
    DEFAULT_VALUE_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    VALIDATION_SCHEMA_FIELD_NUMBER: _ClassVar[int]
    name: str
    value_type: WorkflowValueType
    required: bool
    default_value: _value_pb2.Value
    description: str
    validation_schema: _value_pb2.EncodedValue
    def __init__(self, name: _Optional[str] = ..., value_type: _Optional[_Union[WorkflowValueType, str]] = ..., required: _Optional[bool] = ..., default_value: _Optional[_Union[_value_pb2.Value, _Mapping]] = ..., description: _Optional[str] = ..., validation_schema: _Optional[_Union[_value_pb2.EncodedValue, _Mapping]] = ...) -> None: ...

class WorkflowInterface(_message.Message):
    __slots__ = ("inputs", "outputs")
    INPUTS_FIELD_NUMBER: _ClassVar[int]
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    inputs: _containers.RepeatedCompositeFieldContainer[WorkflowInput]
    outputs: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, inputs: _Optional[_Iterable[_Union[WorkflowInput, _Mapping]]] = ..., outputs: _Optional[_Iterable[str]] = ...) -> None: ...

class WorkflowSpec(_message.Message):
    __slots__ = ("interface", "ir")
    INTERFACE_FIELD_NUMBER: _ClassVar[int]
    IR_FIELD_NUMBER: _ClassVar[int]
    interface: WorkflowInterface
    ir: WorkflowIr
    def __init__(self, interface: _Optional[_Union[WorkflowInterface, _Mapping]] = ..., ir: _Optional[_Union[WorkflowIr, _Mapping]] = ...) -> None: ...
