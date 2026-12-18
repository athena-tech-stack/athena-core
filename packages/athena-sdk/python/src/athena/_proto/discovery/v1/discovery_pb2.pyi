from athena._proto.execution.v1 import attempt_pb2 as _attempt_pb2
from athena._proto.value.v1 import value_pb2 as _value_pb2
from athena._proto.workflow.v1 import workflow_pb2 as _workflow_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ImageFingerprintMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    IMAGE_FINGERPRINT_MODE_UNSPECIFIED: _ClassVar[ImageFingerprintMode]
    IMAGE_FINGERPRINT_MODE_CONTEXT_DIGEST: _ClassVar[ImageFingerprintMode]
    IMAGE_FINGERPRINT_MODE_COMMIT: _ClassVar[ImageFingerprintMode]

class InspectorBuildStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    INSPECTOR_BUILD_STATUS_UNSPECIFIED: _ClassVar[InspectorBuildStatus]
    INSPECTOR_BUILD_STATUS_BUILDING: _ClassVar[InspectorBuildStatus]
    INSPECTOR_BUILD_STATUS_SUCCEEDED: _ClassVar[InspectorBuildStatus]
    INSPECTOR_BUILD_STATUS_FAILED: _ClassVar[InspectorBuildStatus]
    INSPECTOR_BUILD_STATUS_SKIPPED: _ClassVar[InspectorBuildStatus]

class DiscoveryIssueStage(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DISCOVERY_ISSUE_STAGE_UNSPECIFIED: _ClassVar[DiscoveryIssueStage]
    DISCOVERY_ISSUE_STAGE_SCANNER: _ClassVar[DiscoveryIssueStage]
    DISCOVERY_ISSUE_STAGE_CONFIG: _ClassVar[DiscoveryIssueStage]
    DISCOVERY_ISSUE_STAGE_ATHENA_YAML: _ClassVar[DiscoveryIssueStage]

class DiscoveryIssueSeverity(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DISCOVERY_ISSUE_SEVERITY_UNSPECIFIED: _ClassVar[DiscoveryIssueSeverity]
    DISCOVERY_ISSUE_SEVERITY_WARNING: _ClassVar[DiscoveryIssueSeverity]
    DISCOVERY_ISSUE_SEVERITY_ERROR: _ClassVar[DiscoveryIssueSeverity]
IMAGE_FINGERPRINT_MODE_UNSPECIFIED: ImageFingerprintMode
IMAGE_FINGERPRINT_MODE_CONTEXT_DIGEST: ImageFingerprintMode
IMAGE_FINGERPRINT_MODE_COMMIT: ImageFingerprintMode
INSPECTOR_BUILD_STATUS_UNSPECIFIED: InspectorBuildStatus
INSPECTOR_BUILD_STATUS_BUILDING: InspectorBuildStatus
INSPECTOR_BUILD_STATUS_SUCCEEDED: InspectorBuildStatus
INSPECTOR_BUILD_STATUS_FAILED: InspectorBuildStatus
INSPECTOR_BUILD_STATUS_SKIPPED: InspectorBuildStatus
DISCOVERY_ISSUE_STAGE_UNSPECIFIED: DiscoveryIssueStage
DISCOVERY_ISSUE_STAGE_SCANNER: DiscoveryIssueStage
DISCOVERY_ISSUE_STAGE_CONFIG: DiscoveryIssueStage
DISCOVERY_ISSUE_STAGE_ATHENA_YAML: DiscoveryIssueStage
DISCOVERY_ISSUE_SEVERITY_UNSPECIFIED: DiscoveryIssueSeverity
DISCOVERY_ISSUE_SEVERITY_WARNING: DiscoveryIssueSeverity
DISCOVERY_ISSUE_SEVERITY_ERROR: DiscoveryIssueSeverity

class ConfigRef(_message.Message):
    __slots__ = ("search_path", "config_name", "overrides")
    SEARCH_PATH_FIELD_NUMBER: _ClassVar[int]
    CONFIG_NAME_FIELD_NUMBER: _ClassVar[int]
    OVERRIDES_FIELD_NUMBER: _ClassVar[int]
    search_path: str
    config_name: str
    overrides: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, search_path: _Optional[str] = ..., config_name: _Optional[str] = ..., overrides: _Optional[_Iterable[str]] = ...) -> None: ...

class BlockConfigEntry(_message.Message):
    __slots__ = ("block_key", "config", "is_composed")
    BLOCK_KEY_FIELD_NUMBER: _ClassVar[int]
    CONFIG_FIELD_NUMBER: _ClassVar[int]
    IS_COMPOSED_FIELD_NUMBER: _ClassVar[int]
    block_key: str
    config: _value_pb2.EncodedValue
    is_composed: bool
    def __init__(self, block_key: _Optional[str] = ..., config: _Optional[_Union[_value_pb2.EncodedValue, _Mapping]] = ..., is_composed: _Optional[bool] = ...) -> None: ...

class AuthoredResourceSpec(_message.Message):
    __slots__ = ("cpu", "memory", "gpu", "gpu_memory", "accelerator_class", "shared_memory", "ephemeral_storage")
    CPU_FIELD_NUMBER: _ClassVar[int]
    MEMORY_FIELD_NUMBER: _ClassVar[int]
    GPU_FIELD_NUMBER: _ClassVar[int]
    GPU_MEMORY_FIELD_NUMBER: _ClassVar[int]
    ACCELERATOR_CLASS_FIELD_NUMBER: _ClassVar[int]
    SHARED_MEMORY_FIELD_NUMBER: _ClassVar[int]
    EPHEMERAL_STORAGE_FIELD_NUMBER: _ClassVar[int]
    cpu: str
    memory: str
    gpu: int
    gpu_memory: str
    accelerator_class: str
    shared_memory: str
    ephemeral_storage: str
    def __init__(self, cpu: _Optional[str] = ..., memory: _Optional[str] = ..., gpu: _Optional[int] = ..., gpu_memory: _Optional[str] = ..., accelerator_class: _Optional[str] = ..., shared_memory: _Optional[str] = ..., ephemeral_storage: _Optional[str] = ...) -> None: ...

class BuildArgument(_message.Message):
    __slots__ = ("name", "value")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: str
    def __init__(self, name: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...

class DockerfileImageSpec(_message.Message):
    __slots__ = ("dockerfile", "context", "target", "platform", "build_arguments", "fingerprint_mode", "context_digest")
    DOCKERFILE_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    PLATFORM_FIELD_NUMBER: _ClassVar[int]
    BUILD_ARGUMENTS_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_MODE_FIELD_NUMBER: _ClassVar[int]
    CONTEXT_DIGEST_FIELD_NUMBER: _ClassVar[int]
    dockerfile: str
    context: str
    target: str
    platform: str
    build_arguments: _containers.RepeatedCompositeFieldContainer[BuildArgument]
    fingerprint_mode: ImageFingerprintMode
    context_digest: str
    def __init__(self, dockerfile: _Optional[str] = ..., context: _Optional[str] = ..., target: _Optional[str] = ..., platform: _Optional[str] = ..., build_arguments: _Optional[_Iterable[_Union[BuildArgument, _Mapping]]] = ..., fingerprint_mode: _Optional[_Union[ImageFingerprintMode, str]] = ..., context_digest: _Optional[str] = ...) -> None: ...

class EnvironmentVariable(_message.Message):
    __slots__ = ("name", "value")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    name: str
    value: str
    def __init__(self, name: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...

class ExecutionBackends(_message.Message):
    __slots__ = ("values",)
    VALUES_FIELD_NUMBER: _ClassVar[int]
    values: _containers.RepeatedScalarFieldContainer[_attempt_pb2.ExecutionBackend]
    def __init__(self, values: _Optional[_Iterable[_Union[_attempt_pb2.ExecutionBackend, str]]] = ...) -> None: ...

class BlockEnvironment(_message.Message):
    __slots__ = ("image", "image_spec", "executable", "resources", "backends", "environment_variables")
    IMAGE_FIELD_NUMBER: _ClassVar[int]
    IMAGE_SPEC_FIELD_NUMBER: _ClassVar[int]
    EXECUTABLE_FIELD_NUMBER: _ClassVar[int]
    RESOURCES_FIELD_NUMBER: _ClassVar[int]
    BACKENDS_FIELD_NUMBER: _ClassVar[int]
    ENVIRONMENT_VARIABLES_FIELD_NUMBER: _ClassVar[int]
    image: str
    image_spec: DockerfileImageSpec
    executable: _containers.RepeatedScalarFieldContainer[str]
    resources: AuthoredResourceSpec
    backends: ExecutionBackends
    environment_variables: _containers.RepeatedCompositeFieldContainer[EnvironmentVariable]
    def __init__(self, image: _Optional[str] = ..., image_spec: _Optional[_Union[DockerfileImageSpec, _Mapping]] = ..., executable: _Optional[_Iterable[str]] = ..., resources: _Optional[_Union[AuthoredResourceSpec, _Mapping]] = ..., backends: _Optional[_Union[ExecutionBackends, _Mapping]] = ..., environment_variables: _Optional[_Iterable[_Union[EnvironmentVariable, _Mapping]]] = ...) -> None: ...

class BlockInput(_message.Message):
    __slots__ = ("name", "source_type", "value_type", "required")
    NAME_FIELD_NUMBER: _ClassVar[int]
    SOURCE_TYPE_FIELD_NUMBER: _ClassVar[int]
    VALUE_TYPE_FIELD_NUMBER: _ClassVar[int]
    REQUIRED_FIELD_NUMBER: _ClassVar[int]
    name: str
    source_type: str
    value_type: _workflow_pb2.WorkflowValueType
    required: bool
    def __init__(self, name: _Optional[str] = ..., source_type: _Optional[str] = ..., value_type: _Optional[_Union[_workflow_pb2.WorkflowValueType, str]] = ..., required: _Optional[bool] = ...) -> None: ...

class DiscoveredBlock(_message.Message):
    __slots__ = ("block_key", "name", "inputs", "outputs", "config_ref", "secrets", "environment", "description", "language")
    BLOCK_KEY_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    INPUTS_FIELD_NUMBER: _ClassVar[int]
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    CONFIG_REF_FIELD_NUMBER: _ClassVar[int]
    SECRETS_FIELD_NUMBER: _ClassVar[int]
    ENVIRONMENT_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    LANGUAGE_FIELD_NUMBER: _ClassVar[int]
    block_key: str
    name: str
    inputs: _containers.RepeatedCompositeFieldContainer[BlockInput]
    outputs: _containers.RepeatedScalarFieldContainer[str]
    config_ref: ConfigRef
    secrets: _containers.RepeatedScalarFieldContainer[str]
    environment: BlockEnvironment
    description: str
    language: str
    def __init__(self, block_key: _Optional[str] = ..., name: _Optional[str] = ..., inputs: _Optional[_Iterable[_Union[BlockInput, _Mapping]]] = ..., outputs: _Optional[_Iterable[str]] = ..., config_ref: _Optional[_Union[ConfigRef, _Mapping]] = ..., secrets: _Optional[_Iterable[str]] = ..., environment: _Optional[_Union[BlockEnvironment, _Mapping]] = ..., description: _Optional[str] = ..., language: _Optional[str] = ...) -> None: ...

class DiscoveredWorkflow(_message.Message):
    __slots__ = ("workflow_key", "name", "spec", "description", "language")
    WORKFLOW_KEY_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    SPEC_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    LANGUAGE_FIELD_NUMBER: _ClassVar[int]
    workflow_key: str
    name: str
    spec: _workflow_pb2.WorkflowSpec
    description: str
    language: str
    def __init__(self, workflow_key: _Optional[str] = ..., name: _Optional[str] = ..., spec: _Optional[_Union[_workflow_pb2.WorkflowSpec, _Mapping]] = ..., description: _Optional[str] = ..., language: _Optional[str] = ...) -> None: ...

class BlockRegistry(_message.Message):
    __slots__ = ("registry_revision", "blocks", "workflows")
    REGISTRY_REVISION_FIELD_NUMBER: _ClassVar[int]
    BLOCKS_FIELD_NUMBER: _ClassVar[int]
    WORKFLOWS_FIELD_NUMBER: _ClassVar[int]
    registry_revision: int
    blocks: _containers.RepeatedCompositeFieldContainer[DiscoveredBlock]
    workflows: _containers.RepeatedCompositeFieldContainer[DiscoveredWorkflow]
    def __init__(self, registry_revision: _Optional[int] = ..., blocks: _Optional[_Iterable[_Union[DiscoveredBlock, _Mapping]]] = ..., workflows: _Optional[_Iterable[_Union[DiscoveredWorkflow, _Mapping]]] = ...) -> None: ...

class InspectorDescriptor(_message.Message):
    __slots__ = ("name", "display_name", "description", "path", "entry", "multi_run", "build_status", "build_error", "build_log", "bundle_revision")
    NAME_FIELD_NUMBER: _ClassVar[int]
    DISPLAY_NAME_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    PATH_FIELD_NUMBER: _ClassVar[int]
    ENTRY_FIELD_NUMBER: _ClassVar[int]
    MULTI_RUN_FIELD_NUMBER: _ClassVar[int]
    BUILD_STATUS_FIELD_NUMBER: _ClassVar[int]
    BUILD_ERROR_FIELD_NUMBER: _ClassVar[int]
    BUILD_LOG_FIELD_NUMBER: _ClassVar[int]
    BUNDLE_REVISION_FIELD_NUMBER: _ClassVar[int]
    name: str
    display_name: str
    description: str
    path: str
    entry: str
    multi_run: bool
    build_status: InspectorBuildStatus
    build_error: str
    build_log: str
    bundle_revision: str
    def __init__(self, name: _Optional[str] = ..., display_name: _Optional[str] = ..., description: _Optional[str] = ..., path: _Optional[str] = ..., entry: _Optional[str] = ..., multi_run: _Optional[bool] = ..., build_status: _Optional[_Union[InspectorBuildStatus, str]] = ..., build_error: _Optional[str] = ..., build_log: _Optional[str] = ..., bundle_revision: _Optional[str] = ...) -> None: ...

class InspectorCatalogObservation(_message.Message):
    __slots__ = ("sequence", "inspectors", "error")
    SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    INSPECTORS_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    sequence: int
    inspectors: _containers.RepeatedCompositeFieldContainer[InspectorDescriptor]
    error: str
    def __init__(self, sequence: _Optional[int] = ..., inspectors: _Optional[_Iterable[_Union[InspectorDescriptor, _Mapping]]] = ..., error: _Optional[str] = ...) -> None: ...

class DiscoveryIssue(_message.Message):
    __slots__ = ("stage", "severity", "message", "error_code", "hint", "recoverable", "language", "interpreter", "file", "function", "functions", "traceback", "block_key")
    STAGE_FIELD_NUMBER: _ClassVar[int]
    SEVERITY_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ERROR_CODE_FIELD_NUMBER: _ClassVar[int]
    HINT_FIELD_NUMBER: _ClassVar[int]
    RECOVERABLE_FIELD_NUMBER: _ClassVar[int]
    LANGUAGE_FIELD_NUMBER: _ClassVar[int]
    INTERPRETER_FIELD_NUMBER: _ClassVar[int]
    FILE_FIELD_NUMBER: _ClassVar[int]
    FUNCTION_FIELD_NUMBER: _ClassVar[int]
    FUNCTIONS_FIELD_NUMBER: _ClassVar[int]
    TRACEBACK_FIELD_NUMBER: _ClassVar[int]
    BLOCK_KEY_FIELD_NUMBER: _ClassVar[int]
    stage: DiscoveryIssueStage
    severity: DiscoveryIssueSeverity
    message: str
    error_code: str
    hint: str
    recoverable: bool
    language: str
    interpreter: str
    file: str
    function: str
    functions: _containers.RepeatedScalarFieldContainer[str]
    traceback: str
    block_key: str
    def __init__(self, stage: _Optional[_Union[DiscoveryIssueStage, str]] = ..., severity: _Optional[_Union[DiscoveryIssueSeverity, str]] = ..., message: _Optional[str] = ..., error_code: _Optional[str] = ..., hint: _Optional[str] = ..., recoverable: _Optional[bool] = ..., language: _Optional[str] = ..., interpreter: _Optional[str] = ..., file: _Optional[str] = ..., function: _Optional[str] = ..., functions: _Optional[_Iterable[str]] = ..., traceback: _Optional[str] = ..., block_key: _Optional[str] = ...) -> None: ...

class DiscoverySnapshot(_message.Message):
    __slots__ = ("block_configs", "inspectors", "issues", "sdk_versions", "block_registry")
    class SdkVersionsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    BLOCK_CONFIGS_FIELD_NUMBER: _ClassVar[int]
    INSPECTORS_FIELD_NUMBER: _ClassVar[int]
    ISSUES_FIELD_NUMBER: _ClassVar[int]
    SDK_VERSIONS_FIELD_NUMBER: _ClassVar[int]
    BLOCK_REGISTRY_FIELD_NUMBER: _ClassVar[int]
    block_configs: _containers.RepeatedCompositeFieldContainer[BlockConfigEntry]
    inspectors: _containers.RepeatedCompositeFieldContainer[InspectorDescriptor]
    issues: _containers.RepeatedCompositeFieldContainer[DiscoveryIssue]
    sdk_versions: _containers.ScalarMap[str, str]
    block_registry: BlockRegistry
    def __init__(self, block_configs: _Optional[_Iterable[_Union[BlockConfigEntry, _Mapping]]] = ..., inspectors: _Optional[_Iterable[_Union[InspectorDescriptor, _Mapping]]] = ..., issues: _Optional[_Iterable[_Union[DiscoveryIssue, _Mapping]]] = ..., sdk_versions: _Optional[_Mapping[str, str]] = ..., block_registry: _Optional[_Union[BlockRegistry, _Mapping]] = ...) -> None: ...
