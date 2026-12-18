use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Component, Path},
};

pub use athena_core_control::discovery_model::{
    BLOCK_CONFIG_CODEC, BLOCK_CONFIG_MEDIA_TYPE, BLOCK_CONFIG_SCHEMA_URI,
    REGISTRY_REVISION_V2 as DISCOVERY_REGISTRY_REVISION,
};
use athena_core_control::{
    discovery_model::BLOCK_CONFIG_MAX_INLINE_BYTES,
    workflow_model::{
        validate_discovery_key, WORKFLOW_VALIDATION_SCHEMA_CODEC,
        WORKFLOW_VALIDATION_SCHEMA_DIALECT, WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES,
        WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE,
    },
};

use athena_proto::{
    discovery::v1::{
        BlockConfigEntry, BlockEnvironment, BlockRegistry, ConfigRef, DiscoveredBlock,
        DiscoveredWorkflow, DiscoveryIssue, DiscoveryIssueSeverity, DiscoveryIssueStage,
        DockerfileImageSpec, ImageFingerprintMode,
    },
    execution::v1::ExecutionBackend,
    value::v1::{encoded_value, value, EncodedValue, Value},
    workflow::v1::{
        call_source, code_selector, value_expression, workflow_node, ExpressionObject,
        NamedValueExpression, ValueExpression, WorkflowExpressionOperator, WorkflowInterface,
        WorkflowIr, WorkflowSpec, WorkflowValueType,
    },
};

/// Validate the endpoint-owned scanner boundary without becoming a second
/// owner of Workflow semantics. The SDK and server-domain admission own the
/// complete model; this boundary rejects malformed wire structure, invalid
/// enum/oneof presence, unsafe paths, and cross-message correlation errors.
pub(super) fn validate_registry(
    registry: Option<BlockRegistry>,
    language: &str,
) -> Result<BlockRegistry, String> {
    let registry = registry.ok_or_else(|| "ScanResult omitted block_registry".to_owned())?;
    if registry.registry_revision != DISCOVERY_REGISTRY_REVISION {
        return Err(format!(
            "registry revision {} is not supported",
            registry.registry_revision
        ));
    }

    let mut block_keys = BTreeSet::new();
    for block in &registry.blocks {
        validate_block(block, language)?;
        if !block_keys.insert(block.block_key.as_str()) {
            return Err(format!(
                "registry contains duplicate block key '{}'",
                block.block_key
            ));
        }
    }

    let mut workflow_keys = BTreeSet::new();
    for workflow in &registry.workflows {
        validate_workflow(workflow, language)?;
        if !workflow_keys.insert(workflow.workflow_key.as_str()) {
            return Err(format!(
                "registry contains duplicate workflow key '{}'",
                workflow.workflow_key
            ));
        }
    }
    Ok(registry)
}

pub(super) fn validate_discovery_details(
    block_configs: &[BlockConfigEntry],
    issues: &[DiscoveryIssue],
    registry: &BlockRegistry,
    language: &str,
) -> Result<(), String> {
    let expected = registry
        .blocks
        .iter()
        .map(|block| (block.block_key.as_str(), block.config_ref.is_some()))
        .collect::<BTreeMap<_, _>>();
    let mut seen = BTreeSet::new();
    for entry in block_configs {
        require_normalized(&entry.block_key, "block config key")?;
        let Some(has_config_ref) = expected.get(entry.block_key.as_str()).copied() else {
            return Err(format!(
                "block config '{}' does not belong to the scanner registry",
                entry.block_key
            ));
        };
        if !seen.insert(entry.block_key.as_str()) {
            return Err(format!(
                "scanner returned duplicate block config '{}'",
                entry.block_key
            ));
        }
        let config = entry
            .config
            .as_ref()
            .ok_or_else(|| format!("block config '{}' omitted its document", entry.block_key))?;
        validate_config_document(config, &entry.block_key)?;
        if entry.is_composed && !has_config_ref {
            return Err(format!(
                "block config '{}' cannot be composed without a ConfigRef",
                entry.block_key
            ));
        }
    }

    for issue in issues {
        validate_issue(issue, language)?;
    }

    let missing_default_configs = expected
        .iter()
        .filter(|(block_key, has_config_ref)| !**has_config_ref && !seen.contains(**block_key))
        .map(|(block_key, _)| *block_key)
        .collect::<Vec<_>>();
    if !missing_default_configs.is_empty() {
        return Err(format!(
            "scanner omitted default config entries for {}",
            missing_default_configs.join(", ")
        ));
    }

    athena_core_control::discovery_model::validate_unresolved_config_ref_coverage(
        expected
            .iter()
            .filter(|(block_key, has_config_ref)| **has_config_ref && !seen.contains(**block_key))
            .map(|(block_key, _)| *block_key),
        issues
            .iter()
            .filter(|issue| {
                issue.error_code.as_deref()
                    == Some(
                        athena_core_control::discovery_model::CONFIG_RESOLUTION_FAILED_ERROR_CODE,
                    )
            })
            .map(|issue| issue.block_key.as_deref()),
    )?;
    Ok(())
}

fn validate_block(block: &DiscoveredBlock, language: &str) -> Result<(), String> {
    validate_discovery_key(&block.block_key, "registry block key")?;
    require_non_empty(&block.name, "registry block name")?;
    require_language(&block.language, language, "registry block language")?;
    validate_optional_text(block.description.as_deref(), "registry block description")?;

    let mut inputs = BTreeSet::new();
    for input in &block.inputs {
        // `required` is presence-sensitive: absence means required=true while
        // explicit false is an optional source-language parameter. Preserve
        // that distinction for canonical application admission downstream.
        require_normalized(&input.name, "registry block input name")?;
        if !inputs.insert(input.name.as_str()) {
            return Err(format!(
                "registry block '{}' contains duplicate input '{}'",
                block.block_key, input.name
            ));
        }
        require_non_empty(&input.source_type, "registry block input source_type")?;
        require_known_enum::<WorkflowValueType>(
            input.value_type,
            "registry block input value_type",
        )?;
    }
    validate_unique_texts(&block.outputs, "registry block output")?;
    validate_unique_texts(&block.secrets, "registry block secret")?;
    if let Some(config_ref) = block.config_ref.as_ref() {
        validate_config_ref(config_ref)?;
    }
    validate_environment(
        block.environment.as_ref().ok_or_else(|| {
            format!(
                "registry block '{}' omitted its environment",
                block.block_key
            )
        })?,
        &block.block_key,
    )
}

fn validate_workflow(workflow: &DiscoveredWorkflow, language: &str) -> Result<(), String> {
    validate_discovery_key(&workflow.workflow_key, "registry workflow key")?;
    require_non_empty(&workflow.name, "registry workflow name")?;
    require_language(&workflow.language, language, "registry workflow language")?;
    validate_optional_text(
        workflow.description.as_deref(),
        "registry workflow description",
    )?;
    let spec = workflow.spec.as_ref().ok_or_else(|| {
        format!(
            "registry workflow '{}' omitted its WorkflowSpec",
            workflow.workflow_key
        )
    })?;
    validate_workflow_wire_shape(spec, &workflow.workflow_key)
}

fn validate_environment(environment: &BlockEnvironment, block_key: &str) -> Result<(), String> {
    validate_optional_text(environment.image.as_deref(), "block environment image")?;
    if environment.executable.is_empty() {
        return Err(format!(
            "registry block '{block_key}' has an empty executable"
        ));
    }
    for executable in &environment.executable {
        require_normalized(executable, "block environment executable")?;
    }
    let resources = environment
        .resources
        .as_ref()
        .ok_or_else(|| format!("registry block '{block_key}' omitted its resource declaration"))?;
    for (owner, value) in [
        ("block resource cpu", resources.cpu.as_deref()),
        ("block resource memory", resources.memory.as_deref()),
        (
            "block resource shared_memory",
            resources.shared_memory.as_deref(),
        ),
        (
            "block resource ephemeral_storage",
            resources.ephemeral_storage.as_deref(),
        ),
        ("block resource gpu_memory", resources.gpu_memory.as_deref()),
        (
            "block resource accelerator_class",
            resources.accelerator_class.as_deref(),
        ),
    ] {
        validate_optional_text(value, owner)?;
    }

    if environment
        .backends
        .as_ref()
        .is_some_and(|backends| backends.values.is_empty())
    {
        return Err(format!(
            "registry block '{block_key}' has no execution backend"
        ));
    }
    let mut backends = BTreeSet::new();
    for backend in environment
        .backends
        .iter()
        .flat_map(|backends| &backends.values)
    {
        require_known_enum::<ExecutionBackend>(*backend, "block execution backend")?;
        if !backends.insert(*backend) {
            return Err(format!(
                "registry block '{block_key}' contains duplicate execution backends"
            ));
        }
    }

    let mut environment_names = BTreeSet::new();
    for variable in &environment.environment_variables {
        require_normalized(&variable.name, "block environment variable name")?;
        require_no_nul(&variable.value, "block environment variable value")?;
        if !environment_names.insert(variable.name.as_str()) {
            return Err(format!(
                "registry block '{block_key}' contains duplicate environment variable '{}'",
                variable.name
            ));
        }
    }
    if let Some(image_spec) = environment.image_spec.as_ref() {
        validate_image_spec(image_spec)?;
    }
    Ok(())
}

fn validate_image_spec(image_spec: &DockerfileImageSpec) -> Result<(), String> {
    if let Some(dockerfile) = &image_spec.dockerfile {
        validate_relative_path(dockerfile, "image_spec dockerfile")?;
    }
    if let Some(context) = &image_spec.context {
        validate_relative_path(context, "image_spec context")?;
    }
    validate_optional_text(image_spec.target.as_deref(), "image_spec target")?;
    validate_optional_text(image_spec.platform.as_deref(), "image_spec platform")?;
    if let Some(mode) = image_spec.fingerprint_mode {
        require_known_enum::<ImageFingerprintMode>(mode, "image_spec fingerprint_mode")?;
    }
    validate_optional_text(
        image_spec.context_digest.as_deref(),
        "image_spec context_digest",
    )?;
    let mut names = BTreeSet::new();
    for argument in &image_spec.build_arguments {
        require_normalized(&argument.name, "image_spec build argument name")?;
        require_no_nul(&argument.value, "image_spec build argument value")?;
        if !names.insert(argument.name.as_str()) {
            return Err(format!(
                "image_spec contains duplicate build argument '{}'",
                argument.name
            ));
        }
    }
    Ok(())
}

fn validate_config_ref(config: &ConfigRef) -> Result<(), String> {
    validate_relative_path(&config.search_path, "registry ConfigRef search_path")?;
    validate_relative_path(&config.config_name, "registry ConfigRef config_name")?;
    validate_unique_texts(&config.overrides, "registry ConfigRef override")
}

fn validate_issue(issue: &DiscoveryIssue, language: &str) -> Result<(), String> {
    require_known_enum::<DiscoveryIssueStage>(issue.stage, "discovery issue stage")?;
    require_known_enum::<DiscoveryIssueSeverity>(issue.severity, "discovery issue severity")?;
    require_non_empty(&issue.message, "discovery issue message")?;
    for (owner, value) in [
        ("discovery issue error_code", issue.error_code.as_deref()),
        ("discovery issue interpreter", issue.interpreter.as_deref()),
        ("discovery issue function", issue.function.as_deref()),
    ] {
        if let Some(value) = value {
            require_normalized(value, owner)?;
        }
    }
    for (owner, value) in [
        ("discovery issue hint", issue.hint.as_deref()),
        ("discovery issue traceback", issue.traceback.as_deref()),
    ] {
        validate_optional_text(value, owner)?;
    }
    if let Some(issue_language) = issue.language.as_deref() {
        require_language(issue_language, language, "discovery issue language")?;
    }
    if let Some(file) = issue.file.as_deref() {
        validate_relative_path(file, "discovery issue file")?;
    }
    validate_unique_texts(&issue.functions, "discovery issue function")
}

fn validate_workflow_wire_shape(spec: &WorkflowSpec, workflow_key: &str) -> Result<(), String> {
    let interface = spec
        .interface
        .as_ref()
        .ok_or_else(|| format!("registry workflow '{workflow_key}' omitted its interface"))?;
    validate_workflow_interface(interface)?;
    let ir = spec
        .ir
        .as_ref()
        .ok_or_else(|| format!("registry workflow '{workflow_key}' omitted its IR"))?;
    validate_workflow_ir(ir, &format!("workflow '{workflow_key}' IR"))
}

fn validate_workflow_interface(interface: &WorkflowInterface) -> Result<(), String> {
    let mut inputs = BTreeSet::new();
    for input in &interface.inputs {
        require_normalized(&input.name, "workflow interface input name")?;
        if !inputs.insert(input.name.as_str()) {
            return Err(format!(
                "workflow interface contains duplicate input '{}'",
                input.name
            ));
        }
        require_known_enum::<WorkflowValueType>(
            input.value_type,
            "workflow interface input value_type",
        )?;
        validate_optional_text(
            input.description.as_deref(),
            "workflow interface input description",
        )?;
        if let Some(value) = input.default_value.as_ref() {
            validate_value_wire_shape(value, "workflow interface input default")?;
        }
        if let Some(schema) = input.validation_schema.as_ref() {
            validate_workflow_validation_schema(schema, "workflow input validation_schema")?;
        }
    }
    validate_unique_texts(&interface.outputs, "workflow interface output")
}

fn validate_workflow_ir(ir: &WorkflowIr, scope: &str) -> Result<(), String> {
    let mut node_ids = BTreeSet::new();
    for node in &ir.nodes {
        require_normalized(&node.id, "workflow node id")?;
        require_non_empty(&node.label, "workflow node label")?;
        if !node_ids.insert(node.id.as_str()) {
            return Err(format!("{scope} contains duplicate node id '{}'", node.id));
        }
        validate_named_expressions(&node.inputs, &format!("{scope} node '{}' inputs", node.id))?;
        match node.kind.as_ref() {
            Some(workflow_node::Kind::Call(call)) => {
                let source = call
                    .source
                    .as_ref()
                    .and_then(|source| source.source.as_ref())
                    .ok_or_else(|| format!("{scope} node '{}' omitted its call source", node.id))?;
                match source {
                    call_source::Source::BlockKey(key) => {
                        validate_discovery_key(key, "workflow call block_key")?
                    }
                    call_source::Source::WorkflowKey(key) => {
                        validate_discovery_key(key, "workflow call workflow_key")?
                    }
                }
                if let Some(selector) = call.code_selector.as_ref() {
                    require_normalized(&selector.repo_url, "workflow code selector repo_url")?;
                    match selector.selection.as_ref() {
                        Some(code_selector::Selection::BranchName(value)) => {
                            require_normalized(value, "workflow code selector branch_name")?
                        }
                        Some(code_selector::Selection::CommitSha(value)) => {
                            require_normalized(value, "workflow code selector commit_sha")?
                        }
                        None => {
                            return Err("workflow code selector omitted its selection".to_owned())
                        }
                    }
                }
            }
            Some(workflow_node::Kind::Branch(branch)) => {
                validate_required_expression(branch.condition.as_ref(), "branch condition")?;
                validate_required_ir(branch.then_ir.as_ref(), "branch then_ir")?;
                if let Some(else_ir) = branch.else_ir.as_ref() {
                    validate_workflow_ir(else_ir, "branch else_ir")?;
                }
            }
            Some(workflow_node::Kind::Map(map)) => {
                require_normalized(&map.item_argument, "map item_argument")?;
                validate_required_expression(map.collection.as_ref(), "map collection")?;
                validate_required_ir(map.body_ir.as_ref(), "map body_ir")?;
                let limits = map
                    .limits
                    .as_ref()
                    .ok_or_else(|| "map omitted limits".to_owned())?;
                if limits.max_items == Some(0) {
                    return Err("map max_items must be positive".to_owned());
                }
            }
            Some(workflow_node::Kind::Loop(loop_node)) => {
                let initial_state = loop_node
                    .initial_state
                    .as_ref()
                    .ok_or_else(|| "loop omitted initial_state".to_owned())?;
                validate_named_expressions(&initial_state.bindings, "loop initial_state")?;
                validate_required_ir(loop_node.body_ir.as_ref(), "loop body_ir")?;
                let next_state = loop_node
                    .next_state
                    .as_ref()
                    .ok_or_else(|| "loop omitted next_state".to_owned())?;
                validate_named_expressions(&next_state.bindings, "loop next_state")?;
                validate_required_expression(
                    loop_node.continue_condition.as_ref(),
                    "loop continue_condition",
                )?;
                let limits = loop_node
                    .limits
                    .as_ref()
                    .ok_or_else(|| "loop omitted limits".to_owned())?;
                if limits.max_iterations == Some(0) {
                    return Err("loop max_iterations must be positive".to_owned());
                }
            }
            None => return Err(format!("{scope} node '{}' omitted its kind", node.id)),
        }
    }
    validate_named_expressions(&ir.outputs, &format!("{scope} outputs"))
}

fn validate_required_ir(ir: Option<&WorkflowIr>, owner: &str) -> Result<(), String> {
    validate_workflow_ir(ir.ok_or_else(|| format!("{owner} was omitted"))?, owner)
}

fn validate_named_expressions(
    expressions: &[NamedValueExpression],
    owner: &str,
) -> Result<(), String> {
    let mut names = BTreeSet::new();
    for expression in expressions {
        require_normalized(&expression.name, owner)?;
        if !names.insert(expression.name.as_str()) {
            return Err(format!(
                "{owner} contains duplicate name '{}'",
                expression.name
            ));
        }
        validate_required_expression(expression.value.as_ref(), owner)?;
    }
    Ok(())
}

fn validate_required_expression(
    expression: Option<&ValueExpression>,
    owner: &str,
) -> Result<(), String> {
    validate_expression_wire_shape(
        expression.ok_or_else(|| format!("{owner} omitted its expression"))?,
        owner,
    )
}

fn validate_expression_wire_shape(expression: &ValueExpression, owner: &str) -> Result<(), String> {
    match expression.expression.as_ref() {
        Some(value_expression::Expression::Literal(value)) => {
            validate_value_wire_shape(value, owner)
        }
        Some(value_expression::Expression::Input(input)) => {
            require_normalized(&input.name, "workflow input reference")
        }
        Some(value_expression::Expression::Output(output)) => {
            require_normalized(&output.node_id, "workflow output reference node_id")?;
            require_normalized(&output.output_name, "workflow output reference output_name")
        }
        Some(value_expression::Expression::Operation(operation)) => {
            require_known_enum::<WorkflowExpressionOperator>(
                operation.operator,
                "workflow expression operator",
            )?;
            for argument in &operation.arguments {
                validate_expression_wire_shape(argument, owner)?;
            }
            Ok(())
        }
        Some(value_expression::Expression::List(list)) => {
            for item in &list.items {
                validate_expression_wire_shape(item, owner)?;
            }
            Ok(())
        }
        Some(value_expression::Expression::Object(object)) => {
            validate_expression_object(object, owner)
        }
        Some(value_expression::Expression::ExecutionOutput(output)) => require_normalized(
            &output.execution_output_id,
            "workflow execution_output reference",
        ),
        None => Err(format!("{owner} omitted its expression kind")),
    }
}

fn validate_expression_object(object: &ExpressionObject, owner: &str) -> Result<(), String> {
    // Repeated object fields carry authored order. Admission checks uniqueness
    // but never canonicalizes or sorts the sequence.
    validate_named_expressions(&object.fields, owner)
}

fn validate_value_wire_shape(value: &Value, owner: &str) -> Result<(), String> {
    match value.kind.as_ref() {
        Some(value::Kind::ListValue(list)) => {
            for item in &list.items {
                validate_value_wire_shape(item, owner)?;
            }
            Ok(())
        }
        Some(value::Kind::ObjectValue(object)) => {
            let mut names = BTreeSet::new();
            for field in &object.fields {
                require_normalized(&field.name, "Value object field")?;
                if !names.insert(field.name.as_str()) {
                    return Err(format!(
                        "{owner} contains duplicate Value field '{}'",
                        field.name
                    ));
                }
                validate_value_wire_shape(
                    field
                        .value
                        .as_ref()
                        .ok_or_else(|| format!("{owner} omitted a Value object field"))?,
                    owner,
                )?;
            }
            Ok(())
        }
        Some(value::Kind::EncodedValue(encoded)) => validate_encoded_value_shape(encoded, owner),
        Some(_) => Ok(()),
        None => Err(format!("{owner} omitted its Value kind")),
    }
}

fn validate_encoded_value_shape(encoded: &EncodedValue, owner: &str) -> Result<(), String> {
    require_normalized(&encoded.codec, &format!("{owner} codec"))?;
    if encoded.body.is_none() {
        return Err(format!("{owner} omitted its encoded body"));
    }
    Ok(())
}

fn validate_workflow_validation_schema(encoded: &EncodedValue, owner: &str) -> Result<(), String> {
    if encoded.codec != WORKFLOW_VALIDATION_SCHEMA_CODEC
        || encoded.media_type.as_deref() != Some(WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE)
        || encoded.schema_uri.as_deref() != Some(WORKFLOW_VALIDATION_SCHEMA_DIALECT)
    {
        return Err(format!("{owner} has a non-canonical JSON Schema encoding"));
    }
    let Some(encoded_value::Body::InlineBytes(bytes)) = encoded.body.as_ref() else {
        return Err(format!("{owner} must use bounded inline JSON"));
    };
    if bytes.len() > WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES {
        return Err(format!(
            "{owner} exceeds {WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES} bytes"
        ));
    }
    let document: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("{owner} is not valid JSON: {error}"))?;
    if !document.is_object() {
        return Err(format!("{owner} must be a JSON object"));
    }
    Ok(())
}

fn validate_config_document(encoded: &EncodedValue, block_key: &str) -> Result<(), String> {
    if encoded.codec != BLOCK_CONFIG_CODEC
        || encoded.media_type.as_deref() != Some(BLOCK_CONFIG_MEDIA_TYPE)
        || encoded.schema_uri.as_deref() != Some(BLOCK_CONFIG_SCHEMA_URI)
    {
        return Err(format!(
            "block config '{block_key}' has a non-canonical encoding"
        ));
    }
    let Some(encoded_value::Body::InlineBytes(bytes)) = encoded.body.as_ref() else {
        return Err(format!(
            "block config '{block_key}' must use bounded inline bytes"
        ));
    };
    if bytes.len() > BLOCK_CONFIG_MAX_INLINE_BYTES {
        return Err(format!(
            "block config '{block_key}' exceeds the endpoint limit"
        ));
    }
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("block config '{block_key}' is not valid JSON: {error}"))?;
    if !value.is_object() {
        return Err(format!(
            "block config '{block_key}' must resolve to an object"
        ));
    }
    Ok(())
}

fn validate_relative_path(value: &str, owner: &str) -> Result<(), String> {
    require_normalized(value, owner)?;
    let path = Path::new(value);
    if path.is_absolute()
        || path.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(format!("{owner} must be repository-relative"));
    }
    Ok(())
}

fn validate_unique_texts(values: &[String], owner: &str) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for value in values {
        require_normalized(value, owner)?;
        if !seen.insert(value.as_str()) {
            return Err(format!("{owner} contains duplicate '{value}'"));
        }
    }
    Ok(())
}

fn require_language(value: &str, expected: &str, owner: &str) -> Result<(), String> {
    require_normalized(value, owner)?;
    if value != expected {
        return Err(format!("{owner} does not match its configured scanner"));
    }
    Ok(())
}

fn validate_optional_text(value: Option<&str>, owner: &str) -> Result<(), String> {
    if let Some(value) = value {
        require_non_empty(value, owner)?;
    }
    Ok(())
}

fn require_non_empty(value: &str, owner: &str) -> Result<(), String> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(format!("{owner} must be non-empty"));
    }
    Ok(())
}

fn require_normalized(value: &str, owner: &str) -> Result<(), String> {
    if value.is_empty() || value.trim() != value || value.contains('\0') {
        return Err(format!("{owner} must be non-empty and normalized"));
    }
    Ok(())
}

fn require_no_nul(value: &str, owner: &str) -> Result<(), String> {
    if value.contains('\0') {
        return Err(format!("{owner} must not contain NUL"));
    }
    Ok(())
}

fn require_known_enum<E>(value: i32, owner: &str) -> Result<(), String>
where
    E: TryFrom<i32>,
{
    if value == 0 || E::try_from(value).is_err() {
        return Err(format!("{owner} is unspecified or unknown"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::{
        discovery::v1::{AuthoredResourceSpec, BlockInput, DiscoveredWorkflow},
        value::v1::{BlobRef, NullValue},
        workflow::v1::{
            value_expression, ExpressionObject, NamedValueExpression, ValueExpression,
            WorkflowInput, WorkflowInterface, WorkflowIr,
        },
    };

    fn literal_null() -> ValueExpression {
        ValueExpression {
            expression: Some(value_expression::Expression::Literal(Value {
                kind: Some(value::Kind::NullValue(NullValue {})),
            })),
        }
    }

    #[test]
    fn expression_object_field_order_is_preserved_at_admission() {
        let expression = ValueExpression {
            expression: Some(value_expression::Expression::Object(ExpressionObject {
                fields: vec![
                    NamedValueExpression {
                        name: "zeta".to_owned(),
                        value: Some(literal_null()),
                    },
                    NamedValueExpression {
                        name: "alpha".to_owned(),
                        value: Some(literal_null()),
                    },
                ],
            })),
        };
        let registry = BlockRegistry {
            registry_revision: DISCOVERY_REGISTRY_REVISION,
            blocks: Vec::new(),
            workflows: vec![DiscoveredWorkflow {
                workflow_key: "workflows.py:ordered".to_owned(),
                name: "ordered".to_owned(),
                spec: Some(WorkflowSpec {
                    interface: Some(WorkflowInterface {
                        inputs: Vec::new(),
                        outputs: vec!["result".to_owned()],
                    }),
                    ir: Some(WorkflowIr {
                        nodes: Vec::new(),
                        outputs: vec![NamedValueExpression {
                            name: "result".to_owned(),
                            value: Some(expression),
                        }],
                    }),
                }),
                description: None,
                language: "python".to_owned(),
            }],
        };

        let admitted = validate_registry(Some(registry), "python").unwrap();
        let value = admitted.workflows[0]
            .spec
            .as_ref()
            .unwrap()
            .ir
            .as_ref()
            .unwrap()
            .outputs[0]
            .value
            .as_ref()
            .unwrap();
        let value_expression::Expression::Object(object) = value.expression.as_ref().unwrap()
        else {
            panic!("expected object expression")
        };
        assert_eq!(
            object
                .fields
                .iter()
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>(),
            vec!["zeta", "alpha"]
        );
    }

    #[test]
    fn required_block_environment_messages_are_enforced() {
        let block = DiscoveredBlock {
            block_key: "blocks.py:train".to_owned(),
            name: "train".to_owned(),
            inputs: vec![
                BlockInput {
                    name: "required".to_owned(),
                    source_type: "str".to_owned(),
                    value_type: WorkflowValueType::ControlValue.into(),
                    required: None,
                },
                BlockInput {
                    name: "optional".to_owned(),
                    source_type: "str | None".to_owned(),
                    value_type: WorkflowValueType::ControlValue.into(),
                    required: Some(false),
                },
            ],
            outputs: Vec::new(),
            config_ref: None,
            secrets: Vec::new(),
            environment: Some(BlockEnvironment {
                image: None,
                image_spec: None,
                executable: vec!["python".to_owned()],
                resources: Some(AuthoredResourceSpec::default()),
                backends: Some(athena_proto::discovery::v1::ExecutionBackends {
                    values: vec![ExecutionBackend::Process as i32],
                }),
                environment_variables: Vec::new(),
            }),
            description: None,
            language: "python".to_owned(),
        };

        let admitted = validate_registry(
            Some(BlockRegistry {
                registry_revision: DISCOVERY_REGISTRY_REVISION,
                blocks: vec![block],
                workflows: Vec::new(),
            }),
            "python",
        )
        .unwrap();
        assert_eq!(admitted.blocks[0].inputs[0].required, None);
        assert_eq!(admitted.blocks[0].inputs[1].required, Some(false));
    }

    #[test]
    fn workflow_validation_schema_is_canonical_before_scanner_publication() {
        let canonical = |body| EncodedValue {
            codec: WORKFLOW_VALIDATION_SCHEMA_CODEC.to_string(),
            body,
            media_type: Some(WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE.to_string()),
            schema_uri: Some(WORKFLOW_VALIDATION_SCHEMA_DIALECT.to_string()),
        };
        let interface = |schema| WorkflowInterface {
            inputs: vec![WorkflowInput {
                name: "candidate".to_string(),
                value_type: WorkflowValueType::Any.into(),
                required: None,
                default_value: None,
                description: None,
                validation_schema: Some(schema),
            }],
            outputs: Vec::new(),
        };

        validate_workflow_interface(&interface(canonical(Some(
            encoded_value::Body::InlineBytes(br#"{"type":"object"}"#.to_vec()),
        ))))
        .expect("canonical validation schema");
        assert!(validate_workflow_interface(&interface(canonical(Some(
            encoded_value::Body::InlineBytes(b"not-json".to_vec()),
        ))))
        .is_err());
        assert!(validate_workflow_interface(&interface(canonical(None))).is_err());
        assert!(validate_workflow_interface(&interface(canonical(Some(
            encoded_value::Body::Blob(BlobRef {
                blob_id: "blob-1".to_string(),
                content_digest: "a".repeat(64),
                size_bytes: 2,
                media_type: Some(WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE.to_string()),
                codec: Some(WORKFLOW_VALIDATION_SCHEMA_CODEC.to_string()),
            }),
        ))))
        .is_err());
        let mut wrong = canonical(Some(encoded_value::Body::InlineBytes(b"{}".to_vec())));
        wrong.codec = "json".to_string();
        assert!(validate_workflow_interface(&interface(wrong)).is_err());
    }

    #[test]
    fn discovery_keys_use_the_same_normalized_posix_identifier_grammar_as_core() {
        validate_discovery_key("nested/blocks.py:train_1", "key").unwrap();
        for invalid in [
            "/blocks.py:train",
            " blocks.py:train",
            "blocks\\train.py:train",
            "blocks/./train.py:train",
            "blocks/../train.py:train",
            "blocks//train.py:train",
            "blocks.py:1train",
            "blocks.py:train-name",
        ] {
            assert!(
                validate_discovery_key(invalid, "key").is_err(),
                "accepted {invalid:?}"
            );
        }
    }
}
