//! Mechanical conversion from generated Workflow contracts into the native
//! transport-neutral model.
//!
//! This module owns no Workflow policy. It preserves authored order and exact
//! value encodings, then delegates recursive validation to
//! `athena_core_control::workflow_model`.

use athena_core_control::{
    cross_repo::ExplicitCodeSelector, logical_value as value_domain,
    workflow_model as workflow_domain,
};
use athena_proto::{
    execution::v1 as execution_pb, value::v1 as value_pb, workflow::v1 as workflow_pb,
};

pub(crate) fn runtime_input(
    value: execution_pb::RuntimeInput,
    field: &str,
) -> Result<athena_core_control::runtime_input::RuntimeInput, String> {
    use athena_core_control::runtime_input::RuntimeInput;
    use execution_pb::runtime_input::Source;

    let input = match required(value.source, &format!("{field}.source"))? {
        Source::NewValue(value) => RuntimeInput::NewValue(logical_value(value, field)?),
        Source::ExecutionOutputId(value) => RuntimeInput::ExistingExecutionOutput(
            uuid::Uuid::parse_str(&value).map_err(|_| format!("{field} must be a UUID"))?,
        ),
        Source::List(value) => RuntimeInput::List(
            value
                .items
                .into_iter()
                .enumerate()
                .map(|(index, item)| runtime_input(item, &format!("{field}[{index}]")))
                .collect::<Result<_, _>>()?,
        ),
        Source::Object(value) => RuntimeInput::Object(
            value
                .fields
                .into_iter()
                .map(|item| {
                    let item_field = format!("{field}.{}", item.name);
                    Ok((
                        item.name,
                        runtime_input(required(item.value, &item_field)?, &item_field)?,
                    ))
                })
                .collect::<Result<_, String>>()?,
        ),
    };
    input.validate(field)?;
    Ok(input)
}

fn required<T>(value: Option<T>, field: &str) -> Result<T, String> {
    value.ok_or_else(|| format!("{field} is required"))
}

pub(crate) fn blob_ref(value: value_pb::BlobRef) -> value_domain::BlobRef {
    value_domain::BlobRef {
        blob_id: value.blob_id,
        content_digest: value.content_digest,
        size_bytes: value.size_bytes,
        media_type: value.media_type,
        codec: value.codec,
    }
}

fn artifact_ref(value: value_pb::ArtifactRef) -> value_domain::ArtifactRef {
    value_domain::ArtifactRef {
        artifact_id: value.artifact_id,
        name: value.name,
        external_uri: value.external_uri,
        content: value.content.map(blob_ref),
    }
}

pub(crate) fn encode_logical_value(value: &value_domain::LogicalValue) -> value_pb::Value {
    use value_domain::{EncodedValueBody, LogicalValue};
    use value_pb::value::Kind;
    fn blob(value: &value_domain::BlobRef) -> value_pb::BlobRef {
        value_pb::BlobRef {
            blob_id: value.blob_id.clone(),
            content_digest: value.content_digest.clone(),
            size_bytes: value.size_bytes,
            media_type: value.media_type.clone(),
            codec: value.codec.clone(),
        }
    }
    let kind = match value {
        LogicalValue::Null => Kind::NullValue(value_pb::NullValue {}),
        LogicalValue::Bool(value) => Kind::BoolValue(*value),
        LogicalValue::String(value) => Kind::StringValue(value.clone()),
        LogicalValue::Integer(value) => Kind::IntegerDecimal(value.clone()),
        LogicalValue::Float(value) => Kind::FloatValue(*value),
        LogicalValue::InlineBytes(value) => Kind::InlineBytes(value_pb::InlineBytes {
            data: value.data.clone(),
            media_type: value.media_type.clone(),
        }),
        LogicalValue::BlobRef(value) => Kind::BlobRef(blob(value)),
        LogicalValue::ArtifactRef(value) => Kind::ArtifactRef(value_pb::ArtifactRef {
            artifact_id: value.artifact_id.clone(),
            name: value.name.clone(),
            external_uri: value.external_uri.clone(),
            content: value.content.as_ref().map(blob),
        }),
        LogicalValue::ListRef(value) => Kind::ListRef(value_pb::ListRef {
            execution_output_id: value.execution_output_id.to_string(),
            item_count: value.item_count,
        }),
        LogicalValue::List(items) => Kind::ListValue(value_pb::ListValue {
            items: items.iter().map(encode_logical_value).collect(),
        }),
        LogicalValue::Object(fields) => Kind::ObjectValue(value_pb::ObjectValue {
            fields: fields
                .iter()
                .map(|field| value_pb::ObjectField {
                    name: field.name.clone(),
                    value: Some(encode_logical_value(&field.value)),
                })
                .collect(),
        }),
        LogicalValue::Encoded(value) => Kind::EncodedValue(value_pb::EncodedValue {
            codec: value.codec.clone(),
            media_type: value.media_type.clone(),
            schema_uri: value.schema_uri.clone(),
            body: Some(match &value.body {
                EncodedValueBody::InlineBytes(data) => {
                    value_pb::encoded_value::Body::InlineBytes(data.clone())
                }
                EncodedValueBody::Blob(value) => value_pb::encoded_value::Body::Blob(blob(value)),
            }),
        }),
    };
    value_pb::Value { kind: Some(kind) }
}

pub(crate) fn encoded_value(
    value: value_pb::EncodedValue,
    field: &str,
) -> Result<value_domain::EncodedValue, String> {
    let body = match required(value.body, &format!("{field}.body"))? {
        value_pb::encoded_value::Body::InlineBytes(bytes) => {
            value_domain::EncodedValueBody::InlineBytes(bytes)
        }
        value_pb::encoded_value::Body::Blob(reference) => {
            value_domain::EncodedValueBody::Blob(blob_ref(reference))
        }
    };
    Ok(value_domain::EncodedValue {
        codec: value.codec,
        body,
        media_type: value.media_type,
        schema_uri: value.schema_uri,
    })
}

pub(crate) fn logical_value(
    value: value_pb::Value,
    field: &str,
) -> Result<value_domain::LogicalValue, String> {
    let value = match required(value.kind, &format!("{field}.kind"))? {
        value_pb::value::Kind::NullValue(_) => value_domain::LogicalValue::Null,
        value_pb::value::Kind::BoolValue(value) => value_domain::LogicalValue::Bool(value),
        value_pb::value::Kind::StringValue(value) => value_domain::LogicalValue::String(value),
        value_pb::value::Kind::IntegerDecimal(value) => value_domain::LogicalValue::integer(value)?,
        value_pb::value::Kind::FloatValue(value) => value_domain::LogicalValue::Float(value),
        value_pb::value::Kind::InlineBytes(value) => {
            value_domain::LogicalValue::InlineBytes(value_domain::InlineBytes {
                data: value.data,
                media_type: value.media_type,
            })
        }
        value_pb::value::Kind::BlobRef(value) => {
            value_domain::LogicalValue::BlobRef(blob_ref(value))
        }
        value_pb::value::Kind::ArtifactRef(value) => {
            value_domain::LogicalValue::ArtifactRef(artifact_ref(value))
        }
        value_pb::value::Kind::ListRef(value) => {
            value_domain::LogicalValue::ListRef(value_domain::ListRef {
                execution_output_id: value
                    .execution_output_id
                    .parse()
                    .map_err(|_| format!("{field}.list_ref.execution_output_id must be a UUID"))?,
                item_count: value.item_count,
            })
        }
        value_pb::value::Kind::ListValue(value) => value_domain::LogicalValue::List(
            value
                .items
                .into_iter()
                .enumerate()
                .map(|(index, value)| logical_value(value, &format!("{field}[{index}]")))
                .collect::<Result<_, _>>()?,
        ),
        value_pb::value::Kind::ObjectValue(value) => value_domain::LogicalValue::object(
            value
                .fields
                .into_iter()
                .enumerate()
                .map(|(index, item)| {
                    Ok(value_domain::ObjectField {
                        name: item.name,
                        value: logical_value(
                            required(item.value, &format!("{field}.fields[{index}].value"))?,
                            &format!("{field}.fields[{index}].value"),
                        )?,
                    })
                })
                .collect::<Result<_, String>>()?,
        )?,
        value_pb::value::Kind::EncodedValue(value) => {
            value_domain::LogicalValue::Encoded(encoded_value(value, field)?)
        }
    };
    value.validate(field)?;
    Ok(value)
}

pub(crate) fn workflow_value_type(
    value: i32,
    field: &str,
) -> Result<workflow_domain::WorkflowValueType, String> {
    match workflow_pb::WorkflowValueType::try_from(value).ok() {
        Some(workflow_pb::WorkflowValueType::Any) => Ok(workflow_domain::WorkflowValueType::Any),
        Some(workflow_pb::WorkflowValueType::ControlValue) => {
            Ok(workflow_domain::WorkflowValueType::ControlValue)
        }
        Some(workflow_pb::WorkflowValueType::ArtifactRef) => {
            Ok(workflow_domain::WorkflowValueType::ArtifactRef)
        }
        Some(workflow_pb::WorkflowValueType::BlobRef) => {
            Ok(workflow_domain::WorkflowValueType::BlobRef)
        }
        _ => Err(format!("{field} is unspecified or unknown")),
    }
}

fn expression_operator(
    value: i32,
    field: &str,
) -> Result<workflow_domain::ExpressionOperator, String> {
    match workflow_pb::WorkflowExpressionOperator::try_from(value).ok() {
        Some(workflow_pb::WorkflowExpressionOperator::Equal) => {
            Ok(workflow_domain::ExpressionOperator::Equal)
        }
        Some(workflow_pb::WorkflowExpressionOperator::NotEqual) => {
            Ok(workflow_domain::ExpressionOperator::NotEqual)
        }
        Some(workflow_pb::WorkflowExpressionOperator::LessThan) => {
            Ok(workflow_domain::ExpressionOperator::LessThan)
        }
        Some(workflow_pb::WorkflowExpressionOperator::LessThanOrEqual) => {
            Ok(workflow_domain::ExpressionOperator::LessThanOrEqual)
        }
        Some(workflow_pb::WorkflowExpressionOperator::GreaterThan) => {
            Ok(workflow_domain::ExpressionOperator::GreaterThan)
        }
        Some(workflow_pb::WorkflowExpressionOperator::GreaterThanOrEqual) => {
            Ok(workflow_domain::ExpressionOperator::GreaterThanOrEqual)
        }
        _ => Err(format!("{field} is unspecified or unknown")),
    }
}

fn named_expressions(
    values: Vec<workflow_pb::NamedValueExpression>,
    field: &str,
) -> Result<Vec<workflow_domain::NamedValueExpression>, String> {
    values
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            Ok(workflow_domain::NamedValueExpression {
                name: value.name,
                value: value_expression(
                    required(value.value, &format!("{field}[{index}].value"))?,
                    &format!("{field}[{index}].value"),
                )?,
            })
        })
        .collect()
}

fn value_expression(
    value: workflow_pb::ValueExpression,
    field: &str,
) -> Result<workflow_domain::ValueExpression, String> {
    Ok(
        match required(value.expression, &format!("{field}.expression"))? {
            workflow_pb::value_expression::Expression::Literal(value) => {
                workflow_domain::ValueExpression::Literal(logical_value(value, field)?)
            }
            workflow_pb::value_expression::Expression::Input(value) => {
                workflow_domain::ValueExpression::InputReference(value.name)
            }
            workflow_pb::value_expression::Expression::Output(value) => {
                workflow_domain::ValueExpression::OutputReference {
                    node_id: value.node_id,
                    output_name: value.output_name,
                }
            }
            workflow_pb::value_expression::Expression::ExecutionOutput(value) => {
                workflow_domain::ValueExpression::ExecutionOutputReference(
                    uuid::Uuid::parse_str(&value.execution_output_id)
                        .map_err(|_| format!("{field}.execution_output_id must be a UUID"))?,
                )
            }
            workflow_pb::value_expression::Expression::Operation(value) => {
                workflow_domain::ValueExpression::Operation {
                    operator: expression_operator(value.operator, &format!("{field}.operator"))?,
                    arguments: value
                        .arguments
                        .into_iter()
                        .enumerate()
                        .map(|(index, value)| {
                            value_expression(value, &format!("{field}.arguments[{index}]"))
                        })
                        .collect::<Result<_, _>>()?,
                }
            }
            workflow_pb::value_expression::Expression::List(value) => {
                workflow_domain::ValueExpression::List(
                    value
                        .items
                        .into_iter()
                        .enumerate()
                        .map(|(index, value)| {
                            value_expression(value, &format!("{field}.items[{index}]"))
                        })
                        .collect::<Result<_, _>>()?,
                )
            }
            workflow_pb::value_expression::Expression::Object(value) => {
                workflow_domain::ValueExpression::Object(named_expressions(
                    value.fields,
                    &format!("{field}.fields"),
                )?)
            }
        },
    )
}

pub(crate) fn code_selector(
    value: workflow_pb::CodeSelector,
    field: &str,
) -> Result<ExplicitCodeSelector, String> {
    match required(value.selection, &format!("{field}.selection"))? {
        workflow_pb::code_selector::Selection::BranchName(branch_name) => {
            Ok(ExplicitCodeSelector::Branch {
                repo_url: value.repo_url,
                branch_name,
            })
        }
        workflow_pb::code_selector::Selection::CommitSha(commit_sha) => {
            Ok(ExplicitCodeSelector::Commit {
                repo_url: value.repo_url,
                commit_sha,
            })
        }
    }
}

pub(crate) fn call_source(
    value: workflow_pb::CallSource,
    field: &str,
) -> Result<workflow_domain::CallSource, String> {
    match required(value.source, &format!("{field}.source"))? {
        workflow_pb::call_source::Source::BlockKey(key) => {
            Ok(workflow_domain::CallSource::Block(key))
        }
        workflow_pb::call_source::Source::WorkflowKey(key) => {
            Ok(workflow_domain::CallSource::Workflow(key))
        }
    }
}

pub(crate) fn workflow_ir(
    value: workflow_pb::WorkflowIr,
    field: &str,
) -> Result<workflow_domain::WorkflowIr, String> {
    let nodes = value
        .nodes
        .into_iter()
        .enumerate()
        .map(|(index, node)| {
            let node_field = format!("{field}.nodes[{index}]");
            let kind = match required(node.kind, &format!("{node_field}.kind"))? {
                workflow_pb::workflow_node::Kind::Call(call) => {
                    let source = call_source(
                        required(call.source, &format!("{node_field}.call.source"))?,
                        &format!("{node_field}.call.source"),
                    )?;
                    workflow_domain::WorkflowNodeKind::Call(workflow_domain::CallNode {
                        source,
                        code_selector: call
                            .code_selector
                            .map(|value| {
                                code_selector(value, &format!("{node_field}.call.code_selector"))
                            })
                            .transpose()?,
                        allow_failure: call.allow_failure,
                    })
                }
                workflow_pb::workflow_node::Kind::Branch(branch) => {
                    workflow_domain::WorkflowNodeKind::Branch(workflow_domain::BranchNode {
                        condition: value_expression(
                            required(branch.condition, &format!("{node_field}.branch.condition"))?,
                            &format!("{node_field}.branch.condition"),
                        )?,
                        then_ir: workflow_ir(
                            required(branch.then_ir, &format!("{node_field}.branch.then_ir"))?,
                            &format!("{node_field}.branch.then_ir"),
                        )?,
                        else_ir: branch
                            .else_ir
                            .map(|value| {
                                workflow_ir(value, &format!("{node_field}.branch.else_ir"))
                            })
                            .transpose()?,
                    })
                }
                workflow_pb::workflow_node::Kind::Map(map) => {
                    workflow_domain::WorkflowNodeKind::Map(workflow_domain::MapNode {
                        item_argument: map.item_argument,
                        collection: value_expression(
                            required(map.collection, &format!("{node_field}.map.collection"))?,
                            &format!("{node_field}.map.collection"),
                        )?,
                        body_ir: workflow_ir(
                            required(map.body_ir, &format!("{node_field}.map.body_ir"))?,
                            &format!("{node_field}.map.body_ir"),
                        )?,
                        max_items: map.limits.and_then(|limits| limits.max_items),
                        min_success_ratio: map.min_success_ratio,
                    })
                }
                workflow_pb::workflow_node::Kind::Loop(loop_node) => {
                    workflow_domain::WorkflowNodeKind::Loop(workflow_domain::LoopNode {
                        initial_state: named_expressions(
                            required(
                                loop_node.initial_state,
                                &format!("{node_field}.loop.initial_state"),
                            )?
                            .bindings,
                            &format!("{node_field}.loop.initial_state"),
                        )?,
                        body_ir: workflow_ir(
                            required(loop_node.body_ir, &format!("{node_field}.loop.body_ir"))?,
                            &format!("{node_field}.loop.body_ir"),
                        )?,
                        next_state: named_expressions(
                            required(
                                loop_node.next_state,
                                &format!("{node_field}.loop.next_state"),
                            )?
                            .bindings,
                            &format!("{node_field}.loop.next_state"),
                        )?,
                        continue_condition: value_expression(
                            required(
                                loop_node.continue_condition,
                                &format!("{node_field}.loop.continue_condition"),
                            )?,
                            &format!("{node_field}.loop.continue_condition"),
                        )?,
                        max_iterations: loop_node.limits.and_then(|limits| limits.max_iterations),
                    })
                }
            };
            Ok(workflow_domain::WorkflowNode {
                id: node.id,
                label: node.label,
                kind,
                inputs: named_expressions(node.inputs, &format!("{node_field}.inputs"))?,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(workflow_domain::WorkflowIr {
        nodes,
        outputs: named_expressions(value.outputs, &format!("{field}.outputs"))?,
    })
}

pub(crate) fn workflow_spec(
    value: workflow_pb::WorkflowSpec,
    field: &str,
    validation_mode: workflow_domain::WorkflowValidationMode,
) -> Result<workflow_domain::WorkflowSpec, String> {
    let interface = required(value.interface, &format!("{field}.interface"))?;
    let interface = workflow_domain::WorkflowInterface {
        inputs: interface
            .inputs
            .into_iter()
            .enumerate()
            .map(|(index, input)| {
                let input_field = format!("{field}.interface.inputs[{index}]");
                Ok(workflow_domain::WorkflowInput {
                    name: input.name,
                    value_type: workflow_value_type(
                        input.value_type,
                        &format!("{input_field}.value_type"),
                    )?,
                    required: input.required.unwrap_or(true),
                    default_value: input
                        .default_value
                        .map(|value| logical_value(value, &format!("{input_field}.default_value")))
                        .transpose()?,
                    description: input.description,
                    validation_schema: input
                        .validation_schema
                        .map(|value| {
                            encoded_value(value, &format!("{input_field}.validation_schema"))
                        })
                        .transpose()?,
                })
            })
            .collect::<Result<_, String>>()?,
        outputs: interface.outputs,
    };
    let ir = workflow_ir(
        required(value.ir, &format!("{field}.ir"))?,
        &format!("{field}.ir"),
    )?;
    workflow_domain::WorkflowSpec::try_new(interface, ir, validation_mode)
}
