//! The name-addressed JSON encoding of expressions in durable executable plans and expansions.
use super::{ExpressionBindings, NamedValueExpression, ValueExpression};
use crate::workflow_model::ExpressionOperator;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

pub fn to_value(expr: &ValueExpression) -> Value {
    match expr {
        ValueExpression::Literal(value) => json!({"type":"literal", "value":value}),
        ValueExpression::InputReference(name) => json!({"type":"input_ref", "name":name}),
        ValueExpression::OutputReference {
            node_id,
            output_name,
        } => json!({"type":"output_ref", "node_id":node_id, "output_name":output_name}),
        ValueExpression::ExecutionOutputReference(id) => {
            json!({"type":"execution_output_ref", "execution_output_id":id})
        }
        ValueExpression::Operation {
            operator,
            arguments,
        } => {
            json!({"type":"expr", "op":operator.short_name(), "args":arguments.iter().map(to_value).collect::<Vec<_>>()})
        }
        ValueExpression::List(items) => {
            json!({"type":"list", "items":items.iter().map(to_value).collect::<Vec<_>>()})
        }
        ValueExpression::Object(fields) => {
            let items: std::collections::BTreeMap<_, _> = fields
                .iter()
                .map(|field| (&field.name, to_value(&field.value)))
                .collect();
            json!({"type":"object", "items":items})
        }
    }
}

pub(super) fn serialize<S: serde::Serializer>(
    expr: &ValueExpression,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    to_value(expr).serialize(serializer)
}

pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<ValueExpression, D::Error> {
    from_value(&Value::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}
pub(super) fn from_value(value: &Value) -> Result<ValueExpression, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "executor expression projection must be an object".to_string())?;
    let kind = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| "executor expression projection is missing type".to_string())?;
    match kind {
        "literal" => Ok(ValueExpression::Literal(
            serde_json::from_value(
                object
                    .get("value")
                    .cloned()
                    .ok_or_else(|| "literal projection is missing value".to_string())?,
            )
            .map_err(|error| format!("invalid typed literal: {error}"))?,
        )),
        "input_ref" => Ok(ValueExpression::InputReference(required_projection_text(
            object, "name",
        )?)),
        "output_ref" => Ok(ValueExpression::OutputReference {
            node_id: required_projection_text(object, "node_id")?,
            output_name: required_projection_text(object, "output_name")?,
        }),
        "execution_output_ref" => Ok(ValueExpression::ExecutionOutputReference(
            uuid::Uuid::parse_str(&required_projection_text(object, "execution_output_id")?)
                .map_err(|_| "execution_output_id projection must be a UUID".to_string())?,
        )),
        "expr" => {
            let operator = match object.get("op").and_then(Value::as_str) {
                Some("eq") => ExpressionOperator::Equal,
                Some("ne") => ExpressionOperator::NotEqual,
                Some("lt") => ExpressionOperator::LessThan,
                Some("le") => ExpressionOperator::LessThanOrEqual,
                Some("gt") => ExpressionOperator::GreaterThan,
                Some("ge") => ExpressionOperator::GreaterThanOrEqual,
                _ => return Err("executor operation projection has an unknown operator".into()),
            };
            let arguments = object
                .get("args")
                .and_then(Value::as_array)
                .ok_or_else(|| "executor operation projection is missing args".to_string())?
                .iter()
                .map(from_value)
                .collect::<Result<_, _>>()?;
            Ok(ValueExpression::Operation {
                operator,
                arguments,
            })
        }
        "list" => Ok(ValueExpression::List(
            object
                .get("items")
                .and_then(Value::as_array)
                .ok_or_else(|| "executor list projection is missing items".to_string())?
                .iter()
                .map(from_value)
                .collect::<Result<_, _>>()?,
        )),
        "object" => Ok(ValueExpression::Object(restore_named_expressions(
            object
                .get("items")
                .ok_or_else(|| "executor object projection is missing items".to_string())?,
        )?)),
        other => Err(format!(
            "executor expression projection has unknown type '{other}'"
        )),
    }
}

fn restore_named_expressions(value: &Value) -> Result<Vec<NamedValueExpression>, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "executor named-expression projection must be an object".to_string())?;
    let mut fields = object.iter().collect::<Vec<_>>();
    fields.sort_by_key(|(name, _)| *name);
    fields
        .into_iter()
        .map(|(name, value)| {
            Ok(NamedValueExpression {
                name: name.clone(),
                value: from_value(value)?,
            })
        })
        .collect()
}

fn required_projection_text(object: &Map<String, Value>, field: &str) -> Result<String, String> {
    object
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("executor expression projection is missing {field}"))
}

pub mod bindings {
    use super::*;

    pub fn to_value(bindings: &ExpressionBindings) -> Value {
        Value::Object(
            bindings
                .iter()
                .map(|(name, expr)| (name.clone(), super::to_value(expr)))
                .collect(),
        )
    }

    pub fn from_value(value: Value) -> Result<ExpressionBindings, String> {
        let Value::Object(fields) = value else {
            return Err("expected a stored expression map".into());
        };
        fields
            .into_iter()
            .map(|(name, expr)| Ok((name, super::from_value(&expr)?)))
            .collect()
    }

    pub fn serialize<S: serde::Serializer>(
        bindings: &ExpressionBindings,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        to_value(bindings).serialize(serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ExpressionBindings, D::Error> {
        from_value(Value::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::{bindings::to_value, NamedValueExpression, ValueExpression};
    use crate::logical_value::LogicalValue;
    use serde_json::json;

    #[test]
    fn retained_expression_tree_preserves_tags_references_and_literal_data() {
        let stored = json!({
            "type": "object", "items": {
                "condition": {"type": "expr", "op": "ge", "args": [
                    {"type": "input_ref", "name": "threshold"},
                    {"type": "output_ref", "node_id": "source", "output_name": "result"}
                ]},
                "values": {"type": "list", "items": [
                    {"type": "execution_output_ref",
                     "execution_output_id": "29000000-0000-0000-0000-000000000001"},
                    {"type": "literal", "value": {"kind": "object", "value": [
                        {"name": "type", "value": {"kind": "string", "value": "output_ref"}}
                    ]}}
                ]}
            }
        });
        let decoded = super::from_value(&stored).unwrap();
        assert_eq!(super::to_value(&decoded), stored);
        let mut output_nodes = Vec::new();
        decoded.visit(&mut |expr| {
            if let ValueExpression::OutputReference { node_id, .. } = expr {
                output_nodes.push(node_id.clone());
            }
        });
        assert_eq!(output_nodes, ["source"]);
    }

    #[test]
    fn executor_named_expression_projection_has_canonical_name_order() {
        let projected = to_value(&crate::workflow_model::executable::expression_bindings(&[
            NamedValueExpression {
                name: "z".into(),
                value: ValueExpression::Literal(LogicalValue::Integer("2".into())),
            },
            NamedValueExpression {
                name: "a".into(),
                value: ValueExpression::Literal(LogicalValue::Integer("1".into())),
            },
        ]));
        assert_eq!(
            projected
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["a", "z"]
        );
    }
}
