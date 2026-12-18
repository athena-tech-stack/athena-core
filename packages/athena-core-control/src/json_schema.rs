//! Provider-neutral validation for the bounded JSON Schema vocabulary used by
//! Athena-owned tool contracts.

use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Clone, Error, PartialEq, Eq)]
#[error("{message}")]
pub struct JsonSchemaValidationError {
    message: String,
}

impl JsonSchemaValidationError {
    pub fn message(&self) -> &str {
        &self.message
    }
}

pub fn validate_json_schema(
    value: &Value,
    schema: &Value,
) -> Result<(), JsonSchemaValidationError> {
    validate_json_schema_with_root(value, schema, schema)
}

pub(crate) fn validate_json_schema_with_root(
    value: &Value,
    schema: &Value,
    root_schema: &Value,
) -> Result<(), JsonSchemaValidationError> {
    match validation_error(value, schema, "$", root_schema) {
        Some(message) => Err(JsonSchemaValidationError { message }),
        None => Ok(()),
    }
}

fn validation_error(
    value: &Value,
    schema: &Value,
    path: &str,
    root_schema: &Value,
) -> Option<String> {
    let schema = schema.as_object()?;

    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        let Some(resolved) = local_schema_ref(root_schema, reference) else {
            return Some(format!("{path} references an unknown schema"));
        };
        return validation_error(value, resolved, path, root_schema);
    }

    if let Some(branches) = schema.get("allOf").and_then(Value::as_array) {
        for branch in branches {
            if let Some(error) = validation_error(value, branch, path, root_schema) {
                return Some(error);
            }
        }
    }
    if let Some(forbidden) = schema.get("not").filter(|schema| schema.is_object()) {
        if validation_error(value, forbidden, path, root_schema).is_none() {
            return Some(format!("{path} matches a forbidden shape"));
        }
    }
    if let Some(branches) = schema.get("oneOf").and_then(Value::as_array) {
        let match_count = branches
            .iter()
            .filter(|branch| validation_error(value, branch, path, root_schema).is_none())
            .count();
        if match_count != 1 {
            if match_count == 0 {
                // Keep oneOf acceptance unchanged, but report the selected
                // tagged variant's actual error instead of hiding its path.
                let resolved = branches
                    .iter()
                    .map(|branch| {
                        branch
                            .get("$ref")
                            .and_then(Value::as_str)
                            .and_then(|reference| local_schema_ref(root_schema, reference))
                            .unwrap_or(branch)
                    })
                    .collect::<Vec<_>>();
                if !value.is_object()
                    && resolved
                        .iter()
                        .all(|branch| branch.get("type").and_then(Value::as_str) == Some("object"))
                {
                    return Some(format!("{path} must be object"));
                }
                let tagged = resolved
                    .into_iter()
                    .filter(|branch| {
                        let Some(properties) = branch.get("properties").and_then(Value::as_object)
                        else {
                            return false;
                        };
                        let Some(required) = branch.get("required").and_then(Value::as_array)
                        else {
                            return false;
                        };
                        properties.iter().any(|(key, property)| {
                            property
                                .get("const")
                                .is_some_and(|tag| value.get(key) == Some(tag))
                                && required.iter().any(|item| item.as_str() == Some(key))
                        })
                    })
                    .collect::<Vec<_>>();
                if let [branch] = tagged.as_slice() {
                    return validation_error(value, branch, path, root_schema);
                }
            }
            return Some(format!("{path} must match exactly one allowed shape"));
        }
    }
    if let Some(branches) = schema.get("anyOf").and_then(Value::as_array) {
        if !branches
            .iter()
            .any(|branch| validation_error(value, branch, path, root_schema).is_none())
        {
            return Some(format!("{path} must match at least one allowed shape"));
        }
    }

    if let Some(expected) = schema.get("type") {
        let matches = match expected {
            Value::String(expected) => value_matches_type(value, expected),
            Value::Array(expected) => expected
                .iter()
                .filter_map(Value::as_str)
                .any(|expected| value_matches_type(value, expected)),
            _ => true,
        };
        if !matches {
            return Some(match expected {
                Value::String(expected) => format!("{path} must be {expected}"),
                _ => format!("{path} has an invalid type"),
            });
        }
    }
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array) {
        if !allowed.contains(value) {
            return Some(format!(
                "{path} must be one of {}",
                Value::Array(allowed.clone())
            ));
        }
    }
    if let Some(expected) = schema.get("const") {
        if value != expected {
            return Some(format!("{path} must equal {expected}"));
        }
    }

    match value {
        Value::Object(fields) => {
            if let Some(required) = schema.get("required").and_then(Value::as_array) {
                for field in required.iter().filter_map(Value::as_str) {
                    if !fields.contains_key(field) {
                        return Some(format!("{path}.{field} is required"));
                    }
                }
            }
            let properties = schema.get("properties").and_then(Value::as_object);
            for (field, field_value) in fields {
                let field_path = format!("{path}.{field}");
                if let Some(field_schema) = properties.and_then(|properties| properties.get(field))
                {
                    if let Some(error) =
                        validation_error(field_value, field_schema, &field_path, root_schema)
                    {
                        return Some(error);
                    }
                    continue;
                }
                match schema.get("additionalProperties") {
                    Some(Value::Bool(false)) => {
                        return Some(format!("{field_path} is not allowed"));
                    }
                    Some(additional_schema) if additional_schema.is_object() => {
                        if let Some(error) = validation_error(
                            field_value,
                            additional_schema,
                            &field_path,
                            root_schema,
                        ) {
                            return Some(error);
                        }
                    }
                    _ => {}
                }
            }
        }
        Value::Array(items) => {
            if let Some(minimum) = schema.get("minItems").and_then(Value::as_u64) {
                if items.len() < minimum as usize {
                    return Some(format!("{path} must contain at least {minimum} items"));
                }
            }
            if let Some(maximum) = schema.get("maxItems").and_then(Value::as_u64) {
                if items.len() > maximum as usize {
                    return Some(format!("{path} must contain at most {maximum} items"));
                }
            }
            if schema.get("uniqueItems").and_then(Value::as_bool) == Some(true) {
                for (index, item) in items.iter().enumerate() {
                    if items[..index].contains(item) {
                        return Some(format!("{path} must contain unique items"));
                    }
                }
            }
            if let Some(item_schema) = schema.get("items").filter(|schema| schema.is_object()) {
                for (index, item) in items.iter().enumerate() {
                    if let Some(error) = validation_error(
                        item,
                        item_schema,
                        &format!("{path}[{index}]"),
                        root_schema,
                    ) {
                        return Some(error);
                    }
                }
            }
        }
        Value::String(text) => {
            if let Some(minimum) = schema.get("minLength").and_then(Value::as_u64) {
                if text.chars().count() < minimum as usize {
                    return Some(format!("{path} must contain at least {minimum} characters"));
                }
            }
            if let Some(maximum) = schema.get("maxLength").and_then(Value::as_u64) {
                if text.chars().count() > maximum as usize {
                    return Some(format!("{path} must contain at most {maximum} characters"));
                }
            }
            if let Some(pattern) = schema.get("pattern").and_then(Value::as_str) {
                let Ok(pattern) = regex::Regex::new(pattern) else {
                    return Some(format!("{path} uses an invalid schema pattern"));
                };
                if !pattern.is_match(text) {
                    return Some(format!("{path} does not match the required pattern"));
                }
            }
            if schema.get("format").and_then(Value::as_str) == Some("uuid")
                && Uuid::parse_str(text).is_err()
            {
                return Some(format!("{path} must be a valid UUID"));
            }
            if schema.get("format").and_then(Value::as_str) == Some("date-time")
                && chrono::DateTime::parse_from_rfc3339(text).is_err()
            {
                return Some(format!("{path} must be an RFC 3339 timestamp"));
            }
        }
        Value::Number(number) => {
            if let (Some(actual), Some(minimum)) = (
                number.as_f64(),
                schema.get("minimum").and_then(Value::as_f64),
            ) {
                if actual < minimum {
                    return Some(format!("{path} must be at least {minimum}"));
                }
            }
            if let (Some(actual), Some(maximum)) = (
                number.as_f64(),
                schema.get("maximum").and_then(Value::as_f64),
            ) {
                if actual > maximum {
                    return Some(format!("{path} must be at most {maximum}"));
                }
            }
        }
        Value::Bool(_) | Value::Null => {}
    }
    None
}

fn local_schema_ref<'a>(root_schema: &'a Value, reference: &str) -> Option<&'a Value> {
    let path = reference.strip_prefix("#/")?;
    let mut current = root_schema;
    for raw_part in path.split('/') {
        let part = raw_part.replace("~1", "/").replace("~0", "~");
        current = current.get(&part)?;
    }
    current.is_object().then_some(current)
}

fn value_matches_type(value: &Value, expected: &str) -> bool {
    match expected {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn tagged_union_errors_preserve_the_invalid_child_path() {
        let schema = json!({"oneOf": [
            {"type":"object","required":["type","items"],"properties":{"type":{"const":"compound"},"items":{"type":"array","items":{"type":"object"}}}},
            {"type":"object","required":["type"],"properties":{"type":{"const":"leaf"}}}
        ]});
        let error = validate_json_schema(&json!({"type":"compound","items":["raw-id"]}), &schema)
            .unwrap_err();
        assert_eq!(error.to_string(), "$.items[0] must be object");
        assert!(validate_json_schema(&json!({"type":"compound","items":[{}]}), &schema).is_ok());
        let overlap = json!({"oneOf":[{"type":"object"},{"type":"object"}]});
        assert!(validate_json_schema(&json!({}), &overlap).is_err());
    }

    #[test]
    fn validates_nested_refs_and_strict_objects() {
        let schema = json!({
            "type": "object",
            "$defs": {
                "Item": {
                    "type": "object",
                    "required": ["id"],
                    "properties": {"id": {"type": "string", "format": "uuid"}},
                    "additionalProperties": false
                }
            },
            "required": ["items"],
            "properties": {
                "items": {"type": "array", "uniqueItems": true, "items": {"$ref": "#/$defs/Item"}}
            },
            "additionalProperties": false
        });
        let id = Uuid::new_v4().to_string();
        assert!(validate_json_schema(&json!({"items": [{"id": id}]}), &schema).is_ok());
        assert_eq!(
            validate_json_schema(&json!({"items": [{"id": "invalid"}]}), &schema)
                .expect_err("invalid UUID")
                .message(),
            "$.items[0].id must be a valid UUID"
        );
        assert_eq!(
            validate_json_schema(&json!({"items": [], "extra": true}), &schema)
                .expect_err("unknown property")
                .message(),
            "$.extra is not allowed"
        );
    }
}
