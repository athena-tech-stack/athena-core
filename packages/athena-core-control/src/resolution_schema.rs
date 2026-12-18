//! Validation for object-valued human review decisions. Only implemented schema keywords
//! are admitted. Referenced schemas and combinator branches share one evaluation budget.

use std::collections::{BTreeSet, HashSet};

use bigdecimal::BigDecimal;
use serde_json::{Number, Value};

const MAX_DEPTH: usize = 32;
const MAX_SCHEMA_NODES: usize = 4096;
const MAX_EVALUATION_STEPS: usize = 16_384;
const TYPES: &[&str] = &[
    "object", "array", "string", "boolean", "null", "number", "integer",
];

fn decimal(number: &Number) -> Result<BigDecimal, String> {
    number
        .as_str()
        .parse::<BigDecimal>()
        .map_err(|_| "number exceeds supported decimal range".to_string())
}

fn equal_json(left: &Value, right: &Value, budget: &mut Budget) -> Result<bool, String> {
    budget.spend(1)?;
    match (left, right) {
        (Value::Number(a), Value::Number(b)) => Ok(decimal(a)? == decimal(b)?),
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (left, right) in a.iter().zip(b) {
                if !equal_json(left, right, budget)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (Value::Object(a), Value::Object(b)) if a.len() == b.len() => {
            for (key, value) in a {
                let Some(other) = b.get(key) else {
                    return Ok(false);
                };
                if !equal_json(value, other, budget)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (Value::String(a), Value::String(b)) => Ok(a == b),
        (Value::Bool(a), Value::Bool(b)) => Ok(a == b),
        (Value::Null, Value::Null) => Ok(true),
        _ => Ok(false),
    }
}

fn string_list(value: &Value) -> Option<BTreeSet<&str>> {
    let array = value.as_array()?;
    let names: BTreeSet<_> = array.iter().map(Value::as_str).collect::<Option<_>>()?;
    (names.len() == array.len()).then_some(names)
}

struct Definition<'a> {
    locations: HashSet<String>,
    references: Vec<&'a str>,
}

impl<'a> Definition<'a> {
    fn visit(&mut self, node: &'a Value, path: &str, depth: usize) -> Result<(), String> {
        if depth > MAX_DEPTH || self.locations.len() >= MAX_SCHEMA_NODES {
            return Err("input_schema exceeds schema definition limits".into());
        }
        let object = node
            .as_object()
            .ok_or_else(|| format!("{path}: expected a schema object"))?;
        self.locations.insert(path.to_owned());
        for (keyword, value) in object {
            let field = format!("{path}/{keyword}");
            let valid = match keyword.as_str() {
                "type" => match value {
                    Value::String(name) => TYPES.contains(&name.as_str()),
                    _ => string_list(value).is_some_and(|names| {
                        !names.is_empty() && names.iter().all(|name| TYPES.contains(name))
                    }),
                },
                "required" => string_list(value).is_some(),
                "enum" => value.as_array().is_some_and(|values| !values.is_empty()),
                "minItems" | "maxItems" | "minLength" | "maxLength" => value.as_u64().is_some(),
                "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" => {
                    value.as_number().is_some_and(|n| decimal(n).is_ok())
                }
                "$defs" | "definitions" | "properties" => {
                    let schemas = value
                        .as_object()
                        .ok_or_else(|| format!("{field}: expected an object"))?;
                    for (name, schema) in schemas {
                        let escaped = name.replace('~', "~0").replace('/', "~1");
                        self.visit(schema, &format!("{field}/{escaped}"), depth + 1)?;
                    }
                    true
                }
                "additionalProperties" if value.is_boolean() => true,
                "items" | "additionalProperties" => {
                    self.visit(value, &field, depth + 1)?;
                    true
                }
                "anyOf" | "oneOf" | "allOf" => {
                    let schemas = value
                        .as_array()
                        .ok_or_else(|| format!("{field}: expected an array"))?;
                    for (index, schema) in schemas.iter().enumerate() {
                        self.visit(schema, &format!("{field}/{index}"), depth + 1)?;
                    }
                    !schemas.is_empty()
                }
                "$ref" => {
                    let reference = value
                        .as_str()
                        .ok_or_else(|| format!("{field}: expected a local schema reference"))?;
                    self.references.push(reference);
                    true
                }
                "$schema" => {
                    path == "#"
                        && value.as_str() == Some("https://json-schema.org/draft/2020-12/schema")
                }
                "$id" => {
                    path == "#" && value.as_str().is_some_and(|id| url::Url::parse(id).is_ok())
                }
                "title" | "description" => value.is_string(),
                "examples" => value.is_array(),
                "const" | "default" => true,
                _ => {
                    return Err(format!(
                        "{path}: unsupported input_schema constraint keyword '{keyword}'"
                    ))
                }
            };
            if !valid {
                return Err(format!("{field}: invalid input_schema keyword value"));
            }
        }
        Ok(())
    }
}

pub fn validate_input_schema_definition(schema: &Value) -> Result<(), String> {
    let mut definition = Definition {
        locations: HashSet::new(),
        references: Vec::new(),
    };
    definition.visit(schema, "#", 0)?;
    if schema
        .get("type")
        .is_some_and(|ty| ty.as_str() != Some("object"))
    {
        return Err("input_schema root type must be object".into());
    }
    for reference in definition.references {
        if !definition.locations.contains(reference) {
            return Err(format!("unresolved local schema reference '{reference}'"));
        }
    }
    Ok(())
}

struct Budget {
    remaining: usize,
}

impl Budget {
    fn spend(&mut self, steps: usize) -> Result<(), String> {
        self.remaining = self.remaining.saturating_sub(steps);
        if self.remaining == 0 {
            return Err("schema validation work limit exceeded".into());
        }
        Ok(())
    }
}

pub fn validate_payload_against_input_schema(
    schema: &Value,
    payload: &Value,
) -> Result<(), String> {
    if !payload.is_object() {
        return Err("resolution input must be a JSON object".into());
    }
    validate_input_schema_definition(schema)?;
    validate_node(
        schema,
        schema,
        payload,
        "$",
        0,
        &mut Budget {
            remaining: MAX_EVALUATION_STEPS,
        },
    )
}

fn validate_node(
    root: &Value,
    schema: &Value,
    value: &Value,
    path: &str,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), String> {
    budget.spend(1)?;
    if depth > MAX_DEPTH {
        budget.remaining = 0;
        return Err(format!("{path}: schema validation depth exceeded"));
    }
    let obj = schema
        .as_object()
        .ok_or_else(|| format!("{path}: expected a schema object"))?;
    if let Some(ref_str) = obj.get("$ref").and_then(Value::as_str) {
        let target = ref_str
            .strip_prefix('#')
            .and_then(|pointer| root.pointer(pointer))
            .ok_or_else(|| format!("unresolved schema reference {ref_str}"))?;
        validate_node(root, target, value, path, depth + 1, budget)?;
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(branches) = obj.get(key).and_then(Value::as_array) {
            let mut matches = 0;
            for branch in branches {
                let checked = validate_node(root, branch, value, path, depth + 1, budget);
                if budget.remaining == 0 {
                    return Err("schema validation work limit exceeded".into());
                }
                if key == "allOf" {
                    checked?;
                } else if checked.is_ok() {
                    matches += 1;
                    if key == "anyOf" || matches > 1 {
                        break;
                    }
                }
            }
            if key != "allOf" && matches != 1 {
                return Err(format!("{path}: value did not satisfy {key}"));
            }
        }
    }
    if let Some(expected) = obj.get("const") {
        if !equal_json(value, expected, budget)? {
            return Err(format!("{path}: value does not match const {expected}"));
        }
    }
    if let Some(allowed) = obj.get("enum").and_then(Value::as_array) {
        let mut matched = false;
        for candidate in allowed {
            if equal_json(candidate, value, budget)? {
                matched = true;
                break;
            }
        }
        if !matched {
            return Err(format!(
                "{path}: value is not one of the allowed enum values"
            ));
        }
    }
    if let Some(ty) = obj.get("type") {
        let matches_type = match ty {
            Value::String(s) => value_matches_json_type(value, s),
            Value::Array(arr) => arr
                .iter()
                .filter_map(Value::as_str)
                .any(|s| value_matches_json_type(value, s)),
            _ => false,
        };
        if !matches_type {
            return Err(format!("{path}: expected JSON type {ty}"));
        }
    }
    match value {
        Value::Object(map) => {
            if let Some(required) = obj.get("required").and_then(Value::as_array) {
                budget.spend(required.len())?;
                for key in required.iter().filter_map(Value::as_str) {
                    if !map.contains_key(key) {
                        return Err(format!("{path}: missing required field '{key}'"));
                    }
                }
            }
            let properties = obj.get("properties").and_then(Value::as_object);
            let additional = obj.get("additionalProperties");
            budget.spend(map.len())?;
            for (key, field_val) in map {
                let child_path = format!("{path}.{key}");
                if let Some(prop_schema) = properties.and_then(|props| props.get(key)) {
                    validate_node(root, prop_schema, field_val, &child_path, depth + 1, budget)?;
                } else if let Some(add_schema) = additional {
                    if add_schema.as_bool() == Some(false) {
                        return Err(format!("{path}: unknown field '{key}' is not allowed"));
                    }
                    if add_schema.is_object() {
                        validate_node(root, add_schema, field_val, &child_path, depth + 1, budget)?;
                    }
                }
            }
        }
        Value::Array(items) => {
            if let Some(min) = obj.get("minItems").and_then(Value::as_u64) {
                if (items.len() as u64) < min {
                    return Err(format!("{path}: array length must be at least {min}"));
                }
            }
            if let Some(max) = obj.get("maxItems").and_then(Value::as_u64) {
                if (items.len() as u64) > max {
                    return Err(format!("{path}: array length must be at most {max}"));
                }
            }
            if let Some(item_schema) = obj.get("items") {
                for (idx, item) in items.iter().enumerate() {
                    validate_node(
                        root,
                        item_schema,
                        item,
                        &format!("{path}[{idx}]"),
                        depth + 1,
                        budget,
                    )?;
                }
            }
        }
        Value::String(text) => {
            let len = text.chars().count();
            if let Some(min) = obj.get("minLength").and_then(Value::as_u64) {
                if (len as u64) < min {
                    return Err(format!("{path}: string length must be at least {min}"));
                }
            }
            if let Some(max) = obj.get("maxLength").and_then(Value::as_u64) {
                if (len as u64) > max {
                    return Err(format!("{path}: string length must be at most {max}"));
                }
            }
        }
        Value::Number(num) => {
            let number = decimal(num)?;
            for (key, operator) in [
                ("minimum", ">="),
                ("maximum", "<="),
                ("exclusiveMinimum", ">"),
                ("exclusiveMaximum", "<"),
            ] {
                if let Some(bound) = obj.get(key).and_then(Value::as_number) {
                    let limit = decimal(bound)?;
                    let valid = match key {
                        "minimum" => number >= limit,
                        "maximum" => number <= limit,
                        "exclusiveMinimum" => number > limit,
                        _ => number < limit,
                    };
                    if !valid {
                        return Err(format!("{path}: value must be {operator} {bound}"));
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn value_matches_json_type(value: &Value, ty: &str) -> bool {
    match ty {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        "number" => value.is_number(),
        "integer" => value
            .as_number()
            .and_then(|n| decimal(n).ok())
            .is_some_and(|n| {
                n.fractional_digit_count() <= 0 || n.normalized().fractional_digit_count() <= 0
            }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_keywords_recursively_before_a_review_is_created() {
        for invalid in [
            json!({"type": "bool"}),
            json!({"type": ["string", "unknown"]}),
            json!({"required": [123]}),
            json!({"minItems": -1}),
            json!({"maxItems": "3"}),
            json!({"exclusiveMinimum": true}),
            json!({"enum": []}),
            json!({"oneOf": []}),
            json!({"$ref": "#/properties/answer/default", "default": {}}),
        ] {
            let schema = json!({"properties": {"answer": invalid}});
            assert!(
                validate_input_schema_definition(&schema).is_err(),
                "{schema}"
            );
        }
    }

    #[test]
    fn compares_numbers_exactly_at_signed_unsigned_and_fractional_boundaries() {
        for (min, max, inside, outside) in [
            (
                "9007199254740991",
                "9007199254740992",
                "9007199254740992",
                "9007199254740993",
            ),
            (
                "-9223372036854775808",
                "0",
                "-9223372036854775808",
                "-9223372036854775809",
            ),
            (
                "0",
                "18446744073709551615",
                "18446744073709551615",
                "18446744073709551616",
            ),
            (
                "1",
                "9007199254740992.25",
                "9007199254740992.25",
                "9007199254740992.3",
            ),
        ] {
            let number = |text: &str| serde_json::from_str::<Value>(text).unwrap();
            let schema = json!({"properties": {"x": {"type": "number", "minimum": number(min), "maximum": number(max)}}});
            assert!(
                validate_payload_against_input_schema(&schema, &json!({"x": number(inside)}))
                    .is_ok()
            );
            assert!(
                validate_payload_against_input_schema(&schema, &json!({"x": number(outside)}))
                    .is_err()
            );
        }
    }

    #[test]
    fn combinators_share_a_work_budget_and_propagate_exhaustion() {
        let schema = json!({"$defs": {"accepted": {"const": {}}}, "oneOf": [
            {"$ref": "#/$defs/accepted"}, {"const": "other"}
        ]});
        validate_input_schema_definition(&schema).unwrap();
        assert!(validate_node(
            &schema,
            &schema,
            &json!({}),
            "$",
            0,
            &mut Budget { remaining: 4 }
        )
        .is_err());
        validate_payload_against_input_schema(&schema, &json!({})).unwrap();
    }
}
