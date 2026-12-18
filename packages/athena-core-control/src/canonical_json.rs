//! Dependency-feature-independent canonical JSON projection.
//!
//! `serde_json::Map` uses sorted keys by default but preserves insertion order
//! when any linked dependency enables `serde_json/preserve_order`. Durable
//! hashes and name-addressed projections must therefore sort explicitly.

use std::collections::BTreeMap;

use serde_json::Value;

/// Recursively sort every object key while preserving array order and scalar
/// spelling/value semantics.
pub fn canonical_json_value(value: &Value) -> Value {
    match value {
        Value::Array(values) => Value::Array(values.iter().map(canonical_json_value).collect()),
        Value::Object(values) => {
            let sorted = values
                .iter()
                .map(|(key, value)| (key.clone(), canonical_json_value(value)))
                .collect::<BTreeMap<_, _>>();
            Value::Object(sorted.into_iter().collect())
        }
        scalar => scalar.clone(),
    }
}

pub fn canonical_json_bytes(value: &Value) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&canonical_json_value(value))
}

pub fn canonical_json_string(value: &Value) -> Result<String, serde_json::Error> {
    serde_json::to_string(&canonical_json_value(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recursively_sorts_objects_without_reordering_arrays() {
        let value = serde_json::json!({
            "z": {"b": 2, "a": 1},
            "a": [{"d": 4, "c": 3}, 2, 1],
        });
        assert_eq!(
            canonical_json_string(&value).expect("canonical JSON"),
            r#"{"a":[{"c":3,"d":4},2,1],"z":{"a":1,"b":2}}"#
        );
    }
}
