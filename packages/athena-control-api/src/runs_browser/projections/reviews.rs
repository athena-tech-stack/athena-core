use serde_json::Value;

pub(super) fn held_reviews(held: Option<Value>) -> Option<Value> {
    let mut held = empty_json_as_none(held)?;
    if let Some(nodes) = held.as_object_mut() {
        for entry in nodes.values_mut().filter_map(Value::as_object_mut) {
            if let Some(schema) = entry.remove("input_schema") {
                entry.insert(
                    "input_schema_json".into(),
                    Value::String(schema.to_string()),
                );
            }
        }
    }
    Some(held)
}

pub(super) fn empty_json_as_none(value: Option<Value>) -> Option<Value> {
    match value {
        Some(Value::Null) | None => None,
        Some(Value::Object(map)) if map.is_empty() => None,
        value => value,
    }
}
