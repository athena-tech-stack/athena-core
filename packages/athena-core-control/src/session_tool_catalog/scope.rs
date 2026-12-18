//! Catalog-owned external context admission. Both advertised MCP schemas and
//! trusted input validation use this projection; it never selects by tool name.

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::{SessionToolDescriptor, ToolSurface};

/// Context supplied by an external caller. Managed calls always inherit their
/// current Session. Native resource tools own their selectors and use `None`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalToolScope {
    None {},
    Session {},
    LabOrSession {
        /// Additional operation-input constraints for a sessionless Lab call.
        /// An empty schema permits every otherwise-valid operation input.
        lab_input_schema: Value,
    },
}

pub(super) fn input_schema_for_surface(
    descriptor: &SessionToolDescriptor,
    surface: ToolSurface,
) -> Value {
    let mut schema = descriptor.input_schema.clone();
    if surface != ToolSurface::Mcp
        || matches!(descriptor.external_scope, ExternalToolScope::None {})
    {
        return schema;
    }

    let mut selectors = Map::new();
    selectors.insert("session_id".to_owned(), json!({
        "type": "string", "format": "uuid", "description": "Session whose caller-owned attachment selection and lab scope to use."
    }));
    let context = match &descriptor.external_scope {
        ExternalToolScope::Session {} => json!({"required": ["session_id"]}),
        ExternalToolScope::LabOrSession { lab_input_schema } => {
            selectors.insert("lab_id".to_owned(), json!({
                "type": "string", "format": "uuid", "description": "Lab to use when no Session context is needed. Provide exactly one of lab_id or session_id."
            }));
            json!({"oneOf": [
                {
                    "required": ["session_id"],
                    "not": {"required": ["lab_id"]}
                },
                {
                    "required": ["lab_id"],
                    "not": {"required": ["session_id"]},
                    "allOf": [lab_input_schema]
                }
            ]})
        }
        ExternalToolScope::None {} => unreachable!(),
    };
    schema
        .as_object_mut()
        .expect("tool schema")
        .entry("allOf")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .expect("allOf")
        .push(context);
    extend_closed_objects(&mut schema, &selectors);
    schema
}

fn extend_closed_objects(schema: &mut Value, selectors: &Map<String, Value>) {
    if schema.get("additionalProperties") == Some(&Value::Bool(false)) {
        schema
            .as_object_mut()
            .expect("object schema")
            .entry("properties")
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .expect("schema properties")
            .extend(selectors.clone());
    }
    // Logical branches validate the same object; nested property schemas
    // continue to describe the unchanged operation values.
    for keyword in ["allOf", "oneOf", "anyOf"] {
        if let Some(branches) = schema.get_mut(keyword).and_then(Value::as_array_mut) {
            for branch in branches {
                extend_closed_objects(branch, selectors);
            }
        }
    }
    if let Some(negated) = schema.get_mut("not") {
        extend_closed_objects(negated, selectors);
    }
}
