//! Boundary between immutable native attachment snapshots and shared messages.

use athena_proto::{execution::v1 as execution, json, run::v1 as run, session::v1 as pb};
use serde_json::{Map, Value};
use uuid::Uuid;

fn native_parts(raw: &Value) -> Result<(&str, Map<String, Value>), String> {
    let mut fields = raw
        .as_object()
        .cloned()
        .ok_or("attachment must be an object")?;
    fields.remove("type");
    let kind = raw
        .get("type")
        .and_then(Value::as_str)
        .ok_or("attachment type is required")?;
    Ok((kind, fields))
}

fn uuid(value: &str, field: &str) -> Result<(), String> {
    Uuid::parse_str(value)
        .map(|_| ())
        .map_err(|_| format!("{field} must be a UUID"))
}

fn nonempty(value: &str, field: &str) -> Result<(), String> {
    if value.is_empty() {
        Err(format!("{field} must be non-empty"))
    } else {
        Ok(())
    }
}

pub fn validate_input(value: &pb::MessageAttachmentInput) -> Result<(), String> {
    use pb::message_attachment_input::Attachment;
    match value
        .attachment
        .as_ref()
        .ok_or("message attachment variant is required")?
    {
        Attachment::PastedContent(value) => nonempty(&value.content, "content"),
        Attachment::Node(value) => {
            uuid(&value.attachment_id, "attachmentId")?;
            nonempty(&value.workflow_key, "workflowKey")?;
            nonempty(&value.node_id, "nodeId")
        }
        Attachment::Run(value) => uuid(&value.run_id, "runId"),
        Attachment::RunNode(value) => {
            uuid(&value.run_id, "runId")?;
            nonempty(&value.node_id, "nodeId")
        }
        Attachment::Artifact(value) => uuid(&value.artifact_id, "artifactId"),
        Attachment::Workflow(value) => {
            uuid(&value.attachment_id, "attachmentId")?;
            nonempty(&value.workflow_key, "workflowKey")
        }
    }
}

/// Existing durable message identities use native tagged attachment selections.
pub fn input_from_native(raw: &Value) -> Result<pb::MessageAttachmentInput, String> {
    use pb::message_attachment_input::Attachment;
    let (kind, fields) = native_parts(raw)?;
    let fields = Value::Object(fields);
    let attachment = match kind {
        "pasted_content" => {
            Attachment::PastedContent(json::from_value(fields).map_err(|e| e.to_string())?)
        }
        "node" => Attachment::Node(json::from_value(fields).map_err(|e| e.to_string())?),
        "run" => Attachment::Run(json::from_value(fields).map_err(|e| e.to_string())?),
        "run_node" => Attachment::RunNode(json::from_value(fields).map_err(|e| e.to_string())?),
        "artifact" => Attachment::Artifact(json::from_value(fields).map_err(|e| e.to_string())?),
        "workflow" => Attachment::Workflow(json::from_value(fields).map_err(|e| e.to_string())?),
        _ => return Err(format!("unknown attachment type {kind}")),
    };
    let value = pb::MessageAttachmentInput {
        attachment: Some(attachment),
    };
    validate_input(&value)?;
    Ok(value)
}

pub fn input_to_native(value: &pb::MessageAttachmentInput) -> Result<Value, String> {
    use pb::message_attachment_input::Attachment;
    validate_input(value)?;
    let (kind, fields) = match value.attachment.as_ref().expect("validated attachment") {
        Attachment::PastedContent(value) => ("pasted_content", json::to_value(value)),
        Attachment::Node(value) => ("node", json::to_value(value)),
        Attachment::Run(value) => ("run", json::to_value(value)),
        Attachment::RunNode(value) => ("run_node", json::to_value(value)),
        Attachment::Artifact(value) => ("artifact", json::to_value(value)),
        Attachment::Workflow(value) => ("workflow", json::to_value(value)),
    };
    let mut fields = fields.map_err(|error| error.to_string())?;
    fields["type"] = Value::String(kind.into());
    Ok(fields)
}

/// Frozen display metadata stays in the native journal. Reads project it into
/// the same typed attachment used by AgentItem, queue previews, and providers.
pub fn snapshot_from_native(raw: &Value) -> Result<pb::MessageAttachment, String> {
    use pb::message_attachment::Attachment;
    let (kind, mut fields) = native_parts(raw)?;
    if let Some(Value::String(status)) = fields.get_mut("status") {
        let prefix = if kind == "run" {
            "RUN_STATUS"
        } else {
            "ATTEMPT_STATUS"
        };
        *status = format!("{prefix}_{}", status.to_ascii_uppercase());
    }
    let fields = Value::Object(fields);
    let attachment = match kind {
        "pasted_content" => {
            Attachment::PastedContent(json::from_value(fields).map_err(|e| e.to_string())?)
        }
        "node" => Attachment::Node(json::from_value(fields).map_err(|e| e.to_string())?),
        "run" => Attachment::Run(json::from_value(fields).map_err(|e| e.to_string())?),
        "run_node" => Attachment::RunNode(json::from_value(fields).map_err(|e| e.to_string())?),
        "artifact" => Attachment::Artifact(json::from_value(fields).map_err(|e| e.to_string())?),
        "workflow" => Attachment::Workflow(json::from_value(fields).map_err(|e| e.to_string())?),
        _ => return Err(format!("unknown attachment type {kind}")),
    };
    match &attachment {
        Attachment::PastedContent(value) => {
            nonempty(&value.content, "content")?;
            nonempty(&value.preview, "preview")?;
            if value.line_count == 0 || value.char_count == 0 {
                return Err("pasted content counts must be positive".into());
            }
        }
        Attachment::Node(value) => {
            uuid(&value.attachment_id, "attachmentId")?;
            nonempty(&value.workflow_key, "workflowKey")?;
            nonempty(&value.node_id, "nodeId")?;
            nonempty(&value.label, "label")?;
        }
        Attachment::RunNode(value) => {
            uuid(&value.run_id, "runId")?;
            nonempty(&value.node_id, "nodeId")?;
        }
        Attachment::Run(value) => {
            uuid(&value.run_id, "runId")?;
            if value.run_number < 1 {
                return Err("Run attachment number must be positive".into());
            }
            if !matches!(run::RunStatus::try_from(value.status), Ok(status) if status != run::RunStatus::Unspecified)
            {
                return Err("Run attachment status is required".into());
            }
        }
        Attachment::Artifact(value) => {
            uuid(&value.artifact_id, "artifactId")?;
            nonempty(&value.artifact_name, "artifactName")?;
            if let Some(run_id) = &value.run_id {
                uuid(run_id, "runId")?;
            }
        }
        Attachment::Workflow(value) => {
            uuid(&value.attachment_id, "attachmentId")?;
            nonempty(&value.workflow_key, "workflowKey")?;
            nonempty(&value.workflow_name, "workflowName")?;
        }
    }
    let status = match &attachment {
        Attachment::Node(value) => value.status,
        Attachment::RunNode(value) => value.status,
        _ => None,
    };
    if status.is_some_and(|value| !matches!(execution::AttemptStatus::try_from(value), Ok(status) if status != execution::AttemptStatus::Unspecified)) {
        return Err("node attachment status must select a known state".into());
    }
    Ok(pb::MessageAttachment {
        attachment: Some(attachment),
    })
}

pub fn snapshots_from_native(raw: &Value) -> Result<Vec<pb::MessageAttachment>, String> {
    raw.as_array()
        .ok_or("attachments must be an array")?
        .iter()
        .map(snapshot_from_native)
        .collect()
}
