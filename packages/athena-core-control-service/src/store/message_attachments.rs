//! Message admission owns authorization and the immutable attachment projection.
//! Callers provide identities or authored content; display metadata is never input.

use std::collections::HashMap;

use athena_core_control::{
    discovery_model::NativeDiscoverySnapshot,
    workflow_model::{CallSource, WorkflowNodeKind},
    Failure,
};
use athena_proto::session::v1::MessageAttachmentInput;

mod wire;
use serde_json::{json, Value};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;
pub use wire::{
    input_from_native, input_to_native, snapshot_from_native, snapshots_from_native, validate_input,
};

use super::{
    run_inspection::{read_run_overview_tx, read_run_plan},
    session_api_authority::AuthorizedAgent,
    session_attachments::list_session_attachment_discovery_projections_tx,
    StoreError,
};

// Leave room for provider framing inside the compaction policy's 32k-byte tail.
pub const MAX_INLINE_AGENT_MESSAGE_BYTES: usize = 20_000;
pub const AGENT_MESSAGE_TOO_LARGE: &str =
    "This message is too large to preserve safely in model context. Shorten it or attach the content as a file.";

pub fn parse_attachment_inputs(raw: Vec<Value>) -> Result<Vec<MessageAttachmentInput>, String> {
    raw.iter().map(input_from_native).collect()
}

pub(super) fn validate_message_size(
    content: &str,
    attachments: &[Value],
) -> Result<(), StoreError> {
    let mut payload = json!({"content": content});
    if !attachments.is_empty() {
        payload["attachments"] = json!(attachments);
    }
    let size = serde_json::to_vec(&payload)
        .map_err(|error| StoreError::Internal(format!("message encoding failed: {error}")))?
        .len();
    if size > MAX_INLINE_AGENT_MESSAGE_BYTES {
        return Err(StoreError::Validation(AGENT_MESSAGE_TOO_LARGE.into()));
    }
    Ok(())
}

fn uuid(value: &str) -> Result<Uuid, StoreError> {
    Uuid::parse_str(value)
        .map_err(|_| StoreError::Validation("attachment resource ID must be a UUID".into()))
}

fn canonical_projection(value: Value) -> Result<Value, StoreError> {
    snapshot_from_native(&value).map_err(StoreError::Internal)?;
    Ok(value)
}

fn pasted_content(content: &str) -> Value {
    let char_count = content.chars().count();
    let mut preview = content
        .chars()
        .take(100)
        .collect::<String>()
        .replace('\n', " ");
    if char_count > 100 {
        preview.push_str("...");
    }
    json!({
        "type": "pasted_content", "content": content, "preview": preview,
        "lineCount": content.split('\n').count(), "charCount": char_count,
    })
}

/// Called only after Agent authorization and exact-key replay lookup, in the
/// transaction that persists the message. A replay never resolves resources again.
pub(super) async fn project_message_attachments_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorized: &AuthorizedAgent,
    inputs: &[MessageAttachmentInput],
) -> Result<Vec<Value>, StoreError> {
    use athena_proto::session::v1::message_attachment_input::Attachment::*;

    let mut attachment_ids = Vec::new();
    for input in inputs {
        validate_input(input).map_err(StoreError::Validation)?;
        match input.attachment.as_ref().expect("validated attachment") {
            Workflow(input) => attachment_ids.push(uuid(&input.attachment_id)?),
            Node(input) => attachment_ids.push(uuid(&input.attachment_id)?),
            _ => {}
        }
    }
    let projections = list_session_attachment_discovery_projections_tx(
        tx,
        authorized.authority.lab_id,
        authorized.session_id,
        authorized.authority.principal_user_id,
        &attachment_ids,
    )
    .await?;
    let mut snapshots = HashMap::new();
    for projection in projections {
        let payload = projection.effective_discovery_payload().ok_or_else(|| {
            StoreError::Conflict("workflow attachment discovery is unavailable".into())
        })?;
        let snapshot =
            NativeDiscoverySnapshot::from_storage_json(payload).map_err(StoreError::Internal)?;
        snapshots.insert(projection.attachment_id, snapshot);
    }

    let mut attachments = Vec::with_capacity(inputs.len());
    for input in inputs {
        let projection = match input.attachment.as_ref().expect("validated attachment") {
            PastedContent(input) => pasted_content(&input.content),
            Run(input) => {
                let run_id = uuid(&input.run_id)?;
                let run = read_run_overview_tx(tx, run_id).await?;
                if run.lab_id != authorized.authority.lab_id {
                    return Err(StoreError::NotFound {
                        entity: "Run",
                        id: run_id,
                    });
                }
                let failure = run
                    .failure
                    .map(serde_json::from_value::<Failure>)
                    .transpose()
                    .map_err(|error| {
                        StoreError::Internal(format!("invalid Run failure: {error}"))
                    })?;
                let mut snapshot = json!({
                    "type": "run", "runId": run.id, "runName": run.name,
                    "runNumber": run.run_number, "status": run.status,
                    "nodeCount": run.node_count,
                });
                if let Some(failure) = failure {
                    snapshot["errorMessage"] = failure.message.into();
                }
                snapshot
            }
            RunNode(input) => {
                let run_id = uuid(&input.run_id)?;
                let run = read_run_overview_tx(tx, run_id).await?;
                if run.lab_id != authorized.authority.lab_id {
                    return Err(StoreError::NotFound {
                        entity: "Run",
                        id: run_id,
                    });
                }
                let plan = read_run_plan(&mut **tx, run_id)
                    .await?
                    .compiled_plan
                    .ok_or_else(|| StoreError::Conflict("Run graph is not available yet".into()))?;
                let node = plan.execution.get(&input.node_id).ok_or_else(|| {
                    StoreError::Validation(format!(
                        "root node {} was not found in Run {run_id}",
                        input.node_id
                    ))
                })?;
                let status = sqlx::query_scalar!(
                    "SELECT status FROM execution_attempts \
                     WHERE run_id = $1 AND node_id = $2 \
                       AND parent_attempt_id IS NULL AND parent_node_id IS NULL \
                     ORDER BY attempt_number DESC, id DESC LIMIT 1",
                    run_id,
                    input.node_id,
                )
                .fetch_optional(&mut **tx)
                .await?;
                json!({
                    "type": "run_node", "runId": run_id, "nodeId": input.node_id,
                    "label": node.label, "blockKey": node.leaf().map(|leaf| &leaf.block_key),
                    "status": status,
                })
            }
            Artifact(input) => {
                let artifact_id = uuid(&input.artifact_id)?;
                let artifact = sqlx::query!(
                    "SELECT id, name, content_hash, size_bytes, node_id, run_id \
                     FROM artifacts WHERE id = $1 AND lab_id = $2",
                    artifact_id,
                    authorized.authority.lab_id,
                )
                .fetch_optional(&mut **tx)
                .await?
                .ok_or(StoreError::NotFound {
                    entity: "Artifact",
                    id: artifact_id,
                })?;
                json!({
                    "type": "artifact", "artifactId": artifact.id,
                    "artifactName": artifact.name, "contentHash": artifact.content_hash,
                    "sizeBytes": artifact.size_bytes, "nodeId": artifact.node_id,
                    "runId": artifact.run_id,
                })
            }
            Workflow(_) | Node(_) => {
                let (attachment_id, workflow_key, node_id) =
                    match input.attachment.as_ref().expect("validated attachment") {
                        Workflow(input) => (uuid(&input.attachment_id)?, &input.workflow_key, None),
                        Node(input) => (
                            uuid(&input.attachment_id)?,
                            &input.workflow_key,
                            Some(&input.node_id),
                        ),
                        _ => unreachable!(),
                    };
                let snapshot = snapshots.get(&attachment_id).ok_or(StoreError::NotFound {
                    entity: "SessionRepo",
                    id: attachment_id,
                })?;
                let workflow = snapshot.registry.workflow(workflow_key).ok_or_else(|| {
                    StoreError::Validation(format!(
                        "workflow {workflow_key} was not found in SessionRepo {attachment_id}"
                    ))
                })?;
                if let Some(node_id) = node_id {
                    let mut nodes = Vec::new();
                    workflow.spec.ir.visit_nodes(&mut |node| {
                        if &node.id == node_id {
                            nodes.push(node.clone());
                        }
                    });
                    let [node] = nodes.as_slice() else {
                        return Err(StoreError::Validation(format!(
                            "node {node_id} does not identify one node in workflow {workflow_key}"
                        )));
                    };
                    let block_key = match &node.kind {
                        WorkflowNodeKind::Call(call) => match &call.source {
                            CallSource::Block(key) => Some(key),
                            CallSource::Workflow(_) => None,
                        },
                        _ => None,
                    };
                    json!({
                        "type": "node", "attachmentId": attachment_id,
                        "workflowKey": workflow_key, "nodeId": node.id,
                        "label": node.label, "blockKey": block_key,
                    })
                } else {
                    json!({
                        "type": "workflow", "attachmentId": attachment_id,
                        "workflowKey": workflow_key, "workflowName": workflow.name,
                        "nodeCount": workflow.spec.ir.nodes.len(),
                    })
                }
            }
        };
        attachments.push(canonical_projection(projection)?);
    }
    Ok(attachments)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pasted_content_counts_unicode_and_preserves_exact_content() {
        let content = format!("{}\n", "🦉".repeat(101));
        let projected = canonical_projection(pasted_content(&content)).unwrap();
        assert_eq!(projected["content"], content);
        assert_eq!(projected["charCount"], 102);
        assert_eq!(projected["lineCount"], 2);
        assert_eq!(projected["preview"], format!("{}...", "🦉".repeat(100)));
    }

    #[test]
    fn display_metadata_is_not_accepted_as_input() {
        let identity = json!({"type": "run", "runId": Uuid::new_v4()});
        assert!(parse_attachment_inputs(vec![identity.clone()]).is_ok());
        let mut forged = identity;
        forged["status"] = json!("succeeded");
        assert!(parse_attachment_inputs(vec![forged]).is_err());
        assert!(
            parse_attachment_inputs(vec![json!({"type": "run", "runId": "not-a-uuid"})]).is_err()
        );
    }
}
