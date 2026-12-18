//! Typed compute-action event, input-byte, and artifact-read operations.

use super::*;
use crate::data_plane::presigned_managed_transfer_get_url;
use std::collections::BTreeMap;

pub(super) async fn emit_event(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
    request_id: String,
    event_type: String,
    event_name: Option<String>,
    payload: Value,
) -> ActionApplicationResult<ActionEventAppendOutcome> {
    state
        .store
        .append_action_event(ActionEventAppend {
            request_id,
            action_match: startable_action_match(identity),
            event_type,
            event_name,
            payload,
        })
        .await
        .map_err(dispatched_store_mutation_error)
}

/// Only typed data leaves grant payload download access. User dictionary keys
/// have no bearing on authorization.
fn contains_blob(value: &athena_core_control::logical_value::LogicalValue, hash: &str) -> bool {
    use athena_core_control::logical_value::{EncodedValueBody, LogicalValue};
    match value {
        LogicalValue::BlobRef(blob) => blob.content_digest == hash,
        LogicalValue::Encoded(encoded) => {
            matches!(&encoded.body, EncodedValueBody::Blob(blob) if blob.content_digest == hash)
        }
        LogicalValue::List(items) => items.iter().any(|item| contains_blob(item, hash)),
        LogicalValue::Object(fields) => {
            fields.iter().any(|field| contains_blob(&field.value, hash))
        }
        _ => false,
    }
}

async fn assigned_inputs(
    state: &ComputeActionRouteState,
    attempt: &AttemptProjectionRow,
    lab_id: Uuid,
) -> ActionApplicationResult<(
    BTreeMap<String, athena_core_control::logical_value::LogicalValue>,
    std::collections::BTreeSet<Uuid>,
)> {
    let inputs = athena_core_control_service::store::execution_inputs::decode_inputs(
        attempt
            .node_inputs
            .as_ref()
            .ok_or_else(|| invalid_error("attempt inputs are missing"))?,
    )
    .map_err(known_store_error)?;
    let mut sources = std::collections::BTreeSet::new();
    for input in inputs.values() {
        input.collect_execution_output_ids(&mut sources);
    }
    let mut tx = state
        .store
        .pool()
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?;
    let values = athena_core_control_service::store::execution_inputs::resolve_inputs_tx(
        &mut tx, lab_id, &inputs,
    )
    .await
    .map_err(known_store_error)?;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?;
    for value in values.values() {
        let mut links = BTreeMap::new();
        value.collect_execution_output_references("", &mut links);
        sources.extend(links.into_values());
    }
    Ok((values, sources))
}

async fn assigned_output_path(
    state: &ComputeActionRouteState,
    attempt: &AttemptProjectionRow,
    lab_id: Uuid,
    path: &[Uuid],
) -> ActionApplicationResult<athena_core_control_service::store::ExecutionOutputProjectionRow> {
    let (root, descendants) = path
        .split_first()
        .ok_or_else(|| invalid_error("value_path must identify an assigned output"))?;
    let (_, sources) = assigned_inputs(state, attempt, lab_id).await?;
    let granted = if sources.contains(root) {
        true
    } else {
        // Exact output identity uses the existing reverse index. The caller's
        // completed-call history is never fetched or walked to find this grant.
        sqlx::query_scalar!(
            r#"SELECT EXISTS (
                SELECT 1 FROM runtime_call_outputs output
                JOIN runtime_calls call ON call.id = output.runtime_call_id
                WHERE output.execution_output_id = $1
                  AND call.parent_execution_attempt_id = $2 AND call.state = 'succeeded'
            ) AS "granted!""#,
            root,
            attempt.execution_attempt_id,
        )
        .fetch_one(state.store.pool())
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?
    };
    if !granted {
        return Err(forbidden_error(
            "Output is not assigned to this action or one of its admitted runtime calls",
        ));
    }
    state
        .store
        .resolve_output_value_path(lab_id, *root, descendants)
        .await
        .map_err(known_store_error)
}

pub(super) async fn read_input_list_page(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
    value_path: &[Uuid],
    item_index: u64,
) -> ActionApplicationResult<athena_core_control_service::store::ExecutionOutputListPage> {
    let attempt = matched_attempt_identity(state, identity).await?;
    let lab_id = action_run_lab_id(state, attempt.run_id).await?;
    let output = assigned_output_path(state, &attempt, lab_id, value_path).await?;
    let athena_core_control::logical_value::LogicalValue::ListRef(reference) = &output.value else {
        return Err(invalid_error("value_path must end at a list root"));
    };
    if reference.execution_output_id != output.execution_output_id {
        return Err(invalid_error(
            "value_path must include the canonical list root",
        ));
    }
    state
        .store
        .read_output_list_page(lab_id, reference, item_index)
        .await
        .map_err(known_store_error)?
        .ok_or_else(|| invalid_error("list item index is outside the collection"))
}

pub(super) async fn acquire_input_download_url(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
    content_hash: String,
    value_path: &[Uuid],
) -> ActionApplicationResult<String> {
    validate_content_hash(&content_hash)?;
    let attempt = matched_attempt_identity(state, identity).await?;
    let transfer_audience = artifact_transfer_audience(attempt.execution_backend)?;
    let lab_id = action_run_lab_id(state, attempt.run_id).await?;
    let granted = if value_path.is_empty() {
        let (values, _) = assigned_inputs(state, &attempt, lab_id).await?;
        values
            .values()
            .any(|value| contains_blob(value, &content_hash))
    } else {
        let output = assigned_output_path(state, &attempt, lab_id, value_path).await?;
        contains_blob(&output.value, &content_hash)
    };
    if !granted {
        return Err(forbidden_error(
            "Blob is not present in the authorized input value",
        ));
    }
    let key = athena_data_plane::managed_blob_key(&lab_id.to_string(), &content_hash);
    presigned_managed_transfer_get_url(
        &state.data_plane,
        &key,
        artifact_download_url_expires_seconds(&state.data_plane),
        transfer_audience,
    )
    .await
    .map_err(|response| known_dependency_error(response, "input download signing"))
}

pub(super) async fn action_artifact(
    state: &ComputeActionRouteState,
    identity: &ActionAttemptIdentity,
    artifact_id: Uuid,
) -> ActionApplicationResult<Value> {
    use athena_core_control_service::store::lab_access::{
        require_action_read_access, LabReadAction,
    };
    let authority = state
        .store
        .inspect_action_read_authority(&startable_action_match(identity.clone()))
        .await
        .map_err(known_store_error)?
        .ok_or_else(|| {
            forbidden_error("Action attempt capability is no longer current".to_string())
        })?;
    let artifact_lab =
        sqlx::query_scalar!("SELECT lab_id FROM artifacts WHERE id = $1", artifact_id)
            .fetch_optional(state.store.pool())
            .await
            .map_err(StoreError::from)
            .map_err(known_store_error)?
            .ok_or_else(|| not_found_error(format!("Artifact {artifact_id} not found")))?;
    require_action_read_access(
        state.store.pool(),
        state.store.authorization(),
        &authority,
        artifact_lab,
        LabReadAction::Artifacts,
    )
    .await
    .map_err(known_store_error)?;

    let row = crate::artifacts_read::load_artifact_row(state.store.pool(), artifact_id)
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?;
    let row = row.ok_or_else(|| not_found_error(format!("Artifact {artifact_id} not found")))?;
    let read_state = ArtifactsReadState {
        store: state.store.clone(),
        cipher: state.data_plane.credential_cipher(),
    };
    Ok(artifact_json(&read_state, row).await)
}

pub(super) async fn acquire_artifact_download_url(
    state: &ComputeActionRouteState,
    identity: &ActionAttemptIdentity,
    attempt: &AttemptProjectionRow,
    artifact_id: Uuid,
) -> ActionApplicationResult<String> {
    action_artifact(state, identity, artifact_id).await?;
    let transfer_audience = artifact_transfer_audience(attempt.execution_backend)?;
    crate::data_plane::artifact_direct_access_url(
        state.store.clone(),
        state.data_plane.clone(),
        artifact_id,
        i64::try_from(artifact_download_url_expires_seconds(&state.data_plane))
            .map_err(|_| internal_error("expiry is invalid".to_string()))?,
        transfer_audience,
    )
    .await
}

/// Probe a presigned GET URL for existence and size. Presigned URLs sign the
/// method, so a range GET supplies the equivalent of head-object semantics.
pub(crate) async fn remote_head_public(
    client: &reqwest::Client,
    url: &str,
) -> Result<Option<i64>, String> {
    let response = client
        .get(url)
        .header(reqwest::header::RANGE, "bytes=0-0")
        .send()
        .await
        .map_err(|error| error.without_url().to_string())?;
    let status = response.status();
    if status == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
        return Ok(Some(content_range_total(&response).unwrap_or(0)));
    }
    if !status.is_success() {
        return Err(format!("HEAD failed with {status}"));
    }
    if status == reqwest::StatusCode::PARTIAL_CONTENT {
        return Ok(Some(content_range_total(&response).unwrap_or(-1)));
    }
    Ok(Some(
        response
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(-1),
    ))
}

fn content_range_total(response: &reqwest::Response) -> Option<i64> {
    response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.rsplit('/').next())
        .and_then(|total| total.parse::<i64>().ok())
}

pub(crate) async fn remote_sha256_public(
    client: &reqwest::Client,
    url: &str,
) -> Result<String, String> {
    use futures_util::StreamExt;
    use sha2::{Digest, Sha256};
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|error| error.without_url().to_string())?;
    if !response.status().is_success() {
        return Err(format!("GET failed with {}", response.status()));
    }
    let mut hasher = Sha256::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        hasher.update(chunk.map_err(|error| error.without_url().to_string())?);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_content_hash_requires_canonical_input() {
        assert!(validate_content_hash(&"ab".repeat(32)).is_ok());
        assert!(validate_content_hash(&"AB".repeat(32)).is_err());
        assert!(validate_content_hash(&format!(" {}", "ab".repeat(32))).is_err());
    }

    #[test]
    fn durable_reference_lookup_stops_at_reference_metadata() {
        let target = "ab".repeat(32);
        let value = json!({
            "outer": {
                "__artifact_ref__": true,
                "artifact_id": Uuid::new_v4(),
                "metadata": {
                    "__data_ref__": true,
                    "content_hash": target,
                },
            },
        });
        assert!(!contains_blob(
            &athena_core_control::logical_value::LogicalValue::from_exact_json(&value).unwrap(),
            &target
        ));
    }
}
