//! Typed, attempt-scoped uploads for concrete adaptive runtime-call inputs.
//!
//! The worker transport carries only bounded metadata. Bulk bytes are staged
//! through a signed transfer, verified, promoted, and bound transactionally to
//! `(parent attempt, call key, input name)` before they can be used.

use super::*;
use athena_core_control::logical_value::BlobRef;
use athena_core_control_service::store::artifacts_write::{
    ArtifactUploadOwner, UploadSessionCreate,
};
use athena_core_control_service::store::runtime_call_input_uploads::{
    finalize_runtime_call_input_upload_tx, reserve_runtime_call_input_upload_tx,
    runtime_call_input_upload, RuntimeCallInputUploadCreate,
};

#[derive(Debug, Clone)]
pub(super) struct SignedUploadTarget {
    pub(super) url: String,
    pub(super) headers: Vec<(String, String)>,
    pub(super) expires_at: String,
}

#[derive(Debug, Clone)]
pub(super) struct RuntimeInputUploadPreparation {
    pub(super) upload_id: Uuid,
    pub(super) upload_required: bool,
    pub(super) target: Option<SignedUploadTarget>,
    pub(super) committed_value_ref: Option<BlobRef>,
}

fn runtime_input_value_ref(
    upload: &athena_core_control_service::store::artifacts_write::ArtifactUploadSessionRow,
    codec: Option<&str>,
) -> ActionApplicationResult<BlobRef> {
    Ok(BlobRef {
        blob_id: upload.id.to_string(),
        content_digest: upload.expected_content_hash.clone(),
        size_bytes: u64::try_from(upload.expected_size_bytes)
            .map_err(|_| invalid_error("runtime input upload has invalid size"))?,
        media_type: upload.mime_type.clone(),
        codec: codec.map(str::to_owned),
    })
}

pub(super) async fn prepare_runtime_call_input_upload(
    state: &UploadApplication,
    identity: ActionAttemptIdentity,
    call_key: String,
    input_name: String,
    content_hash: String,
    size_bytes: i64,
    mime_type: Option<String>,
    codec: Option<String>,
) -> ActionApplicationResult<RuntimeInputUploadPreparation> {
    validate_content_hash(&content_hash)?;
    if size_bytes < 0 {
        return Err(invalid_error(
            "runtime call input size cannot be negative".to_string(),
        ));
    }
    let action_match = super::startable_action_match(identity.clone());
    let attempt = matched_attempt_identity(&state.inner, identity).await?;
    let lab_id = action_run_lab_id(&state.inner, attempt.run_id).await?;
    let storage_policy = super::artifacts::typed_storage_policy_for_lab(state, lab_id).await?;

    let mut tx = state
        .inner
        .store
        .pool()
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?;
    athena_core_control_service::store::lab_access::lock_lab_scope_tx(&mut tx, lab_id)
        .await
        .map_err(known_store_error)?;
    let current_attempt =
        super::artifacts::lock_typed_action_mutation_tx(&mut tx, &action_match).await?;
    let current_lab_id =
        super::artifacts::typed_action_lab_id_tx(&mut tx, current_attempt.run_id).await?;
    if current_attempt.execution_attempt_id != attempt.execution_attempt_id
        || current_lab_id != lab_id
    {
        return Err(conflict_error(
            "Runtime call input upload owner changed before persistence".to_string(),
        ));
    }
    let transfer_audience = artifact_transfer_audience(current_attempt.execution_backend)?;
    let reservation = reserve_runtime_call_input_upload_tx(
        &mut tx,
        &RuntimeCallInputUploadCreate {
            parent_execution_attempt_id: current_attempt.execution_attempt_id,
            call_key,
            input_name,
            upload: UploadSessionCreate {
                upload_id: Uuid::new_v4(),
                lab_id: current_lab_id,
                content_hash,
                size_bytes,
                mime_type,
                owner: ArtifactUploadOwner::Attempt(current_attempt.execution_attempt_id),
            },
        },
        storage_policy,
    )
    .await
    .map_err(known_store_error)?;
    let projection = reservation.projection;
    let mut committed_value_ref = projection.value_ref.clone();
    if committed_value_ref.is_some() && projection.upload.status != "finalized" {
        return Err(conflict_error(
            "Runtime call input has committed bytes without a finalized upload".to_string(),
        ));
    }
    if committed_value_ref.is_none() {
        match projection.upload.status.as_str() {
            "pending" => {}
            // A content-addressed blob can already exist before this exact
            // runtime input is reserved, or promotion can finish before a
            // retried prepare. Adopt it atomically so `upload_required=false`
            // always carries the committed input required by the protocol.
            "reused" | "uploaded" => {
                let value_ref = runtime_input_value_ref(&projection.upload, codec.as_deref())?;
                committed_value_ref = Some(
                    finalize_runtime_call_input_upload_tx(
                        &mut tx,
                        projection.parent_execution_attempt_id,
                        &projection.call_key,
                        &projection.input_name,
                        projection.upload.id,
                        &value_ref,
                    )
                    .await
                    .map_err(known_store_error)?,
                );
            }
            "promoting" => {
                return Err(conflict_error(
                    "Runtime call input promotion is still in progress".to_string(),
                ));
            }
            "finalized" => {
                return Err(conflict_error(
                    "Finalized runtime call input is missing its committed value".to_string(),
                ));
            }
            _ => {
                return Err(conflict_error(
                    "Runtime call input upload is no longer available".to_string(),
                ));
            }
        }
    }
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(dispatched_store_mutation_error)?;

    let upload = projection.upload;
    let upload_required = committed_value_ref.is_none() && upload.status == "pending";
    let target = if upload_required {
        let staging_key = upload
            .staging_key
            .as_deref()
            .expect("managed upload reservations always have a staging key");
        let (url, headers, expires_at) = crate::data_plane::presigned_managed_transfer_put(
            &state.inner.data_plane,
            staging_key,
            upload.mime_type.as_deref(),
            transfer_audience,
        )
        .await
        .map_err(|response| known_dependency_error(response, "runtime input upload signing"))
        .map_err(outcome_unknown_after_dispatch)?;
        Some(SignedUploadTarget {
            url,
            headers,
            expires_at,
        })
    } else {
        None
    };
    Ok(RuntimeInputUploadPreparation {
        upload_id: upload.id,
        upload_required,
        target,
        committed_value_ref,
    })
}

pub(super) async fn commit_runtime_call_input_upload(
    state: &UploadApplication,
    identity: ActionAttemptIdentity,
    call_key: String,
    input_name: String,
    upload_id: Uuid,
    codec: Option<String>,
) -> ActionApplicationResult<BlobRef> {
    let action_match = super::startable_action_match(identity.clone());
    let attempt = matched_attempt_identity(&state.inner, identity).await?;
    let projection = runtime_call_input_upload(
        state.inner.store.pool(),
        attempt.execution_attempt_id,
        &call_key,
        &input_name,
        upload_id,
    )
    .await
    .map_err(known_store_error)?
    .ok_or_else(|| not_found_error("Runtime call input upload was not found".to_string()))?;
    let lab_id = action_run_lab_id(&state.inner, attempt.run_id).await?;
    if projection.upload.lab_id != lab_id {
        return Err(forbidden_error(
            "Runtime call input upload is outside this action".to_string(),
        ));
    }

    let owner = ArtifactUploadOwner::Attempt(attempt.execution_attempt_id);
    let claim = athena_core_control_service::store::artifacts_write::claim_upload_promotion(
        state.inner.store.pool(),
        Some(state.inner.store.authorization()),
        upload_id,
        owner,
    )
    .await
    .map_err(dispatched_store_mutation_error)?;
    if claim.promotion_required {
        super::artifacts::validate_staged_upload_application(
            &state.inner.data_plane,
            state.inner.data_plane.managed_bulk_http_client(),
            &claim.upload.staging_key,
            &claim.upload.expected_content_hash,
            claim.upload.expected_size_bytes,
            claim.upload.mime_type.as_deref(),
            &claim.upload.blob_key,
        )
        .await?;
    }
    let value_ref = runtime_input_value_ref(&claim.upload, codec.as_deref())?;

    let mut tx = state
        .inner
        .store
        .pool()
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?;
    athena_core_control_service::store::lab_access::lock_lab_scope_tx(&mut tx, lab_id)
        .await
        .map_err(known_store_error)?;
    let current_attempt =
        super::artifacts::lock_typed_action_mutation_tx(&mut tx, &action_match).await?;
    let current_lab_id =
        super::artifacts::typed_action_lab_id_tx(&mut tx, current_attempt.run_id).await?;
    if current_attempt.execution_attempt_id != attempt.execution_attempt_id
        || claim.upload.lab_id != current_lab_id
    {
        return Err(forbidden_error(
            "Runtime call input upload is outside this action".to_string(),
        ));
    }
    if claim.promotion_required {
        athena_core_control_service::store::artifacts_write::complete_upload_promotion_tx(
            &mut tx,
            Some(state.inner.store.authorization()),
            upload_id,
            owner,
            claim.claim_id.expect("promotion-required claim has an id"),
            &claim.upload,
        )
        .await
        .map_err(known_store_error)?;
    }
    let value_ref = finalize_runtime_call_input_upload_tx(
        &mut tx,
        current_attempt.execution_attempt_id,
        &call_key,
        &input_name,
        upload_id,
        &value_ref,
    )
    .await
    .map_err(known_store_error)?;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(dispatched_store_mutation_error)?;

    if claim.promotion_required {
        if let Some(staging_key) = claim.upload.staging_key.as_deref() {
            if let Ok(delete_url) =
                presigned_managed_delete(&state.inner.data_plane, staging_key).await
            {
                let _ = state
                    .inner
                    .data_plane
                    .managed_http_client()
                    .delete(&delete_url)
                    .send()
                    .await;
            }
        }
    }
    Ok(value_ref)
}
