//! Typed compute-action artifact publication.
//!
//! The public worker contract supplies structured upload and registration
//! values. This module owns the transactional attempt fence, storage quota,
//! byte verification/promotion, and canonical artifact registration.

use super::*;
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub(crate) struct UploadApplication {
    pub(crate) inner: ComputeActionRouteState,
    pub(crate) edition: crate::edition::EditionExtension,
}

impl UploadApplication {
    fn artifacts_read(&self) -> ArtifactsReadState {
        ArtifactsReadState {
            store: self.inner.store.clone(),
            cipher: None,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct SignedUploadTarget {
    pub(super) url: String,
    pub(super) headers: Vec<(String, String)>,
    pub(super) expires_at: String,
}

#[derive(Debug, Clone)]
pub(super) struct UploadPreparation {
    pub(super) upload_id: Uuid,
    pub(super) upload_required: bool,
    pub(super) target: Option<SignedUploadTarget>,
}

pub(super) async fn prepare_output(
    state: &UploadApplication,
    identity: ActionAttemptIdentity,
    output_name: String,
    kind: athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationKind,
    content_hash: String,
    size_bytes: i64,
    mime_type: Option<String>,
    codec: Option<String>,
    source_artifact_id: Option<Uuid>,
) -> ActionApplicationResult<UploadPreparation> {
    validate_content_hash(&content_hash)?;
    if size_bytes < 0 {
        return Err(invalid_error("output size cannot be negative".to_string()));
    }
    let action_match = startable_action_match(identity.clone());
    let attempt = matched_attempt_identity(&state.inner, identity).await?;
    let lab_id = action_run_lab_id(&state.inner, attempt.run_id).await?;
    let storage_policy = typed_storage_policy_for_lab(state, lab_id).await?;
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
    let current_attempt = lock_typed_action_mutation_tx(&mut tx, &action_match).await?;
    let current_lab_id = typed_action_lab_id_tx(&mut tx, current_attempt.run_id).await?;
    if current_lab_id != lab_id {
        return Err(conflict_error(
            "Action output lab changed before persistence".to_string(),
        ));
    }
    let transfer_audience = artifact_transfer_audience(current_attempt.execution_backend)?;
    let reservation = athena_core_control_service::store::execution_output_preparations::reserve_execution_output_preparation_tx(
        &mut tx,
        &athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationCreate {
            id: Uuid::new_v4(),
            execution_attempt_id: current_attempt.execution_attempt_id,
            dispatch_id: current_attempt.dispatch_id.clone().expect("locked current dispatch"),
            lab_id: current_lab_id,
            output_name,
            kind,
            content_hash,
            size_bytes,
            mime_type,
            codec,
            source_artifact_id,
        },
        storage_policy,
    )
    .await
    .map_err(known_store_error)?;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(dispatched_store_mutation_error)?;

    let Some(upload) = reservation.upload else {
        return Ok(UploadPreparation {
            upload_id: reservation.preparation.id,
            upload_required: false,
            target: None,
        });
    };
    prepared_upload_target(state, upload, transfer_audience)
        .await
        .map_err(outcome_unknown_after_dispatch)
}

#[derive(Debug, Clone)]
pub(super) struct ArtifactRegistrationSpec {
    pub(super) name: String,
    pub(super) format: Option<String>,
    pub(super) mime_type: Option<String>,
    pub(super) tags: Vec<String>,
    pub(super) metadata: Value,
    pub(super) code_sha: Option<String>,
}

fn artifact_commit_request_digest(
    spec: &ArtifactRegistrationSpec,
    expected_bytes: Option<(&str, i64)>,
) -> ActionApplicationResult<String> {
    let semantic = athena_core_control::canonical_json_value(&json!({
        "name": spec.name,
        "format": spec.format,
        "mime_type": spec.mime_type,
        "tags": spec.tags,
        "metadata": spec.metadata,
        "code_sha": spec.code_sha,
        "expected_content_hash": expected_bytes.map(|(hash, _)| hash),
        "expected_size_bytes": expected_bytes.map(|(_, size)| size),
    }));
    let encoded = serde_json::to_vec(&semantic).map_err(|error| {
        internal_error(format!(
            "artifact commit digest serialization failed: {error}"
        ))
    })?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

pub(super) async fn lock_typed_action_mutation_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    action_match: &ActionAttemptMatch,
) -> ActionApplicationResult<AttemptProjectionRow> {
    athena_core_control_service::store::action_fence::lock_current_action_attempt_tx(
        tx,
        action_match,
    )
    .await
    .map_err(known_store_error)?
    .ok_or_else(|| not_found_error("No live attempt for this dispatch".to_string()))
}

pub(super) async fn typed_action_lab_id_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: Uuid,
) -> ActionApplicationResult<Uuid> {
    sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?
        .ok_or_else(|| not_found_error("Run lab not found".to_string()))
}

pub(super) async fn typed_storage_policy_for_lab(
    state: &UploadApplication,
    lab_id: Uuid,
) -> ActionApplicationResult<
    athena_core_control_service::store::storage_usage::StorageAdmissionPolicy,
> {
    let team_id: Option<Uuid> =
        sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
            .fetch_optional(state.inner.store.pool())
            .await
            .map_err(StoreError::from)
            .map_err(known_store_error)?;
    let team_id = team_id.ok_or_else(|| not_found_error(format!("Lab {lab_id} not found")))?;
    state
        .edition
        .limits
        .team_limits(state.inner.store.pool(), team_id)
        .await
        .map(|limits| limits.storage_policy)
        .map_err(ApplicationError::known_from_store_error)
}

fn managed_registration(
    lab_id: Uuid,
    attempt: &AttemptProjectionRow,
    content_hash: &str,
    size_bytes: i64,
    spec: &ArtifactRegistrationSpec,
    upload: athena_core_control_service::store::artifacts_write::ManagedArtifactUpload,
) -> athena_core_control_service::store::artifacts_write::ArtifactRegistration {
    use athena_core_control_service::store::artifacts_write::ArtifactStorageRegistration;

    athena_core_control_service::store::artifacts_write::ArtifactRegistration {
        lab_id,
        run_id: Some(attempt.run_id),
        node_id: Some(attempt.node_id.clone()),
        producer_attempt_id: Some(attempt.execution_attempt_id),
        created_by: None,
        content_hash: Some(content_hash.to_string()),
        size_bytes: Some(size_bytes),
        name: spec.name.clone(),
        format: spec.format.clone(),
        mime_type: spec.mime_type.clone(),
        tags: spec.tags.clone(),
        metadata: spec.metadata.clone(),
        params_hash: None,
        code_sha: spec.code_sha.clone(),
        storage: ArtifactStorageRegistration::Managed { upload },
    }
}

async fn serialized_artifact(
    state: &UploadApplication,
    artifact_id: Uuid,
) -> ActionApplicationResult<Value> {
    let row = crate::artifacts_read::load_artifact_row(state.inner.store.pool(), artifact_id)
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?;
    let row =
        row.ok_or_else(|| conflict_error("Action artifact metadata is missing".to_string()))?;
    Ok(artifact_json(&state.artifacts_read(), row).await)
}

pub(super) async fn prepare_upload(
    state: &UploadApplication,
    identity: ActionAttemptIdentity,
    upload_id: Uuid,
    content_hash: String,
    size_bytes: i64,
    mime_type: Option<String>,
) -> ActionApplicationResult<UploadPreparation> {
    validate_content_hash(&content_hash)?;
    if size_bytes < 0 {
        return Err(invalid_error("upload size cannot be negative".to_string()));
    }
    let action_match = startable_action_match(identity.clone());
    let attempt = matched_attempt_identity(&state.inner, identity).await?;
    let lab_id = action_run_lab_id(&state.inner, attempt.run_id).await?;
    let storage_policy = typed_storage_policy_for_lab(state, lab_id).await?;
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
    let current_attempt = lock_typed_action_mutation_tx(&mut tx, &action_match).await?;
    let current_lab_id = typed_action_lab_id_tx(&mut tx, current_attempt.run_id).await?;
    if current_lab_id != lab_id {
        return Err(conflict_error(
            "Action upload lab changed before persistence".to_string(),
        ));
    }
    let transfer_audience = artifact_transfer_audience(current_attempt.execution_backend)?;
    let owner = athena_core_control_service::store::artifacts_write::ArtifactUploadOwner::Attempt(
        current_attempt.execution_attempt_id,
    );
    let upload = athena_core_control_service::store::artifacts_write::reserve_upload_session_tx(
        &mut tx,
        Some(state.inner.store.authorization()),
        &athena_core_control_service::store::artifacts_write::UploadSessionCreate {
            upload_id,
            lab_id: current_lab_id,
            content_hash,
            size_bytes,
            mime_type,
            owner,
        },
        storage_policy,
    )
    .await
    .map_err(known_store_error)?;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(dispatched_store_mutation_error)?;

    prepared_upload_target(state, upload, transfer_audience)
        .await
        .map_err(outcome_unknown_after_dispatch)
}

pub(super) async fn prepared_upload_target(
    state: &UploadApplication,
    upload: athena_core_control_service::store::artifacts_write::ArtifactUploadSessionRow,
    transfer_audience: ArtifactTransferAudience,
) -> ActionApplicationResult<UploadPreparation> {
    let upload_required = match upload.status.as_str() {
        "pending" => true,
        "uploaded" | "reused" | "finalized" => false,
        "promoting" => {
            return Err(unavailable_error(
                "Artifact upload commit is already in progress".to_string(),
            ));
        }
        _ => {
            return Err(conflict_error(
                "Artifact upload is not available for preparation".to_string(),
            ));
        }
    };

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
        .map_err(|response| known_dependency_error(response, "managed upload signing"))?;
        Some(SignedUploadTarget {
            url,
            headers,
            expires_at,
        })
    } else {
        None
    };
    Ok(UploadPreparation {
        upload_id: upload.id,
        upload_required,
        target,
    })
}

pub(super) async fn complete_artifact_upload(
    state: &UploadApplication,
    identity: ActionAttemptIdentity,
    upload_id: Uuid,
    spec: ArtifactRegistrationSpec,
    expected_bytes: Option<(&str, i64)>,
) -> ActionApplicationResult<Value> {
    let commit_request_digest = artifact_commit_request_digest(&spec, expected_bytes)?;
    let action_match = startable_action_match(identity.clone());
    let attempt = matched_attempt_identity(&state.inner, identity).await?;
    let lab_id = action_run_lab_id(&state.inner, attempt.run_id).await?;
    let row = sqlx::query!(
        "SELECT lab_id AS \"lab_id!\", execution_attempt_id AS \"execution_attempt_id?\", \
                status AS \"status!\", artifact_id AS \"artifact_id?\" \
         FROM artifact_uploads WHERE id = $1 AND owner_kind = 'attempt'",
        upload_id,
    )
    .fetch_optional(state.inner.store.pool())
    .await
    .map_err(StoreError::from)
    .map_err(known_store_error)?
    .ok_or_else(|| not_found_error(format!("ArtifactUpload {upload_id} not found")))?;
    if row.lab_id != lab_id || row.execution_attempt_id != Some(attempt.execution_attempt_id) {
        return Err(forbidden_error("Upload is outside this action".to_string()));
    }
    let owner = athena_core_control_service::store::artifacts_write::ArtifactUploadOwner::Attempt(
        attempt.execution_attempt_id,
    );
    athena_core_control_service::store::artifacts_write::bind_upload_commit_hash(
        state.inner.store.pool(),
        upload_id,
        owner,
        &commit_request_digest,
    )
    .await
    .map_err(dispatched_store_mutation_error)?;
    if row.status == "finalized" {
        let artifact_id = row.artifact_id.ok_or_else(|| {
            conflict_error(
                "Action artifact upload already finalized without an artifact".to_string(),
            )
        })?;
        return serialized_artifact(state, artifact_id)
            .await
            .map_err(outcome_unknown_after_dispatch);
    }

    let claim = athena_core_control_service::store::artifacts_write::claim_upload_promotion(
        state.inner.store.pool(),
        Some(state.inner.store.authorization()),
        upload_id,
        owner,
    )
    .await
    .map_err(dispatched_store_mutation_error)?;
    if let Some((content_hash, size_bytes)) = expected_bytes {
        validate_content_hash(content_hash)?;
        if claim.upload.expected_content_hash != content_hash
            || claim.upload.expected_size_bytes != size_bytes
        {
            return Err(conflict_error(
                "Output commit does not match its preparation".to_string(),
            ));
        }
    }
    if claim.promotion_required {
        validate_staged_upload_application(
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
    let current_attempt = lock_typed_action_mutation_tx(&mut tx, &action_match).await?;
    let current_lab_id = typed_action_lab_id_tx(&mut tx, current_attempt.run_id).await?;
    if current_attempt.execution_attempt_id != attempt.execution_attempt_id
        || claim.upload.lab_id != current_lab_id
    {
        return Err(forbidden_error("Upload is outside this action".to_string()));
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
    let mut effective_spec = spec;
    if effective_spec.mime_type.is_none() {
        effective_spec.mime_type = claim.upload.mime_type.clone();
    }
    let registration = managed_registration(
        current_lab_id,
        &current_attempt,
        &claim.upload.expected_content_hash,
        claim.upload.expected_size_bytes,
        &effective_spec,
        athena_core_control_service::store::artifacts_write::ManagedArtifactUpload {
            upload_id,
            owner,
        },
    );
    let artifact_id = athena_core_control_service::store::artifacts_write::register_artifact_tx(
        &mut tx,
        Some(state.inner.store.authorization()),
        &registration,
    )
    .await
    .map_err(known_store_error)?
    .artifact_id;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(dispatched_store_mutation_error)?;
    if let Some(staging_key) = claim.upload.staging_key.as_deref() {
        if let Ok(delete_url) = presigned_managed_delete(&state.inner.data_plane, staging_key).await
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
    serialized_artifact(state, artifact_id)
        .await
        .map_err(outcome_unknown_after_dispatch)
}

pub(super) async fn complete_value_upload(
    state: &UploadApplication,
    identity: ActionAttemptIdentity,
    upload_id: Uuid,
    content_hash: &str,
    size_bytes: i64,
) -> ActionApplicationResult<
    athena_core_control_service::store::artifacts_write::ArtifactUploadSessionRow,
> {
    validate_content_hash(content_hash)?;
    let action_match = startable_action_match(identity.clone());
    let attempt = matched_attempt_identity(&state.inner, identity).await?;
    let lab_id = action_run_lab_id(&state.inner, attempt.run_id).await?;
    let owner = athena_core_control_service::store::artifacts_write::ArtifactUploadOwner::Attempt(
        attempt.execution_attempt_id,
    );
    let claim = athena_core_control_service::store::artifacts_write::claim_upload_promotion(
        state.inner.store.pool(),
        Some(state.inner.store.authorization()),
        upload_id,
        owner,
    )
    .await
    .map_err(dispatched_store_mutation_error)?;
    if claim.upload.lab_id != lab_id {
        return Err(forbidden_error("Upload is outside this action".to_string()));
    }
    if claim.upload.expected_content_hash != content_hash
        || claim.upload.expected_size_bytes != size_bytes
    {
        return Err(conflict_error(
            "Output commit does not match its preparation".to_string(),
        ));
    }
    if claim.promotion_required {
        validate_staged_upload_application(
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
    let current_attempt = lock_typed_action_mutation_tx(&mut tx, &action_match).await?;
    let current_lab_id = typed_action_lab_id_tx(&mut tx, current_attempt.run_id).await?;
    if current_attempt.execution_attempt_id != attempt.execution_attempt_id
        || claim.upload.lab_id != current_lab_id
    {
        return Err(forbidden_error("Upload is outside this action".to_string()));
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
    Ok(claim.upload)
}

pub(super) async fn register_external_artifact(
    state: &UploadApplication,
    identity: ActionAttemptIdentity,
    uri: String,
    connection_name: String,
    spec: ArtifactRegistrationSpec,
) -> ActionApplicationResult<Value> {
    let action_match = startable_action_match(identity.clone());
    let attempt = matched_attempt_identity(&state.inner, identity).await?;
    let lab_id = action_run_lab_id(&state.inner, attempt.run_id).await?;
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
    let current_attempt = lock_typed_action_mutation_tx(&mut tx, &action_match).await?;
    let current_lab_id = typed_action_lab_id_tx(&mut tx, current_attempt.run_id).await?;
    if current_lab_id != lab_id {
        return Err(conflict_error(
            "Action artifact lab changed before persistence".to_string(),
        ));
    }
    let registration = athena_core_control_service::store::artifacts_write::ArtifactRegistration {
        lab_id: current_lab_id,
        run_id: Some(current_attempt.run_id),
        node_id: Some(current_attempt.node_id.clone()),
        producer_attempt_id: Some(current_attempt.execution_attempt_id),
        created_by: None,
        content_hash: None,
        size_bytes: None,
        name: spec.name,
        format: spec.format,
        mime_type: spec.mime_type,
        tags: spec.tags,
        metadata: spec.metadata,
        params_hash: None,
        code_sha: spec.code_sha,
        storage:
            athena_core_control_service::store::artifacts_write::ArtifactStorageRegistration::External {
                external_uri: uri,
                connection_name,
            },
    };
    let artifact_id = athena_core_control_service::store::artifacts_write::register_artifact_tx(
        &mut tx,
        Some(state.inner.store.authorization()),
        &registration,
    )
    .await
    .map_err(known_store_error)?
    .artifact_id;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(dispatched_store_mutation_error)?;
    serialized_artifact(state, artifact_id)
        .await
        .map_err(outcome_unknown_after_dispatch)
}

/// The staged-upload validation + promote flow shared with output uploads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ManagedFinalObjectState {
    Missing,
    Verified,
}

async fn probe_managed_final_object(
    data_plane: &DataPlaneState,
    client: &reqwest::Client,
    blob_key: &str,
    expected_hash: &str,
    expected_size: i64,
) -> ActionApplicationResult<ManagedFinalObjectState> {
    let managed_get = presigned_managed_internal_get_url(&data_plane, blob_key, 300)
        .await
        .map_err(|error| {
            known_dependency_error(
                crate::data_plane::signing_error_response(error),
                "managed object read signing",
            )
        })?;
    let managed_size = remote_head_public(client, &managed_get)
        .await
        .map_err(|error| {
            ApplicationError::known_from_status(
                StatusCode::BAD_GATEWAY,
                format!("managed check failed: {error}"),
            )
        })?;
    let Some(managed_size) = managed_size else {
        return Ok(ManagedFinalObjectState::Missing);
    };
    if managed_size >= 0 && managed_size != expected_size {
        return Err(ApplicationError::known_from_status(
            StatusCode::CONFLICT,
            format!(
                "Managed artifact final object has size {managed_size}, expected {expected_size}"
            ),
        ));
    }
    let final_hash = remote_sha256_public(client, &managed_get)
        .await
        .map_err(|error| {
            ApplicationError::known_from_status(
                StatusCode::BAD_GATEWAY,
                format!("final hash failed: {error}"),
            )
        })?;
    if final_hash != expected_hash {
        return Err(ApplicationError::known_from_status(
            StatusCode::CONFLICT,
            "Managed artifact final object already exists with different bytes".to_string(),
        ));
    }
    Ok(ManagedFinalObjectState::Verified)
}

pub(crate) async fn validate_staged_upload_application(
    data_plane: &DataPlaneState,
    client: &reqwest::Client,
    staging_key: &Option<String>,
    expected_hash: &str,
    expected_size: i64,
    mime_type: Option<&str>,
    blob_key: &str,
) -> ActionApplicationResult<()> {
    let Some(staging_key) = staging_key
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty())
    else {
        return Err(ApplicationError::known_from_status(
            StatusCode::CONFLICT,
            "Managed artifact upload has no staging key".to_string(),
        ));
    };
    let staging_get = presigned_managed_internal_get_url(&data_plane, staging_key, 300)
        .await
        .map_err(|error| {
            known_dependency_error(
                crate::data_plane::signing_error_response(error),
                "staged object read signing",
            )
        })?;
    let staging_size = remote_head_public(client, &staging_get)
        .await
        .map_err(|error| {
            ApplicationError::known_from_status(
                StatusCode::BAD_GATEWAY,
                format!("staging check failed: {error}"),
            )
        })?;
    let Some(staging_size) = staging_size else {
        return Err(ApplicationError::known_from_status(
            StatusCode::CONFLICT,
            "Managed artifact upload has no staged bytes".to_string(),
        ));
    };
    if staging_size >= 0 && staging_size != expected_size {
        return Err(ApplicationError::known_from_status(
            StatusCode::CONFLICT,
            format!(
                "Managed artifact upload size mismatch: expected {expected_size} bytes, got {staging_size}"
            ),
        ));
    }
    let actual_hash = remote_sha256_public(client, &staging_get)
        .await
        .map_err(|error| {
            ApplicationError::known_from_status(
                StatusCode::BAD_GATEWAY,
                format!("staging hash failed: {error}"),
            )
        })?;
    if actual_hash != expected_hash {
        return Err(ApplicationError::known_from_status(
            StatusCode::CONFLICT,
            format!(
                "Managed artifact upload hash mismatch: expected {expected_hash}, got {actual_hash}"
            ),
        ));
    }
    if probe_managed_final_object(data_plane, client, blob_key, expected_hash, expected_size)
        .await?
        == ManagedFinalObjectState::Missing
    {
        let (copy_url, copy_headers) =
            presigned_managed_copy(&data_plane, staging_key, blob_key, mime_type)
                .await
                .map_err(|response| {
                    known_dependency_error(response, "managed object promotion signing")
                })?;
        let mut request = client
            .put(&copy_url)
            .header(reqwest::header::CONTENT_LENGTH, "0")
            .body("");
        for (name, value) in &copy_headers {
            request = request.header(name, value);
        }
        let copy_response = request.send().await.map_err(|error| {
            ApplicationError::outcome_unknown_from_status(
                StatusCode::BAD_GATEWAY,
                format!("promote failed: {}", error.without_url()),
            )
        })?;
        if !copy_response.status().is_success() {
            return Err(ApplicationError::known_from_status(
                StatusCode::BAD_GATEWAY,
                format!("promote failed with {}", copy_response.status()),
            ));
        }
        let verified =
            probe_managed_final_object(data_plane, client, blob_key, expected_hash, expected_size)
                .await
                .map_err(outcome_unknown_after_dispatch)?;
        if verified != ManagedFinalObjectState::Verified {
            return Err(ApplicationError::outcome_unknown_from_status(
                StatusCode::BAD_GATEWAY,
                "Managed artifact promotion did not create the final object".to_string(),
            ));
        }
    }
    Ok(())
}

pub(crate) async fn validate_staged_upload(
    data_plane: &DataPlaneState,
    staging_key: &Option<String>,
    expected_hash: &str,
    expected_size: i64,
    mime_type: Option<&str>,
    blob_key: &str,
) -> Result<(), Response> {
    validate_staged_upload_application(
        data_plane,
        data_plane.managed_bulk_http_client(),
        staging_key,
        expected_hash,
        expected_size,
        mime_type,
        blob_key,
    )
    .await
    .map_err(IntoResponse::into_response)
}
