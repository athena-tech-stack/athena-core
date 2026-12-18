//! Staged Run input bytes use the existing managed-upload lifecycle. Launch
//! consumes the reservation into Run input lineage; abandoned staging expires
//! through the ordinary upload sweeper.
use super::*;
use crate::data_plane::ArtifactTransferAudience;
use athena_core_control::logical_value::BlobRef;
use athena_core_control_service::store::artifacts_write::{
    self, ArtifactUploadOwner, UploadSessionCreate,
};

pub(crate) struct RunInputUploadTarget {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub expires_at: String,
}

fn validate_blob(blob: &BlobRef) -> Result<Uuid, ApplicationError> {
    LogicalValue::BlobRef(blob.clone())
        .validate("input upload")
        .map_err(|error| ApplicationError::known_invalid("invalid_upload", "value", error))?;
    if !matches!(blob.codec.as_deref(), Some("json" | "pickle" | "bytes")) {
        return Err(ApplicationError::known_invalid(
            "invalid_codec",
            "value.codec",
            "Input upload codec must be json, pickle, or bytes",
        ));
    }
    Uuid::parse_str(&blob.blob_id).map_err(|_| {
        ApplicationError::known_invalid(
            "invalid_upload",
            "value.blob_id",
            "Input upload identity must be a UUID",
        )
    })
}

async fn fence_upload_action(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    caller: &RunCaller,
) -> Result<(), ApplicationError> {
    match caller {
        RunCaller::Action { action_match } => {
            athena_core_control_service::store::action_fence::lock_current_action_attempt_tx(
                tx,
                action_match,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?
            .ok_or_else(|| {
                ApplicationError::known_forbidden("Action attempt is no longer current")
            })?;
        }
        RunCaller::McpRepl(scope) => {
            scope
                .lock_tx(tx)
                .await
                .map_err(ApplicationError::known_from_store_error)?;
        }
        _ => {}
    }
    Ok(())
}

impl RunApplication {
    async fn input_upload_authority(
        &self,
        caller: &RunCaller,
        lab_id: Option<Uuid>,
    ) -> Result<
        (
            LaunchAuthority,
            ArtifactUploadOwner,
            ArtifactTransferAudience,
        ),
        ApplicationError,
    > {
        let authority = launch::launch_authority(&self.store, caller, lab_id).await?;
        let (owner, audience) = match caller {
            RunCaller::Human { user_id }
            | RunCaller::McpRepl(
                athena_core_control_service::store::session_api_authority::McpReplScope {
                    user_id,
                    ..
                },
            ) => (
                ArtifactUploadOwner::User(*user_id),
                ArtifactTransferAudience::Public,
            ),
            RunCaller::ApiCredential(cred) => (
                ArtifactUploadOwner::User(cred.created_by_user_id),
                ArtifactTransferAudience::Public,
            ),
            RunCaller::ManagedAgent(agent) => (
                ArtifactUploadOwner::User(agent.owner_user_id),
                ArtifactTransferAudience::Public,
            ),
            RunCaller::Action { action_match } => {
                let attempt = self
                    .store
                    .match_action_attempt(action_match.clone())
                    .await
                    .map_err(ApplicationError::known_from_store_error)?
                    .attempt
                    .ok_or_else(|| {
                        ApplicationError::known_forbidden("Action attempt is no longer current")
                    })?;
                (
                    ArtifactUploadOwner::Attempt(attempt.execution_attempt_id),
                    crate::compute_actions::artifact_transfer_audience(attempt.execution_backend)?,
                )
            }
        };
        Ok((authority, owner, audience))
    }

    pub(crate) async fn prepare_run_input_upload(
        &self,
        caller: &RunCaller,
        lab_id: Option<Uuid>,
        blob: &BlobRef,
    ) -> Result<Option<RunInputUploadTarget>, ApplicationError> {
        let upload_id = validate_blob(blob)?;
        let (authority, owner, audience) = self.input_upload_authority(caller, lab_id).await?;
        let team_id =
            sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", authority.lab_id)
                .fetch_one(self.store.pool())
                .await
                .map_err(StoreError::from)
                .map_err(ApplicationError::known_from_store_error)?;
        let policy = self
            .launch_services
            .edition
            .limits
            .team_limits(self.store.pool(), team_id)
            .await
            .map_err(ApplicationError::known_from_store_error)?
            .storage_policy;
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        fence_upload_action(&mut tx, caller).await?;
        let upload = artifacts_write::reserve_upload_session_tx(
            &mut tx,
            Some(self.store.authorization()),
            &UploadSessionCreate {
                upload_id,
                lab_id: authority.lab_id,
                content_hash: blob.content_digest.clone(),
                size_bytes: i64::try_from(blob.size_bytes).map_err(|_| {
                    ApplicationError::known_invalid(
                        "invalid_size",
                        "value.size_bytes",
                        "Input is too large",
                    )
                })?,
                mime_type: blob.media_type.clone(),
                owner,
            },
            policy,
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        if upload.status != "pending" {
            return Ok(None);
        }
        let (url, headers, expires_at) = crate::data_plane::presigned_managed_transfer_put(
            &self.data_plane,
            upload
                .staging_key
                .as_deref()
                .expect("prepared upload staging key"),
            blob.media_type.as_deref(),
            audience,
        )
        .await
        .map_err(|response| {
            ApplicationError::known_from_status(response.status(), "Input upload signing failed")
        })?;
        Ok(Some(RunInputUploadTarget {
            url,
            headers,
            expires_at,
        }))
    }

    pub(crate) async fn commit_run_input_upload(
        &self,
        caller: &RunCaller,
        lab_id: Option<Uuid>,
        blob: &BlobRef,
    ) -> Result<(), ApplicationError> {
        let upload_id = validate_blob(blob)?;
        let (authority, owner, _) = self.input_upload_authority(caller, lab_id).await?;
        let claim = artifacts_write::claim_upload_promotion(
            self.store.pool(),
            Some(self.store.authorization()),
            upload_id,
            owner,
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
        if claim.upload.lab_id != authority.lab_id
            || claim.upload.expected_content_hash != blob.content_digest
            || u64::try_from(claim.upload.expected_size_bytes).ok() != Some(blob.size_bytes)
            || claim.upload.mime_type != blob.media_type
        {
            return Err(ApplicationError::known_forbidden(
                "Input upload does not match its reservation",
            ));
        }
        if claim.promotion_required {
            crate::compute_actions::validate_staged_upload_application(
                &self.data_plane,
                self.data_plane.managed_bulk_http_client(),
                &claim.upload.staging_key,
                &claim.upload.expected_content_hash,
                claim.upload.expected_size_bytes,
                claim.upload.mime_type.as_deref(),
                &claim.upload.blob_key,
            )
            .await?;
            let mut tx = self
                .store
                .pool()
                .begin()
                .await
                .map_err(StoreError::from)
                .map_err(ApplicationError::known_from_store_error)?;
            fence_upload_action(&mut tx, caller).await?;
            artifacts_write::complete_upload_promotion_tx(
                &mut tx,
                Some(self.store.authorization()),
                upload_id,
                owner,
                claim.claim_id.expect("promotion claim"),
                &claim.upload,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?;
            tx.commit()
                .await
                .map_err(StoreError::from)
                .map_err(ApplicationError::known_from_store_error)?;
        }
        Ok(())
    }
}

pub(super) async fn validate_input_upload_metadata(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    inputs: &BTreeMap<String, RuntimeInput>,
) -> Result<(), ApplicationError> {
    fn collect_value<'a>(value: &'a LogicalValue, blobs: &mut Vec<&'a BlobRef>) {
        match value {
            LogicalValue::BlobRef(blob) => blobs.push(blob),
            LogicalValue::List(items) => items.iter().for_each(|item| collect_value(item, blobs)),
            LogicalValue::Object(fields) => fields
                .iter()
                .for_each(|field| collect_value(&field.value, blobs)),
            _ => {}
        }
    }
    fn collect<'a>(input: &'a RuntimeInput, blobs: &mut Vec<&'a BlobRef>) {
        match input {
            RuntimeInput::NewValue(value) => collect_value(value, blobs),
            RuntimeInput::List(items) => items.iter().for_each(|item| collect(item, blobs)),
            RuntimeInput::Object(fields) => {
                fields.iter().for_each(|(_, item)| collect(item, blobs))
            }
            RuntimeInput::ExistingExecutionOutput(_) => {}
        }
    }
    let mut blobs = Vec::new();
    for input in inputs.values() {
        collect(input, &mut blobs);
    }
    for blob in blobs {
        let id = validate_blob(blob)?;
        let upload = sqlx::query!("SELECT lab_id, expected_content_hash, expected_size_bytes, mime_type, status FROM artifact_uploads WHERE id = $1", id)
            .fetch_optional(store.pool()).await.map_err(StoreError::from).map_err(ApplicationError::known_from_store_error)?
            .ok_or_else(|| ApplicationError::known_not_found("ArtifactUpload", id))?;
        if upload.lab_id != lab_id
            || upload.expected_content_hash != blob.content_digest
            || u64::try_from(upload.expected_size_bytes).ok() != Some(blob.size_bytes)
            || upload.mime_type != blob.media_type
            || !matches!(upload.status.as_str(), "uploaded" | "reused" | "finalized")
        {
            return Err(ApplicationError::known_forbidden(
                "Run input bytes do not match a ready upload",
            ));
        }
    }
    Ok(())
}
