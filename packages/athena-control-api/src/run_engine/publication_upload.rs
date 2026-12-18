//! Engine JSON uploads use the ordinary reservation, promotion, and consumption
//! lifecycle. Output publication consumes the upload in its ownership transaction;
//! interrupted publications leave reservations for the existing cleanup sweeper.

use super::{PublicationServices, PublishError, RunEngineError};
use athena_core_control_service::store::{
    artifacts_write::{self, ArtifactUploadOwner, UploadSessionCreate},
    ExecutionOutputOwner, PgCoreControlStore, StoreError,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

fn storage_error(status: reqwest::StatusCode, message: String) -> PublishError {
    if crate::data_plane::http_error::is_transient_status(status) {
        PublishError::Infrastructure(RunEngineError::TransientStorageOperation(message))
    } else {
        PublishError::known(message)
    }
}

fn upload_identity(request_id: &str, path: &str, digest: &str) -> Uuid {
    let hash = Sha256::digest(
        serde_json::to_vec(&("engine-json-upload", request_id, path, digest))
            .expect("string tuple serializes"),
    );
    uuid::Builder::from_custom_bytes(hash[..16].try_into().expect("16-byte prefix")).into_uuid()
}

pub(super) async fn publish_json(
    services: &PublicationServices<'_>,
    store: &PgCoreControlStore,
    owner: ExecutionOutputOwner,
    lab_id: Uuid,
    run_id: Uuid,
    request_id: &str,
    spill: &crate::execution_value_budget::JsonSpill,
) -> Result<Uuid, PublishError> {
    let upload_id = upload_identity(request_id, &spill.path, &spill.blob.content_digest);
    let owner = match owner {
        ExecutionOutputOwner::Attempt(id) => ArtifactUploadOwner::Attempt(id),
        ExecutionOutputOwner::Run => ArtifactUploadOwner::Run(run_id),
    };
    let mut tx = store.begin_run_mutation(run_id).await?;
    let upload = artifacts_write::reserve_upload_session_tx(
        &mut tx,
        Some(store.authorization()),
        &UploadSessionCreate {
            upload_id,
            lab_id,
            content_hash: spill.blob.content_digest.clone(),
            size_bytes: i64::try_from(spill.bytes.len())
                .map_err(|_| PublishError::known("JSON value is too large"))?,
            mime_type: spill.blob.media_type.clone(),
            owner,
        },
        services.storage_policy,
    )
    .await?;
    tx.commit().await.map_err(StoreError::from)?;
    if upload.status == "pending" {
        let (url, headers, _) = crate::data_plane::presigned_managed_internal_put(
            services.data_plane,
            upload
                .staging_key
                .as_deref()
                .expect("reserved upload has staging key"),
            upload.mime_type.as_deref(),
        )
        .await
        .map_err(|error| match error {
            athena_data_plane::SigningError::Transient(message) => {
                PublishError::Infrastructure(RunEngineError::TransientStorageOperation(message))
            }
            error => PublishError::known(error.to_string()),
        })?;
        let mut request = services.data_plane.managed_bulk_http_client().put(url);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let response = request
            .body(spill.bytes.clone())
            .send()
            .await
            .map_err(|error| {
                let transient = crate::data_plane::http_error::is_transient_transport(&error);
                let message = error.without_url().to_string();
                if transient {
                    PublishError::Infrastructure(RunEngineError::TransientStorageOperation(message))
                } else {
                    PublishError::known(message)
                }
            })?;
        if !response.status().is_success() {
            return Err(storage_error(
                response.status(),
                format!("Engine value upload failed with {}", response.status()),
            ));
        }
    }
    let mut tx = store.begin_run_mutation(run_id).await?;
    let claim = artifacts_write::claim_upload_promotion_tx(
        &mut tx,
        Some(store.authorization()),
        upload_id,
        owner,
    )
    .await?;
    tx.commit().await.map_err(StoreError::from)?;
    if claim.promotion_required {
        crate::compute_actions::validate_staged_upload_application(
            services.data_plane,
            services.data_plane.managed_bulk_http_client(),
            &claim.upload.staging_key,
            &claim.upload.expected_content_hash,
            claim.upload.expected_size_bytes,
            claim.upload.mime_type.as_deref(),
            &claim.upload.blob_key,
        )
        .await
        .map_err(|error| {
            if error.failure.retryable {
                PublishError::Infrastructure(RunEngineError::TransientStorageOperation(
                    error.failure.message,
                ))
            } else {
                PublishError::known(error.failure.message)
            }
        })?;
        let mut tx = store.begin_run_mutation(run_id).await?;
        artifacts_write::complete_upload_promotion_tx(
            &mut tx,
            Some(store.authorization()),
            upload_id,
            owner,
            claim.claim_id.expect("promotion claim"),
            &claim.upload,
        )
        .await?;
        tx.commit().await.map_err(StoreError::from)?;
    }
    Ok(upload_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_reuse_exact_upload_identity() {
        assert_eq!(
            upload_identity("request", "/a", "hash"),
            upload_identity("request", "/a", "hash")
        );
        assert_ne!(
            upload_identity("request", "/a", "hash"),
            upload_identity("request", "/b", "hash")
        );
        assert_ne!(
            upload_identity("request", "/a", "hash"),
            upload_identity("other", "/a", "hash")
        );
        assert_ne!(
            upload_identity("request", "/a", "hash"),
            upload_identity("request", "/a", "changed")
        );
    }
}
