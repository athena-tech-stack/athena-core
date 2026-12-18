//! Endpoint bundle uploads and object-store serving on the authenticated inspector origin.

use athena_core_control::inspector_bundle::{
    self, CommitInspectorBundle, InspectorBundlePreparation, PrepareInspectorBundle,
};
use athena_core_control_service::store::{
    inspector_bundles as store, PgCoreControlStore, StoreError,
};
use athena_data_plane::StoreRole;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use futures_util::StreamExt;
use std::time::Duration;
use uuid::Uuid;

use crate::{
    auth::AuthConfig,
    data_plane::{self, DataPlaneState},
    edition::EditionExtension,
    ApplicationError,
};

#[derive(Clone)]
struct BundleState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    data_plane: DataPlaneState,
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    data_plane: DataPlaneState,
) -> Router {
    Router::new()
        .route("/api/compute/inspector-bundles/uploads", post(prepare))
        .route("/api/compute/inspector-bundles/commit", post(commit))
        .with_state(BundleState {
            store,
            auth,
            edition,
            data_plane,
        })
}

fn storage_error(error: StoreError) -> Response {
    ApplicationError::known_from_store_error(error).into_response()
}
fn remote_error(message: &str) -> Response {
    ApplicationError::known_unavailable("inspector_storage_unavailable", message).into_response()
}

async fn prepare(
    State(state): State<BundleState>,
    headers: HeaderMap,
    crate::ApiJson(request): crate::ApiJson<PrepareInspectorBundle>,
) -> Result<Json<InspectorBundlePreparation>, Response> {
    let principal =
        crate::auth::authenticate_compute_endpoint_principal(&state.store, &state.auth, &headers)
            .await
            .map_err(IntoResponse::into_response)?;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", principal.lab_id)
        .fetch_one(state.store.pool())
        .await
        .map_err(|error| storage_error(error.into()))?;
    let limits = state
        .edition
        .limits
        .team_limits(state.store.pool(), team_id)
        .await
        .map_err(|error| storage_error(StoreError::Internal(error.to_string())))?;
    let expiry = chrono::Utc::now()
        + chrono::Duration::seconds(
            i64::try_from(data_plane::managed_upload_url_expires_seconds(
                &state.data_plane,
            ))
            .map_err(|_| remote_error("invalid upload lifetime"))?
                + 300,
        );
    let upload = store::prepare_upload(
        state.store.pool(),
        principal.lab_id,
        principal.endpoint_id,
        &request,
        limits.storage_policy,
        expiry,
    )
    .await
    .map_err(storage_error)?;
    if upload.ready {
        return Ok(Json(InspectorBundlePreparation::Ready));
    }
    let (url, headers) = data_plane::presigned_role_create(
        &state.data_plane,
        StoreRole::InspectorBundle,
        &upload.storage_key,
        Some("application/octet-stream"),
    )
    .await?;
    Ok(Json(InspectorBundlePreparation::Upload {
        upload_id: upload.upload_id,
        url,
        headers: headers.into_iter().collect(),
    }))
}

async fn commit(
    State(state): State<BundleState>,
    headers: HeaderMap,
    crate::ApiJson(request): crate::ApiJson<CommitInspectorBundle>,
) -> Result<Json<serde_json::Value>, Response> {
    let principal =
        crate::auth::authenticate_compute_endpoint_principal(&state.store, &state.auth, &headers)
            .await
            .map_err(IntoResponse::into_response)?;
    let upload = store::claim_upload(
        state.store.pool(),
        principal.lab_id,
        principal.endpoint_id,
        &request,
    )
    .await
    .map_err(storage_error)?;
    if !upload.ready {
        let verified = tokio::time::timeout(
            Duration::from_secs(120),
            verify_upload(&state.data_plane, &upload),
        )
        .await
        .unwrap_or_else(|_| {
            Err(VerificationError::Storage(remote_error(
                "inspector bundle verification timed out",
            )))
        });
        match verified {
            Ok(manifest) => store::finish_upload(state.store.pool(), &upload, &manifest)
                .await
                .map_err(storage_error)?,
            Err(error) => {
                match &error {
                    VerificationError::Invalid(_) => {
                        store::reject_upload(state.store.pool(), &upload).await
                    }
                    VerificationError::Storage(_) => {
                        store::release_upload(state.store.pool(), &upload).await
                    }
                }
                .map_err(storage_error)?;
                return Err(match error {
                    VerificationError::Invalid(message) => ApplicationError::known_from_status(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        message,
                    )
                    .into_response(),
                    VerificationError::Storage(response) => response,
                });
            }
        }
    }
    Ok(Json(serde_json::json!({})))
}

enum VerificationError {
    Invalid(String),
    Storage(Response),
}

async fn verify_upload(
    data_plane: &DataPlaneState,
    upload: &store::BundleUpload,
) -> Result<inspector_bundle::InspectorBundleManifest, VerificationError> {
    use VerificationError::{Invalid, Storage};
    let url = data_plane::presigned_role_internal_get_url(
        data_plane,
        StoreRole::InspectorBundle,
        &upload.storage_key,
        180,
    )
    .await
    .map_err(|error| Storage(data_plane::signing_error_response(error)))?;
    let response = data_plane
        .managed_bulk_http_client()
        .get(url)
        .send()
        .await
        .map_err(|_| Storage(remote_error("inspector object read failed")))?;
    if response.status() != StatusCode::OK {
        return Err(Storage(remote_error("inspector object read failed")));
    }
    if response
        .content_length()
        .is_some_and(|length| length != upload.size_bytes as u64)
    {
        return Err(Invalid("inspector bundle size mismatch".into()));
    }
    let mut verifier = inspector_bundle::InspectorBundleVerifier::default();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| Storage(remote_error("inspector object read failed")))?;
        if verifier.size_bytes().saturating_add(chunk.len() as u64) > upload.size_bytes as u64 {
            return Err(Invalid("inspector bundle exceeds its admitted size".into()));
        }
        verifier.update(&chunk).map_err(Invalid)?;
    }
    let verified = verifier.finish().map_err(Invalid)?;
    if verified.size_bytes != upload.size_bytes as u64 || verified.revision != upload.revision {
        return Err(Invalid("inspector bundle checksum or size mismatch".into()));
    }
    Ok(verified.manifest)
}

pub async fn serve_asset(
    control: &PgCoreControlStore,
    data_plane: &DataPlaneState,
    lab_id: Uuid,
    binding_id: Uuid,
    package: &str,
    revision: &str,
    path: &str,
) -> Response {
    let (key, asset) =
        match store::asset_descriptor(control.pool(), lab_id, binding_id, package, revision, path)
            .await
        {
            Ok(Some(value)) => value,
            Ok(None) => return StatusCode::NOT_FOUND.into_response(),
            Err(error) => return storage_error(error),
        };
    if asset.size_bytes == 0 {
        return (
            [(
                axum::http::header::CONTENT_TYPE,
                inspector_bundle::content_type(path),
            )],
            Vec::<u8>::new(),
        )
            .into_response();
    }
    let url = match data_plane::presigned_role_internal_get_url(
        data_plane,
        StoreRole::InspectorBundle,
        &key,
        60,
    )
    .await
    {
        Ok(url) => url,
        Err(error) => return data_plane::signing_error_response(error),
    };
    let response = match data_plane
        .managed_http_client()
        .get(url)
        .header(
            axum::http::header::RANGE,
            format!(
                "bytes={}-{}",
                asset.offset,
                asset.offset + asset.size_bytes - 1
            ),
        )
        .send()
        .await
    {
        Ok(response) if response.status() == StatusCode::PARTIAL_CONTENT => response,
        _ => return remote_error("inspector asset range read failed"),
    };
    let expected_range = format!(
        "bytes {}-{}/",
        asset.offset,
        asset.offset + asset.size_bytes - 1
    );
    if response.content_length() != Some(asset.size_bytes)
        || !response
            .headers()
            .get(axum::http::header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|range| range.starts_with(&expected_range))
    {
        return remote_error("inspector asset range does not match its registered bytes");
    }
    let mut result = (
        [
            (
                axum::http::header::CONTENT_TYPE,
                inspector_bundle::content_type(path),
            ),
            (axum::http::header::CACHE_CONTROL, "private, max-age=300"),
        ],
        axum::body::Body::from_stream(response.bytes_stream()),
    )
        .into_response();
    if let Ok(length) = asset.size_bytes.to_string().parse() {
        result
            .headers_mut()
            .insert(axum::http::header::CONTENT_LENGTH, length);
    }
    result
}

pub async fn sweep(
    control: &PgCoreControlStore,
    data_plane: &DataPlaneState,
) -> Result<u64, StoreError> {
    use crate::storage_cleanup::{process_page, storage_cleanup_store_operation as bounded};
    let candidates = bounded(store::cleanup_candidates(
        control.pool(),
        chrono::Utc::now(),
        32,
    ))
    .await?;
    let results = process_page(
        "inspector_bundles",
        candidates,
        |(lab_id, revision)| async move {
            let Some(claim) =
                bounded(store::claim_cleanup(control.pool(), lab_id, &revision)).await?
            else {
                return Ok(0_u64);
            };
            delete_object(data_plane, &claim.storage_key).await?;
            bounded(store::finish_cleanup(control.pool(), &claim)).await?;
            Ok(1_u64)
        },
    )
    .await;
    Ok(results.into_iter().sum())
}

async fn delete_object(data_plane: &DataPlaneState, key: &str) -> Result<(), StoreError> {
    let url =
        data_plane::presigned_role_internal_delete(data_plane, StoreRole::InspectorBundle, key)
            .await
            .map_err(|_| StoreError::Internal("inspector deletion signing failed".into()))?;
    let response = data_plane
        .managed_http_client()
        .delete(url)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .map_err(|_| StoreError::Internal("inspector storage deletion failed".into()))?;
    if !response.status().is_success() && response.status() != StatusCode::NOT_FOUND {
        return Err(StoreError::Internal(
            "inspector storage deletion failed".into(),
        ));
    }
    Ok(())
}
