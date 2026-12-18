use athena_core_control_service::store::{artifacts_write::ArtifactDeletePlan, StoreError};
use athena_data_plane::StoreRole;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::Response,
    Json,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    authenticate, error_response, known_store_error, require_lab_access, ArtifactsWriteState,
};
use crate::data_plane::{presigned_role_internal_delete, DataPlaneState};
use crate::ApplicationError;
use athena_core_control_service::store::PgCoreControlStore;

const MANAGED_GC_PENDING: &str = "Managed artifact bytes remain queued for garbage collection.";

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ArtifactDeleteQuery {}

#[derive(Debug, Serialize)]
pub(super) struct ArtifactDeletePreviewResponse {
    artifact_id: Uuid,
    execution_outputs_to_tombstone: u32,
    managed_bytes_to_delete: i64,
    managed_bytes_shared: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct ArtifactDeleteResponse {
    artifact_id: Uuid,
    artifact_deleted: bool,
    execution_outputs_tombstoned: u32,
    managed_bytes_deleted: i64,
    managed_bytes_shared: bool,
    warnings: Vec<String>,
}

fn managed_gc_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("static managed-GC HTTP client configuration is valid")
}

async fn artifact_lab_id(
    store: &PgCoreControlStore,
    artifact_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    sqlx::query_scalar!("SELECT lab_id FROM artifacts WHERE id = $1", artifact_id)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| ApplicationError::known_from_store_error(StoreError::from(error)))?
        .ok_or_else(|| {
            ApplicationError::known_from_status(
                StatusCode::NOT_FOUND,
                format!("Artifact {artifact_id} not found"),
            )
        })
}

async fn authorize_delete(
    state: &ArtifactsWriteState,
    headers: &HeaderMap,
    artifact_id: Uuid,
) -> Result<(Uuid, Uuid), Response> {
    let user_id = authenticate(state, headers).await?;
    let lab_id = artifact_lab_id(&state.store, artifact_id)
        .await
        .map_err(axum::response::IntoResponse::into_response)?;
    require_lab_access(
        state,
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageArtifacts,
    )
    .await?;
    Ok((user_id, lab_id))
}

async fn reclaim_managed_blob(
    store: &PgCoreControlStore,
    data_plane: &DataPlaneState,
    plan: &ArtifactDeletePlan,
) -> i64 {
    let Some(content_hash) = plan
        .managed_content_hash
        .as_deref()
        .filter(|content_hash| !content_hash.is_empty())
    else {
        return 0;
    };
    let claim = athena_core_control_service::store::artifacts_write::claim_managed_blob_gc(
        store.pool(),
        plan.lab_id,
        content_hash,
    )
    .await;
    let claim = match claim {
        Ok(claim) => claim,
        Err(error) => {
            tracing::warn!(
                artifact_id = %plan.artifact_id,
                lab_id = %plan.lab_id,
                error = %error,
                "managed artifact GC claim failed after relational deletion"
            );
            return 0;
        }
    };
    let Some(claim) = claim else {
        return 0;
    };

    let Ok(delete_url) =
        presigned_role_internal_delete(data_plane, StoreRole::ManagedArtifact, &claim.blob_key)
            .await
    else {
        return 0;
    };
    let Ok(response) = managed_gc_http_client().delete(delete_url).send().await else {
        return 0;
    };
    if !(response.status().is_success() || response.status() == reqwest::StatusCode::NOT_FOUND) {
        return 0;
    }
    match athena_core_control_service::store::artifacts_write::complete_managed_blob_gc(
        store.pool(),
        &claim,
    )
    .await
    {
        Ok(true) => claim.size_bytes,
        Ok(false) => 0,
        Err(error) => {
            tracing::warn!(
                artifact_id = %plan.artifact_id,
                lab_id = %plan.lab_id,
                error = %error,
                "managed artifact GC completion failed after object deletion"
            );
            0
        }
    }
}

pub(super) async fn preview(
    State(state): State<ArtifactsWriteState>,
    headers: HeaderMap,
    crate::ApiPath(artifact_id): crate::ApiPath<Uuid>,
) -> Result<Json<ArtifactDeletePreviewResponse>, Response> {
    let (_, authorized_lab_id) = authorize_delete(&state, &headers, artifact_id).await?;
    let plan = athena_core_control_service::store::artifacts_write::preview_artifact_delete(
        state.store.pool(),
        artifact_id,
    )
    .await
    .map_err(known_store_error)?;
    if plan.lab_id != authorized_lab_id {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Artifact ownership changed during delete preview".to_string(),
        ));
    }
    Ok(Json(ArtifactDeletePreviewResponse {
        artifact_id,
        execution_outputs_to_tombstone: plan.execution_outputs_to_tombstone,
        managed_bytes_to_delete: plan.managed_bytes_to_delete,
        managed_bytes_shared: plan.managed_bytes_shared,
    }))
}

/// Delete Athena's artifact record and tombstone linked outputs. External
/// artifacts are references only; this route never mutates their source URI.
pub(super) async fn delete_artifact(
    State(state): State<ArtifactsWriteState>,
    headers: HeaderMap,
    crate::ApiPath(artifact_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(_query): crate::ApiQuery<ArtifactDeleteQuery>,
) -> Result<Json<ArtifactDeleteResponse>, Response> {
    let user_id = authenticate(&state, &headers).await?;
    delete_artifact_for_user(&state.store, &state.data_plane, user_id, artifact_id)
        .await
        .map(Json)
        .map_err(axum::response::IntoResponse::into_response)
}

/// Agent operations are restricted to the selected Lab, even if the user can
/// manage artifacts in other Labs.
pub(crate) async fn delete_artifact_in_lab_for_user(
    store: &PgCoreControlStore,
    data_plane: &DataPlaneState,
    user_id: Uuid,
    lab_id: Uuid,
    artifact_id: Uuid,
) -> Result<ArtifactDeleteResponse, ApplicationError> {
    if artifact_lab_id(store, artifact_id).await? != lab_id {
        return Err(ApplicationError::known_from_status(
            StatusCode::NOT_FOUND,
            "Artifact not found",
        ));
    }
    delete_artifact_for_user(store, data_plane, user_id, artifact_id).await
}

/// Shared HTTP and agent deletion, including managed-byte reclamation.
async fn delete_artifact_for_user(
    store: &PgCoreControlStore,
    data_plane: &DataPlaneState,
    user_id: Uuid,
    artifact_id: Uuid,
) -> Result<ArtifactDeleteResponse, ApplicationError> {
    let deleted = athena_core_control_service::store::artifacts_write::delete_artifact_as_user(
        store.pool(),
        store.authorization(),
        artifact_id,
        "artifact_deleted",
        user_id,
    )
    .await
    .map_err(ApplicationError::from_dispatched_store_mutation)?;
    let managed_bytes_deleted = reclaim_managed_blob(store, data_plane, &deleted.plan).await;

    let mut warnings = Vec::new();
    if deleted.plan.managed_bytes_to_delete > 0 && managed_bytes_deleted == 0 {
        warnings.push(MANAGED_GC_PENDING.to_string());
    }

    Ok(ArtifactDeleteResponse {
        artifact_id,
        artifact_deleted: true,
        execution_outputs_tombstoned: deleted.execution_outputs_tombstoned,
        managed_bytes_deleted,
        managed_bytes_shared: deleted.plan.managed_bytes_shared && managed_bytes_deleted == 0,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use axum::{extract::Query, http::Uri};
    use serde_json::json;

    use super::*;

    #[test]
    fn delete_accepts_no_query_parameters() {
        Query::<ArtifactDeleteQuery>::try_from_uri(
            &"/api/artifacts/00000000-0000-0000-0000-000000000000"
                .parse::<Uri>()
                .expect("URI"),
        )
        .expect("query defaults");

        assert!(Query::<ArtifactDeleteQuery>::try_from_uri(
            &"/api/artifacts/00000000-0000-0000-0000-000000000000?remote_delete=true"
                .parse::<Uri>()
                .expect("URI"),
        )
        .is_err());
        assert!(Query::<ArtifactDeleteQuery>::try_from_uri(
            &"/api/artifacts/00000000-0000-0000-0000-000000000000?unexpected=true"
                .parse::<Uri>()
                .expect("URI"),
        )
        .is_err());
    }

    #[test]
    fn preview_contract_has_exact_canonical_fields() {
        let value = serde_json::to_value(ArtifactDeletePreviewResponse {
            artifact_id: Uuid::nil(),
            execution_outputs_to_tombstone: 2,
            managed_bytes_to_delete: 42,
            managed_bytes_shared: false,
        })
        .expect("serialize");
        assert_eq!(
            value,
            json!({
                "artifact_id": Uuid::nil(),
                "execution_outputs_to_tombstone": 2,
                "managed_bytes_to_delete": 42,
                "managed_bytes_shared": false,
            })
        );
    }

    #[test]
    fn result_contract_has_exact_canonical_fields() {
        let value = serde_json::to_value(ArtifactDeleteResponse {
            artifact_id: Uuid::nil(),
            artifact_deleted: true,
            execution_outputs_tombstoned: 2,
            managed_bytes_deleted: 42,
            managed_bytes_shared: false,
            warnings: vec![],
        })
        .expect("serialize");
        assert_eq!(
            value,
            json!({
                "artifact_id": Uuid::nil(),
                "artifact_deleted": true,
                "execution_outputs_tombstoned": 2,
                "managed_bytes_deleted": 42,
                "managed_bytes_shared": false,
                "warnings": [],
            })
        );
    }
}
