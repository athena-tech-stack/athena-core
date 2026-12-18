//! Authorized compute-pool operations shared by HTTP and model tools.

use super::{empty_object, normalized_name};
use crate::ApplicationError;
use athena_core_control::LabAction;
use athena_core_control_service::store::compute_pools::{
    compute_pool_retirement_readiness, create_compute_pool, list_compute_pools,
    retire_compute_pool, update_compute_pool_metadata, ComputePoolRow, CreateComputePool,
};
use athena_core_control_service::store::{lab_access::require_lab_access, PgCoreControlStore};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreatePoolBody {
    pub scope: String,
    pub name: String,
    #[serde(default = "empty_object")]
    pub metadata: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpdatePoolBody {
    pub metadata: Value,
}

async fn authorize(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<(), ApplicationError> {
    require_lab_access(store.pool(), store.authorization(), lab_id, user_id, action)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    Ok(())
}

pub(crate) async fn list_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<Vec<ComputePoolRow>, ApplicationError> {
    authorize(store, lab_id, user_id, LabAction::ViewCompute).await?;
    list_compute_pools(store.pool(), lab_id, user_id)
        .await
        .map_err(ApplicationError::known_from_store_error)
}

pub(crate) async fn inspect_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    offset: i64,
    limit: i64,
) -> Result<(Vec<ComputePoolRow>, usize), ApplicationError> {
    authorize(store, lab_id, user_id, LabAction::ViewCompute).await?;
    athena_core_control_service::store::compute_pools::inspect_compute_pools(
        store.pool(),
        lab_id,
        user_id,
        offset,
        limit,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)
}

pub(super) async fn visible_pool_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
) -> Result<ComputePoolRow, ApplicationError> {
    list_compute_pools(store.pool(), lab_id, user_id)
        .await
        .map_err(ApplicationError::known_from_store_error)?
        .into_iter()
        .find(|pool| pool.id == compute_pool_id)
        .ok_or_else(|| ApplicationError::known_not_found("Compute pool", compute_pool_id))
}

fn validate_metadata(metadata: &Value) -> Result<(), ApplicationError> {
    if !metadata.is_object() {
        return Err(ApplicationError::known_from_status(
            StatusCode::BAD_REQUEST,
            "Compute pool metadata must be an object",
        ));
    }
    Ok(())
}

pub(crate) async fn create_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    body: CreatePoolBody,
) -> Result<ComputePoolRow, ApplicationError> {
    authorize(store, lab_id, user_id, LabAction::ManageCompute).await?;
    if body.scope != "personal" && body.scope != "lab" {
        return Err(ApplicationError::known_from_status(
            StatusCode::BAD_REQUEST,
            "Compute pool scope must be personal or lab",
        ));
    }
    validate_metadata(&body.metadata)?;
    let name = normalized_name(&body.name, "Compute pool")?;
    create_compute_pool(
        store.pool(),
        store.authorization(),
        CreateComputePool {
            lab_id,
            scope: body.scope,
            name,
            metadata: body.metadata,
            user_id,
        },
    )
    .await
    .map_err(ApplicationError::from_dispatched_store_mutation)
}

pub(crate) async fn update_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
    body: UpdatePoolBody,
) -> Result<ComputePoolRow, ApplicationError> {
    authorize(store, lab_id, user_id, LabAction::ManageCompute).await?;
    visible_pool_for_user(store, lab_id, user_id, compute_pool_id).await?;
    validate_metadata(&body.metadata)?;
    update_compute_pool_metadata(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        compute_pool_id,
        body.metadata,
    )
    .await
    .map_err(ApplicationError::from_dispatched_store_mutation)
}

pub(crate) async fn delete_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
) -> Result<(), ApplicationError> {
    authorize(store, lab_id, user_id, LabAction::ManageCompute).await?;
    retire_compute_pool(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        compute_pool_id,
    )
    .await
    .map_err(ApplicationError::from_dispatched_store_mutation)?;
    crate::compute_notifications::publish_compute_status(runtime, lab_id, compute_pool_id, None);
    crate::run_engine::wake_scheduler(runtime);
    Ok(())
}

#[derive(Debug, Serialize)]
pub(crate) struct RetirementReadiness {
    can_retire: bool,
    active_or_queued_attempt_count: i64,
    active_endpoint_count: i64,
}

pub(crate) async fn readiness_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
) -> Result<RetirementReadiness, ApplicationError> {
    authorize(store, lab_id, user_id, LabAction::ManageCompute).await?;
    let readiness =
        compute_pool_retirement_readiness(store.pool(), lab_id, user_id, compute_pool_id)
            .await
            .map_err(ApplicationError::known_from_store_error)?;
    Ok(RetirementReadiness {
        can_retire: readiness.can_retire(),
        active_or_queued_attempt_count: readiness.active_or_queued_attempt_count,
        active_endpoint_count: readiness.active_endpoint_count,
    })
}

#[derive(Debug, Serialize)]
pub(crate) struct PoolDetail {
    pool: ComputePoolRow,
    retirement_readiness: RetirementReadiness,
}

pub(crate) async fn get_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
) -> Result<PoolDetail, ApplicationError> {
    let retirement_readiness = readiness_for_user(store, lab_id, user_id, compute_pool_id).await?;
    let pool = visible_pool_for_user(store, lab_id, user_id, compute_pool_id).await?;
    Ok(PoolDetail {
        pool,
        retirement_readiness,
    })
}
