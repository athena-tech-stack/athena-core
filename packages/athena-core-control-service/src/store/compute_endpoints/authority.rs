//! Current owner authority for every enrolled endpoint, independent of enrollment mode.

use super::super::{authorization::AuthorizationService, StoreError};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

pub async fn require_endpoint_use(
    pool: &PgPool,
    authorization: &AuthorizationService,
    endpoint_id: Uuid,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    require_endpoint_use_tx(&mut tx, authorization, endpoint_id).await?;
    tx.commit().await?;
    Ok(())
}

/// Acquire user/membership/pool authority before callers lock endpoint or work rows.
/// Endpoint ownership is immutable; enrollment and continued use share the same
/// interactive authorization boundary.
pub async fn require_endpoint_use_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    endpoint_id: Uuid,
) -> Result<(), StoreError> {
    let endpoint = sqlx::query!(
        "SELECT compute_pool_id, compute_identity_id, enrolled_by_user_id \
         FROM compute_endpoints WHERE id = $1 AND revoked_at IS NULL AND status <> 'revoked'",
        endpoint_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Forbidden("Compute endpoint is not active".into()))?;
    match (endpoint.compute_identity_id, endpoint.enrolled_by_user_id) {
        (Some(identity_id), None) => {
            super::super::compute_identities::require_identity_use_tx(
                tx,
                authorization,
                identity_id,
            )
            .await
        }
        (None, Some(user_id)) => {
            require_interactive_pool_use_tx(tx, authorization, endpoint.compute_pool_id, user_id)
                .await
        }
        _ => Err(StoreError::Forbidden(
            "Compute endpoint has no valid owner".into(),
        )),
    }
}

pub(super) async fn require_interactive_pool_use_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    pool_id: Uuid,
    user_id: Uuid,
) -> Result<(), StoreError> {
    let lab_id = sqlx::query_scalar!("SELECT lab_id FROM compute_pools WHERE id = $1", pool_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| StoreError::Forbidden("Compute pool is not available".into()))?;
    // Preserve the user -> membership -> pool lock order used by identity admission.
    sqlx::query_scalar!(
        "SELECT id FROM users WHERE id = $1 AND is_active FOR SHARE",
        user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Forbidden("Compute endpoint owner is inactive".into()))?;
    super::super::authorization::authorize_lab_role_tx(
        &mut **tx,
        authorization,
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageCompute,
    )
    .await?;
    sqlx::query_scalar!(
        "SELECT id FROM compute_pools WHERE id = $1 AND \
         (scope = 'lab' OR owner_user_id = $2) AND retired_at IS NULL FOR SHARE",
        pool_id,
        user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Forbidden("Compute pool is not available to this owner".into()))?;
    Ok(())
}
