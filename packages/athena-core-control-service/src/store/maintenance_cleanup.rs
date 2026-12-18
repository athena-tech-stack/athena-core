//! Store-owned periodic cleanup and retirement-binding state updates.

use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

pub async fn cleanup_stale_live_discovery_payloads(pool: &PgPool) -> Result<u64, StoreError> {
    let result = sqlx::query!(
        "DELETE FROM live_discovery_payloads \
         WHERE updated_at < now() - interval '24 hours'"
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

pub async fn cleanup_stale_discovery_refresh_claims(pool: &PgPool) -> Result<u64, StoreError> {
    let result = sqlx::query!(
        "DELETE FROM authoring_context_discovery_refresh_claims refresh \
         WHERE refresh.expires_at <= now() \
            OR NOT EXISTS ( \
              SELECT 1 FROM context_materialization_bindings binding \
              WHERE binding.id = refresh.materialization_binding_id \
                AND binding.authoring_context_id = refresh.authoring_context_id \
                AND binding.compute_endpoint_id = refresh.compute_endpoint_id \
                AND binding.binding_state = 'active' \
                AND binding.released_at IS NULL \
            )"
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

pub async fn mark_binding_retirement_completed_tx(
    tx: &mut Transaction<'_, Postgres>,
    binding_id: Uuid,
    command_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE context_materialization_bindings SET binding_state = 'released', \
         released_at = COALESCE(released_at, now()), retirement_cleanup_completed_at = now() \
         WHERE id = $1 AND retirement_command_id = $2",
        binding_id,
        command_id,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn rotate_binding_retirement_command_tx(
    tx: &mut Transaction<'_, Postgres>,
    binding_id: Uuid,
    new_command_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE context_materialization_bindings SET retirement_command_id = $2 WHERE id = $1",
        binding_id,
        new_command_id,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
