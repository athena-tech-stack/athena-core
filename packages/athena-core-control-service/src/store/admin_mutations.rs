//! Store-owned administrative mutations on core `users`, `refresh_tokens`,
//! `models`, and `model_route_pricing` tables. Editions call these typed
//! commands instead of issuing direct SQL mutations against core tables.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone)]
pub struct AdminUpdatedUser {
    pub email: String,
    pub display_name: Option<String>,
    pub is_active: bool,
    pub email_verified: bool,
    pub created_at: DateTime<Utc>,
    pub last_login_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallationPricingScopeCheck {
    NotFound,
    NonInstallationScope,
    Upserted(Uuid),
}

/// Update user account flags inside the caller's transaction and revoke active
/// refresh tokens when deactivating the user.
pub async fn update_user_and_revoke_tokens_tx(
    tx: &mut Transaction<'_, Postgres>,
    user_id: Uuid,
    is_active: Option<bool>,
    email_verified: Option<bool>,
    display_name: Option<&str>,
) -> Result<Option<AdminUpdatedUser>, StoreError> {
    let updated = sqlx::query!(
        "UPDATE users SET is_active = COALESCE($2, is_active), \
                 email_verified = COALESCE($3, email_verified), \
                 display_name = COALESCE($4, display_name) \
             WHERE id = $1 \
             RETURNING email, display_name, is_active, email_verified, created_at, last_login_at",
        user_id,
        is_active,
        email_verified,
        display_name,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(updated) = updated else {
        return Ok(None);
    };
    if is_active == Some(false) {
        sqlx::query!(
            "UPDATE refresh_tokens SET revoked_at = now() \
             WHERE user_id = $1 AND revoked_at IS NULL",
            user_id,
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(Some(AdminUpdatedUser {
        email: updated.email,
        display_name: updated.display_name,
        is_active: updated.is_active,
        email_verified: updated.email_verified,
        created_at: updated.created_at,
        last_login_at: updated.last_login_at,
    }))
}

/// Lock an installation-scoped manifest-present model row for update.
pub async fn lock_installation_model_for_update_tx(
    tx: &mut Transaction<'_, Postgres>,
    model_id: Uuid,
) -> Result<bool, StoreError> {
    let exists = sqlx::query_scalar!(
        "SELECT id FROM models \
         WHERE id = $1 AND scope = 'installation' \
           AND bootstrap_key IS NOT NULL AND is_manifest_present \
         FOR UPDATE",
        model_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    Ok(exists.is_some())
}

/// Update the active flag on an already-locked installation model row.
pub async fn set_model_active_tx(
    tx: &mut Transaction<'_, Postgres>,
    model_id: Uuid,
    is_active: bool,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE models SET is_active = $2, updated_at = now() WHERE id = $1",
        model_id,
        is_active,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Find and lock the active installation route for a manifest-managed model.
pub async fn find_active_installation_route_for_update_tx(
    tx: &mut Transaction<'_, Postgres>,
    model_id: Uuid,
) -> Result<Option<Uuid>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT route.id FROM model_routes route \
         JOIN inference_connections connection \
           ON connection.id = route.inference_connection_id \
         WHERE route.model_id = $1 AND route.bootstrap_key IS NOT NULL \
           AND route.is_active \
           AND connection.scope = 'installation' AND connection.is_active \
         FOR UPDATE OF route",
        model_id,
    )
    .fetch_optional(&mut **tx)
    .await?)
}

/// Lock an installation-scoped model route and upsert its base pricing terms.
pub async fn upsert_installation_route_pricing_tx(
    tx: &mut Transaction<'_, Postgres>,
    model_route_id: Uuid,
    input_rate_per_m: Decimal,
    output_rate_per_m: Decimal,
    cache_read_rate_per_m: Decimal,
    cache_write_rate_per_m: Decimal,
) -> Result<InstallationPricingScopeCheck, StoreError> {
    let connection_scope = sqlx::query_scalar!(
        "SELECT connection.scope FROM model_routes route \
         JOIN inference_connections connection ON connection.id = route.inference_connection_id \
         WHERE route.id = $1 FOR UPDATE OF route",
        model_route_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(connection_scope) = connection_scope else {
        return Ok(InstallationPricingScopeCheck::NotFound);
    };
    if connection_scope != "installation" {
        return Ok(InstallationPricingScopeCheck::NonInstallationScope);
    }
    let rate_id = Uuid::new_v4();
    let rate_id = sqlx::query_scalar!(
        "INSERT INTO model_route_pricing \
             (id, model_route_id, input_rate_per_m, output_rate_per_m, \
              cache_read_rate_per_m, cache_write_rate_per_m, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, now(), now()) \
         ON CONFLICT (model_route_id) DO UPDATE SET \
             input_rate_per_m = EXCLUDED.input_rate_per_m, \
             output_rate_per_m = EXCLUDED.output_rate_per_m, \
             cache_read_rate_per_m = EXCLUDED.cache_read_rate_per_m, \
             cache_write_rate_per_m = EXCLUDED.cache_write_rate_per_m, \
             updated_at = now() \
         RETURNING id",
        rate_id,
        model_route_id,
        input_rate_per_m,
        output_rate_per_m,
        cache_read_rate_per_m,
        cache_write_rate_per_m,
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(InstallationPricingScopeCheck::Upserted(rate_id))
}
