//! Durable run-profile rows. A profile is a lab resource, never a run-owned
//! record: the launch API copies its resolved document into the compiled plan.

use athena_core_control::LabAction;
use chrono::{DateTime, Utc};
use sqlx::PgPool;
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{
    authorization,
    session_api_authority::{self, SessionApiPrincipal},
    StoreError,
};

#[derive(Debug, Clone, serde::Serialize)]
pub struct RunProfileRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub name: String,
    pub document: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct CreateRunProfile {
    pub lab_id: Uuid,
    pub name: String,
    pub document: serde_json::Value,
}

pub async fn list_run_profiles(
    pool: &PgPool,
    lab_id: Uuid,
) -> Result<Vec<RunProfileRow>, StoreError> {
    sqlx::query_as!(
        RunProfileRow,
        "SELECT id, lab_id, name, document, created_at \
         FROM run_profiles WHERE lab_id = $1 ORDER BY name ASC",
        lab_id
    )
    .fetch_all(pool)
    .await?
    .into_iter()
    .map(Ok)
    .collect()
}

pub async fn get_run_profile(
    pool: &PgPool,
    lab_id: Uuid,
    profile_id: Uuid,
) -> Result<RunProfileRow, StoreError> {
    let row = sqlx::query_as!(
        RunProfileRow,
        "SELECT id, lab_id, name, document, created_at \
         FROM run_profiles WHERE lab_id = $1 AND id = $2",
        lab_id,
        profile_id
    )
    .fetch_optional(pool)
    .await?;
    row.ok_or(StoreError::NotFound {
        entity: "RunProfile",
        id: profile_id,
    })
}

fn conflict_for_name(name: &str) -> StoreError {
    StoreError::Conflict(format!(
        "A run profile named '{name}' already exists in this lab"
    ))
}

pub async fn insert_run_profile_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile: CreateRunProfile,
) -> Result<RunProfileRow, StoreError> {
    let id = Uuid::new_v4();
    let row = sqlx::query_as!(
        RunProfileRow,
        "INSERT INTO run_profiles (id, lab_id, name, document, created_at) \
         VALUES ($1, $2, $3, $4, now()) \
         RETURNING id, lab_id, name, document, created_at",
        id,
        profile.lab_id,
        &profile.name,
        &profile.document
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| match error {
        sqlx::Error::Database(db) if db.constraint().is_some() => conflict_for_name(&profile.name),
        other => StoreError::from(other),
    })?;
    Ok(row)
}

async fn require_profile_editor_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    principal: &SessionApiPrincipal,
) -> Result<(), StoreError> {
    session_api_authority::authorize_lab_tx(
        tx,
        authorization,
        principal,
        lab_id,
        LabAction::ManageRunProfiles,
    )
    .await?;
    Ok(())
}

pub async fn create_run_profile(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    principal: &SessionApiPrincipal,
    profile: CreateRunProfile,
) -> Result<RunProfileRow, StoreError> {
    let mut tx = pool.begin().await?;
    require_profile_editor_tx(&mut tx, authorization, profile.lab_id, principal).await?;
    let row = insert_run_profile_tx(&mut tx, profile).await?;
    tx.commit().await?;
    Ok(row)
}

/// Insert an import manifest atomically. Validation happens at the route
/// boundary; this guards duplicates within the manifest before any write.
pub async fn create_run_profiles(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    principal: &SessionApiPrincipal,
    profiles: Vec<CreateRunProfile>,
) -> Result<Vec<RunProfileRow>, StoreError> {
    let mut names = BTreeSet::new();
    for profile in &profiles {
        if !names.insert(profile.name.clone()) {
            return Err(conflict_for_name(&profile.name));
        }
    }
    let mut tx = pool.begin().await?;
    require_profile_editor_tx(&mut tx, authorization, lab_id, principal).await?;
    let mut rows = Vec::with_capacity(profiles.len());
    for profile in profiles {
        if profile.lab_id != lab_id {
            return Err(StoreError::Validation(
                "Run Profile import crossed its authorized lab".to_string(),
            ));
        }
        rows.push(insert_run_profile_tx(&mut tx, profile).await?);
    }
    tx.commit().await?;
    Ok(rows)
}

pub async fn delete_run_profile(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    principal: &SessionApiPrincipal,
    lab_id: Uuid,
    profile_id: Uuid,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    require_profile_editor_tx(&mut tx, authorization, lab_id, principal).await?;
    let result = sqlx::query!(
        "DELETE FROM run_profiles WHERE lab_id = $1 AND id = $2",
        lab_id,
        profile_id
    )
    .execute(&mut *tx)
    .await?;
    if result.rows_affected() == 0 {
        return Err(StoreError::NotFound {
            entity: "RunProfile",
            id: profile_id,
        });
    }
    tx.commit().await?;
    Ok(())
}

pub async fn delete_run_profile_by_id(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    principal: &SessionApiPrincipal,
    profile_id: Uuid,
) -> Result<(), StoreError> {
    if let SessionApiPrincipal::McpRepl(scope) = principal {
        return delete_run_profile(pool, authorization, principal, scope.lab_id, profile_id).await;
    }
    let mut tx = pool.begin().await?;
    let lab_id = sqlx::query_scalar!(
        "SELECT lab_id FROM run_profiles WHERE id = $1 FOR UPDATE",
        profile_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "RunProfile",
        id: profile_id,
    })?;
    require_profile_editor_tx(&mut tx, authorization, lab_id, principal).await?;
    let result = sqlx::query!(
        "DELETE FROM run_profiles WHERE lab_id = $1 AND id = $2",
        lab_id,
        profile_id
    )
    .execute(&mut *tx)
    .await?;
    if result.rows_affected() == 0 {
        return Err(StoreError::NotFound {
            entity: "RunProfile",
            id: profile_id,
        });
    }
    tx.commit().await?;
    Ok(())
}
