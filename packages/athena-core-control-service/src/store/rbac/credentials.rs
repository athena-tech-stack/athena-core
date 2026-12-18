//! Scoped Team API keys, Lab API keys, Lab MCP credentials, and token authentication.

use athena_core_control::{
    can_assign_lab_role, ApiCredentialKind, LabAction, LabRoleRef, TeamAction, TeamRoleRef,
};
use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use super::{
    generate_api_credential_token, hash_api_credential_token, record_access_audit_tx,
    validate_credential_name, ApiCredentialRecord, AuthenticatedApiCredential,
    CreatedApiCredential,
};
use crate::store::{
    authorization::{resolve_lab_role_ref_tx, resolve_team_role_ref_tx},
    PgCoreControlStore, StoreError,
};

impl PgCoreControlStore {
    pub async fn list_team_credentials(
        &self,
        team_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<Vec<ApiCredentialRecord>, StoreError> {
        self.authorize_team_action(team_id, actor_user_id, TeamAction::ViewApiCredentials)
            .await?;
        let rows = sqlx::query!(
            "SELECT ac.id, ac.kind, ac.team_id, ac.lab_id, ac.name, ac.token_prefix, \
                    ac.team_role, ac.team_custom_role_id, tr.name AS \"team_custom_role_name?\", \
                    ac.lab_role, ac.custom_role_id, ac.created_by_user_id, ac.expires_at, \
                    ac.revoked_at, ac.last_used_at, ac.created_at \
             FROM api_credentials ac \
             LEFT JOIN team_roles tr ON tr.id = ac.team_custom_role_id \
             WHERE ac.team_id = $1 AND ac.kind = 'team_api_key' \
             ORDER BY ac.created_at DESC",
            team_id,
        )
        .fetch_all(self.pool())
        .await?;

        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let role_str = row.team_role.as_deref().unwrap_or("member");
            let team_role_ref = TeamRoleRef::from_stored(role_str, row.team_custom_role_id)
                .map_err(|_| {
                    StoreError::Internal("invalid stored team credential role".to_string())
                })?;
            let team_role_name = match team_role_ref {
                TeamRoleRef::BuiltIn { role } => Some(role.as_str().to_owned()),
                TeamRoleRef::Custom { .. } => Some(
                    row.team_custom_role_name
                        .unwrap_or_else(|| "custom".to_owned()),
                ),
            };
            records.push(ApiCredentialRecord {
                id: row.id,
                kind: ApiCredentialKind::TeamApiKey,
                team_id: row.team_id,
                lab_id: row.lab_id,
                name: row.name,
                token_prefix: row.token_prefix,
                team_role_ref: Some(team_role_ref),
                team_role_name,
                lab_role: None,
                lab_role_name: None,
                created_by_user_id: row.created_by_user_id,
                expires_at: row.expires_at,
                revoked_at: row.revoked_at,
                last_used_at: row.last_used_at,
                created_at: row.created_at,
            });
        }
        Ok(records)
    }

    pub async fn create_team_credential(
        &self,
        team_id: Uuid,
        actor_user_id: Uuid,
        name: &str,
        role: TeamRoleRef,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<CreatedApiCredential, StoreError> {
        let name = validate_credential_name(name)?;
        if let Some(exp) = expires_at {
            if exp <= Utc::now() {
                return Err(StoreError::Validation(
                    "Expiration must be in the future".to_string(),
                ));
            }
        }
        let mut tx = self.pool().begin().await?;
        self.authorize_team_action_tx(
            &mut tx,
            team_id,
            actor_user_id,
            TeamAction::ManageApiCredentials,
        )
        .await?;

        let resolved_role = resolve_team_role_ref_tx(&mut tx, team_id, role).await?;
        let (role_str, team_custom_role_id) = role.to_stored();

        let credential_id = Uuid::new_v4();
        let (plaintext, token_prefix, token_hash) =
            generate_api_credential_token(ApiCredentialKind::TeamApiKey);

        let created_at = sqlx::query_scalar!(
            "INSERT INTO api_credentials \
             (id, kind, team_id, lab_id, name, token_prefix, token_hash, team_role, \
              team_custom_role_id, lab_role, custom_role_id, created_by_user_id, expires_at, created_at) \
             VALUES ($1, 'team_api_key', $2, NULL, $3, $4, $5, $6, $7, NULL, NULL, $8, $9, now()) \
             RETURNING created_at",
            credential_id,
            team_id,
            &name,
            &token_prefix,
            &token_hash,
            role_str,
            team_custom_role_id,
            actor_user_id,
            expires_at,
        )
        .fetch_one(&mut *tx)
        .await?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "team_api_key.created",
            "api_credential",
            credential_id,
            None,
            json!({
                "team_id": team_id,
                "name": name,
                "team_role": role,
                "expires_at": expires_at,
            }),
        )
        .await?;

        tx.commit().await?;
        Ok(CreatedApiCredential {
            credential: ApiCredentialRecord {
                id: credential_id,
                kind: ApiCredentialKind::TeamApiKey,
                team_id,
                lab_id: None,
                name,
                token_prefix,
                team_role_ref: Some(role),
                team_role_name: Some(resolved_role.name().to_owned()),
                lab_role: None,
                lab_role_name: None,
                created_by_user_id: actor_user_id,
                expires_at,
                revoked_at: None,
                last_used_at: None,
                created_at,
            },
            token: plaintext,
        })
    }

    pub async fn revoke_team_credential(
        &self,
        team_id: Uuid,
        credential_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        self.authorize_team_action_tx(
            &mut tx,
            team_id,
            actor_user_id,
            TeamAction::ManageApiCredentials,
        )
        .await?;

        let updated = sqlx::query!(
            "UPDATE api_credentials SET revoked_at = now() \
             WHERE id = $1 AND team_id = $2 AND kind = 'team_api_key' AND revoked_at IS NULL",
            credential_id,
            team_id,
        )
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(StoreError::NotFound {
                entity: "ApiCredential",
                id: credential_id,
            });
        }

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "team_api_key.revoked",
            "api_credential",
            credential_id,
            None,
            json!({ "team_id": team_id }),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn list_lab_credentials(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
        kind: Option<ApiCredentialKind>,
    ) -> Result<Vec<ApiCredentialRecord>, StoreError> {
        self.authorize_lab_action(lab_id, actor_user_id, LabAction::ViewApiCredentials)
            .await?;
        let kind_str = kind.map(|k| k.as_str());
        let rows = sqlx::query!(
            "SELECT ac.id, ac.kind, ac.team_id, ac.lab_id, ac.name, ac.token_prefix, \
                    ac.lab_role, ac.custom_role_id, r.name AS \"custom_role_name?\", \
                    ac.created_by_user_id, ac.expires_at, ac.revoked_at, ac.last_used_at, ac.created_at \
             FROM api_credentials ac \
             LEFT JOIN lab_roles r ON r.id = ac.custom_role_id \
             WHERE ac.lab_id = $1 \
               AND ac.kind IN ('lab_api_key', 'lab_mcp') \
               AND ($2::text IS NULL OR ac.kind = $2) \
             ORDER BY ac.created_at DESC",
            lab_id,
            kind_str,
        )
        .fetch_all(self.pool())
        .await?;

        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let parsed_kind = row
                .kind
                .parse::<ApiCredentialKind>()
                .map_err(|_| StoreError::Internal("invalid stored credential kind".to_string()))?;
            let role_str = row.lab_role.as_deref().ok_or_else(|| {
                StoreError::Internal("missing lab_role on lab credential".to_string())
            })?;
            let role_ref = LabRoleRef::from_stored(role_str, row.custom_role_id).map_err(|_| {
                StoreError::Internal("invalid stored lab credential role".to_string())
            })?;
            let role_name = match role_ref {
                LabRoleRef::BuiltIn { role } => role.as_str().to_owned(),
                LabRoleRef::Custom { .. } => {
                    row.custom_role_name.unwrap_or_else(|| "custom".to_owned())
                }
            };
            records.push(ApiCredentialRecord {
                id: row.id,
                kind: parsed_kind,
                team_id: row.team_id,
                lab_id: row.lab_id,
                name: row.name,
                token_prefix: row.token_prefix,
                team_role_ref: None,
                team_role_name: None,
                lab_role: Some(role_ref),
                lab_role_name: Some(role_name),
                created_by_user_id: row.created_by_user_id,
                expires_at: row.expires_at,
                revoked_at: row.revoked_at,
                last_used_at: row.last_used_at,
                created_at: row.created_at,
            });
        }
        Ok(records)
    }

    pub async fn create_lab_credential(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
        kind: ApiCredentialKind,
        name: &str,
        role: LabRoleRef,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<CreatedApiCredential, StoreError> {
        if !matches!(
            kind,
            ApiCredentialKind::LabApiKey | ApiCredentialKind::LabMcp
        ) {
            return Err(StoreError::Validation(
                "Lab credentials must be lab_api_key or lab_mcp".to_string(),
            ));
        }
        let name = validate_credential_name(name)?;
        if let Some(exp) = expires_at {
            if exp <= Utc::now() {
                return Err(StoreError::Validation(
                    "Expiration must be in the future".to_string(),
                ));
            }
        }

        let mut tx = self.pool().begin().await?;
        let authorized = self
            .authorize_lab_action_tx(
                &mut tx,
                lab_id,
                actor_user_id,
                LabAction::ManageApiCredentials,
            )
            .await?;

        let resolved_role = resolve_lab_role_ref_tx(&mut tx, lab_id, role).await?;
        if !can_assign_lab_role(&authorized.effective_role, &resolved_role) {
            return Err(StoreError::Forbidden(
                "Cannot create a lab credential with a role that exceeds your effective lab role"
                    .to_string(),
            ));
        }
        let (role_str, custom_role_id) = role.to_stored();
        let credential_id = Uuid::new_v4();
        let (plaintext, token_prefix, token_hash) = generate_api_credential_token(kind);

        let created_at = sqlx::query_scalar!(
            "INSERT INTO api_credentials \
             (id, kind, team_id, lab_id, name, token_prefix, token_hash, team_role, lab_role, \
              custom_role_id, created_by_user_id, expires_at, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, $8, $9, $10, $11, now()) \
             RETURNING created_at",
            credential_id,
            kind.as_str(),
            authorized.team_id,
            lab_id,
            &name,
            &token_prefix,
            &token_hash,
            role_str,
            custom_role_id,
            actor_user_id,
            expires_at,
        )
        .fetch_one(&mut *tx)
        .await?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            if kind == ApiCredentialKind::LabMcp {
                "lab_mcp.created"
            } else {
                "lab_api_key.created"
            },
            "api_credential",
            credential_id,
            Some(lab_id),
            json!({
                "kind": kind.as_str(),
                "name": name,
                "role": role,
                "expires_at": expires_at,
            }),
        )
        .await?;

        tx.commit().await?;
        Ok(CreatedApiCredential {
            credential: ApiCredentialRecord {
                id: credential_id,
                kind,
                team_id: authorized.team_id,
                lab_id: Some(lab_id),
                name,
                token_prefix,
                team_role_ref: None,
                team_role_name: None,
                lab_role: Some(role),
                lab_role_name: Some(resolved_role.name().to_owned()),
                created_by_user_id: actor_user_id,
                expires_at,
                revoked_at: None,
                last_used_at: None,
                created_at,
            },
            token: plaintext,
        })
    }

    pub async fn revoke_lab_credential(
        &self,
        lab_id: Uuid,
        credential_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        self.authorize_lab_action_tx(
            &mut tx,
            lab_id,
            actor_user_id,
            LabAction::ManageApiCredentials,
        )
        .await?;

        let updated = sqlx::query!(
            "UPDATE api_credentials SET revoked_at = now() \
             WHERE id = $1 AND lab_id = $2 AND kind IN ('lab_api_key', 'lab_mcp') AND revoked_at IS NULL",
            credential_id,
            lab_id,
        )
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(StoreError::NotFound {
                entity: "ApiCredential",
                id: credential_id,
            });
        }

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "lab_credential.revoked",
            "api_credential",
            credential_id,
            Some(lab_id),
            json!({ "lab_id": lab_id }),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }
}

struct CredentialGrantRow {
    id: Uuid,
    kind: String,
    team_id: Uuid,
    lab_id: Option<Uuid>,
    name: String,
    team_role: Option<String>,
    team_custom_role_id: Option<Uuid>,
    lab_role: Option<String>,
    custom_role_id: Option<Uuid>,
    created_by_user_id: Uuid,
}

async fn resolve_credential_row(
    conn: &mut PgConnection,
    row: CredentialGrantRow,
) -> Result<AuthenticatedApiCredential, StoreError> {
    let kind = row
        .kind
        .parse::<ApiCredentialKind>()
        .map_err(|_| StoreError::Internal("invalid stored credential kind".to_string()))?;
    let effective_team_role = match row.team_role.as_deref() {
        Some(role_str) => {
            let role_ref =
                TeamRoleRef::from_stored(role_str, row.team_custom_role_id).map_err(|_| {
                    StoreError::Internal("invalid stored team credential role".to_string())
                })?;
            Some(resolve_team_role_ref_tx(conn, row.team_id, role_ref).await?)
        }
        None => None,
    };
    let effective_lab_role = match (row.lab_id, row.lab_role.as_deref()) {
        (Some(lab_id), Some(role_str)) => {
            let role_ref = LabRoleRef::from_stored(role_str, row.custom_role_id).map_err(|_| {
                StoreError::Internal("invalid stored lab credential role".to_string())
            })?;
            Some(resolve_lab_role_ref_tx(conn, lab_id, role_ref).await?)
        }
        _ => None,
    };

    Ok(AuthenticatedApiCredential {
        id: row.id,
        kind,
        team_id: row.team_id,
        lab_id: row.lab_id,
        name: row.name,
        effective_team_role,
        effective_lab_role,
        created_by_user_id: row.created_by_user_id,
    })
}

/// Hold the credential and its role grant through the operation it authorizes.
pub(super) async fn lock_active_credential(
    conn: &mut PgConnection,
    credential_id: Uuid,
) -> Result<AuthenticatedApiCredential, StoreError> {
    let row = sqlx::query_as!(
        CredentialGrantRow,
        "SELECT id, kind, team_id, lab_id, name, team_role, team_custom_role_id, lab_role, custom_role_id, created_by_user_id FROM api_credentials \
         WHERE id = $1 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > now()) FOR SHARE",
        credential_id,
    ).fetch_optional(&mut *conn).await?
        .ok_or_else(|| StoreError::Forbidden("Credential is no longer active".to_string()))?;
    resolve_credential_row(conn, row).await
}

pub async fn authenticate_api_credential(
    pool: &PgPool,
    raw_token: &str,
) -> Result<Option<AuthenticatedApiCredential>, StoreError> {
    let Some(expected_kind) = ApiCredentialKind::from_token(raw_token) else {
        return Ok(None);
    };
    let token_hash = hash_api_credential_token(raw_token);
    let mut tx = pool.begin().await?;
    let row = sqlx::query_as!(
        CredentialGrantRow,
        "SELECT id, kind, team_id, lab_id, name, team_role, team_custom_role_id, lab_role, custom_role_id, created_by_user_id FROM api_credentials \
         WHERE token_hash = $1 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > now())",
        &token_hash,
    ).fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let credential = resolve_credential_row(&mut tx, row).await?;
    if credential.kind != expected_kind {
        return Ok(None);
    }
    tx.commit().await?;
    // Best-effort last_used_at stamp (throttled to avoid hot-row write amplification).
    let _ = sqlx::query!(
        "UPDATE api_credentials SET last_used_at = now() \
         WHERE id = $1 AND (last_used_at IS NULL OR last_used_at < now() - interval '60 seconds')",
        credential.id,
    )
    .execute(pool)
    .await;

    Ok(Some(credential))
}
