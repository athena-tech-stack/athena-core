//! Durable RBAC engine administration: per-lab custom roles, lab default team
//! access, explicit member overrides, scoped Team/Lab API & MCP credentials,
//! explicit Agent authority, and SOC 2 access-control audit logging.

mod agent_authority;
mod credentials;
mod lab_access;
mod roles;

pub(crate) use agent_authority::resolve_agent_grant_tx;
pub use agent_authority::{
    apply_agent_authority_update_tx, authorize_credential_lab_action_tx,
    record_agent_authority_created_tx, resolve_and_authorize_agent_authority_tx,
    resolve_credential_effective_lab_role_tx, AgentGrant, CallerAuthorityCeiling,
};
pub use credentials::authenticate_api_credential;
pub use roles::LabRoleCaller;

use std::collections::BTreeSet;

use athena_core_control::{
    AgentAuthority, ApiCredentialKind, EffectiveLabRole, EffectiveTeamRole, LabAction, LabRole,
    LabRoleRef, TeamAction, TeamRole, TeamRoleRef,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, Serialize)]
pub struct CustomTeamRoleRecord {
    pub id: Uuid,
    pub team_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub actions: Vec<String>,
    pub usage_count: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CustomLabRoleRecord {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub actions: Vec<String>,
    pub usage_count: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LabMemberAccessRecord {
    pub user_id: Uuid,
    pub email: String,
    pub display_name: Option<String>,
    pub role: LabRoleRef,
    pub role_name: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TeamUserSummary {
    pub user_id: Uuid,
    pub email: String,
    pub display_name: Option<String>,
    pub team_role: TeamRoleRef,
    pub team_role_name: String,
    pub has_implicit_lab_access: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct LabAccessProjection {
    pub lab_id: Uuid,
    pub team_id: Uuid,
    pub default_team_role: Option<LabRoleRef>,
    pub default_team_role_name: Option<String>,
    pub explicit_members: Vec<LabMemberAccessRecord>,
    pub team_members: Vec<TeamUserSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ApiCredentialRecord {
    pub id: Uuid,
    pub kind: ApiCredentialKind,
    pub team_id: Uuid,
    pub lab_id: Option<Uuid>,
    pub name: String,
    pub token_prefix: String,
    pub team_role_ref: Option<TeamRoleRef>,
    pub team_role_name: Option<String>,
    pub lab_role: Option<LabRoleRef>,
    pub lab_role_name: Option<String>,
    pub created_by_user_id: Uuid,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CreatedApiCredential {
    pub credential: ApiCredentialRecord,
    pub token: String,
}

#[derive(Debug, Clone)]
pub struct AuthenticatedApiCredential {
    pub id: Uuid,
    pub kind: ApiCredentialKind,
    pub team_id: Uuid,
    pub lab_id: Option<Uuid>,
    pub name: String,
    pub effective_team_role: Option<EffectiveTeamRole>,
    pub effective_lab_role: Option<EffectiveLabRole>,
    pub created_by_user_id: Uuid,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentAuthorityProjection {
    pub agent_id: Uuid,
    pub authority: AgentAuthority,
    pub effective_role_name: String,
}

pub fn hash_api_credential_token(raw_token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_token.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub(super) fn generate_api_credential_token(kind: ApiCredentialKind) -> (String, String, String) {
    let raw_secret = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let token = format!("{}{}", kind.token_prefix(), raw_secret);
    let prefix_len = token.len().min(kind.token_prefix().len() + 8);
    let prefix = token[..prefix_len].to_owned();
    let hash = hash_api_credential_token(&token);
    (token, prefix, hash)
}

pub(super) async fn record_access_audit_tx(
    connection: &mut PgConnection,
    actor_user_id: Uuid,
    action: &str,
    resource_type: &str,
    resource_id: Uuid,
    lab_id: Option<Uuid>,
    details: Value,
) -> Result<(), StoreError> {
    let details_text = serde_json::to_string(&details)
        .map_err(|error| StoreError::Internal(format!("serialize audit details: {error}")))?;
    sqlx::query!(
        "INSERT INTO audit_logs \
         (id, user_id, action, resource_type, resource_id, lab_id, details, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, now())",
        Uuid::new_v4(),
        actor_user_id,
        action,
        resource_type,
        resource_id.to_string(),
        lab_id,
        details_text,
    )
    .execute(connection)
    .await?;
    Ok(())
}

pub(super) fn validate_role_name(name: &str) -> Result<String, StoreError> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(StoreError::Validation(
            "Role name must not be empty".to_string(),
        ));
    }
    if trimmed.len() > 100 {
        return Err(StoreError::Validation(
            "Role name must be 100 characters or fewer".to_string(),
        ));
    }
    let lowered = trimmed.to_ascii_lowercase();
    if lowered.parse::<LabRole>().is_ok() || lowered == "custom" {
        return Err(StoreError::Validation(format!(
            "Role name '{trimmed}' is reserved for built-in roles"
        )));
    }
    Ok(trimmed.to_owned())
}

pub(super) fn validate_action_ids(actions: &[String]) -> Result<Vec<String>, StoreError> {
    let mut parsed = BTreeSet::new();
    for raw in actions {
        let action = raw.parse::<LabAction>().map_err(|_| {
            StoreError::Validation(format!("Unknown lab permission action '{raw}'"))
        })?;
        parsed.insert(action);
    }
    if parsed.is_empty() {
        return Err(StoreError::Validation(
            "A custom role must grant at least one permission".to_string(),
        ));
    }
    Ok(parsed
        .into_iter()
        .map(|action| action.id().to_owned())
        .collect())
}

pub(super) fn validate_team_role_name(name: &str) -> Result<String, StoreError> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(StoreError::Validation(
            "Role name must not be empty".to_string(),
        ));
    }
    if trimmed.len() > 100 {
        return Err(StoreError::Validation(
            "Role name must be 100 characters or fewer".to_string(),
        ));
    }
    let lowered = trimmed.to_ascii_lowercase();
    if lowered.parse::<TeamRole>().is_ok() || lowered == "custom" {
        return Err(StoreError::Validation(format!(
            "Role name '{trimmed}' is reserved for built-in team roles"
        )));
    }
    Ok(trimmed.to_owned())
}

pub(super) fn validate_team_action_ids(actions: &[String]) -> Result<Vec<String>, StoreError> {
    let mut parsed = BTreeSet::new();
    for raw in actions {
        let action = raw.parse::<TeamAction>().map_err(|_| {
            StoreError::Validation(format!("Unknown team permission action '{raw}'"))
        })?;
        parsed.insert(action);
    }
    if parsed.is_empty() {
        return Err(StoreError::Validation(
            "A custom team role must grant at least one permission".to_string(),
        ));
    }
    Ok(parsed
        .into_iter()
        .map(|action| action.id().to_owned())
        .collect())
}

pub(super) fn validate_credential_name(name: &str) -> Result<String, StoreError> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(StoreError::Validation(
            "Credential name must not be empty".to_string(),
        ));
    }
    if trimmed.len() > 120 {
        return Err(StoreError::Validation(
            "Credential name must be 120 characters or fewer".to_string(),
        ));
    }
    Ok(trimmed.to_owned())
}

pub(super) fn map_unique_conflict(error: sqlx::Error, message: &str) -> StoreError {
    if let sqlx::Error::Database(db_err) = &error {
        if db_err.code().as_deref() == Some("23505") {
            return StoreError::Conflict(message.to_string());
        }
    }
    StoreError::from(error)
}
