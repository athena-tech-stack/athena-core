//! Authorized public Agent configuration mutations.
//!
//! Model access/default resolution remains an application concern. This store
//! owns the replay barrier, exact Agent authority, and atomic transcript
//! update.

use athena_core_control::{
    inference::{select_thinking, ThinkingChoice},
    AgentAuthority,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    authorization::AuthorizationService,
    session_api_authority::{self, AuthorizedAgent, SessionApiPrincipal},
    session_idempotency::{self, LedgerIdentity},
    StoreError,
};

#[derive(Debug, Clone)]
pub struct SetPublicAgentModel {
    pub principal: SessionApiPrincipal,
    pub agent_id: Uuid,
    pub model_route_id: Option<Uuid>,
    pub thinking: Option<ThinkingChoice>,
    pub idempotency_key: String,
    pub request_digest: String,
}

#[derive(Debug, Clone)]
pub struct SetPublicAgentApprovalMode {
    pub principal: SessionApiPrincipal,
    pub agent_id: Uuid,
    pub approval_mode: String,
    pub idempotency_key: String,
    pub request_digest: String,
}

#[derive(Debug, Clone)]
pub struct SetPublicAgentRole {
    pub principal: SessionApiPrincipal,
    pub agent_id: Uuid,
    pub authority: AgentAuthority,
    pub idempotency_key: String,
    pub request_digest: String,
}

#[derive(Debug, Clone)]
pub struct SetPublicAgentMemoryNamespaces {
    pub principal: SessionApiPrincipal,
    pub agent_id: Uuid,
    pub memory_namespaces: Option<Vec<String>>,
    pub idempotency_key: String,
    pub request_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicAgentConfigOutcome {
    pub agent_id: Uuid,
    pub session_id: Uuid,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PublicAgentConfigReplay {
    agent_id: Uuid,
}

pub async fn preflight_public_agent_config(
    pool: &PgPool,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
    command_kind: &'static str,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<Option<PublicAgentConfigOutcome>, StoreError> {
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_agent_mutation_tx(
        &mut tx,
        authorization,
        principal,
        agent_id,
    )
    .await?;
    let command_scope = agent_command_scope(&authorized);
    let ledger = LedgerIdentity {
        key: idempotency_key,
        command_kind,
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest,
    };
    let replay =
        session_idempotency::lock_and_replay_tx::<PublicAgentConfigReplay>(&mut tx, &ledger)
            .await?;
    if let Some(replay) = replay {
        if replay.agent_id != agent_id {
            return Err(StoreError::Internal(
                "Agent config idempotency result has the wrong Agent".to_string(),
            ));
        }
        tx.commit().await?;
        return Ok(Some(PublicAgentConfigOutcome {
            agent_id,
            session_id: authorized.session_id,
            idempotent_replay: true,
        }));
    }
    session_api_authority::require_active_agent_tx(&mut tx, &authorized).await?;
    tx.commit().await?;
    Ok(None)
}

pub(super) async fn pin_route_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    authority: &session_api_authority::SessionApiAuthority,
    route_id: Uuid,
    requested: Option<&ThinkingChoice>,
) -> Result<Option<serde_json::Value>, StoreError> {
    let route = sqlx::query!(
        r#"SELECT c.scope, r.thinking_options AS "options!: sqlx::types::Json<Vec<ThinkingChoice>>"
           FROM model_routes r
           JOIN inference_connections c ON c.id = r.inference_connection_id
           JOIN models m ON m.id = r.model_id
           JOIN labs l ON l.id = $2
           WHERE r.id = $1 AND r.is_active AND c.is_active AND m.is_active AND m.is_manifest_present
             AND (c.scope = 'installation' OR c.team_id = l.team_id OR c.lab_id = l.id)
             AND (m.scope = 'installation' OR m.team_id = l.team_id OR m.lab_id = l.id)
           FOR SHARE OF c, r, m"#,
        route_id,
        authority.lab_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ModelRoute",
        id: route_id,
    })?;
    if route.scope == "lab" {
        let action = athena_core_control::LabAction::UseInferenceConnections;
        if let Some(agent) = authority.managed_agent_id {
            super::rbac::resolve_agent_grant_tx(tx, authority.lab_id, agent)
                .await?
                .authorize_tx(tx, authorization, action)
                .await?;
        } else {
            session_api_authority::lock_human_lab_membership_tx(
                tx,
                authorization,
                authority.lab_id,
                authority.principal_user_id,
                action,
            )
            .await?;
        }
    }
    let effective = match requested {
        Some(choice) => select_thinking(&route.options, Some(choice))
            .map_err(|reason| StoreError::Validation(reason.into()))?,
        None => None,
    };
    effective
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| StoreError::Internal(error.to_string()))
}

pub async fn set_public_agent_model(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: SetPublicAgentModel,
) -> Result<PublicAgentConfigOutcome, StoreError> {
    mutate_agent(
        pool,
        authorization,
        command.principal,
        command.agent_id,
        "set_agent_model",
        command.idempotency_key,
        command.request_digest,
        move |tx, authorization, authorized| {
            Box::pin(async move {
                // Agent mutation authority holds the transcript row lock until commit.
                let route_id = match command.model_route_id {
                    Some(id) => id,
                    None => {
                        sqlx::query_scalar!(
                            "SELECT model_route_id FROM session_transcripts WHERE id = $1",
                            command.agent_id
                        )
                        .fetch_one(&mut **tx)
                        .await?
                    }
                };
                let thinking = pin_route_tx(
                    tx,
                    authorization,
                    &authorized.authority,
                    route_id,
                    command.thinking.as_ref(),
                )
                .await?;
                sqlx::query!(
                    "UPDATE session_transcripts \
                     SET model_route_id = $2, thinking = $3, \
                         context_generation = context_generation + 1 \
                     WHERE id = $1",
                    command.agent_id,
                    route_id,
                    thinking,
                )
                .execute(&mut **tx)
                .await?;
                Ok(())
            })
        },
    )
    .await
}

pub async fn set_public_agent_approval_mode(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: SetPublicAgentApprovalMode,
) -> Result<PublicAgentConfigOutcome, StoreError> {
    let approval_mode = command
        .approval_mode
        .trim()
        .to_lowercase()
        .parse::<athena_core_control::AgentApprovalMode>()
        .map_err(|_| {
            StoreError::Validation("approval_mode must be ask, edits, or skip".to_string())
        })?;
    mutate_agent(
        pool,
        authorization,
        command.principal,
        command.agent_id,
        "set_agent_approval_mode",
        command.idempotency_key,
        command.request_digest,
        move |tx, _, authorized| {
            Box::pin(async move {
                if authorized.authority.managed_agent_id.is_some() {
                    let path = super::agent_tree::lineage_tx(tx, authorized.agent_id).await?;
                    if approval_mode > path.approval_mode()? {
                        return Err(StoreError::Forbidden(
                            "An Agent cannot relax child approval requirements".into(),
                        ));
                    }
                }
                sqlx::query!(
                    "UPDATE session_transcripts \
                     SET approval_mode = $2, context_generation = context_generation + 1 \
                     WHERE id = $1",
                    command.agent_id,
                    approval_mode.as_str()
                )
                .execute(&mut **tx)
                .await?;
                Ok(())
            })
        },
    )
    .await
}

pub async fn set_public_agent_role(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: SetPublicAgentRole,
) -> Result<PublicAgentConfigOutcome, StoreError> {
    mutate_agent(
        pool,
        authorization,
        command.principal,
        command.agent_id,
        "set_agent_role",
        command.idempotency_key,
        command.request_digest,
        move |tx, _, authorized| {
            Box::pin(async move {
                if authorized.authority.managed_agent_id.is_some() {
                    super::agent_tree::lineage_tx(tx, authorized.agent_id)
                        .await?
                        .check_role_tx(tx, command.authority)
                        .await?;
                }
                let ceiling = if authorized.authority.controller.is_some()
                    || authorized.authority.managed_agent_id.is_some()
                {
                    super::rbac::CallerAuthorityCeiling::RunAction {
                        run_authority: authorized.authority.run_authority,
                        principal_credential_id: authorized.authority.principal_credential_id,
                    }
                } else if let Some(cred) = authorized.authority.credential.as_deref() {
                    super::rbac::CallerAuthorityCeiling::ApiCredential(cred.clone())
                } else {
                    super::rbac::CallerAuthorityCeiling::Human
                };
                let (resolved_authority, _effective_role, _cred_id) =
                    super::rbac::resolve_and_authorize_agent_authority_tx(
                        tx,
                        authorized.authority.lab_id,
                        authorized.authority.principal_user_id,
                        &ceiling,
                        Some(command.authority),
                    )
                    .await?;
                super::rbac::apply_agent_authority_update_tx(
                    tx,
                    authorized.authority.lab_id,
                    authorized.session_id,
                    command.agent_id,
                    authorized.authority.principal_user_id,
                    resolved_authority,
                )
                .await?;
                Ok(())
            })
        },
    )
    .await
}

pub async fn set_public_agent_memory_namespaces(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: SetPublicAgentMemoryNamespaces,
) -> Result<PublicAgentConfigOutcome, StoreError> {
    let memory_namespaces = command
        .memory_namespaces
        .map(athena_core_control::notes::normalize_memory_namespaces)
        .transpose()
        .map_err(StoreError::Validation)?;
    mutate_agent(
        pool,
        authorization,
        command.principal,
        command.agent_id,
        "set_agent_memory_namespaces",
        command.idempotency_key,
        command.request_digest,
        move |tx, _, authorized| {
            Box::pin(async move {
                if authorized.authority.managed_agent_id.is_some() {
                    let path = super::agent_tree::lineage_tx(tx, authorized.agent_id).await?;
                    let grant = memory_namespaces.as_deref().ok_or_else(|| {
                        StoreError::Forbidden(
                            "An Agent cannot remove child memory restrictions".into(),
                        )
                    })?;
                    path.check_memory(grant)?;
                }
                sqlx::query!(
                    "UPDATE session_transcripts \
                     SET memory_namespaces = $2, context_generation = context_generation + 1 \
                     WHERE id = $1",
                    command.agent_id,
                    memory_namespaces.as_deref()
                )
                .execute(&mut **tx)
                .await?;
                Ok(())
            })
        },
    )
    .await
}

async fn mutate_agent<F>(
    pool: &PgPool,
    authorization: &AuthorizationService,
    principal: SessionApiPrincipal,
    agent_id: Uuid,
    command_kind: &'static str,
    idempotency_key: String,
    request_digest: String,
    mutate: F,
) -> Result<PublicAgentConfigOutcome, StoreError>
where
    F: for<'a> FnOnce(
        &'a mut Transaction<'_, Postgres>,
        &'a AuthorizationService,
        &'a AuthorizedAgent,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), StoreError>> + Send + 'a>,
    >,
{
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_agent_mutation_tx(
        &mut tx,
        authorization,
        &principal,
        agent_id,
    )
    .await?;
    let command_scope = agent_command_scope(&authorized);
    let ledger = LedgerIdentity {
        key: &idempotency_key,
        command_kind,
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest: &request_digest,
    };
    if let Some(replay) =
        session_idempotency::lock_and_replay_tx::<PublicAgentConfigReplay>(&mut tx, &ledger).await?
    {
        if replay.agent_id != agent_id {
            return Err(StoreError::Internal(
                "Agent config idempotency result has the wrong Agent".to_string(),
            ));
        }
        tx.commit().await?;
        return Ok(PublicAgentConfigOutcome {
            agent_id,
            session_id: authorized.session_id,
            idempotent_replay: true,
        });
    }
    session_api_authority::require_active_agent_tx(&mut tx, &authorized).await?;
    mutate(&mut tx, authorization, &authorized).await?;
    session_idempotency::record_tx(&mut tx, &ledger, &PublicAgentConfigReplay { agent_id }).await?;
    tx.commit().await?;
    Ok(PublicAgentConfigOutcome {
        agent_id,
        session_id: authorized.session_id,
        idempotent_replay: false,
    })
}

fn agent_command_scope(authorized: &AuthorizedAgent) -> String {
    session_idempotency::mutation_scope(&authorized.authority, authorized.agent_id.to_string())
}

const MAX_AGENT_TITLE_CHARS: usize = 120;

/// Normalize and validate an optional custom Agent title.
pub fn normalize_agent_title(title: Option<&str>) -> Result<Option<String>, String> {
    let normalized = title
        .map(|value| value.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|value| !value.is_empty());
    if let Some(value) = &normalized {
        if value.chars().count() > MAX_AGENT_TITLE_CHARS {
            return Err(format!(
                "Agent title must be at most {MAX_AGENT_TITLE_CHARS} characters"
            ));
        }
    }
    Ok(normalized)
}

#[derive(Debug, Clone)]
pub struct RenamePublicAgent {
    pub principal: SessionApiPrincipal,
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub agent_id: Uuid,
    pub title: Option<String>,
}

/// Set or clear an Agent title while retaining current authority through commit.
pub async fn rename_public_agent(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: RenamePublicAgent,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_agent_mutation_tx(
        &mut tx,
        authorization,
        &command.principal,
        command.agent_id,
    )
    .await?;
    let RenamePublicAgent {
        lab_id,
        session_id,
        agent_id,
        title,
        ..
    } = command;
    if authorized.session_id != session_id || authorized.authority.lab_id != lab_id {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: agent_id,
        });
    }
    session_api_authority::require_current_agent_tx(&mut tx, &authorized).await?;
    let user_id = authorized.owner_user_id;
    let normalized = normalize_agent_title(title.as_deref()).map_err(StoreError::Validation)?;
    let result = sqlx::query!(
        "UPDATE session_transcripts transcript \
         SET title = $1 \
         FROM athena_sessions session \
         WHERE transcript.id = $2 \
           AND transcript.session_id = $3 \
           AND transcript.user_id = $4 \
           AND session.id = transcript.session_id \
           AND session.lab_id = $5 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        normalized.as_deref(),
        agent_id,
        session_id,
        user_id,
        lab_id,
    )
    .execute(&mut *tx)
    .await?;
    if result.rows_affected() == 0 {
        return Err(StoreError::NotFound {
            entity: "agent",
            id: agent_id,
        });
    }
    tx.commit().await?;
    Ok(())
}
