//! Short-lived Agent-scoped JWTs for ManagedAgent (REPL) gRPC callers.
//!
//! Tokens carry immutable identity claims (`agent_id`, `owner_user_id`, `lab_id`,
//! `session_id`), while every authenticated request re-verifies the live
//! `session_transcripts` and `athena_sessions` rows in PostgreSQL so ended
//! Agents, archived Sessions, narrowed `AgentAuthority`, and updated
//! `memory_namespaces` take effect immediately.

use athena_core_control::LabAction;
use athena_core_control_service::store::{
    agent_tree,
    session_api_authority::{self, SessionApiPrincipal},
    PgCoreControlStore, StoreError,
};
use chrono::{Duration, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

use super::AuthConfig;
use crate::ApplicationError;

pub const AGENT_REPL_TOKEN_KIND: &str = "agent_repl";
const DEFAULT_AGENT_REPL_TTL_SECONDS: i64 = 300;
const MAX_AGENT_REPL_TTL_SECONDS: i64 = 3600;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentReplJwtClaims {
    pub kind: String,
    pub agent_id: Uuid,
    pub owner_user_id: Uuid,
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub exp: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedAgentCaller {
    pub agent_id: Uuid,
    pub owner_user_id: Uuid,
    pub lab_id: Uuid,
    pub session_id: Uuid,
}

/// Mint a short-lived Agent-scoped JWT signed with the configured control-API JWT secret.
pub fn issue_agent_repl_jwt(
    auth: &AuthConfig,
    agent_id: Uuid,
    owner_user_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
    ttl_seconds: Option<i64>,
) -> Result<String, ApplicationError> {
    if agent_id.is_nil() || owner_user_id.is_nil() || lab_id.is_nil() || session_id.is_nil() {
        return Err(ApplicationError::known_invalid(
            "invalid_uuid",
            "claims",
            "Agent REPL JWT claims must be non-nil UUIDs",
        ));
    }
    let ttl = ttl_seconds
        .unwrap_or(DEFAULT_AGENT_REPL_TTL_SECONDS)
        .clamp(1, MAX_AGENT_REPL_TTL_SECONDS);
    let exp = (Utc::now() + Duration::seconds(ttl)).timestamp();
    let exp = usize::try_from(exp)
        .map_err(|_| ApplicationError::known_internal("invalid agent REPL JWT expiry"))?;
    let claims = AgentReplJwtClaims {
        kind: AGENT_REPL_TOKEN_KIND.to_string(),
        agent_id,
        owner_user_id,
        lab_id,
        session_id,
        exp,
    };
    auth.encode_token(&claims)
        .map_err(|error| ApplicationError::known_internal(format!("JWT encoding failed: {error}")))
}

/// Verify signature, expiry, and structure of an Agent-scoped REPL JWT.
pub fn verify_agent_repl_jwt(
    auth: &AuthConfig,
    token: &str,
) -> Result<AgentReplJwtClaims, ApplicationError> {
    let claims = auth
        .decode_token::<AgentReplJwtClaims>(token)
        .map_err(|_| ApplicationError::known_unauthenticated("Invalid or expired agent token"))?;
    if claims.kind != AGENT_REPL_TOKEN_KIND {
        return Err(ApplicationError::known_unauthenticated(
            "Invalid agent token kind",
        ));
    }
    if claims.agent_id.is_nil()
        || claims.owner_user_id.is_nil()
        || claims.lab_id.is_nil()
        || claims.session_id.is_nil()
    {
        return Err(ApplicationError::known_unauthenticated(
            "Agent token claims contain nil UUID",
        ));
    }
    Ok(claims)
}

/// Authenticate a `ManagedAgent` bearer token if it is an `agent_repl` JWT,
/// re-verifying live Postgres state (active Session, open Agent, live
/// `AgentAuthority` and `memory_namespaces`). Returns `Ok(None)` for non-REPL
/// credentials so standard human/API-key auth handles them.
pub async fn authenticate_agent_repl_jwt(
    pool: &PgPool,
    auth: &AuthConfig,
    token: &str,
) -> Result<Option<ManagedAgentCaller>, ApplicationError> {
    if !super::has_jwt_kind(token, AGENT_REPL_TOKEN_KIND) {
        return Ok(None);
    }
    let claims = verify_agent_repl_jwt(auth, token)?;

    let mut tx = pool
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?;

    let path = agent_tree::lineage_tx(&mut tx, claims.agent_id)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    let agent = path.agent();
    if path.require_active().is_err()
        || (agent.session_id, agent.lab_id, agent.user_id)
            != (claims.session_id, claims.lab_id, claims.owner_user_id)
    {
        return Err(ApplicationError::known_unauthenticated(
            "Agent identity is no longer active",
        ));
    }
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?;

    Ok(Some(ManagedAgentCaller {
        agent_id: claims.agent_id,
        owner_user_id: claims.owner_user_id,
        lab_id: claims.lab_id,
        session_id: claims.session_id,
    }))
}

/// Enforce both lab scope and the Agent's effective `AgentAuthority` ceiling
/// (capped by its owner's current lab role) for `required_action`.
pub async fn enforce_managed_agent_lab_action(
    store: &PgCoreControlStore,
    agent: &ManagedAgentCaller,
    target_lab_id: Option<Uuid>,
    required_action: LabAction,
) -> Result<(), ApplicationError> {
    if target_lab_id.is_some_and(|lab_id| lab_id != agent.lab_id) {
        return Err(ApplicationError::known_forbidden(
            "Managed agent cannot access a different lab",
        ));
    }
    let mut tx = store
        .pool()
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?;
    session_api_authority::authorize_lab_tx(
        &mut tx,
        store.authorization(),
        &SessionApiPrincipal::ManagedAgent {
            agent_id: agent.agent_id,
            owner_user_id: agent.owner_user_id,
            lab_id: agent.lab_id,
            session_id: agent.session_id,
        },
        agent.lab_id,
        required_action,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)
}
