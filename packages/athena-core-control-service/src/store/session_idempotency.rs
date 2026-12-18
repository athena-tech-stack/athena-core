//! Shared durable idempotency ledger for public Session/Agent mutations.
//!
//! Callers establish authority and lifecycle locks in the same transaction.
//! This module only serializes one exact command identity, verifies its
//! normalized request digest, and stores/replays the typed result.

use serde::{de::DeserializeOwned, Serialize};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::{session_api_authority::SessionApiAuthority, StoreError};

pub const IDEMPOTENCY_CONFLICT: &str = "idempotency key was already used for a different request";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerIdentity<'a> {
    pub key: &'a str,
    pub command_kind: &'static str,
    pub command_scope: &'a str,
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub request_digest: &'a str,
}

pub async fn lock_and_replay_tx<T: DeserializeOwned>(
    tx: &mut Transaction<'_, Postgres>,
    identity: &LedgerIdentity<'_>,
) -> Result<Option<T>, StoreError> {
    let lock_scope = format!(
        "session-api:{}:{}:{}",
        identity.command_kind, identity.command_scope, identity.key
    );
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        lock_scope
    )
    .execute(&mut **tx)
    .await?;
    let row = sqlx::query!(
        "SELECT lab_id, principal_user_id, request_digest, result \
         FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = $2 AND command_scope = $3 \
         FOR UPDATE",
        identity.key,
        identity.command_kind,
        identity.command_scope
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.lab_id != Some(identity.lab_id)
        || row.principal_user_id != Some(identity.principal_user_id)
        || row.request_digest.as_deref() != Some(identity.request_digest)
    {
        return Err(StoreError::Conflict(IDEMPOTENCY_CONFLICT.to_string()));
    }
    serde_json::from_value(row.result)
        .map(Some)
        .map_err(|error| StoreError::Internal(format!("invalid idempotency result: {error}")))
}

pub async fn record_tx<T: Serialize>(
    tx: &mut Transaction<'_, Postgres>,
    identity: &LedgerIdentity<'_>,
    result: &T,
) -> Result<(), StoreError> {
    let result = serde_json::to_value(result)
        .map_err(|error| StoreError::Internal(format!("idempotency result failed: {error}")))?;
    sqlx::query!(
        "INSERT INTO core_control_idempotency_keys \
             (request_id, command_kind, command_scope, lab_id, principal_user_id, \
              request_digest, run_id, result, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, NULL, $7, now())",
        identity.key,
        identity.command_kind,
        identity.command_scope,
        identity.lab_id,
        identity.principal_user_id,
        identity.request_digest,
        result
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub fn mutation_scope(authority: &SessionApiAuthority, resource: String) -> String {
    if let Some(agent_id) = authority.managed_agent_id {
        return format!(
            "{resource}:{}:agent:{agent_id}",
            authority.principal_user_id
        );
    }
    match authority.controller.as_ref() {
        Some(controller) => format!(
            "{resource}:{}:action:{}:{}",
            authority.principal_user_id,
            controller.run_id(),
            controller.node_id(),
        ),
        None => format!("{resource}:{}:human", authority.principal_user_id),
    }
}
