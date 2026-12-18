//! Principal-bound receipts for externally initiated durable commands.
//!
//! Receipts bind the original principal and the canonical semantic request.
//! Each command owner controls its authorization and replay order. The
//! advisory lock serializes concurrent first submissions before a receipt
//! exists.

use super::*;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExternalCommandPrincipal {
    Human(Uuid),
    ApiCredential(Uuid),
    ActionFingerprint(String),
}

impl ExternalCommandPrincipal {
    pub(crate) const fn human(user_id: Uuid) -> Self {
        Self::Human(user_id)
    }

    pub(crate) fn action(identity: &ActionAttemptIdentity) -> Self {
        Self::ActionFingerprint(action_identity_fingerprint(identity))
    }

    fn user_id(&self) -> Option<Uuid> {
        match self {
            Self::Human(user_id) => Some(*user_id),
            Self::ActionFingerprint(_) | Self::ApiCredential(_) => None,
        }
    }

    fn credential_id(&self) -> Option<Uuid> {
        match self {
            Self::ApiCredential(id) => Some(*id),
            _ => None,
        }
    }

    fn action_fingerprint(&self) -> Option<&str> {
        match self {
            Self::Human(_) | Self::ApiCredential(_) => None,
            Self::ActionFingerprint(fingerprint) => Some(fingerprint),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ExternalCommandIdentity {
    pub(crate) request_id: String,
    pub(crate) command_kind: &'static str,
    pub(crate) command_scope: String,
    pub(crate) principal: ExternalCommandPrincipal,
    pub(crate) request_digest: String,
}

impl ExternalCommandIdentity {
    pub(super) fn for_caller(
        caller: &session_api_authority::SessionApiPrincipal,
        request_id: &str,
        command_kind: &'static str,
        scope: String,
        semantic_request: serde_json::Value,
    ) -> Result<Self, StoreError> {
        use session_api_authority::SessionApiPrincipal::*;
        let (scope, principal) = match caller {
            Human { user_id } => (scope, ExternalCommandPrincipal::human(*user_id)),
            ApiCredential(cred) => (scope, ExternalCommandPrincipal::ApiCredential(cred.id)),
            ManagedAgent {
                agent_id,
                owner_user_id,
                ..
            } => (
                format!("{scope}:agent:{agent_id}"),
                ExternalCommandPrincipal::human(*owner_user_id),
            ),
            McpRepl(grant) => (
                format!("{scope}:mcp:{}:{}", grant.grant_id, grant.session_id),
                ExternalCommandPrincipal::human(grant.user_id),
            ),
            Action { action_match } => {
                // Replacement dispatches of one logical attempt inherit its receipts.
                let attempt_id = action_match.identity.execution_attempt_id;
                (
                    format!("{scope}:{attempt_id}"),
                    ExternalCommandPrincipal::ActionFingerprint(canonical_request_digest(
                        &serde_json::json!({"execution_attempt_id": attempt_id}),
                    )?),
                )
            }
        };
        Self::new(request_id, command_kind, scope, principal, semantic_request)
    }

    pub(crate) fn new(
        request_id: &str,
        command_kind: &'static str,
        command_scope: String,
        principal: ExternalCommandPrincipal,
        semantic_request: serde_json::Value,
    ) -> Result<Self, StoreError> {
        Ok(Self {
            request_id: request_id.to_string(),
            command_kind,
            command_scope,
            principal,
            request_digest: canonical_request_digest(&semantic_request)?,
        })
    }
}

#[derive(Debug)]
pub(crate) struct ExternalCommandReceipt {
    pub(crate) run_id: Option<Uuid>,
    pub(crate) result: serde_json::Value,
}

pub(crate) fn canonical_request_digest(
    semantic_request: &serde_json::Value,
) -> Result<String, StoreError> {
    let encoded = athena_core_control::canonical_json_bytes(semantic_request).map_err(|error| {
        StoreError::Internal(format!("request digest serialization failed: {error}"))
    })?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

pub(super) async fn lock_external_identity_tx(
    tx: &mut Transaction<'_, Postgres>,
    identity: &ExternalCommandIdentity,
) -> Result<(), StoreError> {
    let lock_key = format!(
        "external-command:{}:{}:{}",
        identity.command_kind, identity.command_scope, identity.request_id
    );
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        lock_key,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn external_command_replay_tx(
    tx: &mut Transaction<'_, Postgres>,
    identity: &ExternalCommandIdentity,
) -> Result<Option<ExternalCommandReceipt>, StoreError> {
    lock_external_identity_tx(tx, identity).await?;
    let row = sqlx::query!(
        r#"
        SELECT principal_user_id, principal_credential_id,
               action_principal_fingerprint,
               request_digest,
               run_id,
               result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = $2
          AND command_scope = $3
        FOR UPDATE
        "#,
        identity.request_id,
        identity.command_kind,
        identity.command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.principal_user_id != identity.principal.user_id()
        || row.principal_credential_id != identity.principal.credential_id()
        || row.action_principal_fingerprint.as_deref() != identity.principal.action_fingerprint()
        || row.request_digest.as_deref() != Some(identity.request_digest.as_str())
    {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::IdempotencyConflict,
        ));
    }
    Ok(Some(ExternalCommandReceipt {
        run_id: row.run_id,
        result: row.result,
    }))
}

pub(crate) async fn record_external_command_receipt_tx(
    tx: &mut Transaction<'_, Postgres>,
    identity: &ExternalCommandIdentity,
    run_id: Option<Uuid>,
    result: serde_json::Value,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys (
            request_id,
            command_kind,
            command_scope,
            principal_user_id,
            action_principal_fingerprint,
            principal_credential_id,
            request_digest,
            run_id,
            result,
            created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
        "#,
        identity.request_id,
        identity.command_kind,
        identity.command_scope,
        identity.principal.user_id(),
        identity.principal.action_fingerprint(),
        identity.principal.credential_id(),
        identity.request_digest,
        run_id,
        result,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The ledger stores JSONB only. Command owners select their serde result type;
/// persisted shape changes require a one-time schema migration, never a runtime
/// alternate decoder. Request digests are independent of this result encoding.
pub(crate) fn encode_receipt<T: serde::Serialize>(
    result: &T,
) -> Result<serde_json::Value, StoreError> {
    serde_json::to_value(result)
        .map_err(|error| StoreError::Internal(format!("receipt serialization failed: {error}")))
}

pub(crate) fn decode_receipt<T: serde::de::DeserializeOwned>(
    result: &serde_json::Value,
) -> Result<T, StoreError> {
    T::deserialize(result)
        .map_err(|error| StoreError::Conflict(format!("invalid command receipt: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_digest_retains_persisted_request_identity() {
        let request = serde_json::json!({"b": 1, "a": [null, true, {"z": 2, "x": "é"}]});
        assert_eq!(
            canonical_request_digest(&request).unwrap(),
            "83aa8df3bbc5789cd99f3d1da579e3eac37c2aa9566748c4bcd92e6f27517fe6"
        );
    }

    #[test]
    fn canonical_digest_ignores_object_insertion_order() {
        let left = serde_json::json!({"a": 1, "b": {"x": 2, "y": 3}});
        let right = serde_json::json!({"b": {"y": 3, "x": 2}, "a": 1});
        assert_eq!(
            canonical_request_digest(&left).unwrap(),
            canonical_request_digest(&right).unwrap()
        );
    }
}
