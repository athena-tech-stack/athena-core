//! External branch abandonment composes lab authority and the shared replay ledger.

use athena_core_control::{normalize_repo_identity, repo_identity::canonicalize_branch_name};
use athena_core_control_service::store::{
    authoring_context_retirement::{retire_context_tx, ContextRetirementReceipt},
    session_api_authority,
    session_idempotency::{self, LedgerIdentity},
    StoreError,
};
use uuid::Uuid;

use super::{
    application::{application_store_error, canonical_digest, validate_idempotency_key},
    reads::principal,
    resources, RepoApplication,
};
use crate::run_api::{ApplicationError, RunCaller};

pub(crate) struct RetireRepoBranchCommand {
    pub requested_lab_id: Option<Uuid>,
    pub canonical_ref: String,
    pub branch_name: String,
    pub idempotency_key: String,
}

impl RepoApplication {
    pub(crate) async fn retire_repo_branch(
        &self,
        caller: &RunCaller,
        command: RetireRepoBranchCommand,
    ) -> Result<ContextRetirementReceipt, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let canonical_ref = normalize_repo_identity(&command.canonical_ref);
        let branch_name =
            canonicalize_branch_name(&command.branch_name, Some("origin")).map_err(|error| {
                ApplicationError::known_invalid("invalid_branch", "branch_name", error.to_string())
            })?;
        let digest = canonical_digest(serde_json::json!({
            "canonical_ref": canonical_ref, "branch_name": branch_name,
        }))?;
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        let authority = session_api_authority::authorize_requested_lab_shared_mutation_tx(
            &mut tx,
            self.store.authorization(),
            &principal(caller),
            command.requested_lab_id,
        )
        .await
        .map_err(application_store_error)?;
        let scope =
            session_idempotency::mutation_scope(&authority, format!("lab:{}", authority.lab_id));
        let identity = LedgerIdentity {
            key: &command.idempotency_key,
            command_kind: "repo.retire_branch",
            command_scope: &scope,
            lab_id: authority.lab_id,
            principal_user_id: authority.principal_user_id,
            request_digest: &digest,
        };
        // Replay before resolving the branch name: a new context may now own it.
        if let Some(receipt) = session_idempotency::lock_and_replay_tx(&mut tx, &identity)
            .await
            .map_err(application_store_error)?
        {
            tx.commit()
                .await
                .map_err(StoreError::from)
                .map_err(application_store_error)?;
            return Ok(receipt);
        }
        let (workspace_id, _) =
            resources::workspace_id_for_repo_tx(&mut tx, authority.lab_id, &canonical_ref).await?;
        let receipt = retire_context_tx(
            &mut tx,
            authority.lab_id,
            workspace_id,
            &branch_name,
            Uuid::new_v4(),
        )
        .await
        .map_err(application_store_error)?;
        session_idempotency::record_tx(&mut tx, &identity, &receipt)
            .await
            .map_err(application_store_error)?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        Ok(receipt)
    }
}

#[derive(serde::Serialize)]
pub(crate) struct RepoRetirementStatus {
    pub operation_id: Uuid,
    pub retirement: &'static str,
    pub cleanup: RetirementCleanupStatus,
}

#[derive(serde::Serialize)]
pub(crate) struct RetirementCleanupStatus {
    pub pending: i64,
    pub completed: i64,
    pub retained_repository_roots: i64,
}

impl RepoApplication {
    pub(crate) async fn repo_retirement_status(
        &self,
        receipt: &ContextRetirementReceipt,
        offset: i64,
        limit: i64,
    ) -> Result<(RepoRetirementStatus, Vec<serde_json::Value>), ApplicationError> {
        // Only called after authorized admission/replay; the receipt is never
        // accepted as an unauthenticated external lookup selector.
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        let cleanup = sqlx::query_as!(
            RetirementCleanupStatus,
            "SELECT count(*) FILTER (WHERE retirement_cleanup_completed_at IS NULL) AS \"pending!\",
                    count(*) FILTER (WHERE retirement_cleanup_completed_at IS NOT NULL) AS \"completed!\",
                    count(*) FILTER (WHERE binding_kind = 'repository_root' AND retirement_cleanup_completed_at IS NOT NULL) AS \"retained_repository_roots!\"
             FROM context_materialization_bindings
             WHERE authoring_context_id = $1 AND retirement_command_id IS NOT NULL",
            receipt.authoring_context_id,
        ).fetch_one(&mut *tx).await.map_err(StoreError::from).map_err(application_store_error)?;
        let rows = sqlx::query!(
            "SELECT binding.id, binding.compute_endpoint_id, binding.materialized_path,
                    binding.binding_kind, binding.retirement_cleanup_completed_at,
                    endpoint.revoked_at,
                    COALESCE(endpoint.status = 'connected' AND endpoint.revoked_at IS NULL
                        AND endpoint.connection_lease_expires_at > now(), false) AS \"connected!\",
                    command.id AS \"command_id?\", command.accepted_at,
                    command.result_proto, command.last_error
             FROM context_materialization_bindings binding
             JOIN compute_endpoints endpoint ON endpoint.id = binding.compute_endpoint_id
             LEFT JOIN compute_endpoint_outbound_commands command ON command.id = binding.retirement_command_id
             WHERE binding.authoring_context_id = $1 AND binding.retirement_command_id IS NOT NULL
             ORDER BY binding.id LIMIT $2 OFFSET $3",
            receipt.authoring_context_id, limit, offset,
        ).fetch_all(&mut *tx).await.map_err(StoreError::from).map_err(application_store_error)?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        let checkouts = rows.into_iter().map(|row| {
            use athena_proto::runtime::endpoint::v1::command_result;
            let result = row.result_proto.as_deref()
                .map(crate::endpoint_command_journal::decode_stored_command_result)
                .transpose().map_err(StoreError::Internal).map_err(application_store_error)?;
            let mut last_error = row.last_error;
            let state = if row.retirement_cleanup_completed_at.is_some() {
                "completed"
            } else if let Some(result) = result {
                match result.outcome {
                    Some(command_result::Outcome::Completed(_)) => "awaiting_reconciliation",
                    Some(command_result::Outcome::Failure(failure)) => {
                        last_error = Some(failure.message);
                        "failed"
                    }
                    _ => return Err(application_store_error(StoreError::Internal(
                        "invalid retirement cleanup result".into()))),
                }
            } else if row.accepted_at.is_some() {
                "accepted"
            } else if !row.connected {
                "waiting_for_endpoint"
            } else if row.command_id.is_some() {
                "queued"
            } else {
                "awaiting_dispatch"
            };
            Ok(serde_json::json!({
                "binding_id": row.id,
                "endpoint_id": row.compute_endpoint_id,
                "endpoint_status": if row.revoked_at.is_some() { "revoked" } else if row.connected { "connected" } else { "disconnected" },
                "path": row.materialized_path,
                "binding_kind": row.binding_kind,
                "state": state,
                "command_id": row.command_id,
                "accepted_at": row.accepted_at,
                "completed_at": row.retirement_cleanup_completed_at,
                "last_error": last_error,
            }))
        }).collect::<Result<Vec<_>, ApplicationError>>()?;
        Ok((
            RepoRetirementStatus {
                operation_id: receipt.operation_id,
                retirement: "accepted",
                cleanup,
            },
            checkouts,
        ))
    }
}
