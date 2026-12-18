//! Explicit abandonment of one exact context. Bindings retain cleanup intent;
//! the existing idempotency ledger pins retries to the admitted context identity.

use super::StoreError;
use prost::Message;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextRetirementReceipt {
    pub authoring_context_id: Uuid,
    pub operation_id: Uuid,
}

/// Serialize retirement with passive branch discovery, including the interval
/// in which no active context exists for a name.
pub async fn lock_branch_lifecycle_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: Uuid,
    branch_name: &str,
) -> Result<(), StoreError> {
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("branch-lifecycle:{workspace_id}:{branch_name}"),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Hold this lock through admission of any operation that can use a context.
/// Retirement holds the conflicting UPDATE lock through its blocker checks.
pub async fn lock_active_context_tx(
    tx: &mut Transaction<'_, Postgres>,
    context_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query_scalar!(
        "SELECT id FROM authoring_contexts WHERE id = $1 AND retired_at IS NULL FOR SHARE",
        context_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("Branch is retired or unavailable".into()))?;
    Ok(())
}

/// Caller establishes lab mutation authority and locks its idempotency key first.
/// All usage and unfinished-command blockers are checked before retirement writes.
/// No physical cleanup or remote Git operation occurs inside this transaction.
pub async fn retire_context_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    workspace_id: Uuid,
    branch_name: &str,
    operation_id: Uuid,
) -> Result<ContextRetirementReceipt, StoreError> {
    lock_branch_lifecycle_tx(tx, workspace_id, branch_name).await?;
    let context = sqlx::query!(
        "SELECT id, repo_id FROM authoring_contexts
         WHERE lab_id = $1 AND workspace_id = $2 AND branch_name = $3
           AND retired_at IS NULL FOR UPDATE",
        lab_id,
        workspace_id,
        branch_name,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("Active branch was not found".into()))?;
    // Archived sessions retain historical selections, but cannot admit new work.
    // Do not lock attachment rows after the context: attachment mutations lock
    // their session/attachment first and then acquire the context admission lock.
    let attached = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_attachments attachment
         JOIN athena_sessions session ON session.id = attachment.session_id
         WHERE attachment.selected_authoring_context_id = $1
           AND session.archived_at IS NULL) AS \"attached!\"",
        context.id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if attached {
        return Err(StoreError::Conflict(
            "Branch still has session attachments".into(),
        ));
    }
    let busy = sqlx::query_scalar!(
        "SELECT (
           EXISTS(SELECT 1 FROM session_attachment_mutation_claims
                  WHERE authoring_context_id = $1 AND status = 'active' AND lease_expires_at > now())
           OR EXISTS(SELECT 1 FROM authoring_context_discovery_refresh_claims
                     WHERE authoring_context_id = $1 AND expires_at > now())
           OR EXISTS(SELECT 1 FROM session_process_sessions process
                     JOIN context_materialization_bindings binding ON binding.id = process.materialization_binding_id
                     WHERE binding.authoring_context_id = $1
                       AND process.state IN ('starting', 'running', 'outcome_unknown'))
         ) AS \"busy!\"",
        context.id,
    ).fetch_one(&mut **tx).await?;
    if busy {
        return Err(StoreError::Conflict(
            "Branch still has an active operation".into(),
        ));
    }
    reject_inflight_commands_tx(tx, lab_id, context.id).await?;

    // Capture the exact currently owned bindings even while their endpoints
    // are offline. Later dispatch uses these command IDs; it never rediscovers
    // cleanup targets by branch name or by a replacement context.
    sqlx::query!(
        "UPDATE context_materialization_bindings SET retirement_command_id = gen_random_uuid()
         WHERE authoring_context_id = $1 AND binding_state = 'active' AND released_at IS NULL",
        context.id,
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "UPDATE authoring_contexts SET retired_at = now(), retirement_operation_id = $2, updated_at = now()
         WHERE id = $1",
        context.id, operation_id,
    ).execute(&mut **tx).await?;
    sqlx::query!(
        "DELETE FROM published_branch_heads WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3",
        lab_id, context.repo_id, branch_name,
    ).execute(&mut **tx).await?;
    Ok(ContextRetirementReceipt {
        authoring_context_id: context.id,
        operation_id,
    })
}

/// Admission holds the context UPDATE lock; enqueue holds its matching SHARE
/// lock through command persistence. Expired claim leases cannot hide durable
/// commands that have not yet reached a terminal result.
async fn reject_inflight_commands_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    lab_id: Uuid,
    context_id: Uuid,
) -> Result<(), StoreError> {
    let commands = sqlx::query!(
        "SELECT command.payload_proto FROM compute_endpoint_outbound_commands command
         JOIN compute_endpoints endpoint ON endpoint.id = command.compute_endpoint_id
         JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id
         WHERE pool.lab_id = $1 AND command.completed_at IS NULL",
        lab_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    let context_id = context_id.to_string();
    for row in commands {
        let command = athena_proto::runtime::endpoint::v1::EndpointCommand::decode(
            row.payload_proto.as_slice(),
        )
        .map_err(|error| StoreError::Internal(error.to_string()))?;
        if command
            .payload
            .as_ref()
            .and_then(|payload| payload.materialization())
            .is_some_and(|fence| fence.authoring_context_id == context_id)
        {
            return Err(StoreError::Conflict(
                "Branch still has an unfinished endpoint operation".into(),
            ));
        }
    }
    Ok(())
}
