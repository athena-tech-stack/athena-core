//! Retirement cleanup is durable binding work delivered by the existing endpoint journal.
use athena_core_control_service::store::StoreError;
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, DeleteMaterializationCommand, MaterializationFence,
};
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use prost::Message;
use sqlx::PgPool;
use std::time::Duration;
use uuid::Uuid;

pub(crate) async fn reconcile(pool: &PgPool) -> Result<(), StoreError> {
    let mut after: Option<Uuid> = None;
    loop {
        let pending = sqlx::query!(
            "SELECT binding.id, binding.compute_endpoint_id, binding.retirement_command_id AS \"command_id!\"
             FROM context_materialization_bindings binding
             JOIN authoring_contexts context ON context.id = binding.authoring_context_id
             WHERE context.retired_at IS NOT NULL AND binding.retirement_command_id IS NOT NULL
               AND binding.retirement_cleanup_completed_at IS NULL
               AND ($1::uuid IS NULL OR binding.id > $1)
             ORDER BY binding.id LIMIT 128", after,
        ).fetch_all(pool).await?;
        if pending.is_empty() {
            break;
        }
        for binding in pending {
            after = Some(binding.id);
            if let Err(error) = reconcile_binding(
                pool,
                binding.id,
                binding.compute_endpoint_id,
                binding.command_id,
            )
            .await
            {
                tracing::warn!(binding_id = %binding.id, %error, "retirement binding cleanup remains pending");
            }
        }
    }
    Ok(())
}

async fn reconcile_binding(
    pool: &PgPool,
    binding_id: Uuid,
    endpoint_id: Uuid,
    command_id: Uuid,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let endpoint = sqlx::query!(
        "SELECT connection_generation, COALESCE(status = 'connected' AND revoked_at IS NULL
          AND connection_lease_expires_at > now(), false) AS \"connected!\"
         FROM compute_endpoints WHERE id = $1 FOR SHARE",
        endpoint_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(endpoint) = endpoint else {
        return Ok(());
    };
    crate::endpoint_command_journal::lock_enqueue_tx(&mut tx, command_id).await?;
    let row = sqlx::query!(
        "SELECT binding.authoring_context_id, binding.workspace_id, binding.materialized_path,
                binding.binding_kind, context.branch_name, context.retirement_operation_id AS \"operation_id!\"
         FROM context_materialization_bindings binding
         JOIN authoring_contexts context ON context.id = binding.authoring_context_id
         WHERE binding.id = $1 AND binding.retirement_command_id = $2
           AND binding.retirement_cleanup_completed_at IS NULL AND context.retired_at IS NOT NULL
         FOR UPDATE OF binding", binding_id, command_id,
    ).fetch_optional(&mut *tx).await?;
    let Some(row) = row else { return Ok(()) };
    let existing = sqlx::query!(
        "SELECT result_proto, accepted_at, expires_at, completed_at, payload_proto
         FROM compute_endpoint_outbound_commands WHERE id = $1",
        command_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(existing) = existing {
        if let Some(bytes) = existing.result_proto {
            let result = crate::endpoint_command_journal::decode_stored_command_result(&bytes)
                .map_err(StoreError::Internal)?;
            if result.command_id != command_id.to_string() {
                return Err(StoreError::Internal(
                    "retirement result command identity mismatch".into(),
                ));
            }
            if matches!(result.outcome, Some(command_result::Outcome::Completed(_))) {
                athena_core_control_service::store::maintenance_cleanup::mark_binding_retirement_completed_tx(
                    &mut tx,
                    binding_id,
                    command_id,
                )
                .await?;
            } else if existing
                .completed_at
                .is_some_and(|at| at < chrono::Utc::now() - chrono::Duration::minutes(1))
            {
                // A terminal failed/ambiguous command can be retried because the
                // exact path remains reserved and deletion reconciles Git inventory.
                athena_core_control_service::store::maintenance_cleanup::rotate_binding_retirement_command_tx(
                    &mut tx,
                    binding_id,
                    Uuid::new_v4(),
                )
                .await?;
            }
        } else if existing.accepted_at.is_none() && existing.expires_at < chrono::Utc::now() {
            // A missing acceptance acknowledgement is not proof that execution
            // never started. Renew delivery of the SAME command identity so the
            // endpoint journal deduplicates it even after an acknowledgement loss.
            let mut command = athena_proto::runtime::endpoint::v1::EndpointCommand::decode(
                existing.payload_proto.as_slice(),
            )
            .map_err(|error| StoreError::Internal(error.to_string()))?;
            let expires_at = chrono::Utc::now() + chrono::Duration::seconds(120);
            command.deadline_unix_ms = u64::try_from(expires_at.timestamp_millis())
                .map_err(|error| StoreError::Internal(error.to_string()))?;
            sqlx::query!(
                "UPDATE compute_endpoint_outbound_commands SET expires_at = $2, payload_proto = $3
                 WHERE id = $1 AND accepted_at IS NULL AND result_proto IS NULL",
                command_id,
                expires_at,
                command.encode_to_vec(),
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        return Ok(());
    }
    if !endpoint.connected {
        return Ok(());
    }
    let generation = endpoint
        .connection_generation
        .and_then(|value| u64::try_from(value).ok())
        .and_then(|n| ComputeEndpointConnectionGeneration::new(n).ok())
        .ok_or_else(|| StoreError::Internal("invalid endpoint generation".into()))?;
    let command = crate::endpoint_transport::command_bus::build_endpoint_command(
        command_id,
        generation,
        Duration::from_secs(120),
        endpoint_command::Payload::DeleteMaterialization(DeleteMaterializationCommand {
            materialization: Some(MaterializationFence {
                workspace_id: row.workspace_id.to_string(),
                authoring_context_id: row.authoring_context_id.to_string(),
                context_materialization_binding_id: binding_id.to_string(),
                branch_name: row.branch_name,
            }),
            expected_path: row.materialized_path,
            repository_root: row.binding_kind == "repository_root",
            retirement_operation_id: row.operation_id.to_string(),
        }),
    );
    let ingress = crate::endpoint_command_journal::ingress(endpoint_id, &command)
        .map_err(StoreError::Internal)?;
    crate::endpoint_command_journal::enqueue_tx(&mut tx, &ingress)
        .await
        .map_err(|error| StoreError::Internal(error.to_string()))?;
    tx.commit().await?;
    Ok(())
}
