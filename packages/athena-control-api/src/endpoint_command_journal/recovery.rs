//! Server-only command recovery for a replacement endpoint session.
//!
//! Commands present in the endpoint journal are reconciled by the endpoint.
//! This module closes the complementary crash window: durable server rows from
//! an older generation that the replacement endpoint did not report.

use crate::endpoint_transport::error_projection::store_status;
use std::collections::BTreeSet;

use athena_core_control_service::store::action_fence::lock_current_endpoint_session_tx;
use athena_proto::runtime::endpoint::v1::{command_result, CommandResult};
#[cfg(test)]
use athena_proto::{endpoint_command_payload_digest, runtime::endpoint::v1::EndpointCommand};
use prost::Message;
use sqlx::PgPool;
use uuid::Uuid;

use athena_runtime_plane_service::state::EndpointCommandIngress;

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct ServerOnlyCommandRecovery {
    pub retargeted_unaccepted: usize,
    pub terminalized_ambiguous: usize,
    pub retained_completed: usize,
}

pub(super) async fn reconcile_server_only_commands(
    pool: &PgPool,
    compute_endpoint_id: Uuid,
    current_generation: i64,
    connection_owner_id: Uuid,
    local_command_ids: &BTreeSet<Uuid>,
) -> Result<ServerOnlyCommandRecovery, tonic::Status> {
    let mut tx = pool.begin().await.map_err(store_status)?;
    if !lock_current_endpoint_session_tx(
        &mut tx,
        compute_endpoint_id,
        current_generation,
        connection_owner_id,
    )
    .await
    .map_err(store_status)?
    {
        return Err(tonic::Status::aborted(
            "endpoint session changed during command recovery",
        ));
    }
    let rows = sqlx::query!(
        "SELECT id, target_connection_generation, payload_proto, payload_digest, \
                accepted_at, result_id, result_proto, completed_at \
         FROM compute_endpoint_outbound_commands \
         WHERE compute_endpoint_id = $1 AND target_connection_generation < $2 \
         ORDER BY target_connection_generation, created_at, id \
         FOR UPDATE",
        compute_endpoint_id,
        current_generation,
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(store_status)?;
    let mut recovery = ServerOnlyCommandRecovery::default();
    for row in rows {
        if local_command_ids.contains(&row.id) {
            continue;
        }
        let mut command = super::decode_persisted_command(
            row.id,
            row.target_connection_generation,
            &row.payload_digest,
            &row.payload_proto,
        )
        .map_err(tonic::Status::data_loss)?;
        match (
            row.accepted_at,
            row.result_id,
            row.result_proto,
            row.completed_at,
        ) {
            (None, None, None, None) => {
                command.target_connection_generation =
                    u64::try_from(current_generation).map_err(|_| {
                        tonic::Status::failed_precondition(
                            "endpoint connection generation exceeds u64",
                        )
                    })?;
                sqlx::query!(
                    "UPDATE compute_endpoint_outbound_commands \
                     SET target_connection_generation = $2, payload_proto = $3, \
                         claimed_by_connection_generation = NULL, claimed_at = NULL, \
                         last_error = NULL \
                     WHERE id = $1",
                    row.id,
                    current_generation,
                    command.encode_to_vec(),
                )
                .execute(&mut *tx)
                .await
                .map_err(store_status)?;
                athena_core_control_service::store::session_attachments::retarget_live_materialization_intents_tx(
                    &mut tx,
                    row.id,
                    compute_endpoint_id,
                    row.target_connection_generation,
                    current_generation,
                )
                .await.map_err(store_status)?;
                recovery.retargeted_unaccepted += 1;
            }
            (Some(_), None, None, None) => {
                let result_id = Uuid::new_v4();
                let result = CommandResult {
                    fence: None,
                    command_id: row.id.to_string(),
                    result_id: result_id.to_string(),
                    outcome: Some(command_result::Outcome::Failure(
                        crate::application_error::encode_protocol_failure(
                            athena_core_control::Failure::outcome_unknown(
                                athena_core_control::FailureKind::FailedPrecondition,
                                athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE,
                                "the endpoint accepted this command but its replacement journal \
                                 has no terminal result; inspect the external outcome before \
                                 issuing another mutation",
                            ),
                        ),
                    )),
                };
                sqlx::query!(
                    "UPDATE compute_endpoint_outbound_commands \
                     SET result_id = $2, result_proto = $3, completed_at = now(), \
                         last_error = NULL \
                     WHERE id = $1",
                    row.id,
                    result_id,
                    result.encode_to_vec(),
                )
                .execute(&mut *tx)
                .await
                .map_err(store_status)?;
                recovery.terminalized_ambiguous += 1;
            }
            (Some(_), Some(result_id), Some(bytes), Some(_)) => {
                let result = super::decode_stored_command_result(bytes.as_slice())
                    .map_err(tonic::Status::data_loss)?;
                if result.command_id != row.id.to_string()
                    || result.result_id != result_id.to_string()
                {
                    return Err(tonic::Status::data_loss(
                        "stored endpoint result does not match its durable identity",
                    ));
                }
                // Preserve the original transport generation after validating
                // the stored canonical result.
                recovery.retained_completed += 1;
            }
            _ => {
                return Err(tonic::Status::data_loss(format!(
                    "stored endpoint command {} violates its atomic result invariant",
                    row.id
                )));
            }
        }
    }
    tx.commit().await.map_err(store_status)?;
    Ok(recovery)
}

pub(crate) fn stored_command_matches_ingress(
    ingress: &EndpointCommandIngress,
    payload_digest: &[u8],
    stored_proto: &[u8],
) -> bool {
    i64::try_from(ingress.target_connection_generation.get())
        .ok()
        .is_some_and(|generation| {
            super::decode_persisted_command(
                ingress.command_id,
                generation,
                payload_digest,
                stored_proto,
            )
            .is_ok()
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::runtime::endpoint::v1::{
        endpoint_command, DrainEndpointCommand, EmptyCommandResult,
    };
    use sqlx::postgres::PgPoolOptions;

    fn command(command_id: Uuid, generation: u64, grace_seconds: u32) -> EndpointCommand {
        let mut command = EndpointCommand {
            command_id: command_id.to_string(),
            target_connection_generation: generation,
            deadline_unix_ms: u64::try_from(
                (chrono::Utc::now() + chrono::Duration::minutes(5)).timestamp_millis(),
            )
            .expect("future deadline"),
            payload: Some(endpoint_command::Payload::Drain(DrainEndpointCommand {
                grace_seconds,
            })),
            ..EndpointCommand::default()
        };
        command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
        command
    }

    #[test]
    fn deterministic_retry_accepts_a_refreshed_envelope_for_the_same_typed_payload() {
        let command_id = Uuid::new_v4();
        let endpoint_id = Uuid::new_v4();
        let stored = command(command_id, 2, 7);
        let mut retry = command(command_id, 2, 7);
        retry.deadline_unix_ms = retry.deadline_unix_ms.saturating_add(30_000);
        let ingress = EndpointCommandIngress {
            command_id,
            compute_endpoint_id: endpoint_id,
            target_connection_generation:
                athena_runtime_plane::ComputeEndpointConnectionGeneration::new(2)
                    .expect("generation"),
            command_proto: retry.encode_to_vec(),
            persisted: None,
        };
        assert_ne!(stored.encode_to_vec(), ingress.command_proto);
        assert!(stored_command_matches_ingress(
            &ingress,
            &retry.payload_digest,
            &stored.encode_to_vec(),
        ));

        let changed = command(command_id, 2, 8);
        assert!(!stored_command_matches_ingress(
            &ingress,
            &changed.payload_digest,
            &stored.encode_to_vec(),
        ));
    }

    #[tokio::test]
    async fn replacement_session_classifies_every_absent_old_generation_command() {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("test database");
        let user_id = Uuid::new_v4();
        let team_id = Uuid::new_v4();
        let lab_id = Uuid::new_v4();
        let compute_pool_id = Uuid::new_v4();
        let endpoint_id = Uuid::new_v4();
        let owner_id = Uuid::new_v4();
        crate::test_support::seed_user_with_personal_team(
            &pool,
            user_id,
            format!("command-recovery-{user_id}@test.local"),
        )
        .await;
        sqlx::query!(
            "INSERT INTO teams (id, name, slug, created_at) \
             VALUES ($1, 'command recovery', $2, now())",
            team_id,
            format!("command-recovery-{team_id}"),
        )
        .execute(&pool)
        .await
        .expect("team");
        sqlx::query!(
            "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
             VALUES ($1, $2, $3, 'command recovery', $4, 'main', now())",
            lab_id,
            user_id,
            team_id,
            format!("command-recovery-{lab_id}"),
        )
        .execute(&pool)
        .await
        .expect("lab");
        sqlx::query!(
            "INSERT INTO compute_pools \
                 (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
             VALUES ($1, $2, 'personal', $3, 'command recovery', '{}'::jsonb, now())",
            compute_pool_id,
            lab_id,
            user_id,
        )
        .execute(&pool)
        .await
        .expect("pool");
        sqlx::query!(
            "INSERT INTO compute_endpoints \
                 (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
                  machine_id, launch_id, name, status, worker_limit, telemetry_json, \
                  connection_owner_id, connection_generation, connection_lease_expires_at, \
                  created_at) \
             VALUES ($1, $2, $3, $4, 'runner', $5, $6, 'command recovery runner', \
                     'connected', 1, '{}'::jsonb, $7, 2, now() + interval '5 minutes', now())",
            endpoint_id,
            Uuid::new_v4(),
            compute_pool_id,
            user_id,
            format!("machine-{endpoint_id}"),
            Uuid::new_v4(),
            owner_id,
        )
        .execute(&pool)
        .await
        .expect("endpoint");

        let unaccepted_id = Uuid::new_v4();
        let accepted_id = Uuid::new_v4();
        let completed_id = Uuid::new_v4();
        let unaccepted = command(unaccepted_id, 1, 1);
        let accepted = command(accepted_id, 1, 2);
        let completed = command(completed_id, 1, 3);
        let completed_result_id = Uuid::new_v4();
        let completed_result = CommandResult {
            fence: None,
            command_id: completed_id.to_string(),
            result_id: completed_result_id.to_string(),
            outcome: Some(command_result::Outcome::Completed(EmptyCommandResult {})),
        };
        sqlx::query!(
            "INSERT INTO compute_endpoint_outbound_commands \
                 (id, compute_endpoint_id, target_connection_generation, payload_proto, \
                  payload_digest, expires_at) \
             VALUES ($1, $4, 1, $5, $6, now() + interval '5 minutes'), \
                    ($2, $4, 1, $7, $8, now() + interval '5 minutes'), \
                    ($3, $4, 1, $9, $10, now() + interval '5 minutes')",
            unaccepted_id,
            accepted_id,
            completed_id,
            endpoint_id,
            unaccepted.encode_to_vec(),
            &unaccepted.payload_digest,
            accepted.encode_to_vec(),
            &accepted.payload_digest,
            completed.encode_to_vec(),
            &completed.payload_digest,
        )
        .execute(&pool)
        .await
        .expect("commands");
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands SET accepted_at = now() \
             WHERE id IN ($1, $2)",
            accepted_id,
            completed_id,
        )
        .execute(&pool)
        .await
        .expect("accepted commands");
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands \
             SET result_id = $2, result_proto = $3, completed_at = now() \
             WHERE id = $1",
            completed_id,
            completed_result_id,
            completed_result.encode_to_vec(),
        )
        .execute(&pool)
        .await
        .expect("completed result");

        let recovery =
            reconcile_server_only_commands(&pool, endpoint_id, 2, owner_id, &BTreeSet::new())
                .await
                .expect("server-only recovery");
        assert_eq!(
            recovery,
            ServerOnlyCommandRecovery {
                retargeted_unaccepted: 1,
                terminalized_ambiguous: 1,
                retained_completed: 1,
            }
        );

        let retargeted = sqlx::query!(
            "SELECT target_connection_generation, payload_proto, payload_digest, \
                    accepted_at, result_id \
             FROM compute_endpoint_outbound_commands WHERE id = $1",
            unaccepted_id,
        )
        .fetch_one(&pool)
        .await
        .expect("retargeted command");
        assert_eq!(retargeted.target_connection_generation, 2);
        assert!(retargeted.accepted_at.is_none());
        assert!(retargeted.result_id.is_none());
        let retargeted_command =
            EndpointCommand::decode(retargeted.payload_proto.as_slice()).expect("typed command");
        assert_eq!(retargeted_command.target_connection_generation, 2);
        assert_eq!(retargeted.payload_digest, unaccepted.payload_digest);

        let ambiguous = sqlx::query!(
            "SELECT target_connection_generation, result_id, result_proto, completed_at \
             FROM compute_endpoint_outbound_commands WHERE id = $1",
            accepted_id,
        )
        .fetch_one(&pool)
        .await
        .expect("ambiguous command");
        assert_eq!(ambiguous.target_connection_generation, 1);
        assert!(ambiguous.completed_at.is_some());
        let ambiguous_id = ambiguous.result_id.expect("ambiguous result id");
        let ambiguous_bytes = ambiguous.result_proto.expect("ambiguous result");
        let ambiguous_result =
            CommandResult::decode(ambiguous_bytes.as_slice()).expect("typed ambiguous result");
        let Some(command_result::Outcome::Failure(failure)) = ambiguous_result.outcome else {
            panic!("accepted/resultless recovery must be a typed failure");
        };
        assert_eq!(
            failure.code,
            athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE
        );
        assert!(!failure.retryable);
        assert_eq!(
            failure.certainty,
            athena_proto::common::v1::FailureCertainty::Unknown as i32
        );

        let retained = sqlx::query!(
            "SELECT target_connection_generation, result_id, result_proto \
             FROM compute_endpoint_outbound_commands WHERE id = $1",
            completed_id,
        )
        .fetch_one(&pool)
        .await
        .expect("retained completed command");
        assert_eq!(retained.target_connection_generation, 1);
        assert_eq!(retained.result_id, Some(completed_result_id));
        assert_eq!(
            retained.result_proto.as_deref(),
            Some(completed_result.encode_to_vec().as_slice())
        );

        let retried =
            reconcile_server_only_commands(&pool, endpoint_id, 2, owner_id, &BTreeSet::new())
                .await
                .expect("idempotent recovery retry");
        assert_eq!(retried.retargeted_unaccepted, 0);
        assert_eq!(retried.terminalized_ambiguous, 0);
        assert_eq!(retried.retained_completed, 2);
        let stable = sqlx::query!(
            "SELECT result_id, result_proto FROM compute_endpoint_outbound_commands WHERE id = $1",
            accepted_id,
        )
        .fetch_one(&pool)
        .await
        .expect("stable ambiguous result");
        assert_eq!(stable.result_id, Some(ambiguous_id));
        assert_eq!(
            stable.result_proto.as_deref(),
            Some(ambiguous_bytes.as_slice())
        );
    }
}
