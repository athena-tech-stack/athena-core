//! One concrete PostgreSQL command journal: enqueue, delivery, acknowledgements, results, and recovery.
use crate::endpoint_transport::command_bus::EndpointCommandPersistenceFailure;
use crate::endpoint_transport::error_projection::store_status;
use crate::endpoint_transport::{
    take_local_response_waiter, EndpointResponseWaiters, EndpointSessionIdentity,
};
use athena_proto::{endpoint_command_payload_digest, runtime::endpoint::v1::*};
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use athena_runtime_plane_service::state::{
    DirtyBatch, EndpointCommandIngress, EndpointCommandPersistenceAck, RuntimePlaneState,
};
use chrono::{DateTime, TimeZone, Utc};
use prost::Message;
use recovery::stored_command_matches_ingress;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::BTreeSet;
use tracing::warn;
use uuid::Uuid;
pub(crate) mod delivery;
mod recovery;
mod result_match;
use result_match::command_result_matches;
const COMMAND_TTL_SECONDS: i64 = 60;
const COMMAND_RESULT_RETENTION_SECONDS: i64 = 60 * 60;
fn indeterminate_persistence(message: impl Into<String>) -> EndpointCommandPersistenceAck {
    EndpointCommandPersistenceAck::Indeterminate {
        message: message.into(),
    }
}

fn not_persisted(message: impl Into<String>) -> EndpointCommandPersistenceAck {
    EndpointCommandPersistenceAck::NotPersisted {
        message: message.into(),
    }
}

pub(crate) async fn lock_enqueue_tx(
    transaction: &mut Transaction<'_, Postgres>,
    command_id: Uuid,
) -> Result<(), sqlx::Error> {
    let lock_scope = format!("endpoint-command-persist:{command_id}");
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        lock_scope
    )
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

/// Stage the exact envelope in the caller's transaction. The caller owns commit;
/// attachment intents use the same transaction and acquire the command lock first.
pub(crate) async fn enqueue_tx(
    transaction: &mut Transaction<'_, Postgres>,
    ingress: &EndpointCommandIngress,
) -> Result<(), EndpointCommandPersistenceFailure> {
    let generation = ingress.target_connection_generation.get();
    let command = match EndpointCommand::decode(ingress.command_proto.as_slice()) {
        Ok(command) => command,
        Err(error) => {
            return Err(EndpointCommandPersistenceFailure::Indeterminate(
                (format!("encoded endpoint command is malformed: {error}")).into(),
            ));
        }
    };
    if command.command_id != ingress.command_id.to_string() {
        return Err(EndpointCommandPersistenceFailure::Indeterminate(
            ("encoded command id does not match its ingress identity").into(),
        ));
    }
    if command.target_connection_generation != generation {
        return Err(EndpointCommandPersistenceFailure::Indeterminate(
            "encoded command generation does not match its ingress fence".into(),
        ));
    }
    if command.payload.is_none() {
        return Err(EndpointCommandPersistenceFailure::Indeterminate(
            ("encoded command omitted its typed payload").into(),
        ));
    }
    if command.payload_digest != endpoint_command_payload_digest(&command) {
        return Err(EndpointCommandPersistenceFailure::Indeterminate(
            ("encoded command payload digest is invalid").into(),
        ));
    }

    let raw_generation = match i64::try_from(generation) {
        Ok(generation) => generation,
        Err(_) => {
            return Err(EndpointCommandPersistenceFailure::Indeterminate(
                ("connection generation exceeds i64").into(),
            ));
        }
    };
    let expires_at = command_expires_at(&command);
    let payload_digest = command.payload_digest.clone();
    lock_enqueue_tx(transaction, ingress.command_id)
        .await
        .map_err(|error| {
            EndpointCommandPersistenceFailure::Indeterminate(format!(
                "endpoint command persistence lock failed: {error}"
            ))
        })?;

    let existing = match sqlx::query!(
        "SELECT compute_endpoint_id, target_connection_generation, \
                payload_proto, payload_digest \
         FROM compute_endpoint_outbound_commands WHERE id = $1",
        ingress.command_id,
    )
    .fetch_optional(&mut **transaction)
    .await
    {
        Ok(existing) => existing,
        Err(error) => {
            return Err(EndpointCommandPersistenceFailure::Indeterminate(
                (format!("existing endpoint command lookup failed: {error}")).into(),
            ));
        }
    };
    if let Some(existing) = existing {
        if existing.compute_endpoint_id == ingress.compute_endpoint_id
            && existing.target_connection_generation == raw_generation
            && existing.payload_digest == payload_digest
            && stored_command_matches_ingress(ingress, &payload_digest, &existing.payload_proto)
        {
            return Ok(());
        }
        return Err(EndpointCommandPersistenceFailure::Indeterminate(
            (format!(
                "command id {} is already bound to another typed payload",
                ingress.command_id
            ))
            .into(),
        ));
    }

    // Holding the command-ID advisory lock after an exact lookup establishes
    // absence for deterministic rejection (expiry or a definitely non-live
    // generation). SQL failures remain indeterminate: this transaction rolls
    // back, but a cooperating replica may acquire the released lock before the
    // database state can be rechecked. Commit failure is likewise uncertain.
    if expires_at <= Utc::now() {
        return Err(EndpointCommandPersistenceFailure::NotPersisted(
            ("encoded command deadline has already expired").into(),
        ));
    }
    let generation_is_live =
        athena_core_control_service::store::action_fence::lock_live_compute_endpoint_generation_tx(
            transaction,
            ingress.compute_endpoint_id,
            raw_generation,
        )
        .await
        .map_err(|error| {
            EndpointCommandPersistenceFailure::Indeterminate(error.to_string().into())
        })?;
    if !generation_is_live {
        return Err(EndpointCommandPersistenceFailure::NotPersisted(
            (format!(
                "endpoint {} generation {} is not durably connected",
                ingress.compute_endpoint_id, generation
            ))
            .into(),
        ));
    }

    if let Some(payload) = command.payload.as_ref() {
        if !matches!(payload, endpoint_command::Payload::DeleteMaterialization(_)) {
            if let Some(fence) = payload.materialization() {
                let context_id = Uuid::parse_str(&fence.authoring_context_id).map_err(|error| {
                    EndpointCommandPersistenceFailure::NotPersisted(error.to_string())
                })?;
                athena_core_control_service::store::authoring_context_retirement::lock_active_context_tx(
                    transaction, context_id,
                ).await.map_err(|error| match error {
                    athena_core_control_service::store::StoreError::Conflict(_) => EndpointCommandPersistenceFailure::NotPersisted(error.to_string()),
                    _ => EndpointCommandPersistenceFailure::Indeterminate(error.to_string()),
                })?;
            }
        }
    }

    let inserted = match sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
             (id, compute_endpoint_id, target_connection_generation, \
              payload_proto, payload_digest, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (id) DO NOTHING",
        ingress.command_id,
        ingress.compute_endpoint_id,
        raw_generation,
        &ingress.command_proto,
        payload_digest,
        expires_at
    )
    .execute(&mut **transaction)
    .await
    {
        Ok(inserted) => inserted,
        Err(error) => {
            return Err(EndpointCommandPersistenceFailure::Indeterminate(
                (format!("endpoint command insert failed before commit: {error}")).into(),
            ));
        }
    };
    if inserted.rows_affected() != 1 {
        let existing = match sqlx::query!(
            "SELECT compute_endpoint_id, target_connection_generation, \
                    payload_proto, payload_digest \
             FROM compute_endpoint_outbound_commands WHERE id = $1",
            ingress.command_id,
        )
        .fetch_optional(&mut **transaction)
        .await
        {
            Ok(existing) => existing,
            Err(error) => {
                return Err(EndpointCommandPersistenceFailure::Indeterminate(
                    (format!("conflicting endpoint command lookup failed: {error}")).into(),
                ));
            }
        };
        if existing.is_some_and(|existing| {
            existing.compute_endpoint_id == ingress.compute_endpoint_id
                && existing.target_connection_generation == raw_generation
                && existing.payload_digest == command.payload_digest
                && stored_command_matches_ingress(
                    ingress,
                    &command.payload_digest,
                    &existing.payload_proto,
                )
        }) {
            return Ok(());
        }
        return Err(EndpointCommandPersistenceFailure::Indeterminate(
            (format!(
                "command id {} conflicted after its persistence lock",
                ingress.command_id
            ))
            .into(),
        ));
    }
    Ok(())
}

pub(crate) async fn persist_one_command(
    pool: &PgPool,
    ingress: &EndpointCommandIngress,
) -> EndpointCommandPersistenceAck {
    let mut transaction = match pool.begin().await {
        Ok(transaction) => transaction,
        Err(error) => {
            return indeterminate_persistence(format!(
                "endpoint command transaction could not start: {error}"
            ));
        }
    };
    match enqueue_tx(&mut transaction, ingress).await {
        Ok(()) => match transaction.commit().await {
            Ok(()) => EndpointCommandPersistenceAck::Persisted,
            Err(error) => indeterminate_persistence(format!(
                "endpoint command commit outcome is uncertain: {error}"
            )),
        },
        Err(EndpointCommandPersistenceFailure::NotPersisted(message)) => not_persisted(message),
        Err(EndpointCommandPersistenceFailure::Indeterminate(message)) => {
            indeterminate_persistence(message)
        }
    }
}

pub(crate) fn ingress(
    compute_endpoint_id: Uuid,
    command: &EndpointCommand,
) -> Result<EndpointCommandIngress, String> {
    Ok(EndpointCommandIngress {
        command_id: Uuid::parse_str(&command.command_id).map_err(|error| error.to_string())?,
        compute_endpoint_id,
        target_connection_generation: ComputeEndpointConnectionGeneration::new(
            command.target_connection_generation,
        )
        .map_err(|error| error.to_string())?,
        command_proto: command.encode_to_vec(),
        persisted: None,
    })
}

pub(crate) async fn deliver_request_results(
    pool: PgPool,
    runtime: RuntimePlaneState,
    response_waiters: EndpointResponseWaiters,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let mut reconcile = crate::control_notifications::reconcile_interval();
    while let Some(batch) = crate::control_notifications::next_work(
        &runtime.control_wakeups.endpoint_results,
        &mut reconcile,
        &shutdown,
    )
    .await
    {
        let command_ids = response_waiters
            .lock()
            .map(|waiters| match &batch {
                DirtyBatch::All => waiters.keys().copied().collect::<Vec<_>>(),
                DirtyBatch::Ids(ids) => ids
                    .iter()
                    .copied()
                    .filter(|id| waiters.contains_key(id))
                    .collect(),
            })
            .unwrap_or_default();
        if !command_ids.is_empty() {
            match sqlx::query!(
                "SELECT id, compute_endpoint_id, target_connection_generation, \
                        result_proto AS \"result_proto!\" \
                 FROM compute_endpoint_outbound_commands \
                 WHERE id = ANY($1) AND completed_at IS NOT NULL \
                   AND result_proto IS NOT NULL",
                &command_ids
            )
            .fetch_all(&pool)
            .await
            {
                Ok(rows) => {
                    for row in rows {
                        let Some(generation) = u64::try_from(row.target_connection_generation)
                            .ok()
                            .and_then(|value| ComputeEndpointConnectionGeneration::new(value).ok())
                        else {
                            continue;
                        };
                        let result = match decode_stored_command_result(row.result_proto.as_slice())
                        {
                            Ok(result)
                                if result.command_id == row.id.to_string()
                                    && !result.result_id.trim().is_empty() =>
                            {
                                result
                            }
                            Ok(_) => {
                                warn!(
                                    command_id = %row.id,
                                    "typed endpoint result identity is invalid"
                                );
                                continue;
                            }
                            Err(error) => {
                                warn!(
                                    %error,
                                    command_id = %row.id,
                                    "typed endpoint result decoding failed"
                                );
                                continue;
                            }
                        };
                        if let Some(waiter) = take_local_response_waiter(
                            &runtime,
                            &response_waiters,
                            row.compute_endpoint_id,
                            &generation,
                            row.id,
                        ) {
                            let _ = waiter.send(result);
                        }
                    }
                }
                Err(error) => warn!(%error, "typed endpoint result scan failed"),
            }
        }
    }
}

pub(crate) fn command_expires_at(command: &EndpointCommand) -> DateTime<Utc> {
    let millis = i64::try_from(command.deadline_unix_ms).unwrap_or(i64::MAX);
    Utc.timestamp_millis_opt(millis)
        .single()
        .unwrap_or_else(|| Utc::now() + chrono::Duration::seconds(COMMAND_TTL_SECONDS))
}

pub(crate) async fn cleanup_endpoint_fabric(
    pool: &PgPool,
    now: DateTime<Utc>,
) -> Result<(u64, u64), sqlx::Error> {
    let commands = sqlx::query!(
        "DELETE FROM compute_endpoint_outbound_commands \
         WHERE ((accepted_at IS NULL AND expires_at <= $1) \
            OR completed_at < $1 - make_interval(secs => $2)) \
           AND NOT EXISTS (SELECT 1 FROM context_materialization_bindings binding \
               WHERE binding.retirement_command_id = compute_endpoint_outbound_commands.id \
                 AND binding.retirement_cleanup_completed_at IS NULL)",
        now,
        COMMAND_RESULT_RETENTION_SECONDS as f64
    )
    .execute(pool)
    .await?
    .rows_affected();
    Ok((commands, 0))
}

pub(crate) async fn persist_command_accepted(
    pool: &PgPool,
    process_id: Uuid,
    identity: &EndpointSessionIdentity,
    accepted: CommandAccepted,
) -> Result<(), tonic::Status> {
    let command_id = parse_uuid(&accepted.command_id, "command_id")?;
    let generation = generation(identity)?;
    let mut tx = pool.begin().await.map_err(store_status)?;
    let generation_is_current =
        athena_core_control_service::store::action_fence::lock_current_endpoint_session_tx(
            &mut tx,
            identity.compute_endpoint_id,
            generation,
            process_id,
        )
        .await
        .map_err(store_status)?;
    let row = sqlx::query!(
        "SELECT compute_endpoint_id, target_connection_generation, payload_digest, \
                    accepted_at \
             FROM compute_endpoint_outbound_commands WHERE id = $1 FOR UPDATE",
        command_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(store_status)?;
    let Some(row) = row else {
        return Err(tonic::Status::aborted(
            "command acceptance failed its durable generation and digest fence",
        ));
    };
    if row.compute_endpoint_id != identity.compute_endpoint_id
        || row.target_connection_generation != generation
        || row.payload_digest != accepted.payload_digest
    {
        return Err(tonic::Status::aborted(
            "command acceptance failed its durable generation and digest fence",
        ));
    }
    if row.accepted_at.is_some() {
        tx.commit().await.map_err(store_status)?;
        return Ok(());
    }
    // `expires_at` fences server-side delivery. Once this current endpoint
    // generation has durably journaled the command, a delayed acceptance
    // must remain command-scoped: rejecting it tears down the entire
    // endpoint stream and strands unrelated active workers. The matching
    // result callback is already generation- and digest-fenced below.
    if !generation_is_current {
        return Err(tonic::Status::aborted(
            "command acceptance endpoint generation is no longer current",
        ));
    }
    sqlx::query!(
        "UPDATE compute_endpoint_outbound_commands \
             SET accepted_at = now(), last_error = NULL \
             WHERE id = $1",
        command_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(store_status)?;
    tx.commit().await.map_err(store_status)?;
    Ok(())
}

pub(crate) async fn persist_command_result(
    pool: &PgPool,
    process_id: Uuid,
    identity: &EndpointSessionIdentity,
    result: CommandResult,
) -> Result<DurableAckDisposition, tonic::Status> {
    crate::endpoint_transport::validate_command_result(&result)?;
    let command_id = parse_uuid(&result.command_id, "command_id")?;
    let result_id = parse_uuid(&result.result_id, "result_id")?;
    let generation = generation(identity)?;
    let mut canonical_result = result;
    canonical_result.fence = None;
    let result_proto = canonical_result.encode_to_vec();
    let mut tx = pool.begin().await.map_err(store_status)?;
    let generation_is_current =
        athena_core_control_service::store::action_fence::lock_current_endpoint_session_tx(
            &mut tx,
            identity.compute_endpoint_id,
            generation,
            process_id,
        )
        .await
        .map_err(store_status)?;
    let row = sqlx::query!(
        "SELECT compute_endpoint_id, target_connection_generation, payload_proto, \
                    payload_digest, result_id, result_proto \
             FROM compute_endpoint_outbound_commands WHERE id = $1 FOR UPDATE",
        command_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(store_status)?;
    let Some(row) = row else {
        tx.rollback().await.map_err(store_status)?;
        return Ok(DurableAckDisposition::StaleRejected);
    };
    if row.compute_endpoint_id != identity.compute_endpoint_id
        || row.target_connection_generation != generation
    {
        tx.rollback().await.map_err(store_status)?;
        return Ok(DurableAckDisposition::StaleRejected);
    }
    if matches!(
        (&row.result_id, &row.result_proto),
        (Some(existing_id), Some(existing_proto))
            if existing_id == &result_id
                && existing_proto.as_slice() == result_proto.as_slice()
    ) {
        tx.commit().await.map_err(store_status)?;
        return Ok(DurableAckDisposition::AlreadyApplied);
    }
    if !generation_is_current {
        tx.rollback().await.map_err(store_status)?;
        return Ok(DurableAckDisposition::StaleRejected);
    }
    let command = decode_persisted_command(
        command_id,
        row.target_connection_generation,
        &row.payload_digest,
        &row.payload_proto,
    )
    .map_err(tonic::Status::data_loss)?;
    if !command_result_matches(&command, &canonical_result) {
        tx.rollback().await.map_err(store_status)?;
        return Err(tonic::Status::data_loss(
            "endpoint result variant does not match its command",
        ));
    }
    match (row.result_id, row.result_proto) {
        (Some(_), Some(_)) => {
            tx.rollback().await.map_err(store_status)?;
            return Err(tonic::Status::data_loss(
                "command already has a different durable result",
            ));
        }
        (None, None) => {}
        _ => {
            tx.rollback().await.map_err(store_status)?;
            return Err(tonic::Status::data_loss(
                "command result columns violate their atomic invariant",
            ));
        }
    }
    sqlx::query!(
        "UPDATE compute_endpoint_outbound_commands \
             SET accepted_at = COALESCE(accepted_at, now()), result_id = $2, \
                 result_proto = $3, completed_at = now(), last_error = NULL \
             WHERE id = $1",
        command_id,
        result_id,
        result_proto,
    )
    .execute(&mut *tx)
    .await
    .map_err(store_status)?;
    tx.commit().await.map_err(store_status)?;
    Ok(DurableAckDisposition::Applied)
}

pub(crate) async fn reconcile_commands(
    pool: &PgPool,
    process_id: Uuid,
    identity: &EndpointSessionIdentity,
    commands: Vec<LocalCommandState>,
) -> Result<Vec<CommandReconcileAction>, tonic::Status> {
    let generation = generation(identity)?;
    let local_command_ids = commands
        .iter()
        .map(|command| parse_uuid(&command.command_id, "command_id"))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let mut command_actions = Vec::with_capacity(commands.len());
    for local in commands {
        let command_id = parse_uuid(&local.command_id, "command_id")?;
        let mut tx = pool.begin().await.map_err(store_status)?;
        if !athena_core_control_service::store::action_fence::lock_current_endpoint_session_tx(
            &mut tx,
            identity.compute_endpoint_id,
            generation,
            process_id,
        )
        .await
        .map_err(store_status)?
        {
            return Err(tonic::Status::aborted(
                "endpoint generation changed during command recovery",
            ));
        }
        let row = sqlx::query!(
            "SELECT compute_endpoint_id, target_connection_generation, payload_proto, \
                        payload_digest, result_id, result_proto \
                 FROM compute_endpoint_outbound_commands WHERE id = $1 FOR UPDATE",
            command_id,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(store_status)?;
        let mut stored_command = row
            .as_ref()
            .filter(|row| {
                row.compute_endpoint_id == identity.compute_endpoint_id
                    && row.payload_digest == local.payload_digest
            })
            .map(|row| {
                decode_persisted_command(
                    command_id,
                    row.target_connection_generation,
                    &row.payload_digest,
                    &row.payload_proto,
                )
            })
            .transpose()
            .map_err(tonic::Status::data_loss)?;
        let row = match row {
            Some(mut row)
                if row.compute_endpoint_id == identity.compute_endpoint_id
                    && row.target_connection_generation < generation
                    && row.payload_digest == local.payload_digest
                    && row.result_id.is_none()
                    && row.result_proto.is_none() =>
            {
                let command = stored_command
                    .as_mut()
                    .expect("matching command was validated");
                let previous_generation = row.target_connection_generation;
                command.target_connection_generation = identity.connection_generation;
                let payload_proto = command.encode_to_vec();
                let updated = sqlx::query!(
                    "UPDATE compute_endpoint_outbound_commands command \
                         SET target_connection_generation = $2, payload_proto = $3 \
                         WHERE command.id = $1 AND command.compute_endpoint_id = $4 \
                           AND command.target_connection_generation = $5 \
                           AND command.payload_digest = $6",
                    command_id,
                    generation,
                    &payload_proto,
                    identity.compute_endpoint_id,
                    previous_generation,
                    &local.payload_digest,
                )
                .execute(&mut *tx)
                .await
                .map_err(store_status)?;
                if updated.rows_affected() != 1 {
                    return Err(tonic::Status::aborted(
                        "endpoint command generation changed during recovery",
                    ));
                }
                athena_core_control_service::store::session_attachments::retarget_live_materialization_intents_tx(
                        &mut tx,
                        command_id,
                        identity.compute_endpoint_id,
                        previous_generation,
                        generation,
                    )
                    .await.map_err(store_status)?;
                row.target_connection_generation = generation;
                row.payload_proto = payload_proto;
                Some(row)
            }
            other => other,
        };
        let disposition = match row.as_ref() {
            None => CommandReconcileDisposition::Stale,
            Some(row)
                if row.compute_endpoint_id != identity.compute_endpoint_id
                    || row.payload_digest != local.payload_digest =>
            {
                CommandReconcileDisposition::Stale
            }
            Some(row) => {
                if let (Some(result_id), Some(bytes)) = (&row.result_id, &row.result_proto) {
                    let result = decode_stored_command_result(bytes.as_slice())
                        .map_err(tonic::Status::data_loss)?;
                    if result.command_id != command_id.to_string()
                        || result.result_id != result_id.to_string()
                    {
                        return Err(tonic::Status::data_loss(
                            "stored endpoint result does not match its durable identity",
                        ));
                    }
                }
                let phase = LocalCommandPhase::try_from(local.phase).map_err(|_| {
                    tonic::Status::invalid_argument("local command phase is not recognized")
                })?;
                match (
                    phase,
                    row.result_id.as_ref(),
                    row.result_proto.as_ref(),
                    local.result_id.as_deref(),
                ) {
                    (_, Some(result_id), Some(_), Some(local_result_id))
                        if result_id.to_string() == local_result_id =>
                    {
                        CommandReconcileDisposition::ResultAcknowledged
                    }
                    (_, Some(_), Some(_), _) => CommandReconcileDisposition::Stale,
                    (LocalCommandPhase::Completed, None, None, _)
                        if row.target_connection_generation == generation =>
                    {
                        // The endpoint already has the durable result and
                        // must replay that result frame to this replica.
                        CommandReconcileDisposition::WaitForResult
                    }
                    (LocalCommandPhase::Accepted | LocalCommandPhase::Running, None, None, _)
                        if row.target_connection_generation == generation =>
                    {
                        // The endpoint journal accepted the command but
                        // did not durably finish it; resume local execution.
                        CommandReconcileDisposition::Replay
                    }
                    (LocalCommandPhase::Unspecified, _, _, _) => {
                        return Err(tonic::Status::invalid_argument(
                            "local command phase is required",
                        ));
                    }
                    _ => CommandReconcileDisposition::Stale,
                }
            }
        };
        if matches!(
            disposition,
            CommandReconcileDisposition::Replay | CommandReconcileDisposition::WaitForResult
        ) {
            sqlx::query!(
                    "UPDATE compute_endpoint_outbound_commands SET accepted_at = COALESCE(accepted_at, now()) \
                     WHERE id = $1 AND compute_endpoint_id = $2 \
                       AND target_connection_generation = $3 AND payload_digest = $4",
                    command_id,
                    identity.compute_endpoint_id,
                    generation,
                    local.payload_digest,
                )
                .execute(&mut *tx)
                .await
                .map_err(store_status)?;
        }
        let replay_command = if disposition == CommandReconcileDisposition::Replay {
            Some(stored_command.ok_or_else(|| {
                tonic::Status::data_loss("replay command lost its durable server row")
            })?)
        } else {
            None
        };
        tx.commit().await.map_err(store_status)?;
        command_actions.push(CommandReconcileAction {
            command_id: command_id.to_string(),
            disposition: disposition.into(),
            command: replay_command,
        });
    }
    recovery::reconcile_server_only_commands(
        pool,
        identity.compute_endpoint_id,
        generation,
        process_id,
        &local_command_ids,
    )
    .await?;

    Ok(command_actions)
}

fn generation(identity: &EndpointSessionIdentity) -> Result<i64, tonic::Status> {
    i64::try_from(identity.connection_generation)
        .map_err(|_| tonic::Status::failed_precondition("connection generation exceeds i64"))
}
fn parse_uuid(value: &str, field: &str) -> Result<Uuid, tonic::Status> {
    Uuid::parse_str(value)
        .map_err(|_| tonic::Status::invalid_argument(format!("{field} must be a UUID")))
}

fn decode_persisted_command(
    command_id: Uuid,
    generation: i64,
    digest: &[u8],
    bytes: &[u8],
) -> Result<EndpointCommand, String> {
    let command = EndpointCommand::decode(bytes)
        .map_err(|error| format!("stored command is invalid: {error}"))?;
    if command.command_id != command_id.to_string()
        || i64::try_from(command.target_connection_generation).ok() != Some(generation)
        || command.payload.is_none()
        || command.payload_digest != digest
        || endpoint_command_payload_digest(&command).as_slice() != digest
    {
        return Err("stored command does not match its durable identity".into());
    }
    Ok(command)
}

pub(crate) fn decode_stored_command_result(
    bytes: &[u8],
) -> Result<athena_proto::runtime::endpoint::v1::CommandResult, String> {
    use prost::Message;

    let result = athena_proto::runtime::endpoint::v1::CommandResult::decode(bytes)
        .map_err(|error| format!("stored endpoint result cannot be decoded: {error}"))?;
    crate::endpoint_transport::validate_command_result(&result)
        .map_err(|error| format!("stored endpoint result is invalid: {}", error.message()))?;
    Ok(result)
}

pub(crate) struct CompletedCommand {
    pub compute_endpoint_id: Uuid,
    pub target_connection_generation: i64,
    pub command: EndpointCommand,
    pub result: CommandResult,
}

pub(crate) async fn completed_command(
    pool: &PgPool,
    command_id: Uuid,
) -> Result<Option<CompletedCommand>, String> {
    let row = sqlx::query!(
        "SELECT compute_endpoint_id, target_connection_generation, \
                payload_proto, payload_digest, result_id AS \"result_id!\", result_proto AS \"result_proto!\" \
         FROM compute_endpoint_outbound_commands \
         WHERE id = $1 AND completed_at IS NOT NULL AND result_proto IS NOT NULL",
        command_id
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| error.to_string())?;
    let Some(row) = row else {
        return Ok(None);
    };
    let command = decode_persisted_command(
        command_id,
        row.target_connection_generation,
        &row.payload_digest,
        &row.payload_proto,
    )?;
    let result = decode_stored_command_result(row.result_proto.as_slice())?;
    if result.command_id != command_id.to_string()
        || Uuid::parse_str(&result.result_id).ok() != Some(row.result_id)
        || !command_result_matches(&command, &result)
    {
        return Err("stored command/result identity is invalid".to_owned());
    }

    Ok(Some(CompletedCommand {
        compute_endpoint_id: row.compute_endpoint_id,
        target_connection_generation: row.target_connection_generation,
        command,
        result,
    }))
}

/// Hold the command row while a domain owner decides whether resultless work can expire.
pub(crate) async fn command_result_or_live_lease_tx(
    tx: &mut Transaction<'_, Postgres>,
    command_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let command = sqlx::query!("SELECT result_proto, expires_at FROM compute_endpoint_outbound_commands WHERE id=$1 FOR UPDATE", command_id)
        .fetch_optional(&mut **tx).await?;
    Ok(command
        .is_some_and(|command| command.result_proto.is_some() || command.expires_at > Utc::now()))
}
