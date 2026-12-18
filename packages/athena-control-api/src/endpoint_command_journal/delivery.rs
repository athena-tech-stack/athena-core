//! Generation-fenced outbox delivery, woken by commits and pending redelivery deadlines.

use crate::endpoint_transport::{ActiveEndpointConnection, EndpointGateway};
use athena_runtime_plane_service::state::DirtyBatch;
use sqlx::PgPool;
use std::{collections::HashMap, time::Duration};
use tokio::time::Instant;
use tracing::warn;
use uuid::Uuid;

const COMMAND_REDELIVERY_INTERVAL_SECONDS: i64 = 1;

pub(crate) async fn deliver_commands(
    pool: PgPool,
    gateway: EndpointGateway,
    connection_owner_id: Uuid,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let mut reconcile = crate::control_notifications::reconcile_interval();
    let mut retries = HashMap::<Uuid, Instant>::new();
    loop {
        let retry_at = retries.values().min().copied();
        let batch = tokio::select! {
            work = crate::control_notifications::next_work(gateway.command_wake(), &mut reconcile, &shutdown) => {
                let Some(batch) = work else { return; };
                batch
            }
            _ = tokio::time::sleep_until(retry_at.unwrap_or_else(Instant::now)), if retry_at.is_some() => {
                let now = Instant::now();
                DirtyBatch::Ids(retries.iter().filter_map(|(id, at)| (*at <= now).then_some(*id)).collect())
            }
        };
        let connections = gateway.active_connections().await;
        retries.retain(|id, _| {
            connections
                .iter()
                .any(|connection| connection.compute_endpoint_id == *id)
        });
        for connection in connections {
            if shutdown.is_cancelled() {
                return;
            }
            if matches!(&batch, DirtyBatch::Ids(ids) if !ids.contains(&connection.compute_endpoint_id))
            {
                continue;
            }
            let id = connection.compute_endpoint_id;
            retries.remove(&id);
            let delay =
                match deliver_endpoint(&pool, &gateway, connection, connection_owner_id).await {
                    Ok(delay) => delay,
                    Err(error) => {
                        warn!(%error, %id, "typed endpoint outbox delivery failed");
                        Some(Duration::from_secs(1))
                    }
                };
            if let Some(delay) = delay {
                retries.insert(id, Instant::now() + delay);
            }
        }
    }
}

async fn deliver_endpoint(
    pool: &PgPool,
    gateway: &EndpointGateway,
    connection: ActiveEndpointConnection,
    connection_owner_id: Uuid,
) -> Result<Option<Duration>, sqlx::Error> {
    let raw_generation = match i64::try_from(connection.connection_generation) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    let rows = sqlx::query_scalar!(
        "SELECT command.id \
         FROM compute_endpoint_outbound_commands command \
         JOIN compute_endpoints endpoint ON endpoint.id = command.compute_endpoint_id \
         WHERE command.compute_endpoint_id = $1 \
           AND command.target_connection_generation = $2 \
           AND command.accepted_at IS NULL AND command.expires_at > now() \
           AND (command.claimed_at IS NULL OR \
                command.claimed_at < now() - make_interval(secs => $3)) \
           AND endpoint.status = 'connected' \
           AND endpoint.connection_generation = $2 \
           AND endpoint.connection_owner_id = $4 \
           AND endpoint.connection_lease_expires_at > now() \
           AND endpoint.revoked_at IS NULL \
         ORDER BY command.created_at, command.id \
         LIMIT 32",
        connection.compute_endpoint_id,
        raw_generation,
        COMMAND_REDELIVERY_INTERVAL_SECONDS as f64,
        connection_owner_id,
    )
    .fetch_all(pool)
    .await?;
    let mut had_errors = false;
    for command_id in rows {
        let mut tx = match pool.begin().await {
            Ok(tx) => tx,
            Err(error) => {
                warn!(%error, "typed endpoint command delivery transaction failed");
                had_errors = true;
                continue;
            }
        };
        let session_is_current =
            athena_core_control_service::store::action_fence::lock_current_endpoint_session_tx(
                &mut tx,
                connection.compute_endpoint_id,
                raw_generation,
                connection_owner_id,
            )
            .await;
        if !matches!(session_is_current, Ok(true)) {
            if let Err(error) = session_is_current {
                warn!(%error, "typed endpoint command delivery fence failed");
                had_errors = true;
            }
            continue;
        }
        let row = sqlx::query!(
            "SELECT payload_proto, payload_digest FROM compute_endpoint_outbound_commands \
             WHERE id = $1 AND compute_endpoint_id = $2 \
               AND target_connection_generation = $3 \
               AND accepted_at IS NULL AND expires_at > now() \
               AND (claimed_at IS NULL OR \
                    claimed_at < now() - make_interval(secs => $4)) \
             FOR UPDATE",
            command_id,
            connection.compute_endpoint_id,
            raw_generation,
            COMMAND_REDELIVERY_INTERVAL_SECONDS as f64,
        )
        .fetch_optional(&mut *tx)
        .await;
        let Some(row) = (match row {
            Ok(row) => row,
            Err(error) => {
                warn!(%error, "typed endpoint command claim failed");
                had_errors = true;
                continue;
            }
        }) else {
            continue;
        };
        let delivery = match super::decode_persisted_command(
            command_id,
            raw_generation,
            &row.payload_digest,
            &row.payload_proto,
        ) {
            Ok(command) => gateway
                .send_command(connection.compute_endpoint_id, command)
                .await
                .map_err(|error| error.to_string()),
            Err(error) => Err(format!("stored endpoint command is invalid: {error}")),
        };
        let update = match delivery {
            Ok(()) => {
                sqlx::query!(
                    "UPDATE compute_endpoint_outbound_commands \
                     SET claimed_by_connection_generation = $2, claimed_at = now(), \
                         last_error = NULL WHERE id = $1",
                    command_id,
                    raw_generation,
                )
                .execute(&mut *tx)
                .await
            }
            Err(error) => {
                had_errors = true;
                sqlx::query!(
                    "UPDATE compute_endpoint_outbound_commands SET last_error = $2 \
                     WHERE id = $1",
                    command_id,
                    error,
                )
                .execute(&mut *tx)
                .await
            }
        };
        if let Err(error) = update {
            warn!(%error, "typed endpoint command delivery update failed");
            had_errors = true;
            continue;
        }
        if let Err(error) = tx.commit().await {
            warn!(%error, "typed endpoint command delivery commit failed");
            had_errors = true;
        }
    }
    // A timer exists only while this endpoint has unacknowledged work. Read the
    // deadline using the database clock; idle endpoints need no retry queries.
    let delay = sqlx::query_scalar!(
        "SELECT EXTRACT(EPOCH FROM (MIN(GREATEST( \
                COALESCE(command.claimed_at + make_interval(secs => $3), now()), now())) - now()))::double precision AS delay \
         FROM compute_endpoint_outbound_commands command \
         JOIN compute_endpoints endpoint ON endpoint.id = command.compute_endpoint_id \
         WHERE command.compute_endpoint_id = $1 AND command.target_connection_generation = $2 \
           AND command.accepted_at IS NULL AND command.expires_at > now() \
           AND endpoint.status = 'connected' AND endpoint.connection_generation = $2 \
           AND endpoint.connection_owner_id = $4 AND endpoint.connection_lease_expires_at > now() \
           AND endpoint.revoked_at IS NULL",
        connection.compute_endpoint_id, raw_generation,
        COMMAND_REDELIVERY_INTERVAL_SECONDS as f64, connection_owner_id,
    ).fetch_one(pool).await?;
    Ok(delay
        .map(|seconds| Duration::from_secs_f64(seconds.max(if had_errors { 1.0 } else { 0.001 }))))
}
