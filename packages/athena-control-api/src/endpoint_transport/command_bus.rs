//! Process-local client for the durable typed endpoint command outbox.
//!
//! Callers construct the generated command payload they own. This module adds
//! the exact endpoint-generation envelope, persists it before admission is
//! reported, and correlates the generated `CommandResult` by command UUID.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use athena_proto::endpoint_command_payload_digest;
use athena_proto::runtime::endpoint::v1::{endpoint_command, CommandResult, EndpointCommand};
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use athena_runtime_plane_service::state::{
    EndpointCommandIngress, EndpointCommandPersistenceAck, RuntimePlaneState,
};
use prost::Message;
use uuid::Uuid;

use super::{
    abandon_local_response_waiter, register_local_response_waiter, EndpointResponseWaiters,
};

// A healthy endpoint stream can reconnect under the same durable generation.
// Only the durable persistence worker may prove global command-ID absence and
// return NotPersisted. Those commands are safe to retry with the exact same ID;
// this short schedule covers stream handoff without extending the total budget.
const NOT_PERSISTED_RETRY_DELAYS: [Duration; 4] = [
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
];

#[derive(Debug, thiserror::Error)]
pub enum EndpointCommandPersistenceFailure {
    #[error("{0}")]
    NotPersisted(String),
    #[error("{0}")]
    Indeterminate(String),
}

#[derive(Debug, thiserror::Error)]
pub enum EndpointCommandRoundTripFailure {
    /// Durable command-ID serialization proved global row absence and no
    /// insert for this attempt. Releasing a domain claim is safe.
    #[error("endpoint command was not persisted: {0}")]
    NotPersisted(String),
    /// Persistence or execution may already have crossed its durable boundary.
    /// Domain claims and intents must remain fenced for recovery.
    #[error("endpoint command outcome is indeterminate: {0}")]
    Indeterminate(String),
    /// Persistence was acknowledged, but no terminal result arrived within the
    /// shared end-to-end deadline. Execution remains fenced for recovery.
    #[error("endpoint command timed out")]
    TimedOut,
}

impl From<EndpointCommandPersistenceFailure> for EndpointCommandRoundTripFailure {
    fn from(error: EndpointCommandPersistenceFailure) -> Self {
        match error {
            EndpointCommandPersistenceFailure::NotPersisted(message) => Self::NotPersisted(message),
            EndpointCommandPersistenceFailure::Indeterminate(message) => {
                Self::Indeterminate(message)
            }
        }
    }
}

/// Derive a stable UUID for one logical command. A retry of the same durable
/// application transition must use the same scope and therefore the same
/// outbox identity.
pub fn endpoint_command_id(compute_endpoint_id: Uuid, logical_scope: &str) -> Uuid {
    use sha2::{Digest, Sha256};

    let digest = Sha256::digest(format!(
        "athena:compute-endpoint-command:{compute_endpoint_id}:{logical_scope}"
    ));
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // RFC 9562 version 8 designates application-defined UUID payloads.
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

pub fn current_connection_generation(
    runtime: &RuntimePlaneState,
    compute_endpoint_id: Uuid,
) -> Result<ComputeEndpointConnectionGeneration, String> {
    runtime
        .endpoints
        .snapshot()
        .map_err(|_| "endpoint registry unavailable".to_owned())?
        .connection_generation(compute_endpoint_id)
        .copied()
        .ok_or_else(|| format!("compute endpoint {compute_endpoint_id} is unavailable"))
}

pub fn build_endpoint_command(
    command_id: Uuid,
    target_connection_generation: ComputeEndpointConnectionGeneration,
    timeout: Duration,
    payload: endpoint_command::Payload,
) -> EndpointCommand {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let timeout_ms = timeout.as_millis().max(1);
    let mut command = EndpointCommand {
        command_id: command_id.to_string(),
        target_connection_generation: target_connection_generation.get(),
        deadline_unix_ms: u64::try_from(now_ms.saturating_add(timeout_ms)).unwrap_or(u64::MAX),
        payload_digest: Vec::new(),
        payload: Some(payload),
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    command
}

async fn persist_endpoint_command_before(
    runtime: &RuntimePlaneState,
    compute_endpoint_id: Uuid,
    target_connection_generation: ComputeEndpointConnectionGeneration,
    command: EndpointCommand,
    deadline: tokio::time::Instant,
) -> Result<(), EndpointCommandPersistenceFailure> {
    if command.command_id.trim().is_empty()
        || command.target_connection_generation != target_connection_generation.get()
        || command.payload.is_none()
        || command.payload_digest != endpoint_command_payload_digest(&command)
    {
        // A deterministic ID may already have been persisted by a previous
        // attempt or another replica. Local envelope rejection cannot prove
        // global absence, even though this attempt has not reached ingress.
        return Err(EndpointCommandPersistenceFailure::Indeterminate(
            "endpoint command envelope is invalid".to_owned(),
        ));
    }
    let command_id = Uuid::parse_str(&command.command_id).map_err(|_| {
        EndpointCommandPersistenceFailure::NotPersisted(
            "endpoint command id is not a UUID".to_owned(),
        )
    })?;
    let ingress = runtime
        .endpoint_command_ingress
        .lock()
        .ok()
        .and_then(|ingress| ingress.clone())
        .ok_or_else(|| {
            EndpointCommandPersistenceFailure::Indeterminate(
                "typed endpoint command outbox is unavailable".to_owned(),
            )
        })?;
    let (persisted_tx, persisted_rx) = tokio::sync::oneshot::channel();
    let admission = ingress.send(EndpointCommandIngress {
        command_id,
        compute_endpoint_id,
        target_connection_generation,
        command_proto: command.encode_to_vec(),
        persisted: Some(persisted_tx),
    });
    let admitted = tokio::time::timeout_at(deadline, admission)
        .await
        .map_err(|_| {
            EndpointCommandPersistenceFailure::Indeterminate(
                "endpoint command timed out before durable admission".to_owned(),
            )
        })?;
    admitted.map_err(|_| {
        EndpointCommandPersistenceFailure::Indeterminate(
            "typed endpoint command ingress is closed".to_owned(),
        )
    })?;

    let acknowledgement = tokio::time::timeout_at(deadline, persisted_rx)
        .await
        .map_err(|_| {
            EndpointCommandPersistenceFailure::Indeterminate(
                "endpoint command persistence acknowledgement timed out".to_owned(),
            )
        })?;
    match acknowledgement {
        Ok(EndpointCommandPersistenceAck::Persisted) => Ok(()),
        Ok(EndpointCommandPersistenceAck::NotPersisted { message }) => {
            Err(EndpointCommandPersistenceFailure::NotPersisted(message))
        }
        Ok(EndpointCommandPersistenceAck::Indeterminate { message }) => {
            Err(EndpointCommandPersistenceFailure::Indeterminate(message))
        }
        Err(_) => Err(EndpointCommandPersistenceFailure::Indeterminate(
            "endpoint command persistence stopped before acknowledgement".to_owned(),
        )),
    }
}

pub async fn endpoint_command_round_trip(
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    target_connection_generation: ComputeEndpointConnectionGeneration,
    command: EndpointCommand,
    timeout: Duration,
    cancellation: Option<&tokio_util::sync::CancellationToken>,
) -> Result<CommandResult, EndpointCommandRoundTripFailure> {
    let deadline = tokio::time::Instant::now() + timeout;
    let command_id = Uuid::parse_str(&command.command_id).map_err(|_| {
        EndpointCommandRoundTripFailure::NotPersisted(
            "endpoint command id is not a UUID".to_owned(),
        )
    })?;
    let mut retry_index = 0_usize;
    let waiter_rx = loop {
        let (waiter_tx, waiter_rx) = tokio::sync::oneshot::channel();
        register_local_response_waiter(
            waiters,
            command_id,
            compute_endpoint_id,
            target_connection_generation,
            waiter_tx,
        )
        .map_err(EndpointCommandRoundTripFailure::Indeterminate)?;
        runtime.control_wakeups.endpoint_results.mark(command_id);

        match persist_endpoint_command_before(
            runtime,
            compute_endpoint_id,
            target_connection_generation,
            command.clone(),
            deadline,
        )
        .await
        {
            Ok(()) => break waiter_rx,
            Err(EndpointCommandPersistenceFailure::NotPersisted(message))
                if retry_index < NOT_PERSISTED_RETRY_DELAYS.len() =>
            {
                // A stream teardown may already have drained this waiter. The
                // explicit abandon makes either case idempotent before the next
                // attempt registers a fresh response channel.
                abandon_local_response_waiter(waiters, command_id);
                let delay = NOT_PERSISTED_RETRY_DELAYS[retry_index];
                retry_index += 1;
                if tokio::time::timeout_at(deadline, tokio::time::sleep(delay))
                    .await
                    .is_err()
                {
                    return Err(EndpointCommandRoundTripFailure::NotPersisted(message));
                }
            }
            Err(EndpointCommandPersistenceFailure::NotPersisted(message)) => {
                abandon_local_response_waiter(waiters, command_id);
                return Err(EndpointCommandRoundTripFailure::NotPersisted(message));
            }
            Err(EndpointCommandPersistenceFailure::Indeterminate(message)) => {
                abandon_local_response_waiter(waiters, command_id);
                return Err(EndpointCommandRoundTripFailure::Indeterminate(message));
            }
        }
    };

    let response = tokio::time::timeout_at(deadline, waiter_rx);
    tokio::pin!(response);
    let result = if let Some(cancellation) = cancellation {
        tokio::select! {
            biased;
            result = &mut response => result,
            _ = async {
                tokio::select! {
                    _ = cancellation.cancelled() => {},
                    _ = runtime.shutdown.cancelled() => {},
                }
            } => {
                // The target command is durably admitted before its cancellation
                // is enqueued. Keep waiting for its terminal result: accepting a
                // Cancel command alone does not prove process cleanup finished.
                let cancel_timeout = Duration::from_secs(10);
                let cancel = build_endpoint_command(
                    endpoint_command_id(compute_endpoint_id, &format!("cancel:{command_id}")),
                    target_connection_generation,
                    cancel_timeout,
                    endpoint_command::Payload::Cancel(athena_proto::runtime::endpoint::v1::CancelCommand {
                        target_command_id: command_id.to_string(),
                        reason: "operation interrupted".to_owned(),
                    }),
                );
                if let Err(error) = persist_endpoint_command_before(
                    runtime, compute_endpoint_id, target_connection_generation, cancel,
                    tokio::time::Instant::now() + cancel_timeout,
                ).await {
                    tracing::warn!(%error, %command_id, "endpoint cancellation admission failed");
                }
                response.await
            }
        }
    } else {
        response.await
    };
    match result {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(_)) => {
            abandon_local_response_waiter(waiters, command_id);
            Err(EndpointCommandRoundTripFailure::Indeterminate(
                "endpoint result delivery stopped before completion".to_owned(),
            ))
        }
        Err(_) => {
            abandon_local_response_waiter(waiters, command_id);
            Err(EndpointCommandRoundTripFailure::TimedOut)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use athena_proto::runtime::endpoint::v1::{
        endpoint_command, CommandResult, DrainEndpointCommand,
    };
    use athena_runtime_plane::EndpointRegistration;

    use super::*;
    use crate::endpoint_transport::{new_response_waiters, take_local_response_waiter};

    fn register_endpoint(
        runtime: &RuntimePlaneState,
        compute_endpoint_id: Uuid,
        connection_generation: ComputeEndpointConnectionGeneration,
    ) {
        runtime
            .endpoints
            .register(
                EndpointRegistration {
                    compute_endpoint_id,
                    lab_id: Uuid::new_v4(),
                    connection_generation,
                    workspace_ids: BTreeSet::new(),
                },
                chrono::Utc::now(),
            )
            .expect("register endpoint");
    }

    #[tokio::test]
    async fn cancellation_follows_durable_admission_and_waits_for_terminal_cleanup() {
        for payload in [
            endpoint_command::Payload::BuildImage(Default::default()),
            endpoint_command::Payload::RunPythonCell(Default::default()),
        ] {
            assert_cancellation_settles(payload).await;
        }
    }

    async fn assert_cancellation_settles(payload: endpoint_command::Payload) {
        let runtime = RuntimePlaneState::default();
        let waiters = new_response_waiters();
        let endpoint_id = Uuid::new_v4();
        let generation = ComputeEndpointConnectionGeneration::new(1).unwrap();
        register_endpoint(&runtime, endpoint_id, generation);
        let command_id = Uuid::new_v4();
        let command =
            build_endpoint_command(command_id, generation, Duration::from_secs(5), payload);
        let (ingress_tx, mut ingress_rx) = tokio::sync::mpsc::channel(2);
        *runtime.endpoint_command_ingress.lock().unwrap() = Some(ingress_tx);
        let cancellation = tokio_util::sync::CancellationToken::new();
        let task = {
            let runtime = runtime.clone();
            let waiters = waiters.clone();
            let cancellation = cancellation.clone();
            tokio::spawn(async move {
                endpoint_command_round_trip(
                    &runtime,
                    &waiters,
                    endpoint_id,
                    generation,
                    command,
                    Duration::from_secs(5),
                    Some(&cancellation),
                )
                .await
            })
        };
        let admitted = ingress_rx.recv().await.unwrap();
        assert_eq!(admitted.command_id, command_id);
        cancellation.cancel();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), ingress_rx.recv())
                .await
                .is_err()
        );
        admitted
            .persisted
            .unwrap()
            .send(EndpointCommandPersistenceAck::Persisted)
            .unwrap();
        let cancelled = tokio::time::timeout(Duration::from_secs(1), ingress_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let cancellation_command =
            EndpointCommand::decode(cancelled.command_proto.as_slice()).unwrap();
        assert!(matches!(cancellation_command.payload,
            Some(endpoint_command::Payload::Cancel(cancel)) if cancel.target_command_id == command_id.to_string()
        ));
        cancelled
            .persisted
            .unwrap()
            .send(EndpointCommandPersistenceAck::Persisted)
            .unwrap();
        tokio::task::yield_now().await;
        assert!(
            !task.is_finished(),
            "Cancel admission is not a terminal command result"
        );
        take_local_response_waiter(&runtime, &waiters, endpoint_id, &generation, command_id)
            .unwrap()
            .send(CommandResult::default())
            .unwrap();
        assert_eq!(task.await.unwrap().unwrap(), CommandResult::default());
    }

    #[tokio::test]
    async fn durable_admission_does_not_depend_on_the_process_local_registry() {
        let runtime = RuntimePlaneState::default();
        let waiters = new_response_waiters();
        let compute_endpoint_id = Uuid::new_v4();
        let lab_id = Uuid::new_v4();
        let connection_generation =
            ComputeEndpointConnectionGeneration::new(7).expect("positive connection generation");
        let command_id = Uuid::new_v4();
        let command = build_endpoint_command(
            command_id,
            connection_generation,
            Duration::from_secs(2),
            endpoint_command::Payload::Drain(DrainEndpointCommand { grace_seconds: 0 }),
        );
        let (ingress_tx, mut ingress_rx) = tokio::sync::mpsc::channel(1);
        *runtime
            .endpoint_command_ingress
            .lock()
            .expect("endpoint ingress lock") = Some(ingress_tx);

        let responder_runtime = runtime.clone();
        let responder_waiters = waiters.clone();
        let responder = tokio::spawn(async move {
            // Persistence authority is durable, not the process-local stream
            // projection. Restore the local owner only before result delivery.
            tokio::time::sleep(Duration::from_millis(75)).await;
            responder_runtime
                .endpoints
                .register(
                    EndpointRegistration {
                        compute_endpoint_id,
                        lab_id,
                        connection_generation,
                        workspace_ids: BTreeSet::new(),
                    },
                    chrono::Utc::now(),
                )
                .expect("register reconnected endpoint");
            let ingress = tokio::time::timeout(Duration::from_secs(1), ingress_rx.recv())
                .await
                .expect("command reached durable ingress")
                .expect("endpoint ingress remained open");
            assert_eq!(ingress.command_id, command_id);
            ingress
                .persisted
                .expect("round trip requires persistence acknowledgement")
                .send(EndpointCommandPersistenceAck::Persisted)
                .expect("acknowledge persistence");
            take_local_response_waiter(
                &responder_runtime,
                &responder_waiters,
                compute_endpoint_id,
                &connection_generation,
                command_id,
            )
            .expect("registered response waiter")
            .send(CommandResult::default())
            .expect("deliver endpoint result");
        });

        let result = tokio::time::timeout(
            Duration::from_secs(2),
            endpoint_command_round_trip(
                &runtime,
                &waiters,
                compute_endpoint_id,
                connection_generation,
                command,
                Duration::from_secs(2),
                None,
            ),
        )
        .await
        .expect("round trip stayed bounded")
        .expect("reconnected command succeeded");
        assert_eq!(result, CommandResult::default());
        responder.await.expect("responder completed");
    }

    #[tokio::test]
    async fn round_trip_retries_worker_proven_non_persistence_with_the_same_id() {
        let runtime = RuntimePlaneState::default();
        let waiters = new_response_waiters();
        let compute_endpoint_id = Uuid::new_v4();
        let connection_generation =
            ComputeEndpointConnectionGeneration::new(8).expect("positive generation");
        register_endpoint(&runtime, compute_endpoint_id, connection_generation);
        let command_id = Uuid::new_v4();
        let command = build_endpoint_command(
            command_id,
            connection_generation,
            Duration::from_secs(2),
            endpoint_command::Payload::Drain(DrainEndpointCommand { grace_seconds: 0 }),
        );
        let expected_proto = command.encode_to_vec();
        let (ingress_tx, mut ingress_rx) = tokio::sync::mpsc::channel(1);
        *runtime
            .endpoint_command_ingress
            .lock()
            .expect("endpoint ingress lock") = Some(ingress_tx);

        let responder_runtime = runtime.clone();
        let responder_waiters = waiters.clone();
        let responder = tokio::spawn(async move {
            let first = ingress_rx.recv().await.expect("first persistence attempt");
            assert_eq!(first.command_id, command_id);
            assert_eq!(first.command_proto, expected_proto);
            first
                .persisted
                .expect("first persistence acknowledgement")
                .send(EndpointCommandPersistenceAck::NotPersisted {
                    message: "generation disappeared before insert".to_owned(),
                })
                .expect("reject first persistence attempt");

            let second = ingress_rx
                .recv()
                .await
                .expect("retried persistence attempt");
            assert_eq!(second.command_id, command_id);
            assert_eq!(second.command_proto, expected_proto);
            second
                .persisted
                .expect("second persistence acknowledgement")
                .send(EndpointCommandPersistenceAck::Persisted)
                .expect("persist retry");
            take_local_response_waiter(
                &responder_runtime,
                &responder_waiters,
                compute_endpoint_id,
                &connection_generation,
                command_id,
            )
            .expect("retry waiter")
            .send(CommandResult::default())
            .expect("deliver endpoint result");
        });

        let result = endpoint_command_round_trip(
            &runtime,
            &waiters,
            compute_endpoint_id,
            connection_generation,
            command,
            Duration::from_secs(2),
            None,
        )
        .await
        .expect("definite absence is safely retried");
        assert_eq!(result, CommandResult::default());
        responder.await.expect("responder completed");
    }

    #[tokio::test]
    async fn round_trip_budget_bounds_full_ingress_and_cleans_its_waiter() {
        let runtime = RuntimePlaneState::default();
        let waiters = new_response_waiters();
        let compute_endpoint_id = Uuid::new_v4();
        let connection_generation =
            ComputeEndpointConnectionGeneration::new(9).expect("positive generation");
        register_endpoint(&runtime, compute_endpoint_id, connection_generation);
        let command = build_endpoint_command(
            Uuid::new_v4(),
            connection_generation,
            Duration::from_secs(1),
            endpoint_command::Payload::Drain(DrainEndpointCommand { grace_seconds: 0 }),
        );
        let command_id = Uuid::parse_str(&command.command_id).expect("command id");
        let (ingress_tx, _ingress_rx) = tokio::sync::mpsc::channel(1);
        ingress_tx
            .try_send(EndpointCommandIngress {
                command_id: Uuid::new_v4(),
                compute_endpoint_id,
                target_connection_generation: connection_generation,
                command_proto: Vec::new(),
                persisted: None,
            })
            .expect("fill endpoint ingress");
        *runtime
            .endpoint_command_ingress
            .lock()
            .expect("endpoint ingress lock") = Some(ingress_tx);

        let started = tokio::time::Instant::now();
        let failure = endpoint_command_round_trip(
            &runtime,
            &waiters,
            compute_endpoint_id,
            connection_generation,
            command,
            Duration::from_millis(40),
            None,
        )
        .await
        .expect_err("full ingress must exhaust the total budget");

        assert!(matches!(
            failure,
            EndpointCommandRoundTripFailure::Indeterminate(_)
        ));
        assert!(started.elapsed() < Duration::from_millis(250));
        assert!(!waiters
            .lock()
            .expect("waiters lock")
            .contains_key(&command_id));
    }

    #[tokio::test]
    async fn persistence_ack_timeout_is_indeterminate_and_cleans_its_waiter() {
        let runtime = RuntimePlaneState::default();
        let waiters = new_response_waiters();
        let compute_endpoint_id = Uuid::new_v4();
        let connection_generation =
            ComputeEndpointConnectionGeneration::new(11).expect("positive generation");
        register_endpoint(&runtime, compute_endpoint_id, connection_generation);
        let command = build_endpoint_command(
            Uuid::new_v4(),
            connection_generation,
            Duration::from_secs(1),
            endpoint_command::Payload::Drain(DrainEndpointCommand { grace_seconds: 0 }),
        );
        let command_id = Uuid::parse_str(&command.command_id).expect("command id");
        let (ingress_tx, _ingress_rx) = tokio::sync::mpsc::channel(1);
        *runtime
            .endpoint_command_ingress
            .lock()
            .expect("endpoint ingress lock") = Some(ingress_tx);

        let started = tokio::time::Instant::now();
        let failure = endpoint_command_round_trip(
            &runtime,
            &waiters,
            compute_endpoint_id,
            connection_generation,
            command,
            Duration::from_millis(40),
            None,
        )
        .await
        .expect_err("missing acknowledgement must exhaust the total budget");

        assert!(matches!(
            failure,
            EndpointCommandRoundTripFailure::Indeterminate(_)
        ));
        assert!(started.elapsed() < Duration::from_millis(250));
        assert!(!waiters
            .lock()
            .expect("waiters lock")
            .contains_key(&command_id));
    }

    #[tokio::test(start_paused = true)]
    async fn reconnect_retry_delays_share_the_total_budget() {
        let runtime = RuntimePlaneState::default();
        let waiters = new_response_waiters();
        let compute_endpoint_id = Uuid::new_v4();
        let connection_generation =
            ComputeEndpointConnectionGeneration::new(13).expect("positive generation");
        register_endpoint(&runtime, compute_endpoint_id, connection_generation);
        let command = build_endpoint_command(
            Uuid::new_v4(),
            connection_generation,
            Duration::from_secs(1),
            endpoint_command::Payload::Drain(DrainEndpointCommand { grace_seconds: 0 }),
        );
        let command_id = Uuid::parse_str(&command.command_id).expect("command id");
        let (ingress_tx, mut ingress_rx) = tokio::sync::mpsc::channel(1);
        *runtime
            .endpoint_command_ingress
            .lock()
            .expect("endpoint ingress lock") = Some(ingress_tx);
        let rejector = tokio::spawn(async move {
            while let Some(ingress) = ingress_rx.recv().await {
                ingress
                    .persisted
                    .expect("persistence acknowledgement")
                    .send(EndpointCommandPersistenceAck::NotPersisted {
                        message: "worker proved row absence".to_owned(),
                    })
                    .expect("round trip receives worker outcome");
            }
        });

        let started = tokio::time::Instant::now();
        let failure = endpoint_command_round_trip(
            &runtime,
            &waiters,
            compute_endpoint_id,
            connection_generation,
            command,
            Duration::from_millis(60),
            None,
        )
        .await
        .expect_err("reconnect retries must stay inside the total budget");

        assert!(matches!(
            failure,
            EndpointCommandRoundTripFailure::NotPersisted(_)
        ));
        assert_eq!(started.elapsed(), Duration::from_millis(60));
        assert!(!waiters
            .lock()
            .expect("waiters lock")
            .contains_key(&command_id));
        rejector.abort();
    }

    #[tokio::test]
    async fn closed_local_ingress_is_indeterminate_not_global_absence() {
        let runtime = RuntimePlaneState::default();
        let waiters = new_response_waiters();
        let compute_endpoint_id = Uuid::new_v4();
        let connection_generation =
            ComputeEndpointConnectionGeneration::new(17).expect("positive generation");
        register_endpoint(&runtime, compute_endpoint_id, connection_generation);
        let command = build_endpoint_command(
            Uuid::new_v4(),
            connection_generation,
            Duration::from_secs(1),
            endpoint_command::Payload::Drain(DrainEndpointCommand { grace_seconds: 0 }),
        );
        let (ingress_tx, ingress_rx) = tokio::sync::mpsc::channel(1);
        drop(ingress_rx);
        *runtime
            .endpoint_command_ingress
            .lock()
            .expect("endpoint ingress lock") = Some(ingress_tx);

        assert!(matches!(
            endpoint_command_round_trip(
                &runtime,
                &waiters,
                compute_endpoint_id,
                connection_generation,
                command,
                Duration::from_millis(100),
                None,
            )
            .await,
            Err(EndpointCommandRoundTripFailure::Indeterminate(_))
        ));
    }
}
