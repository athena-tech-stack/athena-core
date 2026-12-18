//! One supervised PostgreSQL listener per replica; notifications are only dirty hints.

use athena_runtime_plane_service::state::{DirtyBatch, DirtyWake, RuntimePlaneState};
use sqlx::{postgres::PgListener, PgPool};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use uuid::Uuid;

use crate::session_fanout::SessionStreamFanout;

pub(crate) const RECONCILE_INTERVAL: Duration = Duration::from_secs(30);
const WORK_CHANNELS: [&str; 9] = [
    "athena_pool_work",
    "athena_endpoint_commands",
    "athena_endpoint_results",
    "athena_endpoint_registry",
    "athena_live_events",
    "athena_run_events",
    "athena_run_policy_work",
    "athena_gate_delivery_work",
    "athena_webhook_delivery_work",
];

pub(crate) fn reconcile_interval() -> tokio::time::Interval {
    let mut interval = tokio::time::interval(RECONCILE_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

pub(crate) async fn next_work(
    wake: &DirtyWake,
    reconcile: &mut tokio::time::Interval,
    shutdown: &CancellationToken,
) -> Option<DirtyBatch> {
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return None,
            _ = reconcile.tick() => { wake.take(); return Some(DirtyBatch::All); }
            _ = wake.notified() => {
                if let Some(batch) = wake.take() { return Some(batch); }
            }
        }
    }
}

async fn connect(pool: &PgPool) -> Result<PgListener, sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen_all(WORK_CHANNELS).await?;
    listener
        .listen_all(crate::session_fanout::NOTIFY_CHANNELS)
        .await?;
    Ok(listener)
}

pub(crate) async fn start(
    pool: PgPool,
    runtime: RuntimePlaneState,
    sessions: SessionStreamFanout,
) -> Result<tokio::task::JoinHandle<()>, sqlx::Error> {
    // Subscribe before the startup reads. Signals racing a read retain a permit.
    let mut listener = connect(&pool).await?;
    Ok(tokio::spawn(async move {
        let mut retry = Duration::from_millis(100);
        loop {
            runtime.control_wakeups.reconcile();
            sessions.reconcile_notifications().await;
            loop {
                let message = tokio::select! {
                    _ = runtime.shutdown.cancelled() => return,
                    message = listener.try_recv() => message,
                };
                match message {
                    Ok(Some(message)) => {
                        if !dispatch_work(&runtime, message.channel(), message.payload()) {
                            sessions
                                .handle_notification(message.channel(), message.payload())
                                .await;
                        }
                    }
                    Ok(None) => {
                        runtime.control_wakeups.reconcile();
                        sessions.reconcile_notifications().await;
                    }
                    Err(error) => {
                        warn!(%error, "control notification listener disconnected");
                        break;
                    }
                }
            }
            drop(listener);
            loop {
                tokio::select! {
                    _ = runtime.shutdown.cancelled() => return,
                    _ = tokio::time::sleep(retry) => {}
                }
                let reconnect = tokio::select! {
                    _ = runtime.shutdown.cancelled() => return,
                    connection = connect(&pool) => connection,
                };
                match reconnect {
                    Ok(connection) => {
                        listener = connection;
                        retry = Duration::from_millis(100);
                        break;
                    }
                    Err(error) => {
                        warn!(%error, "control notification listener reconnect failed");
                        retry = (retry * 2).min(Duration::from_secs(5));
                    }
                }
            }
        }
    }))
}

fn dispatch_work(runtime: &RuntimePlaneState, channel: &str, payload: &str) -> bool {
    if !WORK_CHANNELS.contains(&channel) {
        return false;
    }
    if channel == "athena_live_events" {
        runtime.control_wakeups.live_events.reconcile();
        return true;
    }
    if channel == "athena_run_policy_work" {
        runtime.control_wakeups.policy_evaluation.wake();
        return true;
    }
    if channel == "athena_webhook_delivery_work" {
        runtime.control_wakeups.webhook_deliveries.wake();
        return true;
    }
    if channel == "athena_gate_delivery_work" {
        runtime.control_wakeups.gate_deliveries.wake();
        return true;
    }
    let Ok(id) = Uuid::parse_str(payload) else {
        warn!(channel, "ignored malformed control work notification");
        return true;
    };
    match channel {
        "athena_pool_work" => runtime.control_wakeups.pool_work.mark(id),
        "athena_run_events" => runtime.control_wakeups.run_events.mark(id),
        "athena_endpoint_commands" => {
            if runtime
                .local_compute_endpoint_connections
                .get(id)
                .ok()
                .flatten()
                .is_some()
            {
                runtime.control_wakeups.endpoint_commands.mark(id);
            }
        }
        "athena_endpoint_results" => {
            runtime.control_wakeups.endpoint_results.mark(id);
            runtime.control_wakeups.materializations.mark(id);
        }
        "athena_endpoint_registry" => runtime.control_wakeups.endpoint_registry.mark(id),
        _ => unreachable!(),
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_runtime_plane::ComputeEndpointConnectionGeneration;
    use athena_runtime_plane_service::state::LocalComputeEndpointConnection;

    #[tokio::test(start_paused = true)]
    async fn idle_consumers_wait_for_hints_or_the_recovery_sweep() {
        let wake = DirtyWake::default();
        let shutdown = CancellationToken::new();
        let mut interval = reconcile_interval();
        assert_eq!(
            next_work(&wake, &mut interval, &shutdown).await,
            Some(DirtyBatch::All)
        );
        assert!(tokio::time::timeout(
            Duration::from_secs(29),
            next_work(&wake, &mut interval, &shutdown)
        )
        .await
        .is_err());
        let id = Uuid::new_v4();
        wake.mark(id);
        assert_eq!(
            next_work(&wake, &mut interval, &shutdown).await,
            Some(DirtyBatch::Ids(vec![id]))
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            next_work(&wake, &mut interval, &shutdown).await,
            Some(DirtyBatch::All)
        );
        shutdown.cancel();
        assert_eq!(next_work(&wake, &mut interval, &shutdown).await, None);
    }

    #[test]
    fn placement_hints_are_coalesced_per_subscribed_pool() {
        let runtime = RuntimePlaneState::default();
        let pool = Uuid::new_v4();
        let local = runtime.control_wakeups.pool_work.subscribe(&[pool]);
        let other = runtime
            .control_wakeups
            .pool_work
            .subscribe(&[Uuid::new_v4()]);
        for _ in 0..3 {
            assert!(dispatch_work(
                &runtime,
                "athena_pool_work",
                &pool.to_string()
            ));
        }
        assert_eq!(local.wake.take(), Some(DirtyBatch::Ids(vec![pool])));
        assert!(local.wake.take().is_none());
        assert!(other.wake.take().is_none());
    }

    #[test]
    fn only_the_local_endpoint_owner_wakes_command_delivery() {
        let runtime = RuntimePlaneState::default();
        let endpoint = Uuid::new_v4();
        assert!(dispatch_work(
            &runtime,
            "athena_endpoint_commands",
            &endpoint.to_string()
        ));
        assert!(runtime.control_wakeups.endpoint_commands.take().is_none());
        runtime
            .local_compute_endpoint_connections
            .adopt(
                endpoint,
                LocalComputeEndpointConnection {
                    connection_id: Uuid::new_v4(),
                    connection_generation: ComputeEndpointConnectionGeneration::new(1).unwrap(),
                    cancellation: CancellationToken::new(),
                },
            )
            .unwrap();
        dispatch_work(&runtime, "athena_endpoint_commands", &endpoint.to_string());
        assert_eq!(
            runtime.control_wakeups.endpoint_commands.take(),
            Some(DirtyBatch::Ids(vec![endpoint]))
        );
        let command = Uuid::new_v4();
        dispatch_work(&runtime, "athena_endpoint_results", &command.to_string());
        assert_eq!(
            runtime.control_wakeups.endpoint_results.take(),
            Some(DirtyBatch::Ids(vec![command]))
        );
        assert_eq!(
            runtime.control_wakeups.materializations.take(),
            Some(DirtyBatch::Ids(vec![command]))
        );
        dispatch_work(&runtime, "athena_endpoint_registry", "invalid");
        assert!(runtime.control_wakeups.endpoint_registry.take().is_none());
    }

    #[tokio::test]
    async fn reconnect_recovers_every_work_consumer() {
        use crate::session_fanout::InferenceAdmissionChange;
        use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
        use std::str::FromStr;

        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let application = format!("control-wake-test-{}", Uuid::new_v4());
        let listener_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(
                PgConnectOptions::from_str(&url)
                    .unwrap()
                    .application_name(&application),
            )
            .await
            .unwrap();
        let runtime = RuntimePlaneState::default();
        let run_id = Uuid::new_v4();
        let events = runtime.control_wakeups.run_events.subscribe(&[run_id]);
        let snapshots = runtime.control_wakeups.run_snapshots.subscribe(&[run_id]);
        let sessions = SessionStreamFanout::new(listener_pool.clone(), runtime.clone());
        let mut resyncs = sessions.subscribe_inference_admission_changes();
        let listener = sessions.start_listener().await.unwrap();
        for pass in 0..2 {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), resyncs.recv())
                    .await
                    .unwrap()
                    .unwrap(),
                InferenceAdmissionChange::Resync
            );
            for wake in [
                &runtime.control_wakeups.endpoint_commands,
                &runtime.control_wakeups.endpoint_results,
                &runtime.control_wakeups.endpoint_registry,
                &runtime.control_wakeups.materializations,
                &runtime.control_wakeups.live_events,
            ] {
                assert_eq!(wake.take(), Some(DirtyBatch::All));
            }
            assert_eq!(events.wake.take(), Some(DirtyBatch::All));
            assert_eq!(snapshots.wake.take(), Some(DirtyBatch::All));
            for wake in [
                &runtime.control_wakeups.policy_evaluation,
                &runtime.control_wakeups.gate_deliveries,
            ] {
                tokio::time::timeout(Duration::from_secs(1), wake.notified())
                    .await
                    .expect("reconnect retains a work hint for an idle worker");
            }
            if pass == 0 {
                let terminated = sqlx::query_scalar!(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
                    application,
                ).fetch_all(&pool).await.unwrap();
                assert_eq!(terminated, vec![Some(true)]);
            }
        }
        runtime.shutdown.cancel();
        listener.await.unwrap();
        listener_pool.close().await;
    }
}
