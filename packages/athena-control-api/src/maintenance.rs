//! Periodic maintenance of durable server metadata.

use athena_core_control_service::store::PgCoreControlStore;
use athena_core_control_service::store::StoreError;
use std::time::Duration;
use tracing::{info, warn};

#[derive(Debug, Clone, Copy)]
pub struct MaintenanceConfig {
    pub interval: Duration,
    pub session_stream_retention: Duration,
    pub session_stream_replay_limit: i64,
    pub audit_retention_days: i64,
}

impl From<&crate::config::RuntimeConfig> for MaintenanceConfig {
    fn from(runtime: &crate::config::RuntimeConfig) -> Self {
        Self {
            interval: runtime.maintenance_interval,
            session_stream_retention: runtime.session_stream_retention,
            session_stream_replay_limit: runtime.session_stream_replay_limit,
            audit_retention_days: runtime.audit_retention_days,
        }
    }
}

/// Spawn the maintenance clock as a detached tokio task.
pub fn spawn_maintenance(
    store: PgCoreControlStore,
    runtime_state: athena_runtime_plane_service::state::RuntimePlaneState,
    response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    shutdown: tokio_util::sync::CancellationToken,
    config: MaintenanceConfig,
) -> tokio::task::JoinHandle<()> {
    let interval_seconds = config.interval.as_secs();
    // Audit-log retention runs hourly. Storage cleanup has its own draining task.
    let audit_every_ticks = (3600 / interval_seconds).max(1);
    let session_stream_retention_seconds = config.session_stream_retention.as_secs();
    let session_stream_max_events = config.session_stream_replay_limit;
    info!(interval_seconds, "starting native maintenance clock");
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(interval_seconds));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut tick: u64 = 0;
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = shutdown.cancelled() => return,
            }
            let lease = match crate::cluster_lease::try_tick_lease(
                store.pool(),
                "athena:maintenance-clock",
            )
            .await
            {
                Ok(Some(lease)) => lease,
                Ok(None) => continue,
                Err(error) => {
                    warn!(error = %error, "maintenance lease failed");
                    continue;
                }
            };
            tick += 1;
            if let Err(error) = crate::branch_retirement::reconcile(store.pool()).await {
                warn!(%error, "branch retirement cleanup reconciliation failed");
            }
            match expire_stale_preparing_runs(&store, &runtime_state).await {
                Ok(failed) if failed > 0 => info!(failed, "failed stale preparing run(s)"),
                Ok(_) => {}
                Err(error) => warn!(error = %error, "preparing-run expiry failed"),
            }
            match expire_stale_compute_endpoint_runtime_leases(
                &store,
                &runtime_state,
                &response_waiters,
            )
            .await
            {
                Ok(expired) if expired > 0 => {
                    info!(expired, "expired stale compute endpoint runtime lease(s)")
                }
                Ok(_) => {}
                Err(error) => warn!(error = %error, "compute endpoint runtime lease expiry failed"),
            }
            if tick == 1 || tick % audit_every_ticks == 0 {
                match cleanup_old_audit_logs(&store, config.audit_retention_days).await {
                    Ok(deleted) if deleted > 0 => info!(deleted, "cleaned up old audit log(s)"),
                    Ok(_) => {}
                    Err(error) => warn!(error = %error, "audit cleanup failed"),
                }
                let cutoff = chrono::Utc::now()
                    - chrono::Duration::seconds(session_stream_retention_seconds as i64);
                match crate::session_fanout::cleanup_session_stream_events(
                    store.pool(),
                    cutoff,
                    session_stream_max_events,
                )
                .await
                {
                    Ok(deleted) if deleted > 0 => {
                        info!(deleted, "cleaned up session stream transport event(s)")
                    }
                    Ok(_) => {}
                    Err(error) => warn!(error = %error, "session stream cleanup failed"),
                }
                match crate::endpoint_fabric::cleanup_endpoint_fabric(
                    store.pool(),
                    chrono::Utc::now(),
                )
                .await
                {
                    Ok((commands, responses)) if commands > 0 || responses > 0 => {
                        info!(commands, responses, "cleaned up daemon transport row(s)")
                    }
                    Ok(_) => {}
                    Err(error) => warn!(error = %error, "daemon transport cleanup failed"),
                }
                let live_cutoff = chrono::Utc::now() - chrono::Duration::hours(24);
                match crate::live_fanout::cleanup_live_event_transport(store.pool(), live_cutoff)
                    .await
                {
                    Ok(deleted) if deleted > 0 => {
                        info!(deleted, "cleaned up live-event transport row(s)")
                    }
                    Ok(_) => {}
                    Err(error) => warn!(error = %error, "live-event cleanup failed"),
                }
                match athena_core_control_service::store::maintenance_cleanup::cleanup_stale_live_discovery_payloads(store.pool()).await {
                    Ok(deleted) if deleted > 0 => info!(
                        deleted,
                        "cleaned up stale live-discovery projection(s)"
                    ),
                    Ok(_) => {}
                    Err(error) => warn!(error = %error, "live-discovery cleanup failed"),
                }
                match athena_core_control_service::store::maintenance_cleanup::cleanup_stale_discovery_refresh_claims(store.pool()).await {
                    Ok(deleted) if deleted > 0 => info!(
                        deleted,
                        "cleaned up stale discovery-refresh claim(s)"
                    ),
                    Ok(_) => {}
                    Err(error) => warn!(error = %error, "discovery-refresh cleanup failed"),
                }
                match crate::interactive_guard::cleanup_expired(store.pool()).await {
                    Ok(deleted) if deleted > 0 => {
                        info!(deleted, "cleaned up stale interactive-guard row(s)")
                    }
                    Ok(_) => {}
                    Err(error) => warn!(error = %error, "interactive-guard cleanup failed"),
                }
            }
            if let Err(error) = lease.rollback().await {
                warn!(error = %error, "maintenance lease release failed");
            }
        }
    })
}

/// A process crash cannot run socket teardown. The registry retires only
/// transports that still match the snapshot preceding durable lease expiry.
pub async fn expire_stale_compute_endpoint_runtime_leases(
    store: &PgCoreControlStore,
    runtime_state: &athena_runtime_plane_service::state::RuntimePlaneState,
    response_waiters: &crate::endpoint_transport::EndpointResponseWaiters,
) -> Result<u64, StoreError> {
    let local_connections_before_expiry = runtime_state
        .local_compute_endpoint_connections
        .snapshot()
        .unwrap_or_default();
    let outcomes = store
        .expire_stale_compute_endpoint_runtime_leases(chrono::Utc::now())
        .await?;
    for outcome in &outcomes {
        let connection_generation =
            u64::try_from(outcome.connection_generation)
                .ok()
                .and_then(|generation| {
                    athena_runtime_plane::ComputeEndpointConnectionGeneration::new(generation).ok()
                });
        if let Some(connection_generation) = connection_generation {
            let _lifecycle = runtime_state
                .lock_compute_endpoint_lifecycle(outcome.compute_endpoint_id)
                .await;
            if runtime_state
                .local_compute_endpoint_connections
                .retire_expired(
                    outcome.compute_endpoint_id,
                    local_connections_before_expiry
                        .get(&outcome.compute_endpoint_id)
                        .copied(),
                    connection_generation,
                )
            {
                let _ = runtime_state.endpoints.unregister_connection(
                    outcome.compute_endpoint_id,
                    &connection_generation,
                    chrono::Utc::now(),
                );
                crate::endpoint_transport::drain_local_response_waiters(
                    response_waiters,
                    outcome.compute_endpoint_id,
                    connection_generation,
                );
            }
        } else {
            tracing::error!(
                compute_endpoint_id = %outcome.compute_endpoint_id,
                connection_generation = outcome.connection_generation,
                "stale compute endpoint lease outcome contained an invalid connection generation"
            );
        }
        crate::compute_lifecycle::publish_compute_endpoint_disconnect(
            store,
            runtime_state,
            outcome,
        )
        .await;
    }
    Ok(outcomes.len() as u64)
}

/// Delete audit-log rows older than the configured retention window (90 days by
/// default). Returns how many rows were deleted.
pub async fn cleanup_old_audit_logs(
    store: &PgCoreControlStore,
    retention_days: i64,
) -> Result<u64, sqlx::Error> {
    let cutoff = chrono::Utc::now() - chrono::Duration::days(retention_days);
    let result = sqlx::query!("DELETE FROM audit_logs WHERE created_at < $1", cutoff)
        .execute(store.pool())
        .await?;
    Ok(result.rows_affected())
}

/// Interrupt message stamped on a preparing run that outlived its window.
const PREPARING_RUN_INTERRUPTED_MESSAGE: &str = "Run preparation interrupted.";
/// A run stuck `preparing` past this window is a survivor of a restart or an
/// abandoned request.
const PREPARING_RUN_MAX_AGE_SECONDS: i64 = 30 * 60;

/// Fail runs that have been `preparing` past PREPARING_RUN_MAX_AGE — abandoned
/// provisional runs from a crashed request or restart — via the native run
/// transition. Mirrors run_startup_recovery.expire_stale_preparing_runs.
/// Returns how many runs were failed.
pub async fn expire_stale_preparing_runs(
    store: &PgCoreControlStore,
    runtime: &athena_runtime_plane_service::state::RuntimePlaneState,
) -> Result<u64, StoreError> {
    let run_ids = store
        .list_stale_preparing_runs(PREPARING_RUN_MAX_AGE_SECONDS)
        .await?;
    let mut failed = 0u64;
    for run_id in run_ids {
        let request_id = format!("maintenance:fail-preparing:{run_id}");
        let outcome = store
            .fail_stale_preparing_run(
                &request_id,
                run_id,
                athena_core_control::Failure::known(
                    athena_core_control::FailureKind::Internal,
                    "run_failed",
                    PREPARING_RUN_INTERRUPTED_MESSAGE,
                ),
                PREPARING_RUN_MAX_AGE_SECONDS,
            )
            .await;
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(StoreError::Conflict(_)) => continue,
            Err(error) => return Err(error),
        };
        crate::run_notifications::publish_run_notification(runtime, outcome.notification.as_ref());
        failed += 1;
    }
    Ok(failed)
}
