//! In-process execution-scheduler clock. It reconciles due attempt deadlines
//! and wakes progressed labs through `PgCoreControlStore` and the run-wake
//! registry without an HTTP hop.
//!
//! Each sweep is status-guarded (the P0 double-dispatch fix), so a repeated
//! tick is idempotent — the second pass simply finds nothing due.

use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use athena_runtime_plane_service::state::RuntimePlaneState;
use std::time::Duration;
use tracing::{info, warn};

#[derive(Debug, Clone, Copy)]
pub struct ExecutionSchedulerConfig {
    pub interval: Duration,
    pub startup_grace_seconds: i32,
    pub image_build_recovery_after: Duration,
}

impl From<&crate::config::RuntimeConfig> for ExecutionSchedulerConfig {
    fn from(runtime: &crate::config::RuntimeConfig) -> Self {
        Self {
            interval: runtime.execution_scheduler_interval,
            startup_grace_seconds: runtime.execution_startup_grace_seconds,
            image_build_recovery_after: runtime.image_build_recovery_after,
        }
    }
}

fn image_build_recovery_cutoff(recovery_after: Duration) -> chrono::DateTime<chrono::Utc> {
    let stale_seconds = recovery_after.as_secs();
    chrono::Utc::now() - chrono::Duration::seconds(stale_seconds as i64)
}

/// Run one-time startup cleanup for runs stuck `preparing` past their window.
/// Active-run resumption owns the recovery-state read and logging.
pub async fn run_startup_recovery(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    config: ExecutionSchedulerConfig,
) {
    match crate::maintenance::expire_stale_preparing_runs(store, runtime).await {
        Ok(failed) if failed > 0 => info!(failed, "startup: failed stale preparing run(s)"),
        Ok(_) => {}
        Err(error) => warn!(error = %error, "startup preparing-run expiry failed"),
    }
    match crate::session_image_tools::reconcile_stale_image_builds(
        store.pool(),
        image_build_recovery_cutoff(config.image_build_recovery_after),
    )
    .await
    {
        Ok(settled) if settled > 0 => {
            info!(settled, "startup: reconciled interrupted image build(s)")
        }
        Ok(_) => {}
        Err(error) => warn!(error = %error, "startup image-build recovery failed"),
    }
}

/// Spawn the execution-scheduler clock as a detached tokio task. Each tick lists
/// the labs whose attempt deadlines are due, sweeps each one natively, and wakes
/// any lab that progressed so its daemons pick up the requeued work.
pub fn spawn_execution_scheduler(
    store: PgCoreControlStore,
    runtime_state: RuntimePlaneState,
    config: ExecutionSchedulerConfig,
) -> tokio::task::JoinHandle<()> {
    let interval_seconds = config.interval.as_secs();
    let grace_seconds = config.startup_grace_seconds;
    info!(
        interval_seconds,
        grace_seconds, "starting native execution scheduler clock"
    );
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(interval_seconds));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = runtime_state.shutdown.cancelled() => return,
            }
            let lease = match crate::cluster_lease::try_tick_lease(
                store.pool(),
                "athena:execution-scheduler",
            )
            .await
            {
                Ok(Some(lease)) => lease,
                Ok(None) => continue,
                Err(error) => {
                    warn!(error = %error, "execution scheduler lease failed");
                    continue;
                }
            };
            if let Err(error) = run_scheduler_tick(&store, &runtime_state, config).await {
                warn!(error = %error, "execution scheduler tick failed");
            }
            if let Err(error) = lease.rollback().await {
                warn!(error = %error, "execution scheduler lease release failed");
            }
        }
    })
}

/// One reconciliation pass: list due labs, sweep each lab's attempt deadlines,
/// and wake the labs that progressed. Mirrors `reconcile_due_labs` +
/// `run_execution_scheduler_clock_once`'s wake step.
pub async fn run_scheduler_tick(
    store: &PgCoreControlStore,
    runtime_state: &RuntimePlaneState,
    config: ExecutionSchedulerConfig,
) -> Result<usize, StoreError> {
    if let Err(error) = crate::session_image_tools::reconcile_stale_image_builds(
        store.pool(),
        image_build_recovery_cutoff(config.image_build_recovery_after),
    )
    .await
    {
        warn!(error = %error, "image-build recovery sweep failed");
    }
    let now = chrono::Utc::now();
    let mut progressed = 0;
    let lab_ids = store
        .list_labs_due_for_attempt_reconciliation(now, config.startup_grace_seconds)
        .await?;
    for lab_id in lab_ids {
        let request_id = format!("scheduler:sweep:{lab_id}:{}", now.timestamp_millis());
        let outcome = store
            .sweep_attempt_deadlines(&request_id, lab_id, now, config.startup_grace_seconds)
            .await?;
        crate::run_notifications::publish_run_notifications(
            runtime_state,
            outcome.notifications.iter(),
        );
        if outcome.progress_count > 0 {
            progressed += 1;
            crate::run_engine::wake_scheduler(runtime_state);
        }
    }
    Ok(progressed)
}
