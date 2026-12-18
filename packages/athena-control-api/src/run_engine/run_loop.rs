//! A renewable owner drives bounded passes until the Run waits. Waiting work
//! returns to the durable due queue; no idle per-run polling task remains.

use athena_core_control_service::store::{
    PgCoreControlStore, RunSchedulerClaim, RunSchedulerStore, StoreConflictKind, StoreError,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, error, warn};

use super::tick::{tick_run, RunTickState, TickOutcome};
use super::RunEngineError;

struct ParkRun {
    observed_wake_generation: i64,
    retry_after: Option<std::time::Duration>,
    infrastructure_error: bool,
}

pub(super) async fn run_loop(
    data_plane: crate::data_plane::DataPlaneState,
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    limits: std::sync::Arc<dyn crate::edition::DeploymentLimitsProvider>,
    config: crate::config::RunEngineConfig,
    claim: RunSchedulerClaim,
) {
    let owned = store.for_run_scheduler(claim);
    // Drive and renew independently: a renewal can wait behind a domain
    // transaction, which must keep making progress while that wait is pending.
    // The drop guard prevents orphaned drivers if the coordinator is aborted.
    let mut driver = AbortOnDropHandle::new(tokio::spawn(drive(
        data_plane,
        owned,
        runtime.clone(),
        limits,
        config,
        claim,
    )));
    let renewal_period = (config.lease_ttl / 3).max(std::time::Duration::from_millis(1));
    let mut heartbeat = tokio::time::interval(renewal_period);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.tick().await;
    let outcome = loop {
        tokio::select! {
            result = &mut driver => break Some(result),
            _ = runtime.shutdown.cancelled() => break None,
            _ = heartbeat.tick() => {
                match tokio::time::timeout(
                    renewal_period, store.renew_run_schedule(claim, config.lease_ttl),
                ).await {
                    Ok(Ok(_)) => {},
                    result => {
                        debug!(run_id = %claim.run_id, ?result, "run scheduling ownership could not be renewed");
                        break None;
                    }
                }
            }
        }
    };
    let result = match outcome {
        Some(Ok(Ok(park))) if park.infrastructure_error => {
            store
                .defer_run_schedule(
                    claim,
                    park.observed_wake_generation,
                    config.poll_interval,
                    config.poll_interval.saturating_mul(32),
                )
                .await
        }
        Some(Ok(Ok(park))) => {
            store
                .finish_run_schedule(claim, park.observed_wake_generation, park.retry_after)
                .await
        }
        other => {
            if other.is_none() {
                driver.abort();
                let _ = driver.await;
            } else if let Some(Err(error)) = other {
                warn!(run_id = %claim.run_id, %error, "run driver panicked");
            } else if let Some(Ok(Err(error))) = other {
                if !matches!(
                    error,
                    RunEngineError::Store(StoreError::RunSchedulerLeaseLost)
                ) {
                    warn!(run_id = %claim.run_id, %error, "run driver stopped before acknowledgement");
                }
            }
            store.release_run_schedule(claim).await
        }
    };
    if let Err(error) = result {
        if !matches!(error, StoreError::RunSchedulerLeaseLost) {
            warn!(run_id = %claim.run_id, %error, "run claim release failed; expiry retains pending work");
        }
    }
}

async fn drive(
    data_plane: crate::data_plane::DataPlaneState,
    store: RunSchedulerStore,
    runtime: RuntimePlaneState,
    limits: std::sync::Arc<dyn crate::edition::DeploymentLimitsProvider>,
    config: crate::config::RunEngineConfig,
    claim: RunSchedulerClaim,
) -> Result<ParkRun, RunEngineError> {
    let mut tick_state = RunTickState::default();
    loop {
        let observed_wake_generation = store.renew_run_schedule(claim, config.lease_ttl).await?;
        let outcome = match tick_run(
            &data_plane,
            &store,
            &runtime,
            limits.as_ref(),
            config,
            claim.run_id,
            &mut tick_state,
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(RunEngineError::Store(StoreError::RunSchedulerLeaseLost)) => {
                return Err(StoreError::RunSchedulerLeaseLost.into());
            }
            Err(error) => {
                let retry_after = match classify_tick_error(&error) {
                    TickErrorDisposition::WaitForAdmission => config.idle_recheck,
                    TickErrorDisposition::RetryInfrastructure => {
                        warn!(run_id = %claim.run_id, %error, "run tick will retry through the durable queue");
                        config.poll_interval.saturating_mul(2)
                    }
                    TickErrorDisposition::FailClosed => {
                        error!(run_id = %claim.run_id, %error, "run tick failed closed");
                        let outcome = store
                            .fail_active_run(
                                &format!("run-engine-poison:{}", claim.run_id),
                                claim.run_id,
                                athena_core_control::Failure::known(
                                    athena_core_control::FailureKind::Internal,
                                    "run_failed",
                                    "Run orchestration failed",
                                ),
                            )
                            .await?;
                        crate::run_notifications::publish_run_notification(
                            &runtime,
                            outcome.notification.as_ref(),
                        );
                        continue;
                    }
                };
                return Ok(ParkRun {
                    observed_wake_generation,
                    retry_after: Some(retry_after),
                    infrastructure_error: classify_tick_error(&error)
                        == TickErrorDisposition::RetryInfrastructure,
                });
            }
        };
        let (lab_id, retry_after) = match outcome {
            TickOutcome::Progress => {
                tokio::task::yield_now().await;
                continue;
            }
            TickOutcome::Waiting { lab_id } => (Some(lab_id), Some(config.idle_recheck)),
            TickOutcome::Terminal { lab_id } => (Some(lab_id), None),
            TickOutcome::RunGone => (None, None),
        };
        debug!(run_id = %claim.run_id, ?lab_id, "run driver returning to durable scheduling");
        return Ok(ParkRun {
            observed_wake_generation,
            retry_after,
            infrastructure_error: false,
        });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TickErrorDisposition {
    WaitForAdmission,
    RetryInfrastructure,
    FailClosed,
}

fn classify_tick_error(error: &RunEngineError) -> TickErrorDisposition {
    match error {
        RunEngineError::Store(error)
            if matches!(
                error.conflict_kind(),
                Some(
                    StoreConflictKind::RunPolicyEvaluationPending
                        | StoreConflictKind::RunNotRunning
                )
            ) =>
        {
            TickErrorDisposition::WaitForAdmission
        }
        RunEngineError::Store(error)
            if athena_core_control_service::store::is_transient_infrastructure_error(error) =>
        {
            TickErrorDisposition::RetryInfrastructure
        }
        RunEngineError::TransientStorageOperation(_) => TickErrorDisposition::RetryInfrastructure,
        _ => TickErrorDisposition::FailClosed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Arc, time::Duration};

    struct RecoveringLimits(std::sync::atomic::AtomicBool);

    #[tonic::async_trait]
    impl crate::edition::DeploymentLimitsProvider for RecoveringLimits {
        async fn default_team_limits(
            &self,
            _pool: &sqlx::PgPool,
        ) -> Result<crate::edition::ResolvedTeamLimits, StoreError> {
            if self.0.swap(false, std::sync::atomic::Ordering::SeqCst) {
                Err(StoreError::Database(sqlx::Error::PoolTimedOut))
            } else {
                Ok(crate::edition::ResolvedTeamLimits::core_defaults())
            }
        }
    }

    fn config() -> crate::config::RunEngineConfig {
        crate::config::RunEngineConfig {
            max_concurrent_ticks: 1,
            poll_interval: Duration::from_millis(20),
            lease_ttl: Duration::from_secs(3),
            idle_recheck: Duration::from_millis(50),
            expansion_safety: Default::default(),
        }
    }

    async fn claim(fixture: &super::super::test_support::Fixture) -> RunSchedulerClaim {
        let _ = fixture.scheduler_store().await;
        sqlx::query_as!(
            RunSchedulerClaim,
            r#"SELECT run_id, owner_process_id AS "owner_process_id!", generation
               FROM run_schedules WHERE run_id = $1"#,
            fixture.run_id,
        )
        .fetch_one(fixture.store.pool())
        .await
        .unwrap()
    }

    async fn assert_released(fixture: &super::super::test_support::Fixture) {
        let row = sqlx::query!(
            "SELECT owner_process_id, next_tick_at FROM run_schedules WHERE run_id = $1",
            fixture.run_id
        )
        .fetch_one(fixture.store.pool())
        .await
        .unwrap();
        assert!(
            row.owner_process_id.is_none(),
            "waiting work releases ownership"
        );
        assert!(
            row.next_tick_at.is_some(),
            "infrastructure failure remains durably due"
        );
        assert_eq!(
            fixture.store.get_run_status(fixture.run_id).await.unwrap(),
            athena_core_control::RunStatus::Running
        );
    }

    #[tokio::test]
    async fn transient_limit_read_releases_ownership_and_remains_retryable() {
        let Some(fixture) = super::super::test_support::fixture(true).await else {
            return;
        };
        let limits = Arc::new(RecoveringLimits(std::sync::atomic::AtomicBool::new(true)));
        let runtime = RuntimePlaneState::default();
        run_loop(
            crate::data_plane::DataPlaneState::default(),
            fixture.store.clone(),
            runtime.clone(),
            limits.clone(),
            config(),
            claim(&fixture).await,
        )
        .await;
        assert_released(&fixture).await;
        run_loop(
            crate::data_plane::DataPlaneState::default(),
            fixture.store.clone(),
            runtime,
            limits,
            config(),
            claim(&fixture).await,
        )
        .await;
        assert_eq!(
            fixture.attempt("producer").await.status,
            athena_core_control::AttemptStatus::PendingPlacement
        );
    }

    #[tokio::test]
    async fn managed_read_timeout_releases_ownership_and_preserves_durable_work() {
        use crate::managed_blob_read::tests::storage;
        use athena_core_control::AttemptStatus;
        let Some(fixture) = super::super::test_support::fixture(true).await else {
            return;
        };
        let unrelated = fixture.sibling().await;
        let output_id = fixture.complete_producer(None).await;
        let producer_before = fixture.attempt("producer").await;
        let server = storage(vec![
            (
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nt\r\n",
                true,
            ),
            ("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntrue", false),
            ("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntrue", false),
        ])
        .await;
        let runtime = RuntimePlaneState::default();
        let task = tokio::spawn(run_loop(
            server.state.clone(),
            fixture.store.clone(),
            runtime.clone(),
            crate::edition::core_edition().limits,
            config(),
            claim(&fixture).await,
        ));
        tokio::time::timeout(Duration::from_secs(10), server.received.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        // Another run can advance while this owner waits on external storage.
        run_loop(
            server.state.clone(),
            unrelated.store.clone(),
            runtime.clone(),
            crate::edition::core_edition().limits,
            config(),
            claim(&unrelated).await,
        )
        .await;
        assert_eq!(
            unrelated.attempt("producer").await.status,
            AttemptStatus::PendingPlacement
        );
        tokio::time::timeout(Duration::from_secs(35), task)
            .await
            .unwrap()
            .unwrap();
        assert_released(&fixture).await;
        assert_eq!(
            fixture.attempt("branch").await.status,
            AttemptStatus::Pending
        );
        // The stalled read must reach its typed timeout and durable retry;
        // simply aborting this driver on lease loss would not prove recovery.
        assert_eq!(
            sqlx::query_scalar!(
                "SELECT consecutive_errors FROM run_schedules WHERE run_id = $1",
                fixture.run_id,
            )
            .fetch_one(fixture.store.pool())
            .await
            .unwrap(),
            1
        );
        run_loop(
            server.state.clone(),
            fixture.store.clone(),
            runtime,
            crate::edition::core_edition().limits,
            config(),
            claim(&fixture).await,
        )
        .await;
        assert_eq!(
            fixture.attempt("branch").await.status,
            AttemptStatus::Succeeded
        );
        assert_eq!(fixture.attempt("producer").await, producer_before);
        assert_eq!(
            fixture
                .store
                .list_execution_outputs(fixture.run_id, Some("producer"), false)
                .await
                .unwrap()[0]
                .execution_output_id,
            output_id
        );
        assert_eq!(fixture.attempt("branch").await.system_retry_count, Some(0));
    }

    #[test]
    fn execution_admission_is_a_normal_coordination_wait() {
        for kind in [
            StoreConflictKind::RunPolicyEvaluationPending,
            StoreConflictKind::RunNotRunning,
        ] {
            assert_eq!(
                classify_tick_error(&StoreError::coded_conflict(kind).into()),
                TickErrorDisposition::WaitForAdmission,
            );
        }
        assert_eq!(
            classify_tick_error(&StoreError::Conflict("waiting for policy".into()).into()),
            TickErrorDisposition::FailClosed
        );
    }

    #[test]
    fn only_infrastructure_errors_retry() {
        assert_eq!(
            classify_tick_error(&StoreError::Database(sqlx::Error::PoolTimedOut).into()),
            TickErrorDisposition::RetryInfrastructure
        );
        assert_eq!(
            classify_tick_error(&StoreError::Conflict("invalid durable state".into()).into()),
            TickErrorDisposition::FailClosed
        );
    }
}
