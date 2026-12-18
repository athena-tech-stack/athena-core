//! Native run scheduling through the durable PostgreSQL due-work queue.
//! The store owns claims, mutation fencing and transactional wakeups. This
//! module owns a bounded set of local drivers for successfully claimed Runs.

use athena_core_control::workflow_model::executable::{ExecutableNode, ExecutableWorkflow};

use athena_core_control_service::store::{AttemptProjectionRow, PgCoreControlStore};
use athena_runtime_plane_service::state::RuntimePlaneState;
use sha2::{Digest, Sha256};
use tokio::task::JoinSet;
use tracing::warn;
use uuid::Uuid;

/// Validation belongs to the current attempt; infrastructure failures leave
/// durable work available for the next scheduling pass. Storage reads retain
/// their own failure meaning rather than masquerading as database errors.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RunEngineError {
    #[error("{0}")]
    Validation(String),
    #[error(transparent)]
    Store(#[from] athena_core_control_service::store::StoreError),
    #[error("{0}")]
    TransientStorageOperation(String),
}

impl From<sqlx::Error> for RunEngineError {
    fn from(error: sqlx::Error) -> Self {
        Self::Store(error.into())
    }
}

mod completion;
mod dispatch;
mod expander;
mod leaf;
mod placement;
mod publication;
mod runtime_calls;
mod seeds;
mod specs;
mod tick;
mod values;

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod volume_tests;

mod run_loop;

pub use specs::initial_attempt_specs_from_payload;

pub(crate) async fn preview_resolution_inputs(
    store: &PgCoreControlStore,
    compiled_plan: &ExecutableWorkflow,
    materialized_node: &ExecutableNode,
) -> Result<Result<Option<serde_json::Map<String, serde_json::Value>>, String>, RunEngineError> {
    match values::evaluate_preview_resolution_inputs(store, compiled_plan, materialized_node).await
    {
        Ok(inputs) => Ok(Ok(inputs)),
        Err(RunEngineError::Validation(message)) => Ok(Err(message)),
        Err(error) => Err(error),
    }
}

pub(crate) async fn preview_seed_effective_cache_key(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    node_id: &str,
    code_ref: &athena_core_control::cross_repo::CodeRef,
    resolution: &athena_core_control::launch_policy::RunResolutionPolicy,
    required_output_names: &[String],
) -> Result<Result<String, String>, athena_core_control_service::store::StoreError> {
    match seeds::resolve_seed_source(
        store,
        lab_id,
        node_id,
        code_ref,
        resolution,
        required_output_names,
    )
    .await?
    {
        seeds::SeedResolution::Resolved(source) => Ok(Ok(source.effective_cache_key)),
        seeds::SeedResolution::Invalid(message) => Ok(Err(message)),
    }
}

/// Stable identity for one logical engine phase. Concurrent replicas derive
/// the same key from the durable precondition and semantic inputs; a later
/// status/dependency phase derives a different key. This lets the command
/// ledger replay an ambiguous commit without pinning an evolving attempt to
/// one permanent result.
pub(crate) fn engine_request_id(
    op: &str,
    scope: impl std::fmt::Display,
    phase: impl AsRef<[u8]>,
) -> String {
    let digest = Sha256::digest(phase.as_ref());
    format!("run-engine:{op}:{scope}:{digest:x}")
}

pub(crate) fn attempt_phase(attempt: &AttemptProjectionRow) -> String {
    format!(
        "v2:{}:{:?}:{}:{}:{}:{}:{:?}:{:?}",
        attempt.attempt_number,
        attempt.status,
        attempt.resolution.as_deref().unwrap_or_default(),
        attempt.effective_cache_key.as_deref().unwrap_or_default(),
        attempt.system_retry_count.unwrap_or_default(),
        attempt
            .node_config
            .as_ref()
            .map(serde_json::Value::to_string)
            .unwrap_or_default(),
        attempt.pending_expansion,
        attempt.expansion_state,
    )
}

/// A coalesced latency hint after a domain transaction commits. Durable
/// triggers already made the affected Run due; the claim query is sufficient
/// if this hint is lost or the mutation landed on a different replica.
pub fn wake_scheduler(runtime: &RuntimePlaneState) {
    runtime.run_coordinator_wake.notify_one();
}

pub fn spawn_run_coordinator(
    data_plane: crate::data_plane::DataPlaneState,
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    limits: std::sync::Arc<dyn crate::edition::DeploymentLimitsProvider>,
    config: crate::config::RunEngineConfig,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        let mut ticker = tokio::time::interval(config.poll_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if runtime.shutdown.is_cancelled() {
                break;
            }
            let available = config.max_concurrent_ticks.saturating_sub(tasks.len());
            if available > 0 {
                match store
                    .claim_due_runs(
                        runtime.process_id,
                        available.min(256) as i64,
                        config.lease_ttl,
                    )
                    .await
                {
                    Ok(claims) => {
                        for claim in claims {
                            tasks.spawn(run_loop::run_loop(
                                data_plane.clone(),
                                store.clone(),
                                runtime.clone(),
                                limits.clone(),
                                config,
                                claim,
                            ));
                        }
                    }
                    Err(error) => warn!(%error, "run scheduler could not claim due work"),
                }
            }
            tokio::select! {
                _ = runtime.shutdown.cancelled() => break,
                _ = ticker.tick() => {},
                _ = runtime.run_coordinator_wake.notified() => {},
                result = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(Err(error)) = result {
                        warn!(%error, "run scheduler task panicked; lease expiry will recover its work");
                    }
                }
            }
        }
        // Every driver observes the same shutdown token, cancels its in-flight
        // work and releases its own claim. Aborting this JoinSet also aborts
        // each driver's child through its drop guard.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(25);
        while !tasks.is_empty() {
            if tokio::time::timeout_at(deadline, tasks.join_next())
                .await
                .is_err()
            {
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                break;
            }
        }
    })
}

#[cfg(test)]
mod request_identity_tests {
    use super::engine_request_id;

    #[test]
    fn logical_phase_identity_converges_and_advances_with_the_phase() {
        let first = engine_request_id("queue", "attempt-1", "pending:cache-a");
        let replica = engine_request_id("queue", "attempt-1", "pending:cache-a");
        let next_phase = engine_request_id("queue", "attempt-1", "pending:cache-b");

        assert_eq!(first, replica);
        assert_ne!(first, next_phase);
    }
}
