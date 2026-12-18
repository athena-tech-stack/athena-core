use crate::ApplicationError;

use super::*;

pub(super) const RUN_PREPARATION_LEASE_SECONDS: i64 = 30;
const RUN_PREPARATION_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

pub(super) enum RunPreparationRole {
    Owner {
        claim: RunPreparationClaim,
        phase: RunPreparationPhase,
        commit_sha: Option<String>,
        preparation_snapshot: Value,
    },
    Terminal,
}

pub(super) async fn wait_for_run_preparation_role(
    state: &RunLaunchServices,
    identity: &RunPreparationIdentity,
    cancellation: &CancellationToken,
) -> Result<RunPreparationRole, ApplicationError> {
    loop {
        match state
            .store
            .claim_run_preparation(identity.clone(), RUN_PREPARATION_LEASE_SECONDS)
            .await
            .map_err(unresolved_launch_store_error)?
        {
            RunPreparationClaimOutcome::Owned {
                claim,
                phase,
                commit_sha,
                preparation_snapshot,
            } => {
                return Ok(RunPreparationRole::Owner {
                    claim,
                    phase,
                    commit_sha,
                    preparation_snapshot,
                });
            }
            RunPreparationClaimOutcome::Busy { .. } => {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => {
                        return Err(crate::tool_application::interrupted_error());
                    }
                    _ = tokio::time::sleep(RUN_PREPARATION_POLL_INTERVAL) => {}
                }
            }
            RunPreparationClaimOutcome::Terminal { .. } => {
                return Ok(RunPreparationRole::Terminal);
            }
        }
    }
}

pub(super) struct RunPreparationHeartbeat {
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl RunPreparationHeartbeat {
    pub(super) fn start(store: PgCoreControlStore, claim: RunPreparationClaim) -> Self {
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(
                u64::try_from(RUN_PREPARATION_LEASE_SECONDS / 3).unwrap_or(1),
            ));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    _ = interval.tick() => {
                        match store
                            .renew_run_preparation(claim, RUN_PREPARATION_LEASE_SECONDS)
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) | Err(_) => break,
                        }
                    }
                }
            }
        });
        Self { stop, task }
    }

    pub(super) async fn stop(self) {
        let _ = self.stop.send(());
        let _ = self.task.await;
    }
}
