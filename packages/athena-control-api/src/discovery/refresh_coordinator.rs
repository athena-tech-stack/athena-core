//! Server-owned initialization of the durable discovery projection.

use crate::live_fanout::LiveNotification;
use athena_core_control_service::store::discovery_projection::{
    load_live_discovery_projection, persist_claimed_projection, release_refresh_claim,
    renew_refresh_claim, resolve_refresh_target, try_claim_refresh, DiscoveryProjectionObservation,
    DiscoveryRefreshClaim, DiscoveryRefreshTarget, DISCOVERY_REFRESH_CLAIM_TTL_SECONDS,
};
use athena_proto::notification::v1 as notification_pb;
use athena_proto::runtime::endpoint::v1::MaterializationFence;
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use std::time::Duration;
use uuid::Uuid;

const REFRESH_ADMISSION_WINDOW: Duration = Duration::from_secs(75);
const REFRESH_CLAIM_HEARTBEAT_INTERVAL: Duration =
    Duration::from_secs((DISCOVERY_REFRESH_CLAIM_TTL_SECONDS / 3) as u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProjectionRefreshOutcome {
    Persisted,
    Retry,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ProjectionRefreshError {
    Retryable(String),
    Terminal(String),
}

impl ProjectionRefreshError {
    fn from_store(error: athena_core_control_service::store::StoreError) -> Self {
        if athena_core_control_service::store::is_transient_infrastructure_error(&error) {
            Self::Retryable(error.to_string())
        } else {
            Self::Terminal(error.to_string())
        }
    }

    fn from_discovery(error: super::DiscoveryRefreshFailure) -> Self {
        if error.failure.retryable {
            Self::Retryable(error.failure.message)
        } else {
            Self::Terminal(error.failure.message)
        }
    }

    fn detail(self) -> String {
        match self {
            Self::Retryable(detail) | Self::Terminal(detail) => detail,
        }
    }
}

#[derive(Clone)]
pub(crate) struct DiscoveryRefreshState {
    pub(crate) store: athena_core_control_service::store::PgCoreControlStore,
    pub(crate) runtime: athena_runtime_plane_service::state::RuntimePlaneState,
    pub(crate) waiters: crate::endpoint_transport::EndpointResponseWaiters,
}

pub(crate) fn schedule_discovery_refresh(
    state: DiscoveryRefreshState,
    authoring_context_id: Uuid,
    compute_endpoint_id: Uuid,
) {
    state.runtime.clone().spawn_owned(async move {
        if let Err(error) =
            refresh_discovery_if_needed(&state, authoring_context_id, compute_endpoint_id).await
        {
            tracing::debug!(
                %error,
                %authoring_context_id,
                %compute_endpoint_id,
                "background discovery refresh did not complete"
            );
        }
    });
}

async fn release_discovery_refresh_claim(
    state: &DiscoveryRefreshState,
    claim: &DiscoveryRefreshClaim,
) {
    if let Err(error) = release_refresh_claim(state.store.pool(), claim).await {
        tracing::warn!(
            %error,
            claim_token = %claim.claim_token,
            materialization_binding_id = %claim.target.materialization_binding_id,
            "failed to release discovery refresh claim"
        );
    }
}

pub(crate) async fn refresh_discovery_if_needed(
    state: &DiscoveryRefreshState,
    authoring_context_id: Uuid,
    compute_endpoint_id: Uuid,
) -> Result<(), String> {
    refresh_discovery_once(
        state,
        authoring_context_id,
        compute_endpoint_id,
        tokio::time::Instant::now() + REFRESH_ADMISSION_WINDOW,
    )
    .await
    .map_err(ProjectionRefreshError::detail)
    .map(|_| ())
}

async fn refresh_discovery_once(
    state: &DiscoveryRefreshState,
    authoring_context_id: Uuid,
    compute_endpoint_id: Uuid,
    attempt_deadline: tokio::time::Instant,
) -> Result<Option<ProjectionRefreshOutcome>, ProjectionRefreshError> {
    if state.runtime.shutdown.is_cancelled() {
        return Err(ProjectionRefreshError::Terminal(
            "process is shutting down".to_owned(),
        ));
    }
    let Some(target) = resolve_refresh_target(
        state.store.pool(),
        authoring_context_id,
        compute_endpoint_id,
    )
    .await
    .map_err(ProjectionRefreshError::from_store)?
    else {
        return Ok(None);
    };
    let current =
        load_live_discovery_projection(state.store.pool(), target.materialization_binding_id)
            .await
            .map_err(ProjectionRefreshError::from_store)?;
    if !refresh_required(current.map(|projection| projection.refresh_due)) {
        return Ok(None);
    }
    refresh_projection(state, target, attempt_deadline)
        .await
        .map(Some)
}

fn refresh_required(current_refresh_due: Option<bool>) -> bool {
    current_refresh_due.unwrap_or(true)
}

async fn refresh_projection(
    state: &DiscoveryRefreshState,
    target: DiscoveryRefreshTarget,
    attempt_deadline: tokio::time::Instant,
) -> Result<ProjectionRefreshOutcome, ProjectionRefreshError> {
    let Some(claim) = try_claim_refresh(state.store.pool(), target)
        .await
        .map_err(ProjectionRefreshError::from_store)?
    else {
        return Ok(ProjectionRefreshOutcome::Retry);
    };
    let remaining = attempt_deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        release_discovery_refresh_claim(state, &claim).await;
        return Err(ProjectionRefreshError::Retryable(
            "authoring-context discovery refresh admission timed out".to_owned(),
        ));
    }
    let observation = match pull_projection_with_lease(state, &claim).await {
        Ok(Some(observation)) => observation,
        Ok(None) => {
            release_discovery_refresh_claim(state, &claim).await;
            return Ok(ProjectionRefreshOutcome::Retry);
        }
        Err(error) => {
            release_discovery_refresh_claim(state, &claim).await;
            return Err(error);
        }
    };
    match renew_refresh_claim(state.store.pool(), &claim).await {
        Ok(true) => {}
        Ok(false) => {
            release_discovery_refresh_claim(state, &claim).await;
            return Ok(ProjectionRefreshOutcome::Retry);
        }
        Err(error) => {
            release_discovery_refresh_claim(state, &claim).await;
            return Err(ProjectionRefreshError::from_store(error));
        }
    }
    match persist_claimed_projection(state.store.pool(), &claim, &observation).await {
        Ok(true) => {
            publish_refresh_target_updated(state, &claim.target).await;
            Ok(ProjectionRefreshOutcome::Persisted)
        }
        Ok(false) => {
            release_discovery_refresh_claim(state, &claim).await;
            Ok(ProjectionRefreshOutcome::Retry)
        }
        Err(error) => {
            release_discovery_refresh_claim(state, &claim).await;
            Err(ProjectionRefreshError::from_store(error))
        }
    }
}

async fn publish_refresh_target_updated(
    state: &DiscoveryRefreshState,
    target: &DiscoveryRefreshTarget,
) {
    publish_authoring_context_projection_updated(
        &state.store,
        &state.runtime,
        target.lab_id,
        target.authoring_context_id,
    )
    .await;
}

fn connection_generation(
    claim: &DiscoveryRefreshClaim,
) -> Result<ComputeEndpointConnectionGeneration, ProjectionRefreshError> {
    u64::try_from(claim.target.connection_generation)
        .map_err(|_| {
            ProjectionRefreshError::Terminal(
                "discovery refresh connection generation is out of range".to_string(),
            )
        })
        .and_then(|generation| {
            ComputeEndpointConnectionGeneration::new(generation)
                .map_err(|error| ProjectionRefreshError::Terminal(error.to_string()))
        })
}

async fn pull_projection_with_lease(
    state: &DiscoveryRefreshState,
    claim: &DiscoveryRefreshClaim,
) -> Result<Option<DiscoveryProjectionObservation>, ProjectionRefreshError> {
    let cancellation = state.runtime.shutdown.child_token();
    let pull = pull_projection(state, claim, &cancellation);
    tokio::pin!(pull);
    let mut heartbeat = tokio::time::interval(REFRESH_CLAIM_HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.tick().await;
    loop {
        tokio::select! {
            result = &mut pull => {
                return result.map(Some);
            }
            _ = heartbeat.tick() => {
                match renew_refresh_claim(state.store.pool(), claim).await {
                    Ok(true) => {}
                    Ok(false) => {
                        cancellation.cancel();
                        let _ = pull.await;
                        return Ok(None);
                    }
                    Err(error) => {
                        cancellation.cancel();
                        let _ = pull.await;
                        return Err(ProjectionRefreshError::from_store(error));
                    }
                }
            }
        }
    }
}

async fn pull_projection(
    state: &DiscoveryRefreshState,
    claim: &DiscoveryRefreshClaim,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<DiscoveryProjectionObservation, ProjectionRefreshError> {
    let generation = connection_generation(claim)?;
    let target = super::ExactDiscoveryTarget {
        materialization: MaterializationFence {
            workspace_id: claim.target.workspace_id.to_string(),
            authoring_context_id: claim.target.authoring_context_id.to_string(),
            context_materialization_binding_id: claim.target.materialization_binding_id.to_string(),
            branch_name: claim.target.branch_name.clone(),
        },
        target_kind: claim.target.binding_kind.clone(),
        materialized_path: claim.target.materialized_path.clone(),
    };
    let command_scope = format!(
        "discovery-projection-refresh:{}:{}",
        claim.target.materialization_binding_id, claim.claim_token
    );
    let response = super::discover_exact_materialization(
        &state.runtime,
        &state.waiters,
        claim.target.compute_endpoint_id,
        generation,
        target,
        &command_scope,
        cancellation,
    )
    .await
    .map_err(ProjectionRefreshError::from_discovery)?;
    discovery_observation_from_response(claim, response)
}

fn discovery_observation_from_response(
    claim: &DiscoveryRefreshClaim,
    response: super::ExactDiscoveryObservation,
) -> Result<DiscoveryProjectionObservation, ProjectionRefreshError> {
    if response.target_kind != claim.target.binding_kind
        || response.authoring_context_id != claim.target.authoring_context_id
        || response.branch_name != claim.target.branch_name
        || response.worktree_path != claim.target.materialized_path
        || response.discovery.validate().is_err()
    {
        return Err(ProjectionRefreshError::Terminal(
            "attachment host returned discovery for a different or invalid surface".to_string(),
        ));
    }
    Ok(DiscoveryProjectionObservation {
        branch_name: response.branch_name,
        head_sha: response.head_sha,
        is_dirty: response.is_dirty,
        snapshot: response.discovery,
    })
}

pub(crate) async fn publish_authoring_context_projection_updated(
    store: &athena_core_control_service::store::PgCoreControlStore,
    runtime: &athena_runtime_plane_service::state::RuntimePlaneState,
    lab_id: Uuid,
    authoring_context_id: Uuid,
) {
    let recipients = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid),
        r#"
        SELECT attachment.user_id, attachment.id
        FROM athena_sessions session
        JOIN session_attachments attachment
          ON attachment.session_id = session.id
        JOIN effective_lab_members member
          ON member.lab_id = session.lab_id
         AND member.user_id = attachment.user_id
        WHERE session.lab_id = $1
          AND session.archived_at IS NULL
          AND session.archive_operation_id IS NULL
          AND attachment.selected_authoring_context_id = $2
        ORDER BY attachment.user_id, attachment.position, attachment.id
        "#,
        lab_id,
        authoring_context_id
    )
    .fetch_all(store.pool())
    .await;
    let recipients = match recipients {
        Ok(recipients) => recipients,
        Err(error) => {
            tracing::warn!(
                %error,
                %lab_id,
                %authoring_context_id,
                "failed to load attachment discovery notification recipients"
            );
            return;
        }
    };
    for (user_id, attachment_id) in recipients {
        crate::live_fanout::publish_user_notification(
            runtime,
            user_id,
            LiveNotification::DiscoveryProjectionUpdated(
                notification_pb::DiscoveryProjectionUpdated {
                    lab_id: lab_id.to_string(),
                    source_id: format!("attachment:{attachment_id}"),
                },
            ),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scheduled_refreshes_are_owned_and_refused_after_shutdown() {
        let state = DiscoveryRefreshState {
            store: athena_core_control_service::store::PgCoreControlStore::new(
                sqlx::postgres::PgPoolOptions::new()
                    .connect_lazy("postgresql://localhost/unused")
                    .unwrap(),
            ),
            runtime: Default::default(),
            waiters: Default::default(),
        };
        schedule_discovery_refresh(state.clone(), Uuid::new_v4(), Uuid::new_v4());
        // Cancel before either job's first poll: neither may enter the database.
        assert_eq!(
            state
                .runtime
                .drain_owned_tasks(Duration::from_secs(1))
                .await,
            1
        );
        schedule_discovery_refresh(state.clone(), Uuid::new_v4(), Uuid::new_v4());
        assert_eq!(state.runtime.drain_owned_tasks(Duration::ZERO).await, 0);
        state.store.pool().close().await;
    }

    fn claim(binding_kind: &str) -> DiscoveryRefreshClaim {
        DiscoveryRefreshClaim {
            claim_token: Uuid::from_u128(1),
            target: DiscoveryRefreshTarget {
                materialization_binding_id: Uuid::from_u128(2),
                authoring_context_id: Uuid::from_u128(3),
                lab_id: Uuid::from_u128(4),
                workspace_id: Uuid::from_u128(5),
                binding_kind: binding_kind.to_string(),
                compute_endpoint_id: Uuid::from_u128(6),
                connection_generation: 7,
                branch_name: "feature/a".to_string(),
                head_sha: Some("abc123".to_string()),
                is_dirty: false,
                materialized_path: "/tmp/repo".to_string(),
            },
        }
    }

    fn response(claim: &DiscoveryRefreshClaim) -> super::super::ExactDiscoveryObservation {
        let registry = athena_core_control::discovery_model::BlockRegistry::try_new(
            athena_core_control::discovery_model::REGISTRY_REVISION_V2,
            Vec::new(),
            Vec::new(),
        )
        .expect("empty registry");
        super::super::ExactDiscoveryObservation {
            target_kind: claim.target.binding_kind.clone(),
            authoring_context_id: claim.target.authoring_context_id,
            branch_name: claim.target.branch_name.clone(),
            head_sha: Some("abc123".to_owned()),
            is_dirty: true,
            worktree_path: claim.target.materialized_path.clone(),
            discovery: athena_core_control::discovery_model::NativeDiscoverySnapshot::try_new(
                registry,
                Vec::new(),
                Vec::new(),
                Vec::new(),
                std::collections::BTreeMap::new(),
            )
            .expect("empty discovery snapshot"),
        }
    }

    #[test]
    fn repository_root_refresh_uses_the_exact_materialization_identity() {
        let claim = claim("repository_root");
        let observed = discovery_observation_from_response(&claim, response(&claim))
            .expect("canonical repository-root discovery");

        assert_eq!(observed.branch_name, "feature/a");
        assert_eq!(observed.head_sha.as_deref(), Some("abc123"));
        assert!(observed.is_dirty);
        assert!(observed.snapshot.registry.blocks.is_empty());
        assert!(observed.snapshot.registry.workflows.is_empty());
    }

    #[test]
    fn refresh_rejects_a_different_materialization_path() {
        let claim = claim("managed_worktree");
        let mut response = response(&claim);
        response.worktree_path = "/tmp/other".to_owned();

        assert!(discovery_observation_from_response(&claim, response).is_err());
    }

    #[test]
    fn ordinary_refresh_skips_a_current_clean_projection() {
        assert!(!refresh_required(Some(false)));
        assert!(refresh_required(Some(true)));
        assert!(refresh_required(None));
    }

    #[test]
    fn discovery_refresh_preserves_endpoint_retryability() {
        for code in [
            "discovery_candidates_failed",
            "scanner_failed",
            "scanner_timeout",
        ] {
            for retryable in [true, false] {
                let failure = athena_core_control::Failure::known(
                    athena_core_control::FailureKind::Unavailable,
                    code,
                    "scan failed",
                )
                .retryable(retryable);
                let error = super::super::command_failure(
                    crate::application_error::encode_protocol_failure(failure),
                );
                assert_eq!(
                    matches!(
                        ProjectionRefreshError::from_discovery(error),
                        ProjectionRefreshError::Retryable(_)
                    ),
                    retryable,
                );
            }
        }
    }

    #[test]
    fn discovery_refresh_retries_only_explicitly_transient_discovery_failures() {
        assert!(matches!(
            ProjectionRefreshError::from_discovery(
                super::super::DiscoveryRefreshFailure::materialization_changed()
            ),
            ProjectionRefreshError::Retryable(_)
        ));
        assert!(matches!(
            ProjectionRefreshError::from_discovery(
                super::super::DiscoveryRefreshFailure::invalid_response("invalid config")
            ),
            ProjectionRefreshError::Terminal(_)
        ));
    }
}
