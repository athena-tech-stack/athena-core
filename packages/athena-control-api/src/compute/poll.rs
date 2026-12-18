//! Canonical compute-endpoint work admission.
//!
//! The typed endpoint gRPC stream is the only work-ingress transport. A
//! durable endpoint/backend/generation tuple is the execution identity.

use athena_core_control::cross_repo::CodeRef;
use athena_core_control::discovery_model::ExecutionBackend;
use athena_core_control::image_specs::{
    direct_environment_image, image_spec_fingerprint, image_spec_hash, image_version_ref,
    node_image_spec,
};
use athena_core_control::workflow_model::executable::ExecutableNode;
use athena_core_control::{MaterializedExecutableSpec, ResourceAllocation};
use athena_core_control_service::store::compute_endpoints::{
    ComputeEndpointBackendRow, ComputeEndpointRow,
};
use athena_core_control_service::store::compute_identities::get_code_bundle_by_repo_commit;
use athena_core_control_service::store::image_builds::find_image_version;
use athena_core_control_service::store::{
    ActiveAttemptCountFilter, AttemptDispatchClaim, AttemptDispatchDeferral,
    AttemptDispatchOutcome, AttemptLeaseRenewal, AttemptProjectionRow,
    KillingAttemptDispatchFilter, PgCoreControlStore, StoreError,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use chrono::{Duration, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::data_plane::{
    artifact_download_url_expires_seconds, presigned_role_get_url, DataPlaneState,
};

const PLACEMENT_SCAN_PAGE_SIZE: usize = 32;
const PLACEMENT_SCAN_CANDIDATE_LIMIT: usize = 256;

#[derive(Debug)]
pub(crate) struct ClaimedComputeWork {
    pub(crate) actions: Vec<ClaimedAttemptAction>,
    pub(crate) cancel: Vec<String>,
    pub(crate) lease_ttl_seconds: u32,
}

#[derive(Clone, Debug)]
pub(crate) struct ClaimedAttemptAction {
    pub(crate) run_id: Uuid,
    pub(crate) node_id: String,
    pub(crate) dispatch_id: String,
    pub(crate) dispatch_token: String,
    pub(crate) execution_attempt_id: Uuid,
    pub(crate) compute_endpoint_id: Uuid,
    pub(crate) compute_endpoint_backend_id: Uuid,
    pub(crate) connection_generation: u64,
    pub(crate) workspace_id: Option<Uuid>,
    pub(crate) compute_pool_name: Option<String>,
    pub(crate) compute_pool_id: Uuid,
    pub(crate) code_ref: CodeRef,
    pub(crate) execution_backend: ExecutionBackend,
    pub(crate) environment: Value,
    pub(crate) code_bundle: Option<Value>,
    pub(crate) resource_allocation: Option<ResourceAllocation>,
    pub(crate) executable: MaterializedExecutableSpec,
    pub(crate) input_artifact_ids: Vec<String>,
    pub(crate) secret_names: Vec<String>,
    pub(crate) effective_cache_key: Option<String>,
    pub(crate) runner_reconnect_grace_seconds: u32,
    pub(crate) max_execution_s: Option<u64>,
    pub(crate) unschedulable_timeout_s: Option<u64>,
}

fn error(status: StatusCode, detail: impl Into<String>) -> crate::ApplicationError {
    crate::ApplicationError::known_from_status(status, detail)
}

fn store_error(error: StoreError) -> crate::ApplicationError {
    crate::ApplicationError::known_from_store_error(error)
}

fn dispatched_store_error(error: StoreError) -> crate::ApplicationError {
    crate::ApplicationError::from_dispatched_store_mutation(error)
}

fn after_effect(error: crate::ApplicationError, effect_committed: bool) -> crate::ApplicationError {
    if effect_committed {
        error.with_certainty(athena_core_control::FailureCertainty::Unknown)
    } else {
        error
    }
}

fn available_capacity(limit: Option<i32>, active: i64) -> Option<u32> {
    limit.map(|limit| u32::try_from((i64::from(limit) - active).max(0)).unwrap_or_default())
}

fn bounded_capacity(worker: Option<u32>, lane: Option<u32>) -> Option<u32> {
    match (worker, lane) {
        (Some(worker), Some(lane)) => Some(worker.min(lane)),
        (Some(worker), None) => Some(worker),
        (None, Some(lane)) => Some(lane),
        (None, None) => None,
    }
}

fn placement_scan_page_limit(scanned_candidates: usize) -> Option<usize> {
    let remaining = PLACEMENT_SCAN_CANDIDATE_LIMIT.checked_sub(scanned_candidates)?;
    (remaining > 0).then_some(remaining.min(PLACEMENT_SCAN_PAGE_SIZE))
}

async fn placement_failure(
    store: &PgCoreControlStore,
    attempt_id: Uuid,
    backend: ExecutionBackend,
    reason: &str,
) {
    if let Err(error) = store
        .append_attempt_placement_failure(
            &format!("placement-failure:{attempt_id}:{reason}"),
            attempt_id,
            athena_core_control_service::store::AttemptPlacementFailureUpdate {
                reason: reason.to_owned(),
                at: Utc::now(),
                backend: Some(backend.as_str().to_owned()),
                details: None,
            },
        )
        .await
    {
        tracing::warn!(%attempt_id, %error, reason, "placement failure record failed");
    }
}

async fn defer_placement_candidates(
    store: &PgCoreControlStore,
    attempt_ids: &[Uuid],
    backend: ExecutionBackend,
) {
    if let Err(error) = store.defer_pending_placement_attempts(attempt_ids).await {
        tracing::warn!(
            %error,
            backend = backend.as_str(),
            deferred_attempt_count = attempt_ids.len(),
            "pending placement fairness update failed"
        );
    }
}

async fn container_environment(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    node: &ExecutableNode,
    environment: &Value,
) -> Result<Option<Value>, StoreError> {
    if let Some(resolved) = direct_environment_image(environment) {
        return Ok(Some(resolved));
    }
    let Some(spec) = node_image_spec(environment).map_err(StoreError::Validation)? else {
        return Ok(None);
    };
    let repo_url = &node.code_ref.repo_url;
    let commit_sha = &node.code_ref.commit_sha;
    let spec_value = Value::Object(spec.clone());
    let (mode, fingerprint) =
        image_spec_fingerprint(&spec_value, commit_sha).map_err(StoreError::Validation)?;
    let hash = image_spec_hash(&spec_value).map_err(StoreError::Validation)?;
    let platform = spec
        .get("platform")
        .and_then(Value::as_str)
        .expect("normalized image spec has a platform");
    let version = find_image_version(
        store.pool(),
        lab_id,
        repo_url,
        &hash,
        &mode,
        &fingerprint,
        platform,
    )
    .await?;
    let Some(version) = version else {
        return Ok(None);
    };
    let mut resolved = environment.clone();
    if let Some(object) = resolved.as_object_mut() {
        object.insert(
            "image".to_owned(),
            Value::String(image_version_ref(&version.image_uri, &version.image_digest)),
        );
        object.remove("image_spec");
    }
    Ok(Some(resolved))
}

async fn process_workspace_id(
    store: &PgCoreControlStore,
    endpoint: &ComputeEndpointRow,
    repo_url: &str,
) -> Result<Option<Uuid>, StoreError> {
    let repo_id = athena_core_control::normalize_repo_identity(repo_url);
    sqlx::query_scalar!(
        "SELECT workspace.id FROM compute_endpoint_repository_mounts mount \
         JOIN workspaces workspace ON workspace.id = mount.workspace_id \
         WHERE mount.compute_endpoint_id = $1 AND workspace.lab_id = $2 \
           AND workspace.repo_url = $3 ORDER BY workspace.id LIMIT 1",
        endpoint.id,
        endpoint.lab_id,
        repo_id
    )
    .fetch_optional(store.pool())
    .await
    .map_err(StoreError::from)
}

pub(crate) async fn attach_code_bundle_download_url(
    data_plane: &DataPlaneState,
    mut code_bundle_ref: Value,
) -> Result<Value, crate::ApplicationError> {
    let Some(bundle) = code_bundle_ref.as_object_mut() else {
        return Ok(code_bundle_ref);
    };
    if bundle
        .get("download_url")
        .and_then(Value::as_str)
        .is_some_and(|value| !value.trim().is_empty())
    {
        return Ok(code_bundle_ref);
    }
    let storage_key = bundle
        .get("storage_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| error(StatusCode::CONFLICT, "Code bundle is missing storage_key"))?
        .to_owned();
    let download_url = presigned_role_get_url(
        data_plane,
        athena_data_plane::StoreRole::CodeBundle,
        &storage_key,
        artifact_download_url_expires_seconds(data_plane),
    )
    .await
    .map_err(|response| {
        error(
            response.status(),
            format!(
                "Code bundle download URL signing failed with status {}",
                response.status()
            ),
        )
    })?;
    bundle.insert("download_url".to_owned(), Value::String(download_url));
    Ok(code_bundle_ref)
}

pub(crate) fn action_payload_for(
    attempt: &AttemptProjectionRow,
    claim: &AttemptDispatchClaim,
    code_bundle: Option<Value>,
) -> Option<ClaimedAttemptAction> {
    action_payload(
        attempt,
        ActionPlacement {
            dispatch_id: &claim.dispatch_id,
            dispatch_token: &claim.dispatch_token,
            compute_endpoint_id: claim.compute_endpoint_id?,
            backend_id: claim.compute_endpoint_backend_id,
            generation: claim.claimed_connection_generation,
            workspace_id: claim.workspace_id,
            pool_id: claim.compute_pool_id,
            environment: claim.node_environment.as_ref()?,
            backend: claim.execution_backend,
            cache_key: claim.effective_cache_key.as_ref(),
        },
        code_bundle,
    )
}

pub(crate) fn recovered_action_payload(
    attempt: &AttemptProjectionRow,
    dispatch_token: &str,
    code_bundle: Option<Value>,
) -> Option<ClaimedAttemptAction> {
    let mut action = action_payload(
        attempt,
        ActionPlacement {
            dispatch_id: attempt.dispatch_id.as_deref()?,
            dispatch_token,
            compute_endpoint_id: attempt.compute_endpoint_id?,
            backend_id: attempt.compute_endpoint_backend_id?,
            generation: attempt.claimed_connection_generation?,
            workspace_id: attempt.workspace_id,
            pool_id: attempt.compute_pool_id?,
            environment: attempt.node_environment.as_ref()?,
            backend: attempt.execution_backend?,
            cache_key: attempt.effective_cache_key.as_ref(),
        },
        code_bundle,
    )?;
    action.resource_allocation = attempt.resource_allocation.clone();
    Some(action)
}

struct ActionPlacement<'a> {
    dispatch_id: &'a str,
    dispatch_token: &'a str,
    compute_endpoint_id: Uuid,
    backend_id: Uuid,
    generation: i64,
    workspace_id: Option<Uuid>,
    pool_id: Uuid,
    environment: &'a Value,
    backend: ExecutionBackend,
    cache_key: Option<&'a String>,
}

fn action_payload(
    attempt: &AttemptProjectionRow,
    placement: ActionPlacement<'_>,
    code_bundle: Option<Value>,
) -> Option<ClaimedAttemptAction> {
    let connection_generation = u64::try_from(placement.generation).ok()?;
    if connection_generation == 0 {
        return None;
    }
    let materialized = attempt.materialized_node.as_ref()?;
    if !materialized_attempt_is_dispatchable(materialized) {
        return None;
    }
    let executable = athena_core_control::materialized_executable_spec(Some(materialized))?;
    let node = materialized;
    let leaf = node.leaf()?;
    Some(ClaimedAttemptAction {
        run_id: attempt.run_id,
        node_id: attempt.node_id.clone(),
        dispatch_id: placement.dispatch_id.to_owned(),
        dispatch_token: placement.dispatch_token.to_owned(),
        execution_attempt_id: attempt.execution_attempt_id,
        compute_endpoint_id: placement.compute_endpoint_id,
        compute_endpoint_backend_id: placement.backend_id,
        connection_generation,
        workspace_id: placement.workspace_id,
        compute_pool_name: Some(node.policy.pool_ref.name.clone()),
        compute_pool_id: placement.pool_id,
        code_ref: node.code_ref.clone(),
        execution_backend: placement.backend,
        environment: placement.environment.clone(),
        code_bundle,
        resource_allocation: None,
        executable,
        input_artifact_ids: attempt.input_artifact_ids.clone(),
        secret_names: leaf.secrets.clone(),
        effective_cache_key: placement.cache_key.cloned(),
        runner_reconnect_grace_seconds: u32::try_from(attempt.runner_reconnect_grace_seconds?)
            .ok()?,
        max_execution_s: attempt
            .max_execution_seconds
            .and_then(|value| u64::try_from(value).ok()),
        unschedulable_timeout_s: attempt
            .unschedulable_timeout_seconds
            .and_then(|value| u64::try_from(value).ok()),
    })
}

fn materialized_attempt_is_dispatchable(node: &ExecutableNode) -> bool {
    node.leaf().is_some()
}

fn candidate_is_renderable(attempt: &AttemptProjectionRow) -> bool {
    let Some(materialized) = attempt.materialized_node.as_ref() else {
        return false;
    };
    materialized_attempt_is_dispatchable(materialized)
        && athena_core_control::materialized_executable_spec(Some(materialized)).is_some()
        && attempt.node_config.is_some()
        && attempt.node_inputs.is_some()
        && attempt.node_environment.is_some()
}

pub(crate) async fn claim_compute_endpoint_work(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    data_plane: &DataPlaneState,
    endpoint: &ComputeEndpointRow,
    declarations: Vec<(
        ComputeEndpointBackendRow,
        athena_core_control::RunnerCapabilities,
    )>,
    lease_renewals: Vec<Uuid>,
    available_slots: Option<u32>,
    execution_claim_lease_ttl_seconds: i32,
    max_concurrent_attempts_per_run: i64,
) -> Result<ClaimedComputeWork, crate::ApplicationError> {
    athena_core_control_service::store::compute_endpoints::require_endpoint_use(
        store.pool(),
        store.authorization(),
        endpoint.id,
    )
    .await
    .map_err(store_error)?;
    let connection_generation = endpoint
        .connection_generation
        .filter(|generation| *generation > 0)
        .ok_or_else(|| {
            error(
                StatusCode::CONFLICT,
                "connected compute endpoint is missing its generation",
            )
        })?;
    let lease_ttl = execution_claim_lease_ttl_seconds.max(1);
    let mut effect_committed = false;
    if !lease_renewals.is_empty() {
        let renewal = store
            .renew_attempt_leases(
                &format!(
                    "renew:{}:{}:{}",
                    endpoint.id,
                    connection_generation,
                    Uuid::new_v4()
                ),
                AttemptLeaseRenewal {
                    execution_attempt_ids: lease_renewals,
                    compute_endpoint_id: Some(endpoint.id),
                    connection_generation,
                    connection_owner_id: Some(runtime.process_id),
                    accepted_statuses: athena_core_control::attempt_lease_renewal_accepted_statuses(
                    ),
                    lease_ttl_seconds: lease_ttl,
                },
            )
            .await;
        match renewal {
            Ok(_) => effect_committed = true,
            Err(error) => {
                return Err(after_effect(
                    dispatched_store_error(error),
                    effect_committed,
                ));
            }
        }
    }

    let worker_active = store
        .count_active_attempts(ActiveAttemptCountFilter {
            compute_endpoint_id: Some(endpoint.id),
            compute_pool_id: None,
            connection_generation: Some(connection_generation),
            compute_endpoint_backend_id: None,
        })
        .await
        .map_err(|error| after_effect(store_error(error), effect_committed))?;
    let mut actions = Vec::new();
    let mut claimed_ids = Vec::new();
    let admit_work = match store
        .authorization()
        .check_lab_action(
            &mut *store
                .pool()
                .acquire()
                .await
                .map_err(StoreError::from)
                .map_err(|error| after_effect(store_error(error), effect_committed))?,
            endpoint.lab_id,
            athena_core_control::LabAction::CreateRuns,
        )
        .await
    {
        Ok(()) => true,
        Err(StoreError::Forbidden(_)) => false,
        Err(error) => return Err(after_effect(store_error(error), effect_committed)),
    };
    for (backend_row, runner_capabilities) in declarations.into_iter().filter(|_| admit_work) {
        let remaining_slots = available_slots
            .map(|limit| limit.saturating_sub(u32::try_from(actions.len()).unwrap_or(u32::MAX)));
        if remaining_slots == Some(0) {
            break;
        }
        let lane_active = store
            .count_active_attempts(ActiveAttemptCountFilter {
                compute_endpoint_id: None,
                compute_pool_id: None,
                connection_generation: None,
                compute_endpoint_backend_id: Some(backend_row.id),
            })
            .await
            .map_err(|error| after_effect(store_error(error), effect_committed))?;
        let worker_capacity = available_capacity(
            endpoint.worker_limit,
            worker_active + i64::try_from(claimed_ids.len()).unwrap_or(i64::MAX),
        );
        let lane_capacity = available_capacity(backend_row.lane_limit, lane_active);
        let budget = bounded_capacity(
            bounded_capacity(worker_capacity, lane_capacity),
            remaining_slots,
        );
        if budget == Some(0) {
            continue;
        }
        let mut claimed_on_backend = 0_u32;
        let mut scanned_candidates = 0_usize;
        let mut excluded_attempt_ids = claimed_ids.clone();
        let mut capacity_blocked_runs = Vec::new();
        let mut deferred_attempt_ids = Vec::new();
        while !budget.is_some_and(|budget| claimed_on_backend >= budget) {
            let Some(page_limit) = placement_scan_page_limit(scanned_candidates) else {
                break;
            };
            // Missing transport assets and backend mismatches leave attempts
            // pending. Page past them so a blocked queue head cannot hide
            // runnable work, while bounding one poll's database and asset
            // resolution work.
            let candidates = store
                .list_pending_placement_attempts(
                    endpoint.compute_pool_id,
                    Some(i64::try_from(page_limit).unwrap_or(i64::MAX)),
                    &excluded_attempt_ids,
                    Some(backend_row.backend.as_str()),
                    &capacity_blocked_runs,
                )
                .await
                .map_err(|error| after_effect(store_error(error), effect_committed))?;
            let reached_queue_end = candidates.len() < page_limit;
            for candidate in candidates {
                if budget.is_some_and(|budget| claimed_on_backend >= budget) {
                    break;
                }
                scanned_candidates += 1;
                excluded_attempt_ids.push(candidate.execution_attempt_id);
                if capacity_blocked_runs.contains(&candidate.run_id) {
                    continue;
                }
                if !candidate
                    .placement_backends
                    .iter()
                    .any(|backend| *backend == backend_row.backend)
                {
                    deferred_attempt_ids.push(candidate.execution_attempt_id);
                    continue;
                }
                if !candidate_is_renderable(&candidate) {
                    placement_failure(
                        store,
                        candidate.execution_attempt_id,
                        backend_row.backend,
                        "invalid_materialized_attempt",
                    )
                    .await;
                    deferred_attempt_ids.push(candidate.execution_attempt_id);
                    continue;
                }
                let node = candidate.materialized_node.as_ref().expect("checked above");
                let queued_environment =
                    candidate.node_environment.as_ref().expect("checked above");
                let code_ref = serde_json::to_value(&node.code_ref).expect("code ref serializes");
                let repo_url = &node.code_ref.repo_url;
                let (workspace_id, environment, durable_bundle, action_bundle) = if backend_row
                    .backend
                    == ExecutionBackend::Process
                {
                    let Some(workspace_id) = process_workspace_id(store, endpoint, repo_url)
                        .await
                        .map_err(|error| after_effect(store_error(error), effect_committed))?
                    else {
                        placement_failure(
                            store,
                            candidate.execution_attempt_id,
                            backend_row.backend,
                            "missing_workspace_provenance",
                        )
                        .await;
                        deferred_attempt_ids.push(candidate.execution_attempt_id);
                        continue;
                    };
                    (Some(workspace_id), queued_environment.clone(), None, None)
                } else {
                    let Some(environment) =
                        container_environment(store, endpoint.lab_id, node, queued_environment)
                            .await
                            .map_err(|error| after_effect(store_error(error), effect_committed))?
                    else {
                        placement_failure(
                            store,
                            candidate.execution_attempt_id,
                            backend_row.backend,
                            "missing_image",
                        )
                        .await;
                        deferred_attempt_ids.push(candidate.execution_attempt_id);
                        continue;
                    };
                    let (durable_bundle, action_bundle) = match node.policy.code_transport.mode {
                        athena_core_control::launch_policy::CodeTransportMode::CodeBundle => {
                            let bundle = get_code_bundle_by_repo_commit(
                                store.pool(),
                                endpoint.lab_id,
                                repo_url,
                                code_ref
                                    .get("commit_sha")
                                    .and_then(Value::as_str)
                                    .unwrap_or(""),
                            )
                            .await
                            .map_err(|error| after_effect(store_error(error), effect_committed))?;
                            let Some(bundle) = bundle else {
                                placement_failure(
                                    store,
                                    candidate.execution_attempt_id,
                                    backend_row.backend,
                                    "missing_code_bundle",
                                )
                                .await;
                                deferred_attempt_ids.push(candidate.execution_attempt_id);
                                continue;
                            };
                            let durable_bundle = json!({
                                "bundle_id": bundle.id,
                                "storage_key": bundle.storage_key,
                                "content_hash": bundle.content_hash,
                                "size_bytes": bundle.size_bytes,
                                "archive_format": "tar.gz",
                            });
                            let action_bundle =
                                attach_code_bundle_download_url(data_plane, durable_bundle.clone())
                                    .await
                                    .map_err(|error| after_effect(error, effect_committed))?;
                            (Some(durable_bundle), Some(action_bundle))
                        }
                    };
                    (None, environment, durable_bundle, action_bundle)
                };

                let dispatch_id = Uuid::new_v4().to_string();
                let dispatch_token = Uuid::new_v4().simple().to_string();
                let claim = AttemptDispatchClaim {
                    max_concurrent_attempts_per_run,
                    dispatch_id: dispatch_id.clone(),
                    dispatch_token: dispatch_token.clone(),
                    claimed_connection_generation: connection_generation,
                    connection_owner_id: Some(runtime.process_id),
                    workspace_id,
                    compute_pool_id: endpoint.compute_pool_id,
                    effective_cache_key: candidate.effective_cache_key.clone(),
                    execution_backend: backend_row.backend,
                    compute_endpoint_id: Some(endpoint.id),
                    compute_endpoint_backend_id: backend_row.id,
                    node_config: candidate.node_config.clone(),
                    node_inputs: candidate.node_inputs.clone(),
                    node_environment: Some(environment.clone()),
                    code_bundle_ref: durable_bundle,
                    lease_expires_at: Some(Utc::now() + Duration::seconds(i64::from(lease_ttl))),
                    dispatch_message: None,
                    runner_capabilities: runner_capabilities.clone(),
                };
                let request_id = format!(
                    "claim-attempt:{}:{}",
                    candidate.execution_attempt_id,
                    Uuid::new_v4()
                );
                let mut action =
                    action_payload_for(&candidate, &claim, action_bundle).ok_or_else(|| {
                        after_effect(
                            error(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "dispatch candidate could not be rendered",
                            ),
                            effect_committed,
                        )
                    })?;
                match store
                    .claim_attempt_dispatch(&request_id, candidate.execution_attempt_id, claim)
                    .await
                {
                    Ok(AttemptDispatchOutcome::Claimed {
                        resource_allocation,
                        ..
                    }) => {
                        effect_committed = true;
                        action.resource_allocation = resource_allocation;
                        claimed_ids.push(candidate.execution_attempt_id);
                        claimed_on_backend += 1;
                        actions.push(action);
                    }
                    Ok(AttemptDispatchOutcome::Deferred(reason)) => {
                        if reason == AttemptDispatchDeferral::RunCapacityUnavailable {
                            capacity_blocked_runs.push(candidate.run_id);
                        }
                        if let AttemptDispatchDeferral::ResourceIneligible { reason } = reason {
                            placement_failure(
                                store,
                                candidate.execution_attempt_id,
                                backend_row.backend,
                                &reason,
                            )
                            .await;
                        }
                        // Rotate only still-pending work; a concurrent winner keeps its identity.
                        deferred_attempt_ids.push(candidate.execution_attempt_id);
                        continue;
                    }
                    // A suspension committed after the point check. Keep
                    // renewal and cancellation delivery available on this poll.
                    Err(StoreError::Forbidden(_)) => break,
                    Err(error) => {
                        return Err(after_effect(
                            dispatched_store_error(error),
                            effect_committed,
                        ));
                    }
                }
            }
            if reached_queue_end {
                break;
            }
        }
        defer_placement_candidates(store, &deferred_attempt_ids, backend_row.backend).await;
    }

    let cancel = store
        .list_killing_attempt_dispatches(KillingAttemptDispatchFilter {
            compute_endpoint_id: Some(endpoint.id),
            connection_generation,
        })
        .await
        .map_err(|error| after_effect(store_error(error), effect_committed))?;
    if !actions.is_empty() || !cancel.is_empty() {
        crate::run_engine::wake_scheduler(runtime);
    }
    Ok(ClaimedComputeWork {
        actions,
        cancel,
        lease_ttl_seconds: u32::try_from(lease_ttl).unwrap_or(1),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn image_resolution_errors_reach_work_claim_without_false_absence_or_capacity_claim() {
        use athena_core_control::{AttemptStatus, FailureCertainty, RunnerCapabilities};
        use athena_core_control_service::store::{
            compute_endpoints::{get_compute_endpoint, list_compute_endpoint_backends},
            AttemptPlacementUpdate,
        };
        let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
            return;
        };
        let runtime = RuntimePlaneState::default();
        let endpoint_id = Uuid::new_v4();
        let backend_id = Uuid::new_v4();
        let pool = fixture.store.pool();
        sqlx::query!(
            "INSERT INTO compute_endpoints (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, \
             kind, machine_id, launch_id, name, status, telemetry_json, connection_owner_id, connection_generation, connection_lease_expires_at) \
             VALUES ($1, $1, $2, $3, 'runner', $4, $5, 'Image test', 'connected', '{}', $6, 1, now() + interval '5 minutes')",
            endpoint_id, fixture.pool_id, fixture.user_id, format!("image-test-{endpoint_id}"), Uuid::new_v4(), runtime.process_id,
        ).execute(pool).await.unwrap();
        sqlx::query!("INSERT INTO compute_endpoint_backends (id, compute_endpoint_id, backend, status) VALUES ($1, $2, 'docker', 'connected')",
            backend_id, endpoint_id).execute(pool).await.unwrap();
        let endpoint = get_compute_endpoint(pool, endpoint_id).await.unwrap();
        let backend = list_compute_endpoint_backends(pool, &[endpoint_id])
            .await
            .unwrap()
            .remove(0);
        let capabilities = RunnerCapabilities::Docker {
            cpu_millicores: 1_000,
            memory_bytes: 1_000_000,
            gpus: vec![],
        };
        let attempt = fixture.attempt("producer").await;
        let invalid_environment =
            json!({"image_spec": {"kind": "invalid"}, "executable": ["python"]});
        fixture
            .store
            .mark_attempt_pending_placement(
                &format!("image-queue-{endpoint_id}"),
                attempt.execution_attempt_id,
                fixture.pool_id,
                AttemptPlacementUpdate {
                    input_uploads: Default::default(),
                    input_sources: Default::default(),
                    effective_cache_key: None,
                    node_config: Some(json!({})),
                    node_inputs: Some(json!({})),
                    node_environment: Some(invalid_environment),
                    placement_backends: vec![ExecutionBackend::Docker],
                    queue_timeout_seconds: Some(300),
                    priority: Some(5),
                    error_message: None,
                },
            )
            .await
            .unwrap();
        fixture.settle_policy().await;
        let state = DataPlaneState::default();
        let invalid = claim_compute_endpoint_work(
            &fixture.store,
            &runtime,
            &state,
            &endpoint,
            vec![(backend.clone(), capabilities.clone())],
            vec![],
            Some(1),
            60,
            10_000,
        )
        .await
        .unwrap_err();
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        assert_eq!(invalid.failure.certainty, FailureCertainty::Known);
        let pending = fixture.attempt("producer").await;
        assert_eq!(pending.status, AttemptStatus::PendingPlacement);
        assert_eq!(pending.placement_failures, Some(json!([])));
        assert!(pending.dispatch_id.is_none() && pending.resource_allocation.is_none());

        let environment = json!({"image_spec": {"kind":"dockerfile", "dockerfile":"Dockerfile", "context":".", "platform":"linux/amd64", "fingerprint_mode":"commit"}, "executable": ["python"]});
        sqlx::query!(
            "UPDATE execution_attempts SET node_environment = $2 WHERE id = $1",
            attempt.execution_attempt_id,
            &environment
        )
        .execute(pool)
        .await
        .unwrap();
        let url = std::env::var("ATHENA_TEST_DATABASE_URL").unwrap();
        let timed_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .after_connect(|connection, _| {
                Box::pin(async move {
                    sqlx::query!("SET statement_timeout = '100ms'")
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .unwrap();
        let timed_store = PgCoreControlStore::new(timed_pool);
        let mut unavailable = pool.begin().await.unwrap();
        sqlx::query!("LOCK TABLE image_versions IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *unavailable)
            .await
            .unwrap();
        let lookup_error = container_environment(
            &timed_store,
            fixture.lab_id,
            attempt.materialized_node.as_ref().unwrap(),
            &environment,
        )
        .await
        .unwrap_err();
        assert!(matches!(lookup_error, StoreError::Database(_)));
        let failed = claim_compute_endpoint_work(
            &timed_store,
            &runtime,
            &state,
            &endpoint,
            vec![(backend.clone(), capabilities.clone())],
            vec![],
            Some(1),
            60,
            10_000,
        )
        .await
        .unwrap_err();
        assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(failed.failure.certainty, FailureCertainty::Known);
        let pending = fixture.attempt("producer").await;
        assert_eq!(pending.status, AttemptStatus::PendingPlacement);
        assert_eq!(pending.placement_failures, Some(json!([])));
        assert!(pending.dispatch_id.is_none() && pending.resource_allocation.is_none());
        unavailable.rollback().await.unwrap();

        let absent = claim_compute_endpoint_work(
            &fixture.store,
            &runtime,
            &state,
            &endpoint,
            vec![(backend.clone(), capabilities.clone())],
            vec![],
            Some(1),
            60,
            10_000,
        )
        .await
        .unwrap();
        assert!(absent.actions.is_empty());
        assert_eq!(
            fixture
                .attempt("producer")
                .await
                .placement_failures
                .as_ref()
                .unwrap()[0]["reason"],
            "missing_image"
        );

        let node = attempt.materialized_node.as_ref().unwrap();
        let spec = environment["image_spec"].clone();
        let (mode, fingerprint) = image_spec_fingerprint(&spec, &node.code_ref.commit_sha).unwrap();
        let digest = format!("sha256:{}", "b".repeat(64));
        sqlx::query!("INSERT INTO image_versions (id, lab_id, repo_url, image_spec_hash, fingerprint_mode, image_fingerprint, platform, image_spec, image_uri, image_digest) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'registry.test/image:latest',$9)",
            Uuid::new_v4(), fixture.lab_id, &node.code_ref.repo_url, image_spec_hash(&spec).unwrap(),
            mode, fingerprint, "linux/amd64", spec, digest).execute(pool).await.unwrap();
        let resolved = container_environment(&fixture.store, fixture.lab_id, node, &environment)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            resolved["image"],
            format!("registry.test/image:latest@{digest}")
        );
        let no_bundle = claim_compute_endpoint_work(
            &fixture.store,
            &runtime,
            &state,
            &endpoint,
            vec![(backend.clone(), capabilities.clone())],
            vec![],
            Some(1),
            60,
            10_000,
        )
        .await
        .unwrap();
        assert!(no_bundle.actions.is_empty());
        let no_bundle_attempt = fixture.attempt("producer").await;
        assert!(
            no_bundle_attempt.dispatch_id.is_none(),
            "exact code must also resolve before a claim"
        );
        assert_eq!(
            no_bundle_attempt
                .placement_failures
                .as_ref()
                .unwrap()
                .as_array()
                .unwrap()
                .last()
                .unwrap()["reason"],
            "missing_code_bundle"
        );

        // Once publication is available, typed resource deferral records its reason
        // exactly once and cannot hide a later eligible attempt.
        let content_hash = "d".repeat(64);
        let storage_key =
            athena_data_plane::code_bundle_key(&fixture.lab_id.to_string(), &content_hash);
        sqlx::query!(
            "INSERT INTO code_bundles (id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes) VALUES ($1,$2,$3,$4,$5,$6,10)",
            Uuid::new_v4(), fixture.lab_id, &node.code_ref.repo_url, &node.code_ref.commit_sha, storage_key, content_hash,
        ).execute(pool).await.unwrap();
        let state = DataPlaneState::from_pairs(vec![
            ("CODE_BUNDLE_STORE_PROVIDER".into(), "s3".into()),
            ("CODE_BUNDLE_STORE_S3_BUCKET".into(), "test-bundles".into()),
            (
                "CODE_BUNDLE_STORE_S3_ENDPOINT_URL".into(),
                "http://127.0.0.1:9000".into(),
            ),
            ("CODE_BUNDLE_STORE_S3_REGION".into(), "us-east-1".into()),
            (
                "CODE_BUNDLE_STORE_S3_ACCESS_KEY_ID".into(),
                "test-key".into(),
            ),
            (
                "CODE_BUNDLE_STORE_S3_SECRET_ACCESS_KEY".into(),
                "test-secret".into(),
            ),
        ]);
        let oversized = json!({"image": "test/image:latest", "executable": ["python"], "resources": {"cpu": "2"}});
        sqlx::query!(
            "UPDATE execution_attempts SET node_environment = $2 WHERE id = $1",
            attempt.execution_attempt_id,
            &oversized
        )
        .execute(pool)
        .await
        .unwrap();
        for _ in 0..2 {
            fixture.settle_policy().await;
            let deferred = claim_compute_endpoint_work(
                &fixture.store,
                &runtime,
                &state,
                &endpoint,
                vec![(backend.clone(), capabilities.clone())],
                vec![],
                Some(1),
                60,
                10_000,
            )
            .await
            .unwrap();
            assert!(deferred.actions.is_empty());
        }
        let pending = fixture.attempt("producer").await;
        assert_eq!(pending.status, AttemptStatus::PendingPlacement);
        assert_eq!(
            pending
                .placement_failures
                .unwrap()
                .as_array()
                .unwrap()
                .iter()
                .filter(|failure| failure["reason"] == "docker_cpu_capacity_exhausted")
                .count(),
            1
        );

        let sibling = fixture.sibling().await;
        let eligible = sibling.attempt("producer").await;
        sibling
            .store
            .mark_attempt_pending_placement(
                &format!("eligible-{backend_id}"),
                eligible.execution_attempt_id,
                fixture.pool_id,
                AttemptPlacementUpdate {
                    input_uploads: Default::default(),
                    input_sources: Default::default(),
                    effective_cache_key: None,
                    node_config: Some(json!({})),
                    node_inputs: Some(json!({})),
                    node_environment: Some(
                        json!({"image": "test/image:latest", "executable": ["python"]}),
                    ),
                    placement_backends: vec![ExecutionBackend::Docker],
                    queue_timeout_seconds: Some(300),
                    priority: Some(5),
                    error_message: None,
                },
            )
            .await
            .unwrap();
        sibling.settle_policy().await;
        fixture.settle_policy().await;
        let admitted = claim_compute_endpoint_work(
            &fixture.store,
            &runtime,
            &state,
            &endpoint,
            vec![(backend.clone(), capabilities.clone())],
            vec![],
            Some(1),
            60,
            10_000,
        )
        .await
        .unwrap();
        assert_eq!(admitted.actions.len(), 1);
        assert!(sibling.attempt("producer").await.dispatch_id.is_some());
        assert!(fixture.attempt("producer").await.dispatch_id.is_none());

        // Malformed durable requests are failures, never successful empty polls.
        let invalid = json!({"image": "test/image:latest", "executable": ["python"], "resources": {"cpu": "invalid"}});
        sqlx::query!(
            "UPDATE execution_attempts SET node_environment = $2 WHERE id = $1",
            attempt.execution_attempt_id,
            &invalid
        )
        .execute(pool)
        .await
        .unwrap();
        fixture.settle_policy().await;
        let failed = claim_compute_endpoint_work(
            &fixture.store,
            &runtime,
            &state,
            &endpoint,
            vec![(backend, capabilities)],
            vec![],
            Some(1),
            60,
            10_000,
        )
        .await
        .unwrap_err();
        assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn placement_scan_uses_bounded_pages() {
        assert_eq!(placement_scan_page_limit(0), Some(32));
        assert_eq!(placement_scan_page_limit(31), Some(32));
        assert_eq!(placement_scan_page_limit(240), Some(16));
        assert_eq!(placement_scan_page_limit(255), Some(1));
        assert_eq!(placement_scan_page_limit(256), None);
        assert_eq!(placement_scan_page_limit(257), None);
    }
}
