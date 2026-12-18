//! Endpoint-backed compute projection for the browser and model context.

use std::collections::{BTreeMap, HashMap, HashSet};

use athena_core_control_service::store::compute_endpoints::{
    list_compute_summary_backends, list_compute_summary_diagnostic_endpoints,
    list_compute_summary_visible_endpoints,
};
use athena_core_control_service::store::compute_identities::list_compute_identities;
use athena_core_control_service::store::compute_pools::{list_compute_pools, run_display_for_ids};
use athena_core_control_service::store::lab_access::require_lab_access;
use athena_core_control_service::store::{
    ComputeSummaryAttemptRow, PgCoreControlStore, StoreError,
};
use athena_runtime_plane::compute_summary_sources::{
    build_busy_ledger, build_compute_summary_source, build_endpoint_sources, sort_pending_attempts,
    SummaryAttempt, SummaryComputeBackend, SummaryComputeEndpoint, SummaryPool,
};
use athena_runtime_plane::{
    compute_summary_browser_payload, ComputeSummarySource,
    COMPUTE_SUMMARY_OFFLINE_RETENTION_SECONDS,
};
use axum::{extract::State, http::HeaderMap, Json, Router};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::{authenticate_api_caller, authorize_api_lab_action, AuthConfig};
use crate::ApplicationError;

#[derive(Clone)]
struct SummaryState {
    store: PgCoreControlStore,
    auth: AuthConfig,
}

pub fn public_summary_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
) -> aide::axum::ApiRouter {
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs/:lab_id/compute-summary",
            aide::axum::routing::get_with(compute_summary, |op| {
                op.id("get_compute_summary")
                    .tag("Compute")
                    .summary("Get lab compute summary")
                    .description("Retrieve live compute endpoints, pools, backend capacity, and queued attempts for a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(SummaryState { store, auth })
}

pub fn summary_routes(store: PgCoreControlStore, auth: AuthConfig) -> Router {
    public_summary_api_routes(store, auth).into()
}

fn store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

async fn compute_summary(
    State(state): State<SummaryState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
) -> Result<Json<athena_runtime_plane::ComputeSummaryBrowserPayload>, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let user_id = authorize_api_lab_action(
        &state.store,
        &principal,
        lab_id,
        athena_core_control::LabAction::ViewCompute,
    )
    .await?;
    let source = compute_summary_source_for_user(&state.store, lab_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(Json(compute_summary_browser_payload(source)))
}

/// Canonical compute projection for trusted in-process consumers. Browser and
/// model context therefore share endpoint freshness, capacity, and waiting-run
/// semantics.
pub(crate) async fn compute_summary_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<Value, StoreError> {
    let source = compute_summary_source_for_user(store, lab_id, user_id).await?;
    serde_json::to_value(compute_summary_browser_payload(source))
        .map_err(|error| StoreError::Internal(format!("compute summary encoding failed: {error}")))
}

pub(crate) async fn compute_inspection_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<Value, StoreError> {
    let source = compute_summary_source_for_user(store, lab_id, user_id).await?;
    serde_json::to_value(athena_runtime_plane::compute_summary_payload(source))
        .map_err(|error| StoreError::Internal(format!("compute summary encoding failed: {error}")))
}

async fn compute_summary_source_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<ComputeSummarySource, StoreError> {
    require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewCompute,
    )
    .await?;

    let pools = list_compute_pools(store.pool(), lab_id, user_id).await?;
    let pool_ids = pools.iter().map(|pool| pool.id).collect::<Vec<_>>();
    let identities =
        list_compute_identities(store.pool(), store.authorization(), lab_id, user_id, false)
            .await?;
    let identity_names = identities
        .identities
        .into_iter()
        .map(|result| (result.identity.id, result.identity.name))
        .collect::<BTreeMap<_, _>>();

    let (pending_rows, active_rows): (Vec<_>, Vec<_>) = store
        .list_compute_summary_attempts(&pool_ids)
        .await?
        .into_iter()
        .partition(|attempt| attempt.pending);

    let mut run_ids = active_rows
        .iter()
        .chain(pending_rows.iter())
        .map(|attempt| attempt.run_id)
        .collect::<Vec<_>>();
    run_ids.sort_unstable();
    run_ids.dedup();
    let run_display = run_display_for_ids(store.pool(), &run_ids)
        .await?
        .into_iter()
        .map(|(id, number, name)| (id, (number, name)))
        .collect::<BTreeMap<_, _>>();
    let project_attempt = |attempt: &ComputeSummaryAttemptRow| {
        let (run_number, run_name) = run_display
            .get(&attempt.run_id)
            .cloned()
            .unwrap_or((0, None));
        SummaryAttempt {
            run_id: attempt.run_id,
            node_id: attempt.node_id.clone(),
            compute_pool_id: attempt.compute_pool_id,
            compute_endpoint_id: attempt.compute_endpoint_id,
            compute_endpoint_backend_id: attempt.compute_endpoint_backend_id,
            started_at: attempt.started_at,
            enqueued_at: attempt.enqueued_at,
            created_at: attempt.created_at,
            priority: Some(i64::from(attempt.priority)),
            node_environment: attempt.node_environment.clone(),
            placement_backends: (!attempt.placement_backends.is_empty())
                .then(|| json!(attempt.placement_backends)),
            run_number: i64::from(run_number),
            run_name,
        }
    };
    let active = active_rows.iter().map(project_attempt).collect::<Vec<_>>();
    let mut pending = pending_rows.iter().map(project_attempt).collect::<Vec<_>>();
    sort_pending_attempts(&mut pending);
    let busy = build_busy_ledger(&active);
    let summary_now = chrono::Utc::now();
    let active_endpoint_ids = active_rows
        .iter()
        .filter_map(|attempt| attempt.compute_endpoint_id)
        .collect::<HashSet<_>>();
    let active_backend_ids = active_rows
        .iter()
        .filter_map(|attempt| attempt.compute_endpoint_backend_id)
        .collect::<HashSet<_>>();
    let requested_backends = pending
        .iter()
        .filter_map(|attempt| {
            athena_runtime_plane::compute_summary_sources::effective_backend_preferences(
                attempt.node_environment.as_ref(),
                attempt.placement_backends.as_ref(),
                &attempt.node_id,
            )
            .ok()
        })
        .flatten()
        .collect::<HashSet<_>>();
    let active_endpoint_ids = active_endpoint_ids.into_iter().collect::<Vec<_>>();
    let active_backend_ids = active_backend_ids.into_iter().collect::<Vec<_>>();
    let requested_backends = requested_backends.into_iter().collect::<Vec<_>>();
    let recent_since =
        summary_now - chrono::Duration::seconds(COMPUTE_SUMMARY_OFFLINE_RETENTION_SECONDS);
    let visible_endpoints = list_compute_summary_visible_endpoints(
        store.pool(),
        &pool_ids,
        &active_endpoint_ids,
        recent_since,
    )
    .await?;
    let diagnostic_endpoints =
        list_compute_summary_diagnostic_endpoints(store.pool(), &pool_ids, &requested_backends)
            .await?;
    let mut endpoints_by_id = visible_endpoints
        .iter()
        .cloned()
        .map(|endpoint| (endpoint.id, endpoint))
        .collect::<BTreeMap<_, _>>();
    endpoints_by_id.extend(
        diagnostic_endpoints
            .into_iter()
            .map(|endpoint| (endpoint.id, endpoint)),
    );
    let endpoints = endpoints_by_id.into_values().collect::<Vec<_>>();
    let visible_endpoint_ids = visible_endpoints
        .iter()
        .map(|endpoint| endpoint.id)
        .collect::<HashSet<_>>();
    let visible_endpoint_id_list = visible_endpoint_ids.iter().copied().collect::<Vec<_>>();
    let endpoint_ids = endpoints
        .iter()
        .map(|endpoint| endpoint.id)
        .collect::<Vec<_>>();
    let backends = list_compute_summary_backends(
        store.pool(),
        &endpoint_ids,
        &visible_endpoint_id_list,
        &active_backend_ids,
        &requested_backends,
    )
    .await?;
    let connection_live = endpoints
        .iter()
        .map(|endpoint| {
            let live = endpoint.status == "connected"
                && endpoint.revoked_at.is_none()
                && endpoint.connection_owner_id.is_some()
                && endpoint
                    .connection_generation
                    .is_some_and(|generation| generation > 0)
                && endpoint
                    .connection_lease_expires_at
                    .is_some_and(|expires_at| expires_at > summary_now);
            (endpoint.id, live)
        })
        .collect::<HashMap<_, _>>();
    let connected_authoring_daemon_ids_by_pool = visible_endpoints
        .iter()
        .filter(|endpoint| endpoint.kind == "daemon" && connection_live[&endpoint.id])
        .fold(
            HashMap::<Uuid, HashSet<Uuid>>::new(),
            |mut grouped, endpoint| {
                grouped
                    .entry(endpoint.compute_pool_id)
                    .or_default()
                    .insert(endpoint.id);
                grouped
            },
        );

    let summary_endpoints = endpoints
        .iter()
        .map(|endpoint| SummaryComputeEndpoint {
            id: endpoint.id,
            lab_id: endpoint.lab_id,
            compute_pool_id: endpoint.compute_pool_id,
            compute_identity_id: endpoint
                .compute_identity_id
                .filter(|id| identity_names.contains_key(id)),
            compute_identity_name: endpoint
                .compute_identity_id
                .and_then(|id| identity_names.get(&id).cloned()),
            enrolled_by_user_id: endpoint.enrolled_by_user_id,
            kind: endpoint.kind.clone(),
            name: endpoint.name.clone(),
            // Status in the shared summary is a lease-derived availability
            // result, never the raw persisted endpoint status. An expired
            // lease remains visible only in the bounded recent window, as a
            // grey, zero-capacity card.
            status: if connection_live[&endpoint.id] {
                "connected".to_owned()
            } else {
                "disconnected".to_owned()
            },
            limit: endpoint.worker_limit.map(i64::from),
            connection_generation: endpoint.connection_generation.unwrap_or(0),
            last_heartbeat_at: endpoint.last_heartbeat_at,
            created_at: Some(endpoint.created_at),
            visible: visible_endpoint_ids.contains(&endpoint.id),
        })
        .collect::<Vec<_>>();
    let summary_backends = backends
        .iter()
        .map(|backend| SummaryComputeBackend {
            id: backend.backend.id,
            compute_endpoint_id: backend.backend.compute_endpoint_id,
            backend: backend.backend.backend,
            status: backend.backend.status.clone(),
            limit: backend.backend.lane_limit.map(i64::from),
            last_heartbeat_at: backend.backend.last_heartbeat_at,
            capabilities: backend.capabilities.clone(),
            visible: active_backend_ids.contains(&backend.backend.id)
                || visible_endpoint_ids.contains(&backend.backend.compute_endpoint_id),
        })
        .collect::<Vec<_>>();
    let endpoint_sources = build_endpoint_sources(&summary_endpoints, &summary_backends, &busy);
    let summary_pools = pools
        .iter()
        .map(|pool| SummaryPool {
            id: pool.id,
            scope: pool.scope.clone(),
            name: pool.name.clone(),
            owner_user_id: pool.owner_user_id,
            connected_authoring_daemon_count: connected_authoring_daemon_ids_by_pool
                .get(&pool.id)
                .map(|endpoint_ids| u32::try_from(endpoint_ids.len()).unwrap_or(u32::MAX))
                .unwrap_or(0),
        })
        .collect::<Vec<_>>();
    let source =
        build_compute_summary_source(&summary_pools, endpoint_sources, &pending, summary_now);
    let source: ComputeSummarySource = serde_json::from_value(source).map_err(|error| {
        StoreError::Internal(format!("compute summary assembly failed: {error}"))
    })?;
    Ok(source)
}
