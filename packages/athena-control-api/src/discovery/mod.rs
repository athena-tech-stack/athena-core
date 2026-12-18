//! Native surface discovery over durable live projections and immutable
//! published snapshots, merged into the canonical response shape.

use crate::ApplicationError;

use athena_core_control::discovery_model::NativeDiscoverySnapshot;
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use athena_proto::runtime::endpoint::v1::MaterializationFence;
use athena_runtime_plane_service::state::RuntimePlaneState;
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod errors;
use errors::route_error;
pub(crate) use errors::{AttachmentDiscoveryError, DiscoveryRefreshFailure};

pub const MODULE_OWNER: &str = "surface discovery assembly";

/// One discovery source row: the browser source projection plus the admitted
/// native snapshot when one is available. Availability-only failures are
/// presentation facts, never synthetic discovery registries.
pub struct SourceRow {
    pub inspectors: Vec<athena_core_control::discovery_model::InspectorDescriptor>,
    pub source: Value,
    pub snapshot: Option<NativeDiscoverySnapshot>,
    pub presentation_issues: Vec<SourcePresentationIssue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourcePresentationIssue {
    pub stage: &'static str,
    pub message: String,
}

mod exact_materialization;
#[cfg(test)]
use exact_materialization::command_failure;
pub(crate) use exact_materialization::{
    discover_exact_materialization, prepare_exact_publication_materialization,
    ExactDiscoveryObservation, ExactDiscoveryTarget,
};
mod snapshot_codec;
pub(crate) use snapshot_codec::{
    image_spec as image_spec_from_wire, typed_discovery_snapshot, typed_inspector_catalog,
};

mod inspection;
mod inspectors;
mod refresh_coordinator;
pub(crate) use refresh_coordinator::{
    publish_authoring_context_projection_updated, schedule_discovery_refresh, DiscoveryRefreshState,
};

mod response;
pub(crate) use response::browser_value_projection;
pub use response::build_discovery_response;
mod source_projection;
pub(crate) use source_projection::attachment_source_projection;
use source_projection::published_source_projection;
#[cfg(test)]
use source_projection::{availability_label, availability_tone};

mod routes;
use routes::require_discovery_read_access;
pub use routes::routes;
#[cfg(test)]
use routes::{lab_access_error, parse_discovery_subject};

use axum::http::StatusCode;

pub(crate) fn discovery_refresh_error(error: DiscoveryRefreshFailure) -> ApplicationError {
    AttachmentDiscoveryError::refresh(error).into_application_error()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttachmentDiscoveryReadPolicy {
    Fresh,
    Projected,
}

impl AttachmentDiscoveryReadPolicy {
    const fn refreshes_live_attachment(self, has_live_host: bool) -> bool {
        matches!(self, Self::Fresh) && has_live_host
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttachmentDiscoveryOrigin {
    LiveProjection,
    LiveRefresh,
    PublishedSnapshot,
}

impl AttachmentDiscoveryOrigin {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::LiveProjection => "live_projection",
            Self::LiveRefresh => "live_refresh",
            Self::PublishedSnapshot => "published_snapshot",
        }
    }
}

fn attachment_discovery_origin(
    refreshed_live: bool,
    availability: Option<&str>,
) -> AttachmentDiscoveryOrigin {
    match (refreshed_live, availability) {
        (_, Some("effective_published")) => AttachmentDiscoveryOrigin::PublishedSnapshot,
        (true, _) => AttachmentDiscoveryOrigin::LiveRefresh,
        (false, _) => AttachmentDiscoveryOrigin::LiveProjection,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AttachmentDiscoveryGeometry {
    branch_name: Option<String>,
    head_sha: Option<String>,
    is_dirty: bool,
    materialization_binding_id: Option<Uuid>,
    host_compute_endpoint_id: Option<Uuid>,
}

impl AttachmentDiscoveryGeometry {
    fn from_projection(
        projection: &athena_core_control_service::store::session_attachments::SessionAttachmentDiscoveryProjectionRow,
    ) -> Self {
        Self {
            branch_name: projection.branch_name.clone(),
            head_sha: projection.head_sha.clone(),
            is_dirty: projection.is_dirty,
            materialization_binding_id: projection.materialization_binding_id,
            host_compute_endpoint_id: projection.host_compute_endpoint_id,
        }
    }

    fn from_run_source(
        source: &athena_core_control_service::store::session_attachments::AttachmentRunSourceRow,
    ) -> Self {
        Self {
            branch_name: source.branch_name.clone(),
            head_sha: source.head_sha.clone(),
            is_dirty: source.is_dirty,
            materialization_binding_id: source.materialization_binding_id,
            host_compute_endpoint_id: source.host_compute_endpoint_id,
        }
    }
}

fn discovery_geometry_is_current(
    origin: AttachmentDiscoveryOrigin,
    projected: &AttachmentDiscoveryGeometry,
    current: &AttachmentDiscoveryGeometry,
) -> bool {
    origin == AttachmentDiscoveryOrigin::PublishedSnapshot || projected == current
}

fn pinned_live_projection_binding(
    route: &athena_core_control::SessionAttachmentRoute,
) -> Option<Uuid> {
    route.materialization_binding_id
}

/// One attachment discovery result after applying the canonical source rule.
/// Pinned routes use only their exact binding or immutable publication;
/// unpinned contexts may read the attachment's current projection.
pub(crate) struct ResolvedAttachmentDiscovery {
    pub(crate) workspace_id: Uuid,
    pub(crate) source: Value,
    pub(crate) snapshot: NativeDiscoverySnapshot,
    pub(crate) origin: AttachmentDiscoveryOrigin,
    pub(crate) commit_sha: Option<String>,
    pub(crate) run_source:
        athena_core_control_service::store::session_attachments::AttachmentRunSourceRow,
}

fn assemble_resolved_attachment_discovery(
    run_source: athena_core_control_service::store::session_attachments::AttachmentRunSourceRow,
    source: Value,
    snapshot: NativeDiscoverySnapshot,
    origin: AttachmentDiscoveryOrigin,
    commit_sha: Option<String>,
) -> ResolvedAttachmentDiscovery {
    ResolvedAttachmentDiscovery {
        workspace_id: run_source.workspace_id,
        source,
        snapshot,
        origin,
        commit_sha,
        run_source,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_attachment_discovery_for_context_over(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: Option<&crate::endpoint_transport::EndpointResponseWaiters>,
    execution_claim_lease_ttl_seconds: i32,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    expected_authoring_context_id: Uuid,
    read_policy: AttachmentDiscoveryReadPolicy,
    cancellation: &CancellationToken,
) -> Result<ResolvedAttachmentDiscovery, AttachmentDiscoveryError> {
    use athena_core_control_service::store::session_attachments as attachments;

    let before = attachments::resolve_attachment_run_source_for_context(
        store.pool(),
        lab_id,
        user_id,
        attachment_id,
        expected_authoring_context_id,
    )
    .await
    .map_err(AttachmentDiscoveryError::store)?
    .filter(|source| source.session_id == session_id)
    .ok_or_else(|| {
        AttachmentDiscoveryError::route(
            StatusCode::CONFLICT,
            "attachment source changed before discovery inspection",
        )
    })?;

    let fresh = if read_policy.refreshes_live_attachment(before.has_live_host) {
        let waiters = waiters.ok_or_else(|| {
            AttachmentDiscoveryError::route(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Attachment live discovery is unavailable in this execution context",
            )
        })?;
        Some(
            refresh_attachment_discovery_for_preparation_with_context_over(
                store,
                runtime,
                waiters,
                lab_id,
                session_id,
                user_id,
                attachment_id,
                expected_authoring_context_id,
                execution_claim_lease_ttl_seconds,
                cancellation,
            )
            .await?,
        )
    } else {
        None
    };
    let refreshed_live = fresh.is_some();

    let projection = attachments::list_session_attachment_discovery_projections(
        store.pool(),
        lab_id,
        session_id,
        user_id,
        &[attachment_id],
    )
    .await
    .map_err(AttachmentDiscoveryError::store)?
    .into_iter()
    .next()
    .filter(|projection| {
        projection.session_id == session_id
            && projection.effective_authoring_context_id == expected_authoring_context_id
    })
    .ok_or_else(|| {
        AttachmentDiscoveryError::route(
            StatusCode::CONFLICT,
            "attachment source changed during discovery inspection",
        )
    })?;

    let after = attachments::resolve_attachment_run_source_for_context(
        store.pool(),
        lab_id,
        user_id,
        attachment_id,
        expected_authoring_context_id,
    )
    .await
    .map_err(AttachmentDiscoveryError::store)?
    .filter(|source| source.session_id == session_id)
    .filter(|source| source.selection_version == before.selection_version)
    .ok_or_else(|| {
        AttachmentDiscoveryError::route(
            StatusCode::CONFLICT,
            "attachment source changed during discovery inspection",
        )
    })?;
    if projection.workspace_id != after.workspace_id {
        return Err(AttachmentDiscoveryError::route(
            StatusCode::CONFLICT,
            "attachment workspace changed during discovery inspection",
        ));
    }

    let workspace_id = projection.workspace_id;
    let projected_geometry = AttachmentDiscoveryGeometry::from_projection(&projection);
    let row = load_attachment_source_row(store, projection, fresh)
        .await
        .map_err(|application| AttachmentDiscoveryError { application })?;
    let origin = attachment_discovery_origin(
        refreshed_live,
        row.source.get("availability").and_then(Value::as_str),
    );
    // A projected live payload and its run source must describe the same
    // materialization. Immutable published fallback does not depend on live
    // placement geometry.
    if !discovery_geometry_is_current(
        origin,
        &projected_geometry,
        &AttachmentDiscoveryGeometry::from_run_source(&after),
    ) {
        return Err(AttachmentDiscoveryError::route(
            StatusCode::CONFLICT,
            "attachment revision changed during live discovery inspection",
        ));
    }
    let commit_sha = row
        .source
        .get("commit_sha")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut snapshot = row.snapshot.ok_or_else(|| {
        AttachmentDiscoveryError::route(
            StatusCode::CONFLICT,
            "attachment has neither a live nor published discovery snapshot",
        )
    })?;
    snapshot.inspectors = row.inspectors;
    debug_assert_eq!(workspace_id, after.workspace_id);
    Ok(assemble_resolved_attachment_discovery(
        after, row.source, snapshot, origin, commit_sha,
    ))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_attachment_discovery_for_route_over(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: Option<&crate::endpoint_transport::EndpointResponseWaiters>,
    execution_claim_lease_ttl_seconds: i32,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    route: &athena_core_control::SessionAttachmentRoute,
    read_policy: AttachmentDiscoveryReadPolicy,
    cancellation: &CancellationToken,
) -> Result<ResolvedAttachmentDiscovery, AttachmentDiscoveryError> {
    use athena_core_control_service::store::{
        discovery_projection, session_attachments as attachments,
    };

    let before =
        attachments::resolve_attachment_run_source_for_route(store.pool(), lab_id, user_id, route)
            .await
            .map_err(AttachmentDiscoveryError::store)?
            .filter(|source| source.session_id == session_id)
            .ok_or_else(|| {
                AttachmentDiscoveryError::route(
                    StatusCode::CONFLICT,
                    "attachment route changed before discovery inspection",
                )
            })?;

    // A route that was hostless at model-step admission remains hostless for
    // this call. Placement changes are visible only to a later model step.
    let fresh = if read_policy
        .refreshes_live_attachment(before.has_live_host && route.compute_endpoint_id.is_some())
    {
        let waiters = waiters.ok_or_else(|| {
            AttachmentDiscoveryError::route(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Attachment live discovery is unavailable in this execution context",
            )
        })?;
        Some(
            refresh_attachment_discovery_for_route_over(
                store,
                runtime,
                waiters,
                lab_id,
                session_id,
                user_id,
                route,
                execution_claim_lease_ttl_seconds,
                cancellation,
            )
            .await?,
        )
    } else {
        None
    };
    if fresh
        .as_ref()
        .is_some_and(|fresh| fresh.authoring_context_id != route.authoring_context_id)
    {
        return Err(AttachmentDiscoveryError::route(
            StatusCode::CONFLICT,
            "attachment authoring context changed during live discovery refresh",
        ));
    }

    // Resolve the route again after the projection read. This validates the
    // exact binding/generation (or exact hostless geometry), immutable source,
    // and selection fence without consulting the attachment's current
    // preferred placement.
    let refreshed_live = fresh.is_some();
    let projected_live = match fresh {
        Some(fresh) => Some(fresh.discovery),
        None if read_policy == AttachmentDiscoveryReadPolicy::Fresh && !before.has_live_host => {
            None
        }
        None => match pinned_live_projection_binding(route) {
            Some(binding_id) => {
                discovery_projection::load_live_discovery_projection(store.pool(), binding_id)
                    .await
                    .map_err(AttachmentDiscoveryError::store)?
                    .map(|projection| projection.snapshot)
            }
            None => None,
        },
    };
    let inspector_catalog = if !refreshed_live && projected_live.is_some() {
        match pinned_live_projection_binding(route) {
            Some(binding_id) => {
                athena_core_control_service::store::inspector_projection::read_inspector_catalog(
                    store.pool(),
                    binding_id,
                    route.authoring_context_id,
                )
                .await
                .map_err(AttachmentDiscoveryError::store)?
                .filter(|retained| {
                    retained.is_current && Some(retained.generation) == route.connection_generation
                })
            }
            None => None,
        }
    } else {
        None
    };
    let after =
        attachments::resolve_attachment_run_source_for_route(store.pool(), lab_id, user_id, route)
            .await
            .map_err(AttachmentDiscoveryError::store)?
            .filter(|source| source.session_id == session_id)
            .filter(|source| source.selection_version == before.selection_version)
            .ok_or_else(|| {
                AttachmentDiscoveryError::route(
                    StatusCode::CONFLICT,
                    "attachment route changed during discovery inspection",
                )
            })?;

    let (mut snapshot, origin, commit_sha, availability, is_dirty) =
        if let Some(snapshot) = projected_live {
            let origin = if refreshed_live {
                AttachmentDiscoveryOrigin::LiveRefresh
            } else {
                AttachmentDiscoveryOrigin::LiveProjection
            };
            (
                snapshot,
                origin,
                after.head_sha.clone(),
                after.state.as_str(),
                after.is_dirty,
            )
        } else {
            let commit_sha = route.published_head_sha.as_deref().ok_or_else(|| {
                AttachmentDiscoveryError::route(
                    StatusCode::CONFLICT,
                    "attachment route has neither an exact live nor published discovery snapshot",
                )
            })?;
            let published = crate::code_resolution::resolve_published_discovery(
                store,
                lab_id,
                &after.repo_url,
                None,
                Some(commit_sha),
            )
            .await
            .map_err(AttachmentDiscoveryError::store)?
            .ok_or_else(|| {
                AttachmentDiscoveryError::route(
                    StatusCode::CONFLICT,
                    "attachment route has neither an exact live nor published discovery snapshot",
                )
            })?;
            (
                published.snapshot,
                AttachmentDiscoveryOrigin::PublishedSnapshot,
                Some(published.commit_sha),
                "effective_published",
                false,
            )
        };
    if origin == AttachmentDiscoveryOrigin::LiveProjection {
        snapshot.inspectors = inspector_catalog
            .as_ref()
            .map(|retained| retained.catalog.inspectors.clone())
            .unwrap_or_default();
    }
    let mut source = attachment_source_projection(
        route.attachment_id,
        after.workspace_id,
        None,
        Some(&after.repo_url),
        after.branch_name.as_deref(),
        commit_sha.as_deref(),
        is_dirty,
        availability,
        Some(&snapshot.sdk_versions),
    );
    if origin == AttachmentDiscoveryOrigin::LiveProjection {
        source["inspector_binding_id"] = serde_json::json!(route.materialization_binding_id);
        source["inspector_availability"] = serde_json::json!(match &inspector_catalog {
            Some(retained) if retained.catalog.error.is_some() => "error",
            Some(_) => "ready",
            None => "pending",
        });
        source["inspector_error"] = serde_json::json!(inspector_catalog
            .as_ref()
            .and_then(|retained| retained.catalog.error.as_ref()));
    }
    Ok(assemble_resolved_attachment_discovery(
        after, source, snapshot, origin, commit_sha,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn session_attachment_discovery_for_route(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    execution_claim_lease_ttl_seconds: i32,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    route: &athena_core_control::SessionAttachmentRoute,
    input: &Value,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    if input.get("view").and_then(Value::as_str) == Some("inspectors")
        && route.compute_endpoint_id.is_some()
        && athena_core_control_service::store::session_attachments::resolve_attachment_run_source_for_route(
            store.pool(), lab_id, user_id, route,
        )
        .await
        .map_err(discovery_store_error)?
        .is_some_and(|source| source.session_id == session_id && source.has_live_host)
    {
        return inspectors::refresh_for_route(
            store,
            runtime,
            waiters,
            lab_id,
            session_id,
            user_id,
            route,
            input,
            cancellation,
        )
        .await;
    }
    let resolved = resolve_attachment_discovery_for_route_over(
        store,
        runtime,
        Some(waiters),
        execution_claim_lease_ttl_seconds,
        lab_id,
        session_id,
        user_id,
        route,
        AttachmentDiscoveryReadPolicy::Fresh,
        cancellation,
    )
    .await
    .map_err(AttachmentDiscoveryError::into_application_error)?;
    inspection::inspect_discovery(
        &resolved.workspace_id.to_string(),
        &resolved.source,
        &resolved.snapshot,
        input,
    )
}

fn nonempty_input(input: &Value, field: &str) -> Option<String> {
    input
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn canonical_session_source_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::NotFound { .. } => route_error(StatusCode::NOT_FOUND, &error.to_string()),
        StoreError::Validation(_) => {
            route_error(StatusCode::UNPROCESSABLE_ENTITY, &error.to_string())
        }
        StoreError::Conflict(_)
        | StoreError::RunSchedulerLeaseLost
        | StoreError::TranscriptRuntimeClaimLost
        | StoreError::TurnModelSnapshotChanged
        | StoreError::InterruptPending => route_error(StatusCode::CONFLICT, &error.to_string()),
        StoreError::Forbidden(_) | StoreError::LimitExceeded { .. } => {
            route_error(StatusCode::FORBIDDEN, &error.to_string())
        }
        StoreError::CredentialDecryption | StoreError::Internal(_) | StoreError::Database(_) => {
            route_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string())
        }
    }
}

/// Canonical authenticated discovery inspection for one session tool call.
///
/// Durable turn routing identifies the actor and exact attachment surface but
/// never serves as a lasting authorization grant. Revalidate discovery access
/// before resolving either caller-owned attachment state or a lab-published
/// repository selector.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn session_discovery_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    execution_claim_lease_ttl_seconds: i32,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    user_id: Uuid,
    attachment_route: Option<&athena_core_control::SessionAttachmentRoute>,
    input: &Value,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    require_discovery_read_access(store, lab_id, user_id).await?;

    if let Some(source_id) = nonempty_input(input, "source_id") {
        let session_id = session_id.ok_or_else(|| {
            ApplicationError::known_invalid(
                "missing_tool_scope",
                "session_id",
                "Attachment discovery requires a Session",
            )
        })?;
        let source = athena_core_control_service::store::session_attachments::resolve_canonical_session_source(
            store.pool(),
            session_id,
            user_id,
            &source_id,
        )
        .await
        .map_err(canonical_session_source_error)?;
        let attachment_route = attachment_route.ok_or_else(|| {
            route_error(
                StatusCode::CONFLICT,
                "Discovery requires its durable attachment route.",
            )
        })?;
        if source.attachment_id() != attachment_route.attachment_id {
            return Err(route_error(
                StatusCode::CONFLICT,
                "Discovery source does not match its durable attachment route.",
            ));
        }
        return session_attachment_discovery_for_route(
            store,
            runtime,
            waiters,
            execution_claim_lease_ttl_seconds,
            lab_id,
            session_id,
            user_id,
            attachment_route,
            input,
            cancellation,
        )
        .await;
    }

    if attachment_route.is_some() {
        return Err(route_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Published discovery was assigned an attachment route.",
        ));
    }
    let repo_url = nonempty_input(input, "repo_url")
        .ok_or_else(|| route_error(StatusCode::UNPROCESSABLE_ENTITY, "repo_url is required"))?;
    session_published_discovery(
        store,
        lab_id,
        &repo_url,
        nonempty_input(input, "branch_name").as_deref(),
        nonempty_input(input, "commit_sha").as_deref(),
        input,
    )
    .await
}

async fn session_published_discovery(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    repo_url: &str,
    branch_name: Option<&str>,
    commit_sha: Option<&str>,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let resolved = crate::code_resolution::resolve_published_discovery(
        store,
        lab_id,
        repo_url,
        branch_name,
        commit_sha,
    )
    .await
    .map_err(discovery_store_error)?
    .ok_or_else(|| {
        route_error(
            StatusCode::NOT_FOUND,
            "published discovery snapshot was not found in this lab",
        )
    })?;
    let source = published_source_projection(
        &resolved.repo_id,
        branch_name,
        &resolved.commit_sha,
        &resolved.snapshot.sdk_versions,
    );
    inspection::inspect_discovery(&resolved.repo_id, &source, &resolved.snapshot, input)
}

async fn abandon_discovery_claim(
    store: &PgCoreControlStore,
    claimed: &athena_core_control_service::store::session_attachments::ClaimedDiscoverySurface,
) {
    if let Err(error) =
        athena_core_control_service::store::session_attachments::abandon_claimed_discovery_surface(
            store.pool(),
            claimed,
        )
        .await
    {
        tracing::warn!(
            %error,
            claim_id = %claimed.claim.id,
            attachment_id = %claimed.claim.attachment_id,
            "failed to release attachment discovery claim"
        );
    }
}

fn discovery_store_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::NotFound { .. } => route_error(StatusCode::NOT_FOUND, &error.to_string()),
        StoreError::Validation(_)
        | StoreError::Conflict(_)
        | StoreError::RunSchedulerLeaseLost
        | StoreError::TranscriptRuntimeClaimLost
        | StoreError::TurnModelSnapshotChanged
        | StoreError::InterruptPending => route_error(StatusCode::CONFLICT, &error.to_string()),
        StoreError::Forbidden(_) | StoreError::LimitExceeded { .. } => {
            route_error(StatusCode::FORBIDDEN, &error.to_string())
        }
        StoreError::CredentialDecryption | StoreError::Internal(_) | StoreError::Database(_) => {
            route_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string())
        }
    }
}

fn observed_attachment_discovery(
    claimed: &athena_core_control_service::store::session_attachments::ClaimedDiscoverySurface,
    result: ExactDiscoveryObservation,
) -> Result<
    athena_core_control_service::store::session_attachments::ObservedDiscoverySurface,
    DiscoveryRefreshFailure,
> {
    if result.target_kind != claimed.target_kind
        || result.authoring_context_id != claimed.claim.authoring_context_id
        || result.branch_name != claimed.branch_name
        || result.worktree_path != claimed.worktree_path
        || result.discovery.validate().is_err()
    {
        return Err(DiscoveryRefreshFailure::invalid_response(
            "attachment host returned discovery for a different or invalid surface",
        ));
    }
    Ok(
        athena_core_control_service::store::session_attachments::ObservedDiscoverySurface {
            target_kind: result.target_kind,
            authoring_context_id: Some(result.authoring_context_id),
            branch_name: result.branch_name,
            head_sha: result.head_sha,
            is_dirty: result.is_dirty,
            worktree_path: result.worktree_path,
            discovery: result.discovery,
        },
    )
}

/// Perform one authoritative, generation-fenced live observation and persist
/// its placement, provenance, lifecycle, and discovery facts before returning.
/// Explicit refresh never falls back to a prior projection or published snapshot.
#[derive(Debug, Clone)]
pub(crate) struct AttachmentDiscoveryRefresh {
    pub discovery: NativeDiscoverySnapshot,
    pub authoring_context_id: Uuid,
}

/// Publish-and-Run preparation waits for the exact context observed before
/// refresh. The foreground preparation path owns any publication still needed
/// after it reserves its immutable commit.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn refresh_attachment_discovery_for_preparation_with_context_over(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    expected_authoring_context_id: Uuid,
    claim_lease_ttl_seconds: i32,
    cancellation: &CancellationToken,
) -> Result<AttachmentDiscoveryRefresh, AttachmentDiscoveryError> {
    refresh_attachment_discovery_with_context_inner(
        store,
        runtime,
        waiters,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        Some(expected_authoring_context_id),
        None,
        claim_lease_ttl_seconds,
        cancellation,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn refresh_attachment_discovery_for_route_over(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    route: &athena_core_control::SessionAttachmentRoute,
    claim_lease_ttl_seconds: i32,
    cancellation: &CancellationToken,
) -> Result<AttachmentDiscoveryRefresh, AttachmentDiscoveryError> {
    refresh_attachment_discovery_with_context_inner(
        store,
        runtime,
        waiters,
        lab_id,
        session_id,
        user_id,
        route.attachment_id,
        Some(route.authoring_context_id),
        Some(route),
        claim_lease_ttl_seconds,
        cancellation,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn refresh_attachment_discovery_with_context_inner(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    expected_authoring_context_id: Option<Uuid>,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
    claim_lease_ttl_seconds: i32,
    cancellation: &CancellationToken,
) -> Result<AttachmentDiscoveryRefresh, AttachmentDiscoveryError> {
    use athena_core_control_service::store::session_attachments as att;
    let lease = chrono::Duration::seconds(i64::from(claim_lease_ttl_seconds.max(1)));
    let claimed = if let Some(route) = pinned_route {
        let authoring_context_id = expected_authoring_context_id.ok_or_else(|| {
            AttachmentDiscoveryError::route(
                StatusCode::INTERNAL_SERVER_ERROR,
                "pinned discovery route omitted its authoring context",
            )
        })?;
        debug_assert_eq!(attachment_id, route.attachment_id);
        debug_assert_eq!(authoring_context_id, route.authoring_context_id);
        let materialization_binding_id = route.materialization_binding_id.ok_or_else(|| {
            AttachmentDiscoveryError::route(
                StatusCode::CONFLICT,
                "pinned discovery route has no materialization binding",
            )
        })?;
        let compute_endpoint_id = route.compute_endpoint_id.ok_or_else(|| {
            AttachmentDiscoveryError::route(
                StatusCode::CONFLICT,
                "pinned discovery route has no compute endpoint",
            )
        })?;
        let connection_generation = route.connection_generation.ok_or_else(|| {
            AttachmentDiscoveryError::route(
                StatusCode::CONFLICT,
                "pinned discovery route has no connection generation",
            )
        })?;
        match att::claim_or_follow_visible_pinned_discovery_surface(
            store.pool(),
            store.authorization(),
            lab_id,
            session_id,
            user_id,
            attachment_id,
            authoring_context_id,
            materialization_binding_id,
            compute_endpoint_id,
            connection_generation,
            lease,
            cancellation,
        )
        .await
        .map_err(AttachmentDiscoveryError::store)?
        {
            att::PinnedDiscoveryAdmission::Claimed(claimed) => claimed,
            att::PinnedDiscoveryAdmission::Followed(discovery) => {
                if cancellation.is_cancelled() {
                    return Err(AttachmentDiscoveryError::interrupted());
                }
                return Ok(AttachmentDiscoveryRefresh {
                    discovery,
                    authoring_context_id,
                });
            }
        }
    } else {
        match expected_authoring_context_id {
            Some(authoring_context_id) => {
                att::wait_claim_visible_discovery_surface_for_context(
                    store.pool(),
                    store.authorization(),
                    lab_id,
                    session_id,
                    user_id,
                    attachment_id,
                    authoring_context_id,
                    lease,
                    cancellation,
                )
                .await
            }
            None => {
                att::claim_visible_discovery_surface(
                    store.pool(),
                    store.authorization(),
                    lab_id,
                    session_id,
                    user_id,
                    attachment_id,
                    lease,
                )
                .await
            }
        }
        .map_err(AttachmentDiscoveryError::store)?
    };
    // Cancellation starts owning cleanup only after this operation has the
    // exact claim token. A followed refresh belongs to its original caller and
    // must never be released here.
    if cancellation.is_cancelled() {
        abandon_discovery_claim(store, &claimed).await;
        return Err(AttachmentDiscoveryError::interrupted());
    }
    if let Some(route) = pinned_route {
        let geometry_matches = route.materialization_binding_id
            == Some(claimed.materialization_binding_id)
            && route.compute_endpoint_id == Some(claimed.compute_endpoint_id)
            && route.connection_generation == Some(claimed.connection_generation)
            && route.target_kind.as_deref() == Some(claimed.target_kind.as_str())
            && route.worktree_path.as_deref() == Some(claimed.worktree_path.as_str());
        if !geometry_matches {
            abandon_discovery_claim(store, &claimed).await;
            return Err(AttachmentDiscoveryError::route(
                StatusCode::CONFLICT,
                "pinned discovery materialization changed before execution",
            ));
        }
    }

    let connection_generation = match u64::try_from(claimed.connection_generation)
        .map_err(|_| ())
        .and_then(|generation| {
            athena_runtime_plane::ComputeEndpointConnectionGeneration::new(generation)
                .map_err(|_| ())
        }) {
        Ok(connection_generation) => connection_generation,
        Err(()) => {
            abandon_discovery_claim(store, &claimed).await;
            return Err(AttachmentDiscoveryError::route(
                StatusCode::CONFLICT,
                "attachment discovery daemon generation is invalid",
            ));
        }
    };
    let target = ExactDiscoveryTarget {
        materialization: MaterializationFence {
            workspace_id: claimed.workspace_id.to_string(),
            authoring_context_id: claimed.claim.authoring_context_id.to_string(),
            context_materialization_binding_id: claimed.materialization_binding_id.to_string(),
            branch_name: claimed.branch_name.clone(),
        },
        target_kind: claimed.target_kind.clone(),
        materialized_path: claimed.worktree_path.clone(),
    };
    let command_scope = format!(
        "attachment-discovery:{}:{}",
        claimed.claim.id, claimed.claim.claim_token
    );
    let stop = cancellation.child_token();
    let scan = discover_exact_materialization(
        runtime,
        waiters,
        claimed.compute_endpoint_id,
        connection_generation,
        target,
        &command_scope,
        &stop,
    );
    tokio::pin!(scan);
    let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(
        (claim_lease_ttl_seconds.max(1) as u64 / 3).max(1),
    ));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.tick().await;
    let scan_result = loop {
        tokio::select! {
            result = &mut scan => break result,
            _ = heartbeat.tick() => {
                if let Err(error) = athena_core_control_service::store::session_attachment_mutations::renew_attachment_mutation_claim(
                    store.pool(), claimed.claim, lease,
                ).await {
                    stop.cancel();
                    let _ = scan.await;
                    abandon_discovery_claim(store, &claimed).await;
                    return Err(AttachmentDiscoveryError::store(error));
                }
            }
        }
    };
    let result = match scan_result {
        Ok(result) => result,
        Err(error) => {
            abandon_discovery_claim(store, &claimed).await;
            return Err(AttachmentDiscoveryError::refresh(error));
        }
    };
    if cancellation.is_cancelled() {
        abandon_discovery_claim(store, &claimed).await;
        return Err(AttachmentDiscoveryError::interrupted());
    }
    let observed = match observed_attachment_discovery(&claimed, result) {
        Ok(observed) => observed,
        Err(failure) => {
            abandon_discovery_claim(store, &claimed).await;
            return Err(AttachmentDiscoveryError::refresh(failure));
        }
    };
    let discovery = observed.discovery.clone();
    if let Err(error) =
        att::persist_claimed_discovery_observation(store.pool(), &claimed, observed).await
    {
        abandon_discovery_claim(store, &claimed).await;
        return Err(AttachmentDiscoveryError::store(error));
    }
    refresh_coordinator::publish_authoring_context_projection_updated(
        store,
        runtime,
        claimed.lab_id,
        claimed.claim.authoring_context_id,
    )
    .await;
    Ok(AttachmentDiscoveryRefresh {
        discovery,
        authoring_context_id: claimed.claim.authoring_context_id,
    })
}

/// Load the independently owned inspector projection without preparing a checkout or building.
async fn load_attachment_source_row(
    store: &PgCoreControlStore,
    projection: athena_core_control_service::store::session_attachments::SessionAttachmentDiscoveryProjectionRow,
    fresh: Option<AttachmentDiscoveryRefresh>,
) -> Result<SourceRow, ApplicationError> {
    let inspectors = match projection
        .materialization_binding_id
        .filter(|_| projection.binding_is_in_current_policy)
    {
        Some(binding_id) => {
            athena_core_control_service::store::inspector_projection::read_inspector_catalog(
                store.pool(),
                binding_id,
                projection.effective_authoring_context_id,
            )
            .await
            .map_err(discovery_store_error)?
        }
        None => None,
    };
    attachment_source_row(projection, fresh, inspectors)
}

/// Build one attachment source from its durable state and discovery projection.
fn attachment_source_row(
    projection: athena_core_control_service::store::session_attachments::SessionAttachmentDiscoveryProjectionRow,
    fresh: Option<AttachmentDiscoveryRefresh>,
    inspector_catalog: Option<
        athena_core_control_service::store::inspector_projection::RetainedInspectorCatalog,
    >,
) -> Result<SourceRow, ApplicationError> {
    let effective_context_id = projection.effective_authoring_context_id;
    if fresh
        .as_ref()
        .is_some_and(|fresh| effective_context_id != fresh.authoring_context_id)
    {
        return Err(route_error(
            StatusCode::CONFLICT,
            "attachment authoring context changed during live discovery refresh",
        ));
    }

    let mut availability = projection.state.clone();
    let branch_name = projection
        .branch_name
        .as_deref()
        .or(projection.seed_branch_name.as_deref())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("main")
        .to_string();
    let mut commit_sha = projection.head_sha.clone();
    let mut is_dirty = projection.state == "dirty" || projection.is_dirty;

    let live_binding = projection
        .materialization_binding_id
        .zip(projection.host_compute_endpoint_id);
    let live_snapshot = match fresh {
        Some(fresh) => Some(fresh.discovery),
        None => live_binding
            .and(projection.live_payload.clone())
            .map(|payload| decode_stored_discovery_snapshot(payload, "live discovery projection"))
            .transpose()?,
    };

    let mut presentation_issues = Vec::new();
    let mut snapshot = match projection.state.as_str() {
        "host_unavailable" => live_snapshot,
        "error" => live_snapshot.or_else(|| {
            presentation_issues.push(attachment_error_issue(
                "Session attachment initialization failed.",
            ));
            None
        }),
        "pending_initialization" => live_snapshot.or_else(|| {
            let message = projection
                .seed_branch_name
                .as_deref()
                .map(str::trim)
                .filter(|branch| !branch.is_empty())
                .map(|branch| {
                    format!(
                        "Session attachment is pending initialization. It will initialize \
                             from '{branch}' when a daemon connects."
                    )
                })
                .unwrap_or_else(|| {
                    "Session attachment is pending initialization until a daemon connects."
                        .to_string()
                });
            presentation_issues.push(attachment_error_issue(message));
            None
        }),
        _ => live_snapshot,
    };

    if projection.uses_published_snapshot(snapshot.is_some()) {
        if let Some(snapshot_payload) = projection.published_snapshot_payload.clone() {
            availability = "effective_published".to_string();
            snapshot = Some(decode_stored_discovery_snapshot(
                snapshot_payload,
                "published discovery snapshot",
            )?);
            presentation_issues.clear();
            commit_sha = projection.published_snapshot_sha.clone();
            is_dirty = false;
        }
    } else if (snapshot.is_none() || projection.state == "host_unavailable")
        && projection.head_sha == projection.published_head_sha
        && projection.head_sha.is_some()
    {
        is_dirty = false;
    }
    if snapshot.is_none() && projection.state == "host_unavailable" {
        presentation_issues.push(attachment_host_unavailable_issue());
    } else if snapshot.is_none() && projection.has_live_host {
        availability = "pending_initialization".to_string();
    }

    let mut source = attachment_source_projection(
        projection.attachment_id,
        projection.workspace_id,
        Some(&projection.workspace_name),
        projection.workspace_repo_url.as_deref(),
        Some(&branch_name),
        commit_sha.as_deref(),
        is_dirty,
        &availability,
        snapshot.as_ref().map(|snapshot| &snapshot.sdk_versions),
    );
    let binding_id = projection
        .materialization_binding_id
        .filter(|_| projection.binding_is_in_current_policy);
    source["inspector_binding_id"] = serde_json::json!(binding_id);
    source["inspector_availability"] = serde_json::json!(match inspector_catalog.as_ref() {
        Some(observation) if binding_id.is_some() => {
            if observation.catalog.error.is_some() {
                "error"
            } else {
                "ready"
            }
        }
        _ if binding_id.is_some() && projection.has_live_host => "pending",
        _ => "unavailable",
    });
    source["inspector_error"] = serde_json::json!(inspector_catalog
        .as_ref()
        .and_then(|observation| observation.catalog.error.as_deref()));
    let inspectors = if binding_id.is_some() {
        inspector_catalog
            .map(|observation| observation.catalog.inspectors)
            .unwrap_or_default()
    } else if availability == "effective_published" {
        snapshot
            .as_ref()
            .map(|snapshot| snapshot.inspectors.clone())
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Ok(SourceRow {
        inspectors,
        source,
        snapshot,
        presentation_issues,
    })
}

fn decode_stored_discovery_snapshot(
    payload: Value,
    scope: &str,
) -> Result<NativeDiscoverySnapshot, ApplicationError> {
    NativeDiscoverySnapshot::from_storage_json(&payload).map_err(|error| {
        tracing::error!(scope, %error, "stored discovery projection failed admission");
        route_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "stored discovery projection is invalid",
        )
    })
}

#[cfg(test)]
mod route_tests;

mod attachment_snapshots;
use attachment_snapshots::{attachment_error_issue, attachment_host_unavailable_issue};
