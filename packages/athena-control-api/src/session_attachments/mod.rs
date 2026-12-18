//! Native session-attachment reads: the per-session attachment list over
//! the spine's store layer — the sessions family's first native route.

use crate::ApplicationError;

use athena_core_control_service::store::{
    session_attachments as store, PgCoreControlStore, StoreError,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{get, put},
    Json, Router,
};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};

mod membership;
mod selection;
pub(crate) use membership::{delete_session_attachment_for_caller, DeleteSessionAttachmentCommand};
pub(crate) use selection::{select_attachment_branch_for_user, SelectAttachmentBranchCommand};

pub const MODULE_OWNER: &str = "session attachment reads";
const RUN_PREPARATION_LEASE_SECONDS: i64 = 30;

#[derive(Clone)]
struct AttachmentsState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: athena_runtime_plane_service::state::RuntimePlaneState,
    waiters: crate::endpoint_transport::EndpointResponseWaiters,
    application: crate::session_api::SessionApplication,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyQuery {}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectAttachmentBranchBody {
    branch_name: String,
    expected_version: i32,
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: athena_runtime_plane_service::state::RuntimePlaneState,
    waiters: crate::endpoint_transport::EndpointResponseWaiters,
    application: crate::session_api::SessionApplication,
) -> Router {
    let state = AttachmentsState {
        store,
        auth,
        runtime,
        waiters,
        application,
    };
    Router::new()
        .route(
            "/api/labs/:lab_id/session-attachments",
            get(list_lab_session_attachments),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/attachments",
            get(list_session_attachments).post(membership::add_session_repos_adapter),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/attachments/:attachment_id",
            axum::routing::delete(membership::delete_session_attachment),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/attachments/:attachment_id/selection",
            put(select_attachment_branch),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/attachments/:attachment_id/publish",
            axum::routing::post(publish_attachment),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/attachments/:attachment_id/reconcile",
            axum::routing::post(reconcile_attachment),
        )
        .with_state(state)
}

/// Lists every active caller-owned attachment in the lab with its runtime
/// projection.
async fn list_lab_session_attachments(
    State(state): State<AttachmentsState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(_query): crate::ApiQuery<EmptyQuery>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    let pool = state.store.pool();
    let db_err =
        |error: sqlx::Error| app_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string());
    athena_core_control_service::store::lab_access::require_lab_access(
        pool,
        state.store.authorization(),
        lab_id,
        user.user_id,
        athena_core_control::LabAction::ViewAttachments,
    )
    .await
    .map_err(store_error)?;
    // Shared active sessions in final display order.
    let sessions: Vec<(Uuid, Option<String>, chrono::DateTime<chrono::Utc>)> = sqlx::query!(
        "SELECT id, title, created_at FROM athena_sessions \
         WHERE lab_id = $1 \
           AND visible \
           AND archived_at IS NULL AND archive_operation_id IS NULL \
         ORDER BY created_at ASC, id ASC",
        lab_id,
    )
    .fetch_all(pool)
    .await
    .map_err(db_err)?
    .into_iter()
    .map(|row| (row.id, Some(row.title), row.created_at))
    .collect();

    let mut rows = Vec::new();
    for (session_id, title, created_at) in sessions {
        let statuses: Vec<String> = sqlx::query_scalar!(
            "SELECT status FROM session_transcripts \
             WHERE session_id = $1 AND user_id = $2 AND visible AND ended_at IS NULL",
            session_id,
            user.user_id,
        )
        .fetch_all(pool)
        .await
        .map_err(db_err)?;
        let session_status = athena_core_control::session_directives::session_activity_status(
            statuses.iter().map(String::as_str),
        );
        let attachments = store::list_session_attachments(pool, session_id, user.user_id)
            .await
            .map_err(store_error)?;
        for attachment in attachments {
            if let Some(mut payload) =
                store::attachment_projection_payload(pool, attachment.id, user.user_id)
                    .await
                    .map_err(store_error)?
            {
                if let Some(object) = payload.as_object_mut() {
                    object.insert("session_id".to_string(), json!(session_id.to_string()));
                    object.insert("session_title".to_string(), json!(title));
                    object.insert("session_status".to_string(), json!(session_status));
                    object.insert(
                        "session_created_at".to_string(),
                        json!(created_at.to_rfc3339()),
                    );
                }
                rows.push(payload);
            }
        }
    }
    Ok(Json(json!(rows)))
}

fn app_error(status: StatusCode, detail: String) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn store_error(error: StoreError) -> ApplicationError {
    crate::session_api::lifecycle_store_error(error)
}

fn dispatched_store_error(error: StoreError) -> ApplicationError {
    let outcome_unknown = matches!(error, StoreError::Internal(_) | StoreError::Database(_));
    let error = store_error(error);
    if outcome_unknown {
        error.with_certainty(athena_core_control::FailureCertainty::Unknown)
    } else {
        error
    }
}

async fn require_attachment_mutation_role(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<(), ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageAttachments,
    )
    .await
    .map_err(store_error)?;
    Ok(())
}

async fn require_attachment_read_role(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<(), ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewAttachments,
    )
    .await
    .map_err(store_error)?;
    Ok(())
}

fn postcommit_selection_payload(
    committed_payload: Value,
    refreshed_payload: Option<Value>,
) -> Value {
    let Some(refreshed_payload) = refreshed_payload else {
        return committed_payload;
    };
    let same_attachment =
        refreshed_payload.get("attachment_id") == committed_payload.get("attachment_id");
    let same_branch = refreshed_payload.get("branch_name") == committed_payload.get("branch_name");
    let committed_version = committed_payload.get("version").and_then(Value::as_i64);
    let refreshed_version = refreshed_payload.get("version").and_then(Value::as_i64);
    if same_attachment
        && same_branch
        && matches!(
            (committed_version, refreshed_version),
            (Some(committed), Some(refreshed)) if refreshed >= committed
        )
    {
        refreshed_payload
    } else {
        committed_payload
    }
}

async fn select_attachment_branch(
    State(state): State<AttachmentsState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, attachment_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<SelectAttachmentBranchBody>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    select_attachment_branch_for_user(
        &state.store,
        &state.runtime,
        &state.waiters,
        user.user_id,
        SelectAttachmentBranchCommand {
            lab_id,
            session_id,
            attachment_id,
            branch_name: body.branch_name,
            expected_version: body.expected_version,
        },
    )
    .await
    .map(Json)
}

async fn list_session_attachments(
    State(state): State<AttachmentsState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiQuery(_query): crate::ApiQuery<EmptyQuery>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    require_attachment_read_role(&state.store, lab_id, user.user_id).await?;
    let visible =
        store::visible_session(state.store.pool(), lab_id, session_id, user.user_id, false)
            .await
            .map_err(store_error)?;
    if visible.is_none() {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Session not found".to_string(),
        ));
    }
    let attachments = store::list_session_attachments(state.store.pool(), session_id, user.user_id)
        .await
        .map_err(store_error)?;
    let mut payloads = Vec::with_capacity(attachments.len());
    for attachment in attachments {
        if let Some(payload) =
            store::attachment_projection_payload(state.store.pool(), attachment.id, user.user_id)
                .await
                .map_err(store_error)?
        {
            payloads.push(payload);
        }
    }
    Ok(Json(json!(payloads)))
}

// ---------------------------------------------------------------------------
// (2c): the commit command — the quartet's first, assembled entirely from
// landed pieces: guards, the surface, the protocol payloads, the daemon
// round-trip, the interpretation, and the projection.
// ---------------------------------------------------------------------------

use athena_proto::runtime::endpoint::v1::{
    endpoint_command, GetMaterializationStatusCommand, MaterializationFence,
};
use athena_runtime_plane::{
    materialization_tool_parameters_decision, MaterializationToolParametersSelection,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use serde_json::Map;

use crate::claimed_mutation_target::{
    resolve_claimed_durable_preferred_target, resolve_claimed_pinned_target, ClaimedMutationTarget,
    PinnedBindingGeometry,
};

const AUTO_COMMIT_MESSAGE: &str = "Athena session checkpoint";

#[derive(Clone)]
struct CommandsState {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    waiters: crate::endpoint_transport::EndpointResponseWaiters,
}

#[derive(Clone)]
struct CommandsHttpState {
    auth: AuthConfig,
    commands: CommandsState,
    worker_gateway: crate::runtime::RuntimeWorkerGateway,
}

/// Application dependencies for one claimed attachment repository mutation.
/// Authentication remains at the HTTP boundary; internal orchestrators pass
/// the already-authenticated user id through the same ownership checks and
/// mutation pipeline as the public handlers.
#[derive(Clone)]
pub(crate) struct AttachmentRepoApplication {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    waiters: crate::endpoint_transport::EndpointResponseWaiters,
}

impl AttachmentRepoApplication {
    fn schedule_discovery_refresh(&self, authoring_context_id: Uuid, compute_endpoint_id: Uuid) {
        crate::discovery::schedule_discovery_refresh(
            crate::discovery::DiscoveryRefreshState {
                store: self.store.clone(),
                runtime: self.runtime.clone(),
                waiters: self.waiters.clone(),
            },
            authoring_context_id,
            compute_endpoint_id,
        );
    }
}

async fn read_claimed_attachment_source(
    store: &PgCoreControlStore,
    target: &ClaimedMutationTarget,
) -> Result<store::ClaimedAttachmentSource, ApplicationError> {
    let mut tx = store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let source = store::read_claimed_attachment_source_tx(
        &mut tx,
        target.claim.attachment_id,
        target.claim.user_id,
        target.claim.authoring_context_id,
    )
    .await
    .map_err(store_error)?;
    tx.commit()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    Ok(source)
}

/// Observe and persist the exact claimed surface after a daemon-backed
/// authoring mutation succeeds. The mutation claim remains active throughout
/// the status round trip and durable write, so provenance cannot be attached
/// to a different selection, placement, or worktree.
async fn observe_claimed_attachment_mutation(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    target: &ClaimedMutationTarget,
    cancellation_before_response: Option<&tokio_util::sync::CancellationToken>,
) -> Result<(), ApplicationError> {
    let source = read_claimed_attachment_source(store, target).await?;
    let branch_name = source.branch_name.trim();
    if branch_name.is_empty() {
        return Err(app_error(
            StatusCode::CONFLICT,
            "Claimed attachment surface has no canonical branch.".to_string(),
        ));
    }
    let branch_name = branch_name.to_string();
    let connection_generation = runtime
        .endpoints
        .snapshot()
        .map_err(|_| {
            app_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "endpoint registry poisoned".to_string(),
            )
        })?
        .snapshot(target.compute_endpoint_id)
        .filter(|snapshot| {
            snapshot.lab_id == target.access.lab_id
                && snapshot.workspace_ids.contains(&target.access.workspace_id)
        })
        .map(|snapshot| snapshot.connection_generation)
        .ok_or_else(|| {
            app_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Claimed attachment host is no longer connected.".to_string(),
            )
        })?;
    let materialization_binding_id = target.materialization_binding_id;
    let materialization = MaterializationFence {
        workspace_id: target.access.workspace_id.to_string(),
        authoring_context_id: target.claim.authoring_context_id.to_string(),
        context_materialization_binding_id: materialization_binding_id.to_string(),
        branch_name: branch_name.clone(),
    };
    let expected_worktree_path = target
        .surface
        .worktree_path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Claimed attachment surface has no materialized path.".to_owned(),
            )
        })?;
    let request =
        endpoint_command::Payload::GetMaterializationStatus(GetMaterializationStatusCommand {
            materialization: Some(materialization),
            expected_path: expected_worktree_path.to_owned(),
        });
    let exact_target = crate::materialization_io::ExactMaterializationTarget {
        workspace_id: target.access.workspace_id,
        repo_surface_kind: target.surface.target_kind,
        authoring_context_id: target.claim.authoring_context_id,
        materialization_binding_id,
        branch_name: &branch_name,
        expected_worktree_path: Some(expected_worktree_path),
    };
    let command_id = crate::endpoint_transport::endpoint_command_id(
        target.compute_endpoint_id,
        &format!(
            "attachment-observation:{}:{}",
            target.claim.id, target.claim.claim_token
        ),
    );
    let response = crate::workspaces_control::endpoint_read_round_trip_on_generation(
        runtime,
        waiters,
        target.compute_endpoint_id,
        connection_generation,
        command_id,
        request,
        std::time::Duration::from_secs(30),
    );
    tokio::pin!(response);
    let response = match cancellation_before_response {
        Some(cancellation) => tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                return Err(crate::tool_application::interrupted_error());
            }
            response = &mut response => response?,
        },
        None => response.await?,
    };
    let observation =
        crate::materialization_io::validate_typed_status_response(response, exact_target).map_err(
            |error| {
                app_error(
                    StatusCode::BAD_GATEWAY,
                    format!("Attachment host returned invalid materialization status: {error:?}"),
                )
            },
        )?;
    let durable_connection_generation =
        i64::try_from(connection_generation.get()).map_err(|_| {
            app_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "attachment daemon generation exceeds the durable range".to_string(),
            )
        })?;
    if target.surface.connection_generation != Some(durable_connection_generation) {
        return Err(app_error(
            StatusCode::CONFLICT,
            "Claimed attachment connection generation changed before observation.".to_string(),
        ));
    }
    let expected_context = Some(target.claim.authoring_context_id);
    store::persist_claimed_materialization_observation(
        store.pool(),
        &store::ClaimedLiveObservationSurface {
            claim: target.claim,
            lab_id: target.access.lab_id,
            workspace_id: target.access.workspace_id,
            repo_id: source.repo_id,
            branch_name: branch_name.clone(),
            target_kind: target.surface.target_kind.to_string(),
            materialization_binding_id: target.materialization_binding_id,
            compute_endpoint_id: target.compute_endpoint_id,
            connection_generation: durable_connection_generation,
        },
        store::ObservedMaterializationSurface {
            target_kind: target.surface.target_kind.to_string(),
            authoring_context_id: expected_context,
            branch_name,
            head_sha: observation.head_sha,
            is_dirty: observation.is_dirty,
            worktree_path: observation.worktree_path,
        },
    )
    .await
    .map_err(dispatched_store_error)?;
    Ok(())
}

async fn abandon_claim_if_interrupted(
    pool: &sqlx::PgPool,
    claim: athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<(), ApplicationError> {
    if !cancellation.is_cancelled() {
        return Ok(());
    }
    athena_core_control_service::store::session_attachment_mutations::abandon_attachment_mutation_claim(
        pool,
        claim,
    )
    .await
    .map_err(store_error)?;
    Err(crate::tool_application::interrupted_error())
}

fn schedule_claimed_attachment_discovery(
    application: &AttachmentRepoApplication,
    target: &ClaimedMutationTarget,
) {
    application.schedule_discovery_refresh(
        target.claim.authoring_context_id,
        target.compute_endpoint_id,
    );
}

pub(crate) fn attachment_repo_application(
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    waiters: crate::endpoint_transport::EndpointResponseWaiters,
) -> AttachmentRepoApplication {
    AttachmentRepoApplication {
        store,
        runtime,
        waiters,
    }
}

pub fn command_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    waiters: crate::endpoint_transport::EndpointResponseWaiters,
    worker_gateway: crate::runtime::RuntimeWorkerGateway,
) -> Router {
    let commands = CommandsState {
        store,
        runtime,
        waiters,
    };
    Router::new()
        .route(
            "/api/labs/:lab_id/sessions/:session_id",
            axum::routing::delete(delete_session),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/prepare",
            axum::routing::post(prepare_session),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/attachments/:attachment_id/commit",
            axum::routing::post(commit_attachment),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/attachments/:attachment_id/placement",
            axum::routing::post(place_attachment),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/compute-endpoints",
            axum::routing::get(list_session_daemons),
        )
        .with_state(CommandsHttpState {
            auth,
            commands,
            worker_gateway,
        })
}

mod intake;
mod repo_tools;
mod session_delete;
mod session_tools;
pub use intake::intake_routes;
#[cfg(test)]
pub(crate) use repo_tools::list_session_daemons_for_user;
pub(crate) use repo_tools::{
    apply_attachment_patch_for_user, commit_attachment_for_preparing_run,
    commit_attachment_for_route, session_daemon_page_for_user,
};
use repo_tools::{commit_attachment, list_session_daemons};
use session_delete::delete_session;
pub(crate) use session_tools::execute_session_repo_tool_for_user;

// ---------------------------------------------------------------------------
// Publish, reconcile, and explicit actor-scoped placement.
// ---------------------------------------------------------------------------

/// The shared preamble: guards + surface + host daemon.
mod publication;
pub(crate) use publication::{
    abandon_prepared_attachment_publication, finalize_prepared_attachment_run,
    publish_attachment_for_preparing_run, publish_session_repo_for_principal,
    reconcile_session_repo_for_principal, run_claimed_publication_operation_for_route,
    schedule_prepared_attachment_discovery, PreparedAttachmentPublication,
};
use publication::{
    claim_command_mutation, command_reply, command_target_for_user, publish_attachment,
    reconcile_attachment, ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS,
};
#[cfg(test)]
use publication::{
    claimed_recovery_ensure_request, publication_recovery_head, recovery_ensure_failure,
    PublicationProbeFailure,
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishAttachmentBody {
    expected_selection_version: i32,
    expected_published_head_sha: Option<String>,
    #[serde(default)]
    upload_code_bundle: bool,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReconcileAttachmentBody {
    expected_selection_version: i32,
    mode: crate::session_api::SessionRepoReconcileMode,
    expected_remote_head_sha: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum AttachmentPlacementStrategyBody {
    Adopt,
    ReuseExisting,
    Portable,
    PublishedHead,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ComputeEndpointPlacementBody {
    compute_endpoint_id: Uuid,
    strategy: AttachmentPlacementStrategyBody,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PrepareSessionBody {}

#[cfg(test)]
mod request_contract_tests {
    use super::*;

    #[test]
    fn committed_selection_survives_an_archived_or_retargeted_refresh() {
        let committed = json!({
            "attachment_id": Uuid::new_v4().to_string(),
            "branch_name": "feature/a",
            "version": 2,
            "state": "pending_initialization",
        });
        assert_eq!(
            postcommit_selection_payload(committed.clone(), None),
            committed
        );

        let mut retargeted = committed.clone();
        retargeted["branch_name"] = json!("feature/b");
        retargeted["version"] = json!(3);
        assert_eq!(
            postcommit_selection_payload(committed.clone(), Some(retargeted)),
            committed
        );

        let mut refreshed = committed.clone();
        refreshed["version"] = json!(3);
        refreshed["state"] = json!("ready");
        assert_eq!(
            postcommit_selection_payload(committed, Some(refreshed.clone())),
            refreshed
        );
    }

    fn claimed_surface(operation: store::PublicationOperation) -> store::ClaimedPublicationSurface {
        store::ClaimedPublicationSurface {
            claim: athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim {
                id: Uuid::new_v4(),
                claim_token: Uuid::new_v4(),
                session_id: Uuid::new_v4(),
                attachment_id: Uuid::new_v4(),
                user_id: Uuid::new_v4(),
                authoring_context_id: Uuid::new_v4(),
            },
            operation,
            lab_id: Uuid::new_v4(),
            workspace_id: Uuid::new_v4(),
            repo_id: "repo-one".to_string(),
            branch_name: "session/one".to_string(),
            target_kind: "managed_worktree".to_string(),
            materialization_binding_id: Uuid::new_v4(),
            compute_endpoint_id: Uuid::new_v4(),
            connection_generation: 1,
            worktree_path: Some("/tmp/context-one".to_string()),
            canonical_remote_name: "origin".to_string(),
            head_sha: Some("a".repeat(40)),
            is_dirty: false,
            published_head_sha: Some("b".repeat(40)),
        }
    }

    #[test]
    fn compute_endpoint_placement_requires_an_exact_strategy() {
        let compute_endpoint_id = Uuid::new_v4();
        let body: ComputeEndpointPlacementBody = serde_json::from_value(serde_json::json!({
            "compute_endpoint_id": compute_endpoint_id,
            "strategy": "portable",
        }))
        .expect("exact placement request contract");

        assert_eq!(body.compute_endpoint_id, compute_endpoint_id);
        assert!(matches!(
            body.strategy,
            AttachmentPlacementStrategyBody::Portable
        ));
        assert!(
            serde_json::from_value::<ComputeEndpointPlacementBody>(serde_json::json!({
                "daemon_id": compute_endpoint_id,
                "strategy": "portable",
            }))
            .is_err()
        );
    }

    #[test]
    fn missing_worktree_recovery_uses_the_claimed_surface_and_exact_decided_head() {
        use store::surface_availability::{
            SurfaceAvailabilityDecision, SurfaceFacts, SurfaceLifecycle,
        };

        let claimed = claimed_surface(store::PublicationOperation::Reconcile);
        let availability = SurfaceAvailabilityDecision::derive(SurfaceFacts {
            lifecycle: SurfaceLifecycle::Diverged,
            preparation_failed: false,
            worktree_path: claimed.worktree_path.clone(),
            branch_name: Some(claimed.branch_name.clone()),
            attachment_seed_branch_name: Some("main".to_string()),
            initial_seed_commit_sha: None,
            default_branch_name: "main".to_string(),
            head_sha: claimed.head_sha.clone(),
            published_head_sha: claimed.published_head_sha.clone(),
            is_dirty: false,
        });
        let head = publication_recovery_head(&claimed, &availability)
            .expect("reconcile decision owns the recovery head");
        assert_eq!(Some(head.as_str()), claimed.head_sha.as_deref());

        let request =
            claimed_recovery_ensure_request(&claimed, &head).expect("canonical ensure request");
        let endpoint_command::Payload::EnsureMaterialization(request) = request else {
            panic!("recovery must issue EnsureMaterialization");
        };
        let materialization = request
            .materialization
            .expect("recovery request has exact materialization fence");
        assert_eq!(
            materialization.workspace_id,
            claimed.workspace_id.to_string()
        );
        assert_eq!(
            materialization.authoring_context_id,
            claimed.claim.authoring_context_id.to_string()
        );
        assert_eq!(
            materialization.context_materialization_binding_id,
            claimed.materialization_binding_id.to_string()
        );
        assert_eq!(materialization.branch_name, "session/one");
        assert_eq!(
            Some(request.commit_sha.as_str()),
            claimed.head_sha.as_deref()
        );
        assert_eq!(request.requested_path.as_deref(), Some("/tmp/context-one"));
    }

    #[test]
    fn publication_status_and_recovery_require_the_claimed_worktree_path() {
        use athena_proto::runtime::endpoint::v1::{
            command_result, CommandResult, MaterializationResult,
        };

        let claimed = claimed_surface(store::PublicationOperation::Publish);
        let materialization = MaterializationFence {
            workspace_id: claimed.workspace_id.to_string(),
            authoring_context_id: claimed.claim.authoring_context_id.to_string(),
            context_materialization_binding_id: claimed.materialization_binding_id.to_string(),
            branch_name: claimed.branch_name.clone(),
        };
        let exact = CommandResult {
            fence: None,
            command_id: "recovery".to_string(),
            result_id: "result".to_string(),
            outcome: Some(command_result::Outcome::Materialization(
                MaterializationResult {
                    materialization: Some(materialization.clone()),
                    materialized_path: "/tmp/context-one".to_string(),
                    head_sha: claimed.head_sha.clone(),
                    is_dirty: false,
                },
            )),
        };
        publication::validate_recovery_ensure_result(
            exact,
            &claimed,
            claimed.head_sha.as_deref().expect("claimed head"),
        )
        .expect("recovery kept the claimed path");

        let retargeted = CommandResult {
            fence: None,
            command_id: "recovery".to_string(),
            result_id: "result".to_string(),
            outcome: Some(command_result::Outcome::Materialization(
                MaterializationResult {
                    materialization: Some(materialization),
                    materialized_path: "/tmp/another-context".to_string(),
                    head_sha: claimed.head_sha.clone(),
                    is_dirty: false,
                },
            )),
        };
        assert!(
            publication::validate_recovery_ensure_result(
                retargeted,
                &claimed,
                claimed.head_sha.as_deref().expect("claimed head"),
            )
            .is_err(),
            "publication recovery cannot retarget the claimed binding"
        );
    }

    #[test]
    fn recovery_releases_proven_no_mutation_conflicts_but_preserves_ambiguous_timeouts() {
        use athena_proto::common::v1::{Failure, FailureCertainty, FailureKind};

        let existing = Failure {
            code: "existing_worktree_conflict".to_string(),
            message: "existing slot differs".to_string(),
            retryable: false,
            kind: FailureKind::Conflict as i32,
            certainty: FailureCertainty::Known as i32,
        };
        match recovery_ensure_failure(existing.clone()) {
            PublicationProbeFailure::ReleaseClaim(response) => {
                assert_eq!(response.status(), StatusCode::CONFLICT);
                assert_eq!(
                    response.failure,
                    crate::application_error::decode_protocol_failure(existing).unwrap()
                );
            }
            PublicationProbeFailure::PreserveClaim(_) => {
                panic!("an explicit existing-worktree conflict proves ensure did not mutate")
            }
        }

        for code in ["request_timeout", "git_commit_outcome_unknown"] {
            let unknown = Failure {
                code: code.to_string(),
                message: "outcome unknown".to_string(),
                retryable: true,
                kind: FailureKind::Unavailable as i32,
                certainty: FailureCertainty::Unknown as i32,
            };
            match recovery_ensure_failure(unknown.clone()) {
                PublicationProbeFailure::PreserveClaim(response) => {
                    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
                    assert_eq!(
                        response.failure,
                        crate::application_error::decode_protocol_failure(unknown).unwrap()
                    );
                }
                PublicationProbeFailure::ReleaseClaim(_) => {
                    panic!("an ambiguous ensure outcome must keep the bounded claim")
                }
            }
        }
    }
}

mod placement;
pub(crate) use placement::prepare_session_attachments_for_user;
pub(crate) use placement::select_session_authoring_target;
use placement::{
    place_attachment, place_attachment_for_user, prepare_session, PlacementSelectionFence,
};
pub(crate) use placement::{
    prepare_hostless_tool_route, prepare_session_attachment_for_principal,
    prepare_session_attachment_for_user,
};

// ---------------------------------------------------------------------------

pub(crate) mod settlement;
