//! Browser session read and lifecycle adapters. Durable projections come from
//! the core-control store; application decisions and active-runtime projection
//! policy remain transport-neutral.

use crate::run_api::proto_timestamp;
use athena_proto::{
    json::{self as proto_json, ProtoJson},
    session::v1 as pb,
};

use athena_core_control_service::store::session_live::{self, LiveRuntime, LiveTranscript};
use athena_core_control_service::store::{session_lifecycle, PgCoreControlStore, StoreError};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, patch, post, put},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};
use crate::session_api::session_mutation_store_error;
use crate::ApplicationError;

pub const MODULE_OWNER: &str = "session summary reads";

use athena_core_control_service::store::session_attachments as attachment_store;

#[derive(Clone)]
struct SessionsReadState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    /// Neutral Repo/Session/Agent application owner shared by the generated
    /// transport and retained browser adapters in production.
    application: crate::session_api::SessionApplication,
    gateway: crate::runtime::RuntimeWorkerGateway,
    runtime_state: athena_runtime_plane_service::state::RuntimePlaneState,
    response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
}

#[allow(clippy::too_many_arguments)]
pub fn public_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    gateway: crate::runtime::RuntimeWorkerGateway,
    runtime_state: athena_runtime_plane_service::state::RuntimePlaneState,
    response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    application: crate::session_api::SessionApplication,
) -> aide::axum::ApiRouter {
    let state = SessionsReadState {
        store,
        auth,
        application,
        gateway,
        runtime_state,
        response_waiters,
    };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs/:lab_id/sessions",
            aide::axum::routing::get_with(list_sessions, |op| {
                op.id("list_sessions")
                    .tag("Sessions")
                    .summary("List sessions in a lab")
                    .description("List active and archived sessions visible to the authenticated caller in a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/sessions/:session_id",
            aide::axum::routing::get_with(get_session, |op| {
                op.id("get_session")
                    .tag("Sessions")
                    .summary("Get a session by ID")
                    .description("Retrieve metadata and attachment summary for a session in a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/sessions/:session_id/agents",
            aide::axum::routing::get_with(list_session_transcripts, |op| {
                op.id("list_session_agents")
                    .tag("Sessions")
                    .summary("List agents in a session")
                    .description("List private and controller-created agents visible to the caller in a session.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/sessions/:session_id/agents/:agent_id",
            aide::axum::routing::get_with(get_session_transcript, |op| {
                op.id("get_session_agent")
                    .tag("Sessions")
                    .summary("Get an agent in a session")
                    .description("Retrieve state, model route, and authority summary for one session agent.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(state)
}

#[allow(clippy::too_many_arguments)]
pub fn internal_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    gateway: crate::runtime::RuntimeWorkerGateway,
    runtime_state: athena_runtime_plane_service::state::RuntimePlaneState,
    response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    application: crate::session_api::SessionApplication,
) -> Router {
    let state = SessionsReadState {
        store,
        auth,
        application,
        gateway,
        runtime_state,
        response_waiters,
    };
    Router::new()
        .route("/api/labs/:lab_id/sessions", post(create_session))
        .route(
            "/api/labs/:lab_id/sessions/:session_id/authoring-pool",
            put(set_authoring_pool),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/delete-preview",
            get(session_delete_preview),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents",
            post(create_session_transcript),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id",
            patch(patch_session_transcript_model),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/approval-mode",
            put(set_session_transcript_approval_mode),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/memory-namespaces",
            put(set_session_transcript_memory_namespaces),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/title",
            put(set_session_transcript_title),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/queue",
            get(list_session_queue),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/close",
            post(close_session_transcript),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/clear",
            post(clear_session_transcript),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/resume",
            post(resume_session_transcript),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/permission-requests/:request_id/respond",
            post(respond_to_permission_request),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/user-input-requests/:request_id/respond",
            post(respond_to_user_input_request),
        )
        .with_state(state)
}

#[allow(clippy::too_many_arguments)]
pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    gateway: crate::runtime::RuntimeWorkerGateway,
    runtime_state: athena_runtime_plane_service::state::RuntimePlaneState,
    response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    application: crate::session_api::SessionApplication,
) -> Router {
    internal_routes(
        store.clone(),
        auth.clone(),
        gateway.clone(),
        runtime_state.clone(),
        response_waiters.clone(),
        application.clone(),
    )
    .merge(public_api_routes(
        store,
        auth,
        gateway,
        runtime_state,
        response_waiters,
        application,
    ))
}

mod authoring_pool;
mod create;
mod queue;
mod respond;
mod transcripts;

use authoring_pool::set_authoring_pool;
use create::create_session;
pub(crate) use create::{initialize_missing_session_attachment, AttachmentInitializationOutcome};
use queue::list_session_queue;
pub(crate) use queue::projected_user_message_directive;
use respond::{respond_to_permission_request, respond_to_user_input_request};
use transcripts::{
    clear_session_transcript, close_session_transcript, create_session_transcript,
    get_session_transcript, list_session_transcripts, patch_session_transcript_model,
    resume_session_transcript, set_session_transcript_approval_mode,
    set_session_transcript_memory_namespaces, set_session_transcript_title,
};

/// Publish a committed UI transcript item through the canonical list-entry
/// projector. Publication is best effort because the durable row is the source
/// of truth and reconnect/resync can recover it.
pub(crate) async fn publish_transcript_item(
    store: &PgCoreControlStore,
    gateway: &crate::runtime::RuntimeWorkerGateway,
    transcript_id: Uuid,
    item_id: Uuid,
) {
    match crate::session_api::projected_entry_by_id(store.pool(), transcript_id, item_id).await {
        Ok(Some(entry)) => {
            gateway
                .publish_active_session_payload(transcript_id, entry.payload)
                .await;
        }
        Ok(None) => {}
        Err(error) => tracing::warn!(%item_id, %error, "session entry stream read failed"),
    }
}

pub(crate) async fn publish_user_message_directive(
    store: &PgCoreControlStore,
    gateway: &crate::runtime::RuntimeWorkerGateway,
    transcript_id: Uuid,
    directive_id: Uuid,
    event_id: Uuid,
) {
    match projected_user_message_directive(store.pool(), directive_id, event_id).await {
        Ok(Some(directive)) => {
            match athena_runtime_plane::session_directive_stream_payload(directive) {
                Ok(payload) => {
                    gateway
                        .publish_active_session_payload(transcript_id, payload)
                        .await
                }
                Err(error) => {
                    tracing::warn!(%directive_id, %error, "session directive projection was noncanonical")
                }
            }
        }
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(%directive_id, %error, "session directive stream projection failed")
        }
    }
}

async fn visible_session_row(
    state: &SessionsReadState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<SessionRow, ApplicationError> {
    crate::session_api::active_session_row_for_user(&state.store, lab_id, session_id, user_id).await
}

/// Reload a session row by id after a mutation has already passed active-session
/// admission. Do not reapply the active filter here: a concurrent archive may
/// linearize after the mutation commits, and that must not turn success into a
/// spurious 500 while building the response.
async fn reload_session_row(
    state: &SessionsReadState,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<SessionRow, ApplicationError> {
    reload_session_row_from_store(&state.store, session_id, user_id).await
}

async fn reload_session_row_from_store(
    store: &PgCoreControlStore,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<SessionRow, ApplicationError> {
    let mut connection = store
        .pool()
        .acquire()
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    reload_session_row_from_connection(&mut connection, session_id, user_id).await
}

async fn reload_session_row_from_connection(
    connection: &mut sqlx::PgConnection,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<SessionRow, ApplicationError> {
    sqlx::query_as!(
        SessionRow,
        "SELECT session.id, session.title, session.created_by_user_id, \
                actor.authoring_compute_pool_id, \
                COALESCE(actor.authoring_pool_version, 0) AS \"authoring_pool_version!\", \
                session.archived_at, session.created_at, session.last_activity \
         FROM athena_sessions session \
         LEFT JOIN session_user_states actor \
           ON actor.session_id = session.id AND actor.user_id = $2 \
         WHERE session.id = $1",
        session_id,
        user_id
    )
    .fetch_one(connection)
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

pub(crate) async fn browser_session_summary(
    store: &PgCoreControlStore,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<ProtoJson<pb::SessionSummary>, ApplicationError> {
    let row = reload_session_row_from_store(store, session_id, user_id).await?;
    summary_payload(store, &row, user_id, Some(true)).await
}

async fn caller_can_use_sessions(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<bool, ApplicationError> {
    match store
        .authorize_lab_action(lab_id, user_id, athena_core_control::LabAction::UseSessions)
        .await
    {
        Ok(_) => Ok(true),
        Err(StoreError::Forbidden(_)) | Err(StoreError::NotFound { .. }) => Ok(false),
        Err(error) => Err(session_mutation_store_error(error)),
    }
}

/// The `SessionTranscriptSummary` projection for one transcript — shared by the
/// transcript list read and the mutation routes so the shape stays identical.
async fn transcript_summary_payload(
    store: &PgCoreControlStore,
    session_id: Uuid,
    transcript_id: Uuid,
    can_interact: Option<bool>,
) -> Result<ProtoJson<pb::AgentSummary>, ApplicationError> {
    let snapshot = session_live::agent_snapshot(store.pool(), session_id, transcript_id)
        .await
        .map_err(session_mutation_store_error)?
        .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Agent not found"))?;
    transcript_snapshot_payload(snapshot, can_interact)
}

fn transcript_snapshot_payload(
    snapshot: session_live::LiveAgentSnapshot,
    can_interact: Option<bool>,
) -> Result<ProtoJson<pb::AgentSummary>, ApplicationError> {
    let row = snapshot.transcript;
    let approval_mode = row
        .approval_mode
        .parse()
        .map_err(|_| ApplicationError::known_internal("Invalid Agent approval mode"))?;
    let mut delegated_requests = Vec::new();
    let mut children = Vec::new();
    if can_interact == Some(true) {
        for source in snapshot.delegated_requests {
            delegated_requests.push(pb::DelegatedRequest {
                agent_id: source.agent_id.to_string(),
                agent_ordinal: nonnegative(source.agent_ordinal, "delegated agent ordinal")?,
                agent_name: source.agent_name,
                agent_starter_preview: source.agent_starter_preview,
                session_id: source.session_id.to_string(),
                session_title: source.session_title,
                repo_id: source.route.as_ref().map(|route| route.repo_id.clone()),
                branch_name: source.route.as_ref().map(|route| route.branch_name.clone()),
                worktree_path: source.route.and_then(|route| route.worktree_path),
                pending: Some(pending_request_summary(source.pending, "pending")?),
            });
        }
        for child in snapshot.children {
            children.push(pb::AgentRelative {
                id: child.id.to_string(),
                session_id: child.session_id.to_string(),
                parent_agent_id: child.parent_agent_id.map(|id| id.to_string()),
                ordinal: nonnegative(child.ordinal, "child ordinal")?,
                display_name: child.display_name,
                starter_preview: child.starter_preview,
                status: child.status,
                pending_count: nonnegative(child.pending_count, "child pending directives")?,
                activity: child.activity,
                active_tools: child.active_tools,
            });
        }
    }
    let summary = pb::AgentSummary {
        delegated_requests,
        children,
        agent: Some(pb::Agent {
            parent_agent_id: row.parent_agent_id.map(|id| id.to_string()),
            status: row.agent_status,
            activity: row.activity,
            active_tools: row.active_tools,
            id: row.id.to_string(),
            session_id: row.session_id.to_string(),
            approval_mode: crate::run_api::encode_agent_approval_mode(approval_mode),
            effective_approval_mode: crate::run_api::encode_agent_approval_mode(
                snapshot.effective_approval_mode,
            ),
            model_route_id: row.model_route_id.to_string(),
            thinking: crate::inference_thinking::from_storage(row.thinking)?
                .map(crate::inference_thinking::to_wire),
            created_at: Some(proto_timestamp(row.created_at)),
            closed_at: row.ended_at.map(proto_timestamp),
            authority: None,
            memory_namespaces: row
                .memory_namespaces
                .map(|names| athena_proto::common::v1::MemoryNamespaces { names }),
        }),
        ordinal: nonnegative(row.ordinal, "Agent ordinal")?,
        display_name: row
            .title
            .filter(|title| !title.is_empty())
            .unwrap_or_else(|| format!("Agent {}", row.ordinal)),
        starter_preview: row.starter_preview,
        status: activity_status(row.status.as_deref().unwrap_or("idle"))?,
        pending_directive_count: nonnegative(row.pending_directive_count, "pending directives")?,
        active_runtime: active_runtime_payload(snapshot.runtime)?,
        can_interact,
    };
    Ok(ProtoJson(summary))
}

fn nonnegative(value: i32, field: &str) -> Result<u32, ApplicationError> {
    value
        .try_into()
        .map_err(|_| ApplicationError::known_internal(format!("{field} cannot be negative")))
}

fn activity_status(value: &str) -> Result<i32, ApplicationError> {
    Ok(match value {
        "idle" => pb::SessionActivityStatus::Idle,
        "processing" => pb::SessionActivityStatus::Processing,
        "waiting" => pb::SessionActivityStatus::Waiting,
        "error" => pb::SessionActivityStatus::Error,
        "archived" => pb::SessionActivityStatus::Archived,
        _ => {
            return Err(ApplicationError::known_internal(format!(
                "invalid session activity status {value}"
            )))
        }
    } as i32)
}

fn mutation_state(
    status: &str,
    session: ProtoJson<pb::SessionSummary>,
    agent: ProtoJson<pb::AgentSummary>,
) -> ProtoJson<pb::SessionMutationStateResponse> {
    ProtoJson(pb::SessionMutationStateResponse {
        status: status.into(),
        session: Some(session.0),
        agent: Some(agent.0),
    })
}

/// Preview only the work that can currently block shared-session archival.
/// Runs, authoring contexts, and materializations are preserved by archival and
/// therefore never appear as deletion impact.
async fn session_delete_preview(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = admit_for_shared_mutation(&state, &headers, lab_id).await?;
    let _session = visible_session_row(&state, lab_id, session_id, user_id).await?;
    let can_archive_now =
        athena_core_control_service::store::session_archive_plan::session_can_archive_now(
            state.store.pool(),
            session_id,
        )
        .await
        .map_err(session_mutation_store_error)?;

    Ok(Json(serde_json::json!({
        "session_id": session_id.to_string(),
        "archived_session": true,
        "can_archive_now": can_archive_now,
    })))
}

fn detail(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}

#[cfg(test)]
mod application_error_response_tests {
    use athena_core_control_service::store::{StoreConflictKind, StoreError};
    use axum::body::to_bytes;

    use super::*;

    #[tokio::test]
    async fn closed_agent_uses_the_governed_rest_error_envelope() {
        let response = ApplicationError::known_from_store_error(StoreError::coded_conflict(
            StoreConflictKind::AgentClosed,
        ))
        .into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read REST error body");
        let body: Value = serde_json::from_slice(&body).expect("decode REST error body");
        assert_eq!(body["failure"]["kind"], "failed_precondition");
        assert_eq!(body["failure"]["code"], "AGENT_CLOSED");
        assert_eq!(body["failure"]["message"], "Agent is closed");
        assert_eq!(body["failure"]["retryable"], false);
        assert_eq!(body["failure"]["certainty"], "known");
        assert!(body.get("detail").is_none());
        assert!(body.get("code").is_none());
    }
}

async fn browser_agent_caller(
    state: &SessionsReadState,
    headers: &HeaderMap,
) -> Result<crate::run_api::RunCaller, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, headers).await?;
    Ok(crate::run_api::RunCaller::Human {
        user_id: user.user_id,
    })
}

/// The retained browser paths carry redundant lab/session segments around the
/// canonical Session or Agent identity. Validate only that immutable geometry
/// here; the neutral application owner performs authorization, lifecycle
/// admission, and replay-before-ambient idempotency.
async fn require_session_path_geometry(
    state: &SessionsReadState,
    lab_id: Uuid,
    session_id: Uuid,
) -> Result<(), ApplicationError> {
    let matches: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM athena_sessions \
         WHERE id = $1 AND lab_id = $2) AS \"value!\"",
        session_id,
        lab_id,
    )
    .fetch_one(state.store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    if matches {
        Ok(())
    } else {
        Err(detail(StatusCode::NOT_FOUND, "Session not found"))
    }
}

async fn require_agent_path_geometry(
    state: &SessionsReadState,
    lab_id: Uuid,
    session_id: Uuid,
    agent_id: Uuid,
) -> Result<(), ApplicationError> {
    let matches: bool = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM session_transcripts transcript \
             JOIN athena_sessions session ON session.id = transcript.session_id \
             WHERE transcript.id = $1 AND transcript.session_id = $2 \
               AND session.lab_id = $3 \
         ) AS \"value!\"",
        agent_id,
        session_id,
        lab_id,
    )
    .fetch_one(state.store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    if matches {
        Ok(())
    } else {
        Err(detail(StatusCode::NOT_FOUND, "Agent not found"))
    }
}

use crate::session_api::SessionRow;

fn summary_status(row: &SessionRow, transcripts: &[LiveTranscript]) -> &'static str {
    if row.archived_at.is_some() {
        return "archived";
    }
    athena_core_control::session_directives::session_activity_status(
        transcripts.iter().filter_map(|t| t.status.as_deref()),
    )
}

/// Mechanical live-JSON adapter over one durable snapshot and the same validated
/// pending-request projection used by typed waits and history.
fn active_runtime_payload(
    runtime: Option<LiveRuntime>,
) -> Result<Option<pb::ActiveRuntime>, ApplicationError> {
    runtime
        .map(|runtime| {
            let pending_request = runtime
                .pending
                .map(|(pending, state)| pending_request_summary(pending, &state))
                .transpose()?;
            Ok(pb::ActiveRuntime {
                turn_id: runtime.turn_id.to_string(),
                turn_index: nonnegative(runtime.turn_index, "turn index")?,
                turn_phase: runtime.turn_phase,
                pending_request,
                tool_calls: runtime
                    .calls
                    .into_iter()
                    .map(|call| {
                        Ok(pb::ActiveToolCall {
                            turn_call_id: call.turn_call_id.to_string(),
                            tool_index: nonnegative(call.tool_index, "tool index")?,
                            tool_use_id: call.tool_use_id,
                            tool_name: call.tool_name,
                            state: call.state,
                        })
                    })
                    .collect::<Result<_, ApplicationError>>()?,
            })
        })
        .transpose()
}

fn pending_request_summary(
    pending: athena_core_control_service::store::session_receipts::PendingTurnRequest,
    state: &str,
) -> Result<pb::ActivePendingRequest, ApplicationError> {
    use crate::session_api::TurnPendingRequest;
    let projected = crate::session_api::project_pending_request(pending)?;
    let request = match projected {
        TurnPendingRequest::Approval(request) => pb::active_pending_request::Request::Approval(
            crate::session_api::encode_approval_request(request)?,
        ),
        TurnPendingRequest::Question(request) => pb::active_pending_request::Request::Question(
            crate::session_api::encode_question_request(request),
        ),
    };
    let state = pb::PendingRequestState::from_str_name(&format!(
        "PENDING_REQUEST_STATE_{}",
        state.to_ascii_uppercase()
    ))
    .filter(|state| *state != pb::PendingRequestState::Unspecified)
    .ok_or_else(|| ApplicationError::known_internal("invalid pending request state"))?;
    Ok(pb::ActivePendingRequest {
        state: state as i32,
        request: Some(request),
    })
}

async fn summary_payload(
    store: &PgCoreControlStore,
    row: &SessionRow,
    user_id: Uuid,
    can_use_session: Option<bool>,
) -> Result<ProtoJson<pb::SessionSummary>, ApplicationError> {
    let snapshot = session_live::session_snapshot(store.pool(), row.id, user_id)
        .await
        .map_err(session_mutation_store_error)?;
    session_snapshot_payload(row, snapshot, can_use_session)
}

fn session_snapshot_payload(
    row: &SessionRow,
    snapshot: session_live::LiveSessionSnapshot,
    can_use_session: Option<bool>,
) -> Result<ProtoJson<pb::SessionSummary>, ApplicationError> {
    let transcripts = snapshot.transcripts;
    let open_transcript_id = transcripts.last().map(|t| t.id);
    let pending_directive_count: i32 = transcripts
        .iter()
        .map(|transcript| transcript.pending_directive_count)
        .sum();
    let active_runtime = active_runtime_payload(snapshot.runtime)?;
    let summary = pb::SessionSummary {
        session: Some(pb::Session {
            id: row.id.to_string(),
            title: row.title.clone().unwrap_or_default(),
            repos: Vec::new(),
            authoring_compute_pool_id: row.authoring_compute_pool_id.map(|id| id.to_string()),
            authoring_pool_version: row.authoring_pool_version,
        }),
        created_by_user_id: row.created_by_user_id.map(|id| id.to_string()),
        status: activity_status(summary_status(row, &transcripts))?,
        pending_directive_count: nonnegative(pending_directive_count, "pending directives")?,
        open_agent_id: open_transcript_id.map(|id| id.to_string()),
        active_runtime,
        created_at: Some(proto_timestamp(row.created_at)),
        last_activity: Some(proto_timestamp(row.last_activity)),
        can_use_session,
    };
    Ok(ProtoJson(summary))
}

/// Rebuild and publish the canonical session/transcript projection after a
/// durable mutation. The stream is deliberately derived from the same query
/// functions as the HTTP reads, so reconnects and live updates cannot disagree.
pub(crate) async fn publish_session_state(
    store: &PgCoreControlStore,
    gateway: &crate::runtime::RuntimeWorkerGateway,
    session_id: Uuid,
    transcript_id: Uuid,
) {
    publish_one_session_state(store, gateway, session_id, transcript_id).await;
    // Signal the root's subscribers without putting any private request data
    // on a broadcast. The owner reloads the authorized projection.
    let root = async {
        let mut tx = store.pool().begin().await?;
        let path =
            athena_core_control_service::store::agent_tree::lineage_tx(&mut tx, transcript_id)
                .await?;
        tx.commit().await?;
        Ok::<_, StoreError>((path.root().session_id, path.root().id))
    }
    .await;
    match root {
        Ok((session, id)) if id != transcript_id => {
            publish_one_session_state(store, gateway, session, id).await
        }
        Err(error) => tracing::warn!(%transcript_id, %error, "cannot refresh root Agent state"),
        _ => {}
    }
}

async fn publish_one_session_state(
    store: &PgCoreControlStore,
    gateway: &crate::runtime::RuntimeWorkerGateway,
    session_id: Uuid,
    transcript_id: Uuid,
) {
    match session_lifecycle::active_transcript_lifecycle_generation(store.pool(), transcript_id)
        .await
    {
        Ok(Some(_)) => {}
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(%session_id, %transcript_id, %error, "session state lifecycle admission failed");
            return;
        }
    }
    match session_state_payload_by_ids(store, session_id, transcript_id).await {
        Ok(Some(payload)) => {
            gateway
                .publish_active_session_payload(transcript_id, payload)
                .await
        }
        Ok(None) => {}
        Err(response) => {
            tracing::warn!(
                %session_id,
                %transcript_id,
                status = %response.status(),
                "session state stream projection failed"
            );
        }
    }
}

pub(crate) async fn publish_transcript_state(
    store: &PgCoreControlStore,
    gateway: &crate::runtime::RuntimeWorkerGateway,
    transcript_id: Uuid,
) {
    let session_id = sqlx::query_scalar!(
        "SELECT session_id FROM session_transcripts WHERE id = $1",
        transcript_id,
    )
    .fetch_optional(store.pool())
    .await;
    match session_id {
        Ok(Some(session_id)) => {
            publish_session_state(store, gateway, session_id, transcript_id).await
        }
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(%transcript_id, %error, "transcript session lookup failed")
        }
    }
}

/// Build the post-mutation/stream projection by durable ids. Public read
/// admission filters archived sessions before reaching this helper; retaining
/// archived rows here lets an already-committed mutation return the state that
/// won a race with archival instead of failing during response projection.
/// Live publication has a separate current-generation admission fence.
pub(crate) async fn session_state_payload_by_ids(
    store: &PgCoreControlStore,
    session_id: Uuid,
    transcript_id: Uuid,
) -> Result<Option<athena_runtime_plane::SessionStreamPayload>, ApplicationError> {
    let user_id = sqlx::query_scalar!(
        "SELECT user_id FROM session_transcripts WHERE id = $1 AND session_id = $2",
        transcript_id,
        session_id
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(user_id) = user_id else {
        return Ok(None);
    };
    let session = sqlx::query_as!(
        SessionRow,
        "SELECT session.id, session.title, session.created_by_user_id, \
                actor.authoring_compute_pool_id, \
                COALESCE(actor.authoring_pool_version, 0) AS \"authoring_pool_version!\", \
                session.archived_at, session.created_at, session.last_activity \
         FROM athena_sessions session \
         LEFT JOIN session_user_states actor \
           ON actor.session_id = session.id AND actor.user_id = $2 \
         WHERE session.id = $1",
        session_id,
        user_id
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(session) = session else {
        return Ok(None);
    };
    let transcript = session_live::agent_snapshot(store.pool(), session_id, transcript_id)
        .await
        .map_err(session_mutation_store_error)?;
    let Some(transcript) = transcript else {
        return Ok(None);
    };
    let session_payload = summary_payload(store, &session, user_id, None).await?;
    let transcript_payload = transcript_snapshot_payload(transcript, None)?;
    let payload =
        athena_runtime_plane::session_state_stream_payload(session_payload.0, transcript_payload.0)
            .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    Ok(Some(payload))
}

async fn authenticate_private_mutation_user(
    state: &SessionsReadState,
    headers: &HeaderMap,
) -> Result<Uuid, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, headers).await?;
    Ok(user.user_id)
}

async fn admit_for_shared_mutation(
    state: &SessionsReadState,
    headers: &HeaderMap,
    lab_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, headers).await?;
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user.user_id,
        athena_core_control::LabAction::ManageSessions,
    )
    .await
    .map_err(session_mutation_store_error)?;
    Ok(user.user_id)
}

async fn list_sessions(
    State(state): State<SessionsReadState>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
) -> Result<crate::openapi::OpenApiJson<Vec<ProtoJson<pb::SessionSummary>>>, ApplicationError> {
    let principal =
        crate::auth::authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let user_id = crate::auth::authorize_api_lab_action(
        &state.store,
        &principal,
        lab_id,
        athena_core_control::LabAction::ViewSessions,
    )
    .await?;
    let rows = crate::session_api::list_session_rows_for_user(
        &state.store,
        lab_id,
        user_id,
        None,
        0,
        None,
    )
    .await?;
    let can_use_session = caller_can_use_sessions(&state.store, lab_id, user_id).await?;
    let mut summaries = Vec::with_capacity(rows.len());
    for row in &rows {
        summaries.push(summary_payload(&state.store, row, user_id, Some(can_use_session)).await?);
    }
    Ok(crate::openapi::OpenApiJson(summaries))
}

async fn get_session(
    State(state): State<SessionsReadState>,
    Path((lab_id, session_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<crate::openapi::OpenApiJson<ProtoJson<pb::SessionSummary>>, ApplicationError> {
    let principal =
        crate::auth::authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let user_id = crate::auth::authorize_api_lab_action(
        &state.store,
        &principal,
        lab_id,
        athena_core_control::LabAction::ViewSessions,
    )
    .await?;
    let row = visible_session_row(&state, lab_id, session_id, user_id).await?;
    let can_use_session = caller_can_use_sessions(&state.store, lab_id, user_id).await?;
    Ok(crate::openapi::OpenApiJson(
        summary_payload(&state.store, &row, user_id, Some(can_use_session)).await?,
    ))
}

#[cfg(test)]
mod projection_tests {
    use super::*;
    use athena_core_control_service::store::session_receipts::PendingTurnRequest;
    use serde_json::json;

    fn pending(kind: &str, payload: Value) -> PendingTurnRequest {
        PendingTurnRequest {
            request_id: "request".into(),
            kind: kind.into(),
            payload,
            ordinal: 2,
            total: 3,
        }
    }

    #[test]
    fn live_approval_preserves_canonical_fields_and_queued_membership() {
        let request = pending(
            "permission_request",
            json!({"public_request": {
                "request_id": "request", "kind": "file_change", "summary": "Edit source",
                "reason": "User approval", "tool_name": "edit", "parameters": {"path": "a.rs"},
                "command": ["edit", "a.rs"], "cwd": "src",
                "file_changes": [{"path": "a.rs", "kind": "modify"}]
            }}),
        );
        let typed = crate::session_api::project_pending_request(request.clone()).unwrap();
        let crate::session_api::TurnPendingRequest::Approval(approval) = typed else {
            panic!()
        };
        let live = pending_request_summary(request, "response_queued").unwrap();
        assert_eq!(live.state, pb::PendingRequestState::ResponseQueued as i32);
        assert_eq!(
            live.request,
            Some(pb::active_pending_request::Request::Approval(
                crate::session_api::encode_approval_request(approval).unwrap()
            ))
        );
    }

    #[test]
    fn live_question_preserves_transport_ids_and_canonical_validation() {
        let payload = json!({"request_id": "request", "questions": [{
            "id": "question", "question": "Choose", "header": "Choice",
            "options": [{"label": "One", "description": "First"}, {"label": "Two", "description": "Second"}],
            "multi_select": false, "allow_other": true, "secret": false
        }]});
        let live = pending_request_summary(pending("session_question", payload.clone()), "pending")
            .unwrap();
        let Some(pb::active_pending_request::Request::Question(question)) = live.request else {
            panic!("question")
        };
        assert_eq!(question.questions[0].question_id, "question");
        assert_eq!(question.questions[0].options.len(), 2);
        assert!(question.questions[0].allow_other);
        assert_eq!((question.ordinal, question.total), (2, 3));
        let mut mismatched = payload.clone();
        mismatched["request_id"] = json!("another-request");
        assert!(
            pending_request_summary(pending("session_question", mismatched), "pending").is_err()
        );
        let mut malformed = payload;
        malformed["questions"][0]["id"] = json!("");
        assert!(
            pending_request_summary(pending("session_question", malformed), "pending").is_err()
        );
        assert!(pending_request_summary(
            pending(
                "permission_request",
                json!({"public_request": {
                    "request_id": "another-request", "kind": "tool", "summary": "Approval"
                }})
            ),
            "pending"
        )
        .is_err());
    }
}
