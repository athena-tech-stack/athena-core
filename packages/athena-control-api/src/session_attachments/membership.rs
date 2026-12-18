//! Explicit session attachment membership commands.

use crate::ApplicationError;

use athena_core_control_service::store::{session_attachments as store, StoreError};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use uuid::Uuid;

use super::{app_error, AttachmentsState};
use crate::auth::authenticate_human_user;

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BrowserRequestedRepo {
    canonical_ref: String,
    branch_name: String,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AddSessionReposBody {
    idempotency_key: String,
    repos: Vec<BrowserRequestedRepo>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeleteSessionAttachmentBody {
    operation_id: Uuid,
}

fn command_store_error(error: StoreError) -> ApplicationError {
    let message = error.to_string();
    match error {
        StoreError::NotFound { .. } => app_error(StatusCode::NOT_FOUND, message),
        StoreError::Validation(_) => app_error(StatusCode::UNPROCESSABLE_ENTITY, message),
        StoreError::Conflict(_)
        | StoreError::RunSchedulerLeaseLost
        | StoreError::TranscriptRuntimeClaimLost
        | StoreError::TurnModelSnapshotChanged
        | StoreError::InterruptPending => app_error(StatusCode::CONFLICT, message),
        StoreError::Forbidden(_) | StoreError::LimitExceeded { .. } => {
            app_error(StatusCode::FORBIDDEN, message)
        }
        StoreError::CredentialDecryption | StoreError::Internal(_) | StoreError::Database(_) => {
            app_error(StatusCode::INTERNAL_SERVER_ERROR, message)
        }
    }
}

fn dispatched_command_store_error(error: StoreError) -> ApplicationError {
    let outcome_unknown = matches!(error, StoreError::Internal(_) | StoreError::Database(_));
    let error = command_store_error(error);
    if outcome_unknown {
        error.with_certainty(athena_core_control::FailureCertainty::Unknown)
    } else {
        error
    }
}

pub(super) async fn add_session_repos_adapter(
    State(state): State<AttachmentsState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<AddSessionReposBody>,
) -> Result<Response, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    let path_matches: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM athena_sessions \
         WHERE id = $1 AND lab_id = $2) AS \"value!\"",
        session_id,
        lab_id,
    )
    .fetch_one(state.store.pool())
    .await
    .map_err(|error| app_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    if !path_matches {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Session not found".to_string(),
        ));
    }
    let session = state
        .application
        .add_session_repos(
            &crate::run_api::RunCaller::Human {
                user_id: user.user_id,
            },
            crate::session_api::AddSessionReposCommand {
                session_id,
                repos: body
                    .repos
                    .into_iter()
                    .map(|repo| crate::session_api::RequestedRepo {
                        canonical_ref: repo.canonical_ref,
                        branch_name: repo.branch_name,
                    })
                    .collect(),
                idempotency_key: body.idempotency_key,
            },
        )
        .await?;
    let summary =
        crate::sessions_read::browser_session_summary(&state.store, session.id, user.user_id)
            .await
            .map_err(|error| {
                error.with_certainty(athena_core_control::FailureCertainty::Unknown)
            })?;
    Ok(Json(summary).into_response())
}

pub(super) async fn delete_session_attachment(
    State(state): State<AttachmentsState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, attachment_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<DeleteSessionAttachmentBody>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    delete_session_attachment_for_caller(
        &state.store,
        &state.runtime,
        &crate::run_api::RunCaller::Human {
            user_id: user.user_id,
        },
        DeleteSessionAttachmentCommand {
            lab_id: Some(lab_id),
            session_id,
            attachment_id,
            operation_id: body.operation_id,
        },
    )
    .await
    .map(Json)
}

pub(crate) struct DeleteSessionAttachmentCommand {
    pub lab_id: Option<Uuid>,
    pub session_id: Uuid,
    pub attachment_id: Uuid,
    pub operation_id: Uuid,
}

pub(crate) async fn delete_session_attachment_for_caller(
    store_db: &athena_core_control_service::store::PgCoreControlStore,
    runtime: &athena_runtime_plane_service::state::RuntimePlaneState,
    caller: &crate::run_api::RunCaller,
    command: DeleteSessionAttachmentCommand,
) -> Result<Value, ApplicationError> {
    use athena_core_control_service::store::session_api_authority;
    let principal = crate::session_api::principal(caller);
    let mut tx = store_db
        .pool()
        .begin()
        .await
        .map_err(athena_core_control_service::store::StoreError::from)
        .map_err(command_store_error)?;
    let authorized = session_api_authority::authorize_session_attachment_mutation_tx(
        &mut tx,
        store_db.authorization(),
        &principal,
        command.session_id,
    )
    .await
    .map_err(command_store_error)?;
    let lab_id = authorized.authority.lab_id;
    if command.lab_id.is_some_and(|expected| expected != lab_id) {
        return Err(ApplicationError::known_not_found(
            "Session",
            command.session_id,
        ));
    }
    let user_id = authorized.authority.principal_user_id;
    let session_id = command.session_id;
    let attachment_id = command.attachment_id;
    tx.commit()
        .await
        .map_err(athena_core_control_service::store::StoreError::from)
        .map_err(command_store_error)?;
    let request_fingerprint = crate::session_api::canonical_digest(json!({
        "actor_user_id": user_id,
        "attachment_id": attachment_id,
    }))?;
    let outcome = store::delete_session_attachment(
        store_db.pool(),
        store_db.authorization(),
        &principal,
        command.operation_id,
        lab_id,
        session_id,
        attachment_id,
        &request_fingerprint,
    )
    .await
    .map_err(dispatched_command_store_error)?;
    if !outcome.idempotent_replay {
        crate::session_notifications::publish_user_session_collection_invalidated(
            runtime, user_id, lab_id, session_id,
        );
    }
    Ok(json!({
        "attachment_id": outcome.attachment_id,
        "deleted": true,
        "idempotent_replay": outcome.idempotent_replay,
    }))
}
