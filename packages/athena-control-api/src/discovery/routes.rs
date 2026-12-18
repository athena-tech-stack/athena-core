use std::collections::HashMap;

use athena_core_control_service::store::{
    lab_access::require_lab_access, PgCoreControlStore, StoreError,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::get,
    Json, Router,
};
use serde_json::Value;
use uuid::Uuid;

use super::{
    build_discovery_response, discovery_store_error, load_attachment_source_row, route_error,
};
use crate::ApplicationError;

#[derive(Clone)]
struct DiscoveryRouteState {
    store: PgCoreControlStore,
    auth: crate::auth::AuthConfig,
}

pub(super) enum DiscoverySubject {
    Attachment {
        attachment_id: Uuid,
    },
    AttachmentCollection {
        lab_id: Uuid,
        attachment_ids: Vec<Uuid>,
    },
}

pub fn routes(
    store: PgCoreControlStore,
    _runtime: RuntimePlaneState,
    auth: crate::auth::AuthConfig,
    _waiters: crate::endpoint_transport::EndpointResponseWaiters,
) -> Router {
    let state = DiscoveryRouteState { store, auth };
    Router::new()
        .route("/api/discovery", get(get_discovery))
        .with_state(state)
}

pub(super) fn lab_access_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::Forbidden(_) => route_error(StatusCode::FORBIDDEN, "lab access denied"),
        other => route_error(StatusCode::INTERNAL_SERVER_ERROR, &other.to_string()),
    }
}

pub(super) async fn require_discovery_read_access(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<(), ApplicationError> {
    require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewWorkspaces,
    )
    .await
    .map_err(lab_access_error)?;
    Ok(())
}

fn parse_uuid_param(
    params: &HashMap<String, String>,
    name: &str,
) -> Result<Uuid, ApplicationError> {
    let value = params.get(name).ok_or_else(|| {
        route_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            &format!("{name} is required"),
        )
    })?;
    Uuid::parse_str(value.trim()).map_err(|_| {
        route_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            &format!("{name} must be a valid UUID"),
        )
    })
}

fn reject_extra_params(
    params: &HashMap<String, String>,
    accepted: &[&str],
    message: &str,
) -> Result<(), ApplicationError> {
    if params
        .keys()
        .any(|key| !accepted.iter().any(|accepted| key == accepted))
    {
        return Err(route_error(StatusCode::UNPROCESSABLE_ENTITY, message));
    }
    Ok(())
}

pub(super) fn parse_discovery_subject(
    params: &HashMap<String, String>,
) -> Result<DiscoverySubject, ApplicationError> {
    match params.get("subject_kind").map(String::as_str) {
        Some("attachment") => {
            reject_extra_params(
                params,
                &["subject_kind", "attachment_id"],
                "attachment discovery only accepts attachment_id",
            )?;
            Ok(DiscoverySubject::Attachment {
                attachment_id: parse_uuid_param(params, "attachment_id").map_err(|_| {
                    route_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "attachment_id is required for attachment discovery",
                    )
                })?,
            })
        }
        Some("attachment_collection") => {
            reject_extra_params(
                params,
                &["subject_kind", "lab_id", "attachment_ids"],
                "attachment collection discovery only accepts lab_id and attachment_ids",
            )?;
            let lab_id = parse_uuid_param(params, "lab_id").map_err(|_| {
                route_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "lab_id is required for attachment collection discovery",
                )
            })?;
            let raw_ids = params.get("attachment_ids").ok_or_else(|| {
                route_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "attachment_ids is required for attachment collection discovery",
                )
            })?;
            let attachment_ids = raw_ids
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(Uuid::parse_str)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| {
                    route_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "attachment_ids must contain valid UUIDs",
                    )
                })?;
            if attachment_ids.is_empty() {
                return Err(route_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "attachment_ids is required for attachment collection discovery",
                ));
            }
            Ok(DiscoverySubject::AttachmentCollection {
                lab_id,
                attachment_ids,
            })
        }
        Some(other) => Err(route_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            &format!("Unsupported discovery subject kind: {other}"),
        )),
        None => Err(route_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "subject_kind is required",
        )),
    }
}

async fn get_discovery(
    State(state): State<DiscoveryRouteState>,
    headers: HeaderMap,
    crate::ApiQuery(params): crate::ApiQuery<HashMap<String, String>>,
) -> Result<Json<Value>, ApplicationError> {
    let user =
        crate::auth::authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    match parse_discovery_subject(&params)? {
        DiscoverySubject::Attachment { attachment_id } => {
            attachment_discovery(&state, attachment_id, user.user_id).await
        }
        DiscoverySubject::AttachmentCollection {
            lab_id,
            attachment_ids,
        } => {
            require_discovery_read_access(&state.store, lab_id, user.user_id).await?;
            let first_target =
                attachment_discovery_target(&state, attachment_ids[0], user.user_id).await?;
            if first_target.lab_id != lab_id {
                return Err(route_error(StatusCode::NOT_FOUND, "attachment not found"));
            }
            let projections =
                load_attachment_discovery_projections(&state, &first_target, &attachment_ids)
                    .await?;
            let mut rows = Vec::with_capacity(attachment_ids.len());
            for projection in projections {
                rows.push(load_attachment_source_row(&state.store, projection, None).await?);
            }
            Ok(Json(build_discovery_response(&lab_id.to_string(), &rows)))
        }
    }
}

/// Resolve one attachment from the requested server-owned discovery source.
///
/// Browser reads only project durable state. Explicit agent discovery uses the
/// separately pinned route path below.
async fn attachment_discovery(
    state: &DiscoveryRouteState,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Json<Value>, ApplicationError> {
    let target = attachment_discovery_target(state, attachment_id, user_id).await?;
    require_discovery_read_access(&state.store, target.lab_id, user_id).await?;
    let projection = load_attachment_discovery_projections(state, &target, &[attachment_id])
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| route_error(StatusCode::NOT_FOUND, "attachment not found"))?;
    let workspace_id = projection.workspace_id;
    let row = load_attachment_source_row(&state.store, projection, None).await?;
    Ok(Json(build_discovery_response(
        &workspace_id.to_string(),
        &[row],
    )))
}

#[derive(Debug)]
struct AttachmentDiscoveryTarget {
    session_id: Uuid,
    lab_id: Uuid,
    actor_user_id: Uuid,
}

async fn load_attachment_discovery_projections(
    state: &DiscoveryRouteState,
    target: &AttachmentDiscoveryTarget,
    attachment_ids: &[Uuid],
) -> Result<
    Vec<
        athena_core_control_service::store::session_attachments::SessionAttachmentDiscoveryProjectionRow,
    >,
    ApplicationError,
>{
    let rows = athena_core_control_service::store::session_attachments::list_session_attachment_discovery_projections(
        state.store.pool(),
        target.lab_id,
        target.session_id,
        target.actor_user_id,
        attachment_ids,
    )
    .await
    .map_err(discovery_store_error)?;
    if rows.iter().any(|row| row.session_id != target.session_id) {
        return Err(route_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "attachment collection must reference visible attachments from one session",
        ));
    }
    let by_id = rows
        .into_iter()
        .map(|row| (row.attachment_id, row))
        .collect::<HashMap<_, _>>();
    attachment_ids
        .iter()
        .map(|attachment_id| {
            by_id.get(attachment_id).cloned().ok_or_else(|| {
                route_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "attachment collection must reference visible attachments from one session",
                )
            })
        })
        .collect()
}

async fn attachment_discovery_target(
    state: &DiscoveryRouteState,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<AttachmentDiscoveryTarget, ApplicationError> {
    sqlx::query_as!(
        AttachmentDiscoveryTarget,
        "SELECT attachment.session_id AS \"session_id!\", \
                session.lab_id AS \"lab_id!\", $2::uuid AS \"actor_user_id!\" \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN workspaces workspace \
           ON workspace.id = attachment.workspace_id AND workspace.lab_id = session.lab_id \
         WHERE attachment.id = $1 AND attachment.user_id = $2 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        attachment_id,
        user_id,
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(|error| route_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()))?
    .ok_or_else(|| route_error(StatusCode::NOT_FOUND, "attachment not found"))
}
