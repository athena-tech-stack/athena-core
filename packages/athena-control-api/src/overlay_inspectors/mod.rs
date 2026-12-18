//! Overlay-inspector routes for canonical session-attachment surfaces.

use athena_core_control_service::store::overlay_inspectors::{
    create_overlay_inspector, delete_overlay_inspector, list_overlay_inspectors,
    CreateOverlayInspector, OverlayInspectorRow, OverlaySurfaceTarget,
};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};

mod application;
pub(crate) use application::{inspect_for_session, list_for_session};

pub const MODULE_OWNER: &str = "live overlay inspector surfaces";

#[derive(Clone)]
struct OverlayInspectorState {
    store: PgCoreControlStore,
    auth: AuthConfig,
}

pub fn routes(store: PgCoreControlStore, auth: AuthConfig) -> Router {
    let state = OverlayInspectorState { store, auth };
    Router::new()
        .route(
            "/api/labs/:lab_id/attachments/:attachment_id/inspectors",
            get(list_inspectors).post(create_inspector),
        )
        .route(
            "/api/labs/:lab_id/attachments/:attachment_id/inspectors/:inspector_id",
            axum::routing::delete(delete_inspector),
        )
        .route(
            "/api/labs/:lab_id/attachments/:attachment_id/inspectors/:inspector_id/diagnostics",
            axum::routing::post(record_diagnostic),
        )
        .with_state(state)
}

fn error_response(status: StatusCode, detail: String) -> Response {
    crate::ApplicationError::known_from_status(status, detail).into_response()
}

fn store_error(error: StoreError) -> Response {
    crate::ApplicationError::known_from_store_error(error).into_response()
}

fn dispatched_store_error(error: StoreError) -> Response {
    crate::ApplicationError::from_dispatched_store_mutation(error).into_response()
}

fn inspector_payload(row: &OverlayInspectorRow) -> Value {
    json!({
        "id": row.id,
        "package_name": row.package_name,
        "source_id": row.source_id,
        "source_kind": row.source_kind,
        "workspace_id": row.workspace_id,
        "attachment_id": row.attachment_id,
        "display_name": row.display_name,
        "inputs": row.inputs,
        "created_at": row.created_at,
        "updated_at": row.updated_at,
    })
}

async fn authenticate_reader(
    state: &OverlayInspectorState,
    headers: &HeaderMap,
) -> Result<Uuid, Response> {
    authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map(|user| user.user_id)
        .map_err(IntoResponse::into_response)
}

async fn authenticate_mutator(
    state: &OverlayInspectorState,
    headers: &HeaderMap,
) -> Result<Uuid, Response> {
    authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map(|user| user.user_id)
        .map_err(IntoResponse::into_response)
}

async fn list_inspectors(
    State(state): State<OverlayInspectorState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, attachment_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<Json<Value>, Response> {
    let user_id = authenticate_reader(&state, &headers).await?;
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewOverlayInspectors,
    )
    .await
    .map_err(store_error)?;
    let rows = list_overlay_inspectors(
        state.store.pool(),
        OverlaySurfaceTarget {
            lab_id,
            attachment_id,
            user_id,
        },
    )
    .await
    .map_err(store_error)?;
    let inspectors: Vec<Value> = rows.iter().map(inspector_payload).collect();
    Ok(Json(json!({
        "inspectors": inspectors,
        "total": inspectors.len(),
    })))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateInspectorBody {
    package_name: String,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    inputs: Option<Value>,
}

async fn create_inspector(
    State(state): State<OverlayInspectorState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, attachment_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<CreateInspectorBody>,
) -> Result<Response, Response> {
    let user_id = authenticate_mutator(&state, &headers).await?;
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageOverlayInspectors,
    )
    .await
    .map_err(store_error)?;
    let inputs = match body.inputs {
        None => json!({}),
        Some(Value::Object(map)) => Value::Object(map),
        Some(_) => {
            return Err(error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "inputs must be an object".to_string(),
            ))
        }
    };
    let row = create_overlay_inspector(
        state.store.pool(),
        state.store.authorization(),
        CreateOverlayInspector {
            target: OverlaySurfaceTarget {
                lab_id,
                attachment_id,
                user_id,
            },
            package_name: body.package_name,
            display_name: body.display_name,
            inputs,
        },
    )
    .await
    .map_err(dispatched_store_error)?;
    Ok((StatusCode::CREATED, Json(inspector_payload(&row))).into_response())
}

async fn delete_inspector(
    State(state): State<OverlayInspectorState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, attachment_id, inspector_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
) -> Result<Response, Response> {
    let user_id = authenticate_mutator(&state, &headers).await?;
    delete_overlay_inspector(
        state.store.pool(),
        state.store.authorization(),
        OverlaySurfaceTarget {
            lab_id,
            attachment_id,
            user_id,
        },
        inspector_id,
    )
    .await
    .map_err(dispatched_store_error)?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn record_diagnostic(
    State(state): State<OverlayInspectorState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, attachment_id, inspector_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(input): crate::ApiJson<
        athena_core_control_service::store::overlay_inspectors::InspectorDiagnosticInput,
    >,
) -> Result<StatusCode, Response> {
    let user_id = authenticate_mutator(&state, &headers).await?;
    athena_core_control_service::store::overlay_inspectors::append_diagnostic(
        state.store.pool(),
        state.store.authorization(),
        OverlaySurfaceTarget {
            lab_id,
            attachment_id,
            user_id,
        },
        inspector_id,
        input,
    )
    .await
    .map_err(dispatched_store_error)?;
    Ok(StatusCode::NO_CONTENT)
}
