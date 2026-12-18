use super::*;
use athena_json_contracts::inspector::{InspectorRunContext, RequiredNullable};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BootstrapRequest {
    package_name: String,
    #[serde(default)]
    run_ids: Vec<Uuid>,
    #[serde(default)]
    inputs: serde_json::Value,
}

#[derive(Debug, Serialize)]
pub(super) struct BootstrapResponse {
    session_key: String,
    package_name: String,
    bundle_url: String,
    bundle_revision: String,
    asset_grant_renew_after_seconds: i64,
    inspector_origin: String,
    runs: Vec<InspectorRunContext>,
    inputs: serde_json::Value,
}

/// Build one attachment-scoped inspector session.
pub(super) async fn bootstrap_attachment_inspector(
    State(state): State<InspectorRouteState>,
    crate::ApiPath(attachment_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<BootstrapRequest>,
) -> Result<Json<BootstrapResponse>, Response> {
    let user = crate::auth::authenticate_human_user(state.store.pool(), &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;

    if !valid_inspector_package_name(&body.package_name) {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "inspector package name must be one non-hidden path component",
        )
            .into_response());
    }

    if !inspector_session_capability_allowed("inspector_live_session", "browser_ui") {
        return Err((StatusCode::FORBIDDEN, "inspector session not permitted").into_response());
    }

    let access =
        resolve_attachment_inspector_access(state.store.pool(), attachment_id, user.user_id)
            .await
            .map_err(store_response)?
            .ok_or_else(|| (StatusCode::NOT_FOUND, "attachment not found").into_response())?;
    let lab_id = access.lab_id;
    require_inspector_lab_action(
        &state.store,
        lab_id,
        user.user_id,
        athena_core_control::LabAction::ViewOverlayInspectors,
    )
    .await?;
    require_inspector_lab_action(
        &state.store,
        lab_id,
        user.user_id,
        athena_core_control::LabAction::ViewAttachments,
    )
    .await?;

    let admitted = verify_inspector_session_runs(&state.store, &body.run_ids, user.user_id, lab_id)
        .await
        .map_err(store_response)?;
    let contexts = athena_core_control_service::store::run_context::read_run_contexts(
        state.store.pool(),
        &admitted,
    )
    .await
    .map_err(store_response)?;
    if contexts.len() != admitted.len() {
        return Err((StatusCode::NOT_FOUND, "inspector run no longer exists").into_response());
    }
    let runs = contexts
        .into_iter()
        .map(|run| InspectorRunContext {
            id: run.id.to_string(),
            run_number: run.run_number.into(),
            name: run
                .name
                .filter(|name| !name.trim().is_empty())
                .map(|name| name.trim().to_owned())
                .unwrap_or_else(|| format!("Run #{}", run.run_number)),
            branch: RequiredNullable(run.launch_source.branch_name().map(str::to_owned)),
            status: athena_core_control::lifecycle::run_status_wire(run.status).to_owned(),
        })
        .collect();
    require_inspector_lab_action(
        &state.store,
        lab_id,
        user.user_id,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    require_inspector_lab_action(
        &state.store,
        lab_id,
        user.user_id,
        athena_core_control::LabAction::ViewArtifacts,
    )
    .await?;
    let session_key = build_inspector_session_key(attachment_id, &body.package_name, &admitted);
    let surface = athena_core_control_service::store::session_attachments::resolve_attachment_inspector_surface(
        state.store.pool(), attachment_id, user.user_id,
    ).await.map_err(store_response)?.ok_or_else(|| (StatusCode::NOT_FOUND, "attachment not found").into_response())?;
    let binding_id = surface.materialization_binding_id.ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "inspector materialization unavailable",
        )
            .into_response()
    })?;
    let catalog = athena_core_control_service::store::inspector_projection::read_inspector_catalog(
        state.store.pool(),
        binding_id,
        surface.authoring_context_id,
    )
    .await
    .map_err(store_response)?
    .ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "inspector has no stored bundle catalog",
        )
            .into_response()
    })?;
    let inspector = catalog
        .catalog
        .inspectors
        .iter()
        .find(|inspector| inspector.name == body.package_name)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "inspector not found").into_response())?;
    let bundle_revision = inspector.bundle_revision.clone().ok_or_else(|| {
        (
            StatusCode::CONFLICT,
            inspector
                .build_error
                .clone()
                .unwrap_or_else(|| "inspector has no successful bundle".into()),
        )
            .into_response()
    })?;
    let bundle_path = build_inspector_bundle_path(
        attachment_id,
        &body.package_name,
        binding_id,
        &bundle_revision,
    );
    let grant = asset_grant::issue(&state.auth, user.user_id, attachment_id, &body.package_name)
        .map_err(|error| {
            ApplicationError::known_internal(format!(
                "failed to issue inspector asset grant: {error}"
            ))
            .into_response()
        })?;
    let bundle_url = format!("{}{}?grant={grant}", state.inspector_origin, bundle_path);

    Ok(Json(BootstrapResponse {
        session_key,
        package_name: body.package_name,
        bundle_url,
        bundle_revision,
        asset_grant_renew_after_seconds: asset_grant::ASSET_GRANT_RENEW_AFTER_SECONDS,
        inspector_origin: state.inspector_origin,
        runs,
        inputs: if body.inputs.is_null() {
            serde_json::json!({})
        } else {
            body.inputs
        },
    }))
}
