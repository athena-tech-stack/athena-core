//! Inspector bootstrap, authorization, data queries, and stored bundle assets.

use crate::ApplicationError;

use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use axum::{
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use uuid::Uuid;

pub const MODULE_OWNER: &str = "inspector_proxy";

mod asset_grant;
mod entrypoint_error;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundle_paths_pin_binding_revision_and_asset() {
        let binding = Uuid::new_v4();
        let revision = "a".repeat(64);
        let path = format!("bundles/{binding}/{revision}/dist/charts.js");
        assert_eq!(
            parse_bundle_path(&path),
            Some((binding, revision.as_str(), "dist/charts.js"))
        );
        for invalid in [
            "dist/index.html".to_owned(),
            format!("bundles/{binding}/latest/dist/index.html"),
            format!("bundles/{binding}/{revision}/src/index.html"),
            format!("bundles/{binding}/{revision}/dist/../manifest.json"),
            format!("bundles/{binding}/{revision}/dist//index.html"),
        ] {
            assert!(parse_bundle_path(&invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn inspector_cookie_security_tracks_the_captured_auth_config() {
        let path = "/api/attachments/00000000-0000-0000-0000-000000000000/inspector/chart";
        let development = asset_grant::cookie("token", path, false);
        assert!(development.contains("HttpOnly; SameSite=Strict"));
        assert!(!development.contains("; Secure"));
        assert!(asset_grant::cookie("token", path, true).ends_with("; Secure"));
    }

    #[tokio::test]
    async fn renewal_route_rejects_a_cookie_without_a_fresh_grant() {
        use tower::ServiceExt;

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://athena:athena@localhost/athena")
            .unwrap();
        let router = asset_routes(
            PgCoreControlStore::new(pool),
            crate::auth::AuthConfig::default(),
            crate::data_plane::DataPlaneState::default(),
        );
        let response = router
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/attachments/{}/inspector/chart/__grant",
                        Uuid::nil()
                    ))
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .header(axum::http::header::COOKIE, "_athena_inspector_grant=stale")
                    .body(axum::body::Body::from(r#"{"grant":""}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(!response
            .headers()
            .contains_key(axum::http::header::SET_COOKIE));
    }
}

// ---------------------------------------------------------------------------
// i1: bootstrap/query — the DB-read half. The security core is run-access
// verification: an inspector session may only bind runs the user can view in
// the selected lab. The metric/artifact/event
// aggregation assembly layers over this.
// ---------------------------------------------------------------------------

/// Verify every requested run belongs to the selected surface lab and is
/// viewable by the caller. Any invalid run rejects the complete session.
pub async fn verify_inspector_session_runs(
    store: &athena_core_control_service::store::PgCoreControlStore,
    run_ids: &[Uuid],
    user_id: Uuid,
    surface_lab_id: Uuid,
) -> Result<Vec<Uuid>, StoreError> {
    let run_ids = dedupe_run_ids(run_ids.iter().copied());
    let grants = athena_core_control_service::store::lab_access::require_runs_access(
        store.pool(),
        store.authorization(),
        &run_ids,
        user_id,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    for grant in &grants {
        if grant.lab_id != surface_lab_id {
            return Err(StoreError::Forbidden(format!(
                "run {} does not belong to the selected inspector surface",
                grant.run_id,
            )));
        }
    }
    Ok(grants.into_iter().map(|grant| grant.run_id).collect())
}

// ---------------------------------------------------------------------------
// i1: the session key + bundle path — pure deterministic builders. The key is
// a SHA-256 digest over the sorted surface payload (json.dumps sort_keys,
// compact separators); the bundle path is the templated iframe entry URL.
// ---------------------------------------------------------------------------

use sha2::{Digest, Sha256};

/// The inspector session key: the sha256 of the canonical attachment payload,
/// first 24 hex chars, prefixed `inspector:`.
pub fn build_inspector_session_key(
    attachment_id: Uuid,
    package_name: &str,
    run_ids: &[Uuid],
) -> String {
    let mut sorted_runs: Vec<String> = run_ids.iter().map(Uuid::to_string).collect();
    sorted_runs.sort();
    sorted_runs.dedup();
    // Explicit recursive sorting matches json.dumps(sort_keys=True) even if
    // another dependency enables serde_json's insertion-order map feature.
    let payload = serde_json::json!({
        "package_name": package_name,
        "run_ids": sorted_runs,
        "surface_id": attachment_id.to_string(),
        "surface_kind": "attachment",
    });
    let canonical = athena_core_control::canonical_json_string(&payload).unwrap_or_default();
    let digest = Sha256::digest(canonical.as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    format!("inspector:{}", &hex[..24])
}

/// The iframe bundle entry path for one canonical attachment surface.
pub fn build_inspector_bundle_path(
    attachment_id: Uuid,
    package_name: &str,
    binding_id: Uuid,
    revision: &str,
) -> String {
    inspector_package_path(
        attachment_id,
        package_name,
        &[
            "bundles",
            &binding_id.to_string(),
            revision,
            "dist",
            "index.html",
        ],
    )
}

fn parse_bundle_path(path: &str) -> Option<(Uuid, &str, &str)> {
    let mut parts = path.splitn(4, '/');
    if parts.next()? != "bundles" {
        return None;
    }
    let binding = Uuid::parse_str(parts.next()?).ok()?;
    let revision = parts.next()?;
    if revision.len() != 64
        || !revision
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return None;
    }
    let asset = parts.next()?;
    if !asset.starts_with("dist/")
        || asset
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == ".." || part.contains('\\'))
    {
        return None;
    }
    Some((binding, revision, asset))
}

fn inspector_package_path(attachment_id: Uuid, package_name: &str, suffix: &[&str]) -> String {
    let attachment_id = attachment_id.to_string();
    let mut url = url::Url::parse("http://inspector.invalid").expect("static origin");
    let mut segments = url.path_segments_mut().expect("hierarchical origin");
    segments
        .clear()
        .extend([
            "api",
            "attachments",
            attachment_id.as_str(),
            "inspector",
            package_name,
        ])
        .extend(suffix.iter().copied());
    drop(segments);
    url.path().to_owned()
}

fn valid_inspector_package_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.starts_with('.')
        && std::path::Path::new(name).components().count() == 1
}

#[cfg(test)]
mod key_tests {
    use super::*;

    #[test]
    fn session_key_matches_python_digest() {
        // Cross-checked against hashlib.sha256(json.dumps(sort_keys=True,
        // separators=(",",":"))).hexdigest()[:24] for the same payload.
        let surface_id = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let run_ids = [
            Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap(),
            Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap(),
        ];
        let key = build_inspector_session_key(surface_id, "my_inspector", &run_ids);
        assert_eq!(key, "inspector:89eb8135e044fa362b3e6f2f");
    }

    #[test]
    fn run_ids_order_does_not_change_the_key() {
        let surface_id = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let forward = [
            Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap(),
            Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap(),
        ];
        let reverse = [forward[1], forward[0]];
        assert_eq!(
            build_inspector_session_key(surface_id, "p", &forward),
            build_inspector_session_key(surface_id, "p", &reverse),
        );
    }

    #[test]
    fn duplicate_run_ids_do_not_change_the_key() {
        let surface_id = Uuid::new_v4();
        let run_id = Uuid::new_v4();
        assert_eq!(
            build_inspector_session_key(surface_id, "p", &[run_id]),
            build_inspector_session_key(surface_id, "p", &[run_id, run_id]),
        );
    }

    #[test]
    fn session_capability_gate_admits_only_browser_ui() {
        assert!(inspector_session_capability_allowed(
            "inspector_live_session",
            "browser_ui"
        ));
        assert!(!inspector_session_capability_allowed(
            "inspector_live_session",
            "daemon_internal"
        ));
        assert!(!inspector_session_capability_allowed(
            "unknown_session",
            "browser_ui"
        ));
    }

    #[test]
    fn bundle_path_is_attachment_scoped() {
        let id = Uuid::nil();
        assert!(build_inspector_bundle_path(id, "p", id, &"a".repeat(64)).contains("/attachments/"));
        assert!(
            build_inspector_bundle_path(id, "chart name", id, &"a".repeat(64))
                .contains("chart%20name")
        );
    }
}

// ---------------------------------------------------------------------------
// i1: the session capability gate — the static allowlist authorize_session
// enforces (interaction_policy._SESSION_CAPABILITIES). inspector_live_session
// admits only the browser_ui capability. Pure; no I/O.
// ---------------------------------------------------------------------------

/// Whether a capability may open the named control-plane session
/// (ensure_session_allowed parity for the inspector session). Unknown session
/// names and disallowed capabilities are rejected.
pub fn inspector_session_capability_allowed(session_name: &str, capability: &str) -> bool {
    match session_name {
        "inspector_live_session" => capability == "browser_ui",
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// i1: attachment bootstrap/query routes.
// ---------------------------------------------------------------------------

use axum::{
    extract::{Path, State},
    routing::post,
    Json, Router,
};
use serde::{Deserialize, Serialize};

#[derive(Clone)]
struct InspectorRouteState {
    store: PgCoreControlStore,
    auth: crate::auth::AuthConfig,
    inspector_origin: String,
}

pub fn bootstrap_routes(
    store: PgCoreControlStore,
    auth: crate::auth::AuthConfig,
    inspector_origin: String,
) -> Router {
    let state = InspectorRouteState {
        store,
        auth,
        inspector_origin,
    };
    Router::new()
        .route(
            "/api/attachments/:attachment_id/inspector-sessions/bootstrap",
            post(bootstrap_attachment_inspector),
        )
        .route(
            "/api/attachments/:attachment_id/inspector-sessions/query",
            post(query_attachment_inspector),
        )
        .route(
            "/api/attachments/:attachment_id/inspector-sessions/authorize-metric-read",
            post(authorize_attachment_metric_read),
        )
        .with_state(state)
}

#[derive(Clone)]
struct InspectorAssetState {
    store: PgCoreControlStore,
    auth: crate::auth::AuthConfig,
    data_plane: crate::data_plane::DataPlaneState,
}

/// Serve registered inspector bundle assets. The initial document carries a short-lived grant
/// scoped to one attachment/package; the response exchanges it for a
/// path-scoped cookie so relative sub-resources authenticate.
pub fn asset_routes(
    store: PgCoreControlStore,
    auth: crate::auth::AuthConfig,
    data_plane: crate::data_plane::DataPlaneState,
) -> Router {
    let state = InspectorAssetState {
        store,
        auth,
        data_plane,
    };
    Router::new()
        .route(
            "/api/attachments/:attachment_id/inspector/:name/__grant",
            post(renew_attachment_inspector_grant),
        )
        .route(
            "/api/attachments/:attachment_id/inspector/:name/*path",
            axum::routing::get(proxy_attachment_inspector_file),
        )
        .route(
            "/api/attachments/:attachment_id/inspector-sessions/artifacts/:artifact_id/data",
            post(attachment_inspector_artifact_data),
        )
        .with_state(state)
}

/// The artifact-data request body (InspectorSessionArtifactRequest: session_key
/// + the nested session context). A POST, not a GET — the descriptor is
/// resolved server-side with a fixed expiry.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArtifactDataRequest {
    session_key: String,
    context: InspectorSessionContext,
}

const ARTIFACT_DATA_EXPIRES_IN: i64 = 900;

async fn attachment_inspector_artifact_data(
    State(state): State<InspectorAssetState>,
    Path((attachment_id, artifact_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<ArtifactDataRequest>,
) -> Response {
    inspector_artifact_data(&state, attachment_id, artifact_id, &body, &headers).await
}

/// The inspector artifact-data descriptor: authenticate, verify the session key
/// binds this context and the artifact has an admitted run relationship, then delegate
/// to the data-plane descriptor. The scope check (get_artifact_meta returns
/// None for out-of-scope) is the security boundary.
async fn inspector_artifact_data(
    state: &InspectorAssetState,
    attachment_id: Uuid,
    artifact_id: Uuid,
    body: &ArtifactDataRequest,
    headers: &HeaderMap,
) -> Response {
    let user = match crate::auth::authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
    {
        Ok(user) => user,
        Err(error) => return error.into_response(),
    };
    let surface_lab_id =
        match resolve_attachment_inspector_access(state.store.pool(), attachment_id, user.user_id)
            .await
        {
            Ok(Some(access)) => access.lab_id,
            Ok(None) => return (StatusCode::NOT_FOUND, "attachment not found").into_response(),
            Err(error) => return store_response(error),
        };
    if let Err(response) = require_inspector_lab_action(
        &state.store,
        surface_lab_id,
        user.user_id,
        athena_core_control::LabAction::ViewOverlayInspectors,
    )
    .await
    {
        return response;
    }
    if let Err(response) = require_inspector_lab_action(
        &state.store,
        surface_lab_id,
        user.user_id,
        athena_core_control::LabAction::ViewAttachments,
    )
    .await
    {
        return response;
    }
    if let Err(response) = require_inspector_lab_action(
        &state.store,
        surface_lab_id,
        user.user_id,
        athena_core_control::LabAction::ViewArtifacts,
    )
    .await
    {
        return response;
    }
    let admitted = match verify_inspector_session_runs(
        &state.store,
        &body.context.run_ids,
        user.user_id,
        surface_lab_id,
    )
    .await
    {
        Ok(admitted) => admitted,
        Err(error) => return store_response(error),
    };
    let expected =
        build_inspector_session_key(attachment_id, &body.context.package_name, &admitted);
    if body.session_key != expected {
        return (
            StatusCode::FORBIDDEN,
            "inspector session key does not match artifact context",
        )
            .into_response();
    }
    // Content admission uses the same exact relationship scope as artifact queries.
    match inspector_get_artifact_meta(&state.store, &admitted, artifact_id).await {
        Ok(Some(_)) => {}
        Ok(None) => return (StatusCode::NOT_FOUND, "artifact not in session").into_response(),
        Err(error) => return store_response(error),
    }
    crate::data_plane::artifact_data_descriptor(
        state.store.clone(),
        state.data_plane.clone(),
        artifact_id,
        ARTIFACT_DATA_EXPIRES_IN,
    )
    .await
    .map(axum::Json)
    .into_response()
}

#[derive(Debug, Deserialize)]
struct AssetQuery {
    grant: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RenewAssetGrantRequest {
    grant: String,
}

async fn renew_attachment_inspector_grant(
    State(state): State<InspectorAssetState>,
    Path((attachment_id, name)): Path<(Uuid, String)>,
    crate::ApiJson(body): crate::ApiJson<RenewAssetGrantRequest>,
) -> Response {
    // Only the newly minted grant in the body may renew the cookie. An old
    // cookie alone must never extend its own lifetime.
    let (user, grant) = match asset_grant::authenticate(
        state.store.pool(),
        &state.auth,
        &HeaderMap::new(),
        Some(&body.grant),
        attachment_id,
        &name,
    )
    .await
    {
        Ok(value) => value,
        Err(error) => return error.into_response(),
    };
    if let Err(response) = authorization::require_attachment_inspector_asset_access(
        &state.store,
        attachment_id,
        user.user_id,
    )
    .await
    {
        return response;
    }
    let cookie = asset_grant::cookie(
        &grant,
        &inspector_surface_path(attachment_id, &name),
        state.auth.secure_cookies,
    );
    let mut response = StatusCode::NO_CONTENT.into_response();
    if let Ok(value) = cookie.parse() {
        response
            .headers_mut()
            .insert(axum::http::header::SET_COOKIE, value);
    }
    response
}

async fn proxy_attachment_inspector_file(
    State(state): State<InspectorAssetState>,
    Path((attachment_id, name, path)): Path<(Uuid, String, String)>,
    axum::extract::Query(query): axum::extract::Query<AssetQuery>,
    headers: HeaderMap,
) -> Response {
    let response =
        serve_attachment_asset(&state, attachment_id, &name, &path, &query, &headers).await;
    let asset_path = parse_bundle_path(&path)
        .map(|(_, _, asset)| asset)
        .unwrap_or(&path);
    entrypoint_error::present_entrypoint_failure(asset_path, response).await
}

/// The attachment asset serve: resolve the attachment's host endpoint via its
/// runtime surface, then relay with the attachment's workspace identity.
async fn serve_attachment_asset(
    state: &InspectorAssetState,
    attachment_id: Uuid,
    name: &str,
    path: &str,
    query: &AssetQuery,
    headers: &HeaderMap,
) -> Response {
    let (user, grant) = match asset_grant::authenticate(
        state.store.pool(),
        &state.auth,
        headers,
        query.grant.as_deref(),
        attachment_id,
        name,
    )
    .await
    {
        Ok(value) => value,
        Err(error) => return error.into_response(),
    };
    let access = match authorization::require_attachment_inspector_asset_access(
        &state.store,
        attachment_id,
        user.user_id,
    )
    .await
    {
        Ok(access) => access,
        Err(response) => return response,
    };
    let surface = match athena_core_control_service::store::session_attachments::resolve_attachment_inspector_surface(
        state.store.pool(),
        attachment_id,
        user.user_id,
    )
    .await
    {
        Ok(Some(surface)) => surface,
        Ok(None) => return (StatusCode::NOT_FOUND, "attachment not found").into_response(),
        Err(error) => return store_response(error),
    };
    let Some(binding_id) = surface.materialization_binding_id else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "inspector source unavailable",
        )
            .into_response();
    };
    let Some((requested_binding, revision, asset_path)) = parse_bundle_path(path) else {
        return (StatusCode::NOT_FOUND, "invalid inspector bundle path").into_response();
    };
    if requested_binding != binding_id {
        return (StatusCode::CONFLICT, "inspector source has changed").into_response();
    }
    let mut response = crate::inspector_bundles::serve_asset(
        &state.store,
        &state.data_plane,
        access.lab_id,
        binding_id,
        name,
        revision,
        asset_path,
    )
    .await;
    let cookie = asset_grant::cookie(
        &grant,
        &inspector_surface_path(attachment_id, name),
        state.auth.secure_cookies,
    );
    if let Ok(cookie) = cookie.parse() {
        response
            .headers_mut()
            .insert(axum::http::header::SET_COOKIE, cookie);
    }
    response
}

fn inspector_surface_path(attachment_id: Uuid, package_name: &str) -> String {
    inspector_package_path(attachment_id, package_name, &[])
}

/// The stable session context nested in query/artifact requests
/// (InspectorSessionContext: {package_name, run_ids}). deny_unknown_fields
/// keeps extra nested fields invalid.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct InspectorSessionContext {
    package_name: String,
    #[serde(default)]
    run_ids: Vec<Uuid>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryRequest {
    session_key: String,
    context: InspectorSessionContext,
    query_name: String,
    #[serde(default)]
    params: serde_json::Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchArtifactsParams {
    #[serde(default, deserialize_with = "crate::run_api::deserialize_node_target")]
    target: Option<athena_core_control::node_target::NodeTarget>,
    #[serde(default)]
    selection: ArtifactSelection,
    #[serde(default, rename = "run_ids")]
    _run_ids: Vec<Uuid>,
    node_id: Option<String>,
    #[serde(default)]
    tags: Vec<String>,
    name_pattern: Option<String>,
    mime_type: Option<String>,
    #[serde(default = "default_inspector_query_limit")]
    limit: i64,
    cursor: Option<String>,
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ArtifactSelection {
    #[default]
    Page,
    LatestPerRun,
}

const fn default_inspector_query_limit() -> i64 {
    1000
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryEventsParams {
    #[serde(default, rename = "run_ids")]
    _run_ids: Vec<Uuid>,
    #[serde(default)]
    event_types: Vec<String>,
    event_name: Option<String>,
    node_id: Option<String>,
    #[serde(default = "default_inspector_query_limit")]
    limit: i64,
}

fn dedupe_run_ids(run_ids: impl IntoIterator<Item = Uuid>) -> Vec<Uuid> {
    let mut seen = std::collections::HashSet::new();
    run_ids
        .into_iter()
        .filter(|run_id| seen.insert(*run_id))
        .collect()
}

fn parse_inspector_query_run_ids(params: &serde_json::Value) -> Result<Option<Vec<Uuid>>, ()> {
    if params.is_null() {
        return Ok(None);
    }
    let object = params.as_object().ok_or(())?;
    match object.get("run_ids") {
        Some(run_ids) => serde_json::from_value::<Vec<Uuid>>(run_ids.clone())
            .map(|run_ids| Some(dedupe_run_ids(run_ids)))
            .map_err(|_| ()),
        None => Ok(None),
    }
}

/// The attachment query route — resolves the attachment's lab via its session,
/// then dispatches over the shared query engine with the "attachment" surface.
async fn query_attachment_inspector(
    State(state): State<InspectorRouteState>,
    crate::ApiPath(attachment_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<QueryRequest>,
) -> Result<Json<serde_json::Value>, Response> {
    let user = crate::auth::authenticate_human_user(state.store.pool(), &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;

    if !valid_inspector_package_name(&body.context.package_name) {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "inspector package name must be one non-hidden path component",
        )
            .into_response());
    }
    let access =
        resolve_attachment_inspector_access(state.store.pool(), attachment_id, user.user_id)
            .await
            .map_err(store_response)?
            .ok_or_else(|| (StatusCode::NOT_FOUND, "attachment not found").into_response())?;
    run_inspector_query(&state, attachment_id, access.lab_id, user.user_id, body).await
}

/// Validate each consumer before sharing a metric snapshot in the browser. No data is read.
async fn authorize_attachment_metric_read(
    State(state): State<InspectorRouteState>,
    crate::ApiPath(attachment_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<QueryRequest>,
) -> Result<StatusCode, Response> {
    if body.query_name != "read_metric_points" {
        return Err((StatusCode::BAD_REQUEST, "expected read_metric_points").into_response());
    }
    let user = crate::auth::authenticate_human_user(state.store.pool(), &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    let access =
        resolve_attachment_inspector_access(state.store.pool(), attachment_id, user.user_id)
            .await
            .map_err(store_response)?
            .ok_or_else(|| (StatusCode::NOT_FOUND, "attachment not found").into_response())?;
    authorize_inspector_query(&state, attachment_id, access.lab_id, user.user_id, &body).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn authorize_inspector_query(
    state: &InspectorRouteState,
    attachment_id: Uuid,
    lab_id: Uuid,
    user_id: Uuid,
    body: &QueryRequest,
) -> Result<Vec<Uuid>, Response> {
    if !valid_inspector_package_name(&body.context.package_name) {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid inspector package name",
        )
            .into_response());
    }
    let Some(query_action) = inspector_query_action(&body.query_name) else {
        return Err((StatusCode::BAD_REQUEST, "unknown query_name").into_response());
    };

    require_inspector_lab_action(
        &state.store,
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewOverlayInspectors,
    )
    .await?;
    require_inspector_lab_action(
        &state.store,
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewAttachments,
    )
    .await?;
    require_inspector_lab_action(&state.store, lab_id, user_id, query_action).await?;

    let admitted =
        verify_inspector_session_runs(&state.store, &body.context.run_ids, user_id, lab_id)
            .await
            .map_err(store_response)?;

    // The key binds the query to its context: it must match the one a bootstrap
    // over the same (surface, package, admitted runs) would have produced.
    let expected =
        build_inspector_session_key(attachment_id, &body.context.package_name, &admitted);
    if body.session_key != expected {
        return Err((
            StatusCode::FORBIDDEN,
            "inspector session key does not match query context",
        )
            .into_response());
    }

    // The optional params.run_ids narrow the query; they may not widen scope.
    let scoped = parse_inspector_query_run_ids(&body.params)
        .map_err(|_| {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "params.run_ids must be an array of UUIDs",
            )
                .into_response()
        })?
        .unwrap_or_else(|| admitted.clone());
    if !query_run_scope_allowed(&admitted, &scoped) {
        return Err((
            StatusCode::FORBIDDEN,
            "query may only target runs in the inspector session",
        )
            .into_response());
    }

    if body.query_name == "read_metric_points" {
        let params: crate::events::metrics::ReadMetricPointsRequest =
            serde_json::from_value(body.params.clone()).map_err(|_| {
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid read_metric_points params",
                )
                    .into_response()
            })?;
        let run_id = Uuid::parse_str(params.series.run_id.trim()).map_err(|_| {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "series.run_id must be a UUID",
            )
                .into_response()
        })?;
        if !admitted.contains(&run_id) {
            return Err((
                StatusCode::FORBIDDEN,
                "metric series must belong to a run in the inspector session",
            )
                .into_response());
        }
    }
    Ok(scoped)
}

/// The shared query engine: validate the session key binds this query context,
/// verify the run scope, and dispatch a canonical query.
async fn run_inspector_query(
    state: &InspectorRouteState,
    attachment_id: Uuid,
    lab_id: Uuid,
    user_id: Uuid,
    body: QueryRequest,
) -> Result<Json<serde_json::Value>, Response> {
    let scoped = authorize_inspector_query(state, attachment_id, lab_id, user_id, &body).await?;

    let result = match body.query_name.as_str() {
        "get_run_profile" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Params {
                run_id: Uuid,
            }
            let params: Params = serde_json::from_value(body.params).map_err(|_| {
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "get_run_profile requires one run_id",
                )
                    .into_response()
            })?;
            if !query_run_scope_allowed(&scoped, &[params.run_id]) {
                return Err((
                    StatusCode::FORBIDDEN,
                    "run is outside the inspector session",
                )
                    .into_response());
            }
            let profile = state
                .store
                .get_run_inspection_profile(params.run_id)
                .await
                .map_err(store_response)?;
            serde_json::json!({ "profile": profile })
        }
        "query_events" => {
            let raw_params = if body.params.is_null() {
                serde_json::json!({})
            } else {
                body.params.clone()
            };
            let params: QueryEventsParams = serde_json::from_value(raw_params).map_err(|_| {
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid query_events params",
                )
                    .into_response()
            })?;
            serde_json::json!({
            "events": inspector_query_events(
                &state.store,
                &scoped,
                &params.event_types,
                params.event_name.as_deref(),
                params.node_id.as_deref(),
                params.limit.clamp(1, 1_000),
            )
                .await
                .map_err(store_response)?,
            })
        }
        "list_metric_series" => {
            let raw_params = if body.params.is_null() {
                serde_json::json!({})
            } else {
                body.params.clone()
            };
            let mut params: crate::events::metrics::ListMetricSeriesRequest =
                serde_json::from_value(raw_params).map_err(|_| {
                    (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "invalid list_metric_series params",
                    )
                        .into_response()
                })?;
            params.run_ids = scoped.iter().map(Uuid::to_string).collect();
            if scoped.is_empty() {
                return Ok(Json(
                    serde_json::json!({ "series": [], "next_cursor": null }),
                ));
            }
            serde_json::to_value(
                crate::events::metrics::list_metric_series_for_user(
                    &state.store,
                    &state.auth.secret_key,
                    user_id,
                    params,
                )
                .await
                .map_err(IntoResponse::into_response)?,
            )
            .map_err(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to serialize metric series",
                )
                    .into_response()
            })?
        }
        "read_metric_points" => {
            let params: crate::events::metrics::ReadMetricPointsRequest =
                serde_json::from_value(body.params.clone()).map_err(|_| {
                    (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "invalid read_metric_points params",
                    )
                        .into_response()
                })?;
            serde_json::to_value(
                crate::events::metrics::read_metric_points_for_user(
                    &state.store,
                    &state.auth.secret_key,
                    user_id,
                    params,
                )
                .await
                .map_err(IntoResponse::into_response)?,
            )
            .map_err(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to serialize metric points",
                )
                    .into_response()
            })?
        }
        "search_artifacts" => {
            let raw_params = if body.params.is_null() {
                serde_json::json!({})
            } else {
                body.params.clone()
            };
            let params: SearchArtifactsParams =
                serde_json::from_value(raw_params).map_err(|_| {
                    (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "invalid search_artifacts params",
                    )
                        .into_response()
                })?;
            if params.node_id.is_some() && params.target.is_some() {
                return Err((
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "use either node_id or target",
                )
                    .into_response());
            }
            let node_targets = match params.target.as_ref() {
                Some(target) => Some(
                    state
                        .store
                        .resolve_node_target(&scoped, target)
                        .await
                        .map_err(store_response)?,
                ),
                None => None,
            };
            if params.selection == ArtifactSelection::LatestPerRun {
                if params.cursor.is_some() || body.params.get("limit").is_some() {
                    return Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "latest_per_run does not accept pagination",
                    )
                        .into_response());
                }
                return Ok(Json(serde_json::json!({
                    "artifacts": inspector_latest_artifacts(
                        &state.store, &scoped, params.node_id.as_deref(), &params.tags,
                        params.name_pattern.as_deref(), params.mime_type.as_deref(), node_targets.as_deref()).await.map_err(store_response)?,
                    "next_cursor": null,
                })));
            }
            let scope_digest = artifact_scope_digest(
                &scoped,
                params.node_id.as_deref(),
                &params.tags,
                params.name_pattern.as_deref(),
                params.mime_type.as_deref(),
                params.target.as_ref(),
            );
            let cursor = match params.cursor.as_deref() {
                Some(token) => Some(
                    decode_artifact_cursor(token, &state.auth.secret_key, &scope_digest).map_err(
                        |error| match error {
                            ArtifactCursorError::Invalid => {
                                (StatusCode::UNPROCESSABLE_ENTITY, "invalid artifact cursor")
                                    .into_response()
                            }
                            ArtifactCursorError::ScopeMismatch => (
                                StatusCode::CONFLICT,
                                "artifact cursor does not match this query",
                            )
                                .into_response(),
                        },
                    )?,
                ),
                None => None,
            };
            let page = inspector_search_artifacts(
                &state.store,
                &scoped,
                params.node_id.as_deref(),
                &params.tags,
                params.name_pattern.as_deref(),
                params.mime_type.as_deref(),
                params.limit.clamp(1, 1_000),
                cursor.as_ref(),
                node_targets.as_deref(),
            )
            .await
            .map_err(store_response)?;
            serde_json::json!({
                "artifacts": page.artifacts,
                "next_cursor": page.next_position.as_ref().map(|position| {
                    encode_artifact_cursor(&state.auth.secret_key, &scope_digest, position)
                }),
            })
        }
        "get_artifact_meta" => {
            let artifact_id = body
                .params
                .get("artifact_id")
                .and_then(serde_json::Value::as_str)
                .and_then(|s| Uuid::parse_str(s).ok())
                .ok_or_else(|| {
                    (StatusCode::UNPROCESSABLE_ENTITY, "artifact_id required").into_response()
                })?;
            match inspector_get_artifact_meta(&state.store, &scoped, artifact_id)
                .await
                .map_err(store_response)?
            {
                Some(meta) => meta,
                None => return Err((StatusCode::NOT_FOUND, "artifact not found").into_response()),
            }
        }
        _ => return Err((StatusCode::BAD_REQUEST, "unknown query_name").into_response()),
    };
    Ok(Json(result))
}

mod bootstrap;
use bootstrap::bootstrap_attachment_inspector;

mod authorization;
pub use authorization::{
    inspector_query_action, is_canonical_inspector_query, query_run_scope_allowed,
};
use authorization::{
    require_inspector_lab_action, resolve_attachment_inspector_access, store_response,
};

#[cfg(test)]
mod query_scope_tests;

mod artifact_cursor;
mod queries;

use artifact_cursor::{
    artifact_scope_digest, decode_artifact_cursor, encode_artifact_cursor, ArtifactCursorError,
};
pub use queries::{
    inspector_get_artifact_meta, inspector_latest_artifacts, inspector_query_events,
    inspector_search_artifacts,
};
