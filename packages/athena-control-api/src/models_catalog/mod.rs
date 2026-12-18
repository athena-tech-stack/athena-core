//! Canonical lab-effective inference catalog and team connection control plane.
//!
//! A Model is semantic identity, a Connection owns transport and trust, and a
//! Route joins the two into the exact executable identity stored by an Agent.

use crate::ApplicationError;

use athena_core_control::TeamAction;
use athena_core_control_service::{
    crypto::CredentialCipher,
    store::{PgCoreControlStore, StoreError},
};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use uuid::Uuid;

use crate::{
    config::validate_inference_auth_header_name,
    inference_auth::InferenceConnectionAuthMode,
    runtime::inference_adapter_from_storage,
    turn_driver::model_access::{
        configured_default_route_id, effective_default_route_id,
        preloaded_model_route_availability, validate_inference_credential_header_value,
        EffectiveDefaultRouteCandidate, ModelRouteAccessInput, ModelRouteAvailability,
        ModelRouteUnavailable,
    },
};

pub const MODULE_OWNER: &str = "model catalog";
/// Code-owned abuse guard; billing tiers never resolve or override this value.
const TEAM_CONNECTION_SAFETY_LIMIT: i64 = 256;

mod connections;
mod http;
pub(crate) mod lab;
pub(crate) use connections::{
    create_connection_for_user, disable_connection_for_user, update_connection_routes_for_user,
};
use connections::{
    create_connection_response, disable_connection_tx, insert_connection_tx,
    reconcile_connection_routes, update_connection_routes_response, ConnectionOwner,
};
pub use http::{public_api_routes, routes};

/// Transport-independent model and connection operations. Each operation
/// authorizes its caller; adapters supply authenticated identity only.
#[derive(Clone)]
pub(crate) struct ModelCatalogApplication {
    store: PgCoreControlStore,
    inference: Arc<crate::config::InferenceConfig>,
    cipher: Option<Arc<CredentialCipher>>,
}

impl ModelCatalogApplication {
    pub(crate) fn new(
        store: PgCoreControlStore,
        inference: Arc<crate::config::InferenceConfig>,
        cipher: Option<Arc<CredentialCipher>>,
    ) -> Self {
        Self {
            store,
            inference,
            cipher,
        }
    }
}

fn team_connection_safety_limit_reached(active_connections: i64) -> bool {
    active_connections >= TEAM_CONNECTION_SAFETY_LIMIT
}

fn app_error(status: StatusCode, detail: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn store_error(error: impl std::fmt::Display) -> ApplicationError {
    app_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}

fn commit_error(error: impl std::fmt::Display) -> ApplicationError {
    ApplicationError::outcome_unknown_from_status(
        StatusCode::INTERNAL_SERVER_ERROR,
        error.to_string(),
    )
}

fn authorization_store_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::Forbidden(_) => {
            app_error(StatusCode::FORBIDDEN, "Not authorized for this team")
        }
        other => store_error(other),
    }
}

async fn require_team_action(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    action: TeamAction,
) -> Result<(), ApplicationError> {
    state
        .store
        .authorize_team_action(team_id, user_id, action)
        .await
        .map_err(|error| match error {
            StoreError::Forbidden(_) => {
                app_error(StatusCode::FORBIDDEN, "Not authorized for this team")
            }
            error => store_error(error),
        })?;
    Ok(())
}

async fn lab_team_for_member(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    lab_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
        .fetch_optional(state.store.pool())
        .await
        .map_err(store_error)?
        .ok_or_else(|| app_error(StatusCode::NOT_FOUND, "Lab not found"))?;
    state
        .store
        .authorize_team_action(team_id, user_id, TeamAction::ViewModelCatalog)
        .await
        .map_err(|error| match error {
            StoreError::Forbidden(_) => app_error(StatusCode::NOT_FOUND, "Lab not found"),
            error => store_error(error),
        })?;
    Ok(team_id)
}

#[derive(Debug, sqlx::FromRow)]
struct RouteRow {
    thinking_options: sqlx::types::Json<Vec<athena_core_control::inference::ThinkingChoice>>,
    route_id: Uuid,
    model_id: Uuid,
    model_key: String,
    model_name: String,
    model_label: String,
    model_description: Option<String>,
    connection_id: Uuid,
    connection_name: String,
    connection_scope: String,
    adapter: String,
    endpoint_url: String,
    auth_mode: String,
    auth_header_name: Option<String>,
    secret_source: String,
    secret_env_var: Option<String>,
    encrypted_credential: Option<String>,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
    route_sort_order: i32,
    model_sort_order: i32,
}

impl RouteRow {
    fn access_input(&self) -> ModelRouteAccessInput {
        ModelRouteAccessInput {
            model_route_id: self.route_id,
            model_id: self.model_id,
            model_key: self.model_key.clone(),
            connection_id: self.connection_id,
            adapter: self.adapter.clone(),
            endpoint_url: self.endpoint_url.clone(),
            auth_mode: self.auth_mode.clone(),
            auth_header_name: self.auth_header_name.clone(),
            secret_source: self.secret_source.clone(),
            secret_env_var: self.secret_env_var.clone(),
            encrypted_credential: self.encrypted_credential.clone(),
            connection_scope: self.connection_scope.clone(),
            context_window_tokens: self.context_window_tokens,
            auto_compact_input_tokens: self.auto_compact_input_tokens,
        }
    }
}

async fn route_rows(pool: &sqlx::PgPool, team_id: Uuid) -> Result<Vec<RouteRow>, sqlx::Error> {
    athena_core_control_service::query_as_checked!(
        RouteRow,
        r#"SELECT
             route.id AS route_id, route.thinking_options,
             model.id AS model_id,
             model.model_key,
             model.name AS model_name,
             model.label AS model_label,
             model.description AS model_description,
             connection.id AS connection_id,
             connection.name AS connection_name,
             connection.scope AS connection_scope,
             route.adapter,
             connection.endpoint_url,
             connection.auth_mode,
             connection.auth_header_name,
             connection.secret_source,
             connection.secret_env_var,
             connection.encrypted_credential,
             model.context_window_tokens,
             model.auto_compact_input_tokens,
             route.sort_order AS route_sort_order,
             model.sort_order AS model_sort_order
           FROM model_routes route
           JOIN models model ON model.id = route.model_id
           JOIN inference_connections connection
             ON connection.id = route.inference_connection_id
           WHERE (model.scope = 'installation' OR model.team_id = $1)
             AND (connection.scope = 'installation' OR connection.team_id = $1)
             AND model.is_active = true
             AND model.is_manifest_present = true
             AND connection.is_active = true
             AND route.is_active = true
           ORDER BY model.sort_order, route.sort_order, model.label, connection.name, route.id"#,
        team_id,
    )
    .fetch_all(pool)
    .await
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
struct UnavailableReason {
    code: String,
    short_label: String,
    detail: String,
    required_action: Option<String>,
}

impl UnavailableReason {
    fn new(code: &str, short_label: &str, detail: impl Into<String>, action: Option<&str>) -> Self {
        Self {
            code: code.to_string(),
            short_label: short_label.to_string(),
            detail: detail.into(),
            required_action: action.map(str::to_string),
        }
    }
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
struct RouteModel {
    id: Uuid,
    model_key: String,
    name: String,
    label: String,
    description: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
struct RouteConnection {
    id: Uuid,
    name: String,
    scope: String,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
struct RouteProjection {
    thinking_options: Vec<athena_core_control::inference::ThinkingChoice>,
    id: Uuid,
    model: RouteModel,
    connection: RouteConnection,
    display_label: String,
    selectable: bool,
    unavailable_reason: Option<UnavailableReason>,
}

fn connection_configuration_action(row: &RouteRow) -> &'static str {
    if row.connection_scope == "team" {
        "configure_connection"
    } else {
        "contact_installation_admin"
    }
}

fn project_route(row: &RouteRow, availability: ModelRouteAvailability) -> RouteProjection {
    let unavailable_reason = match availability {
        ModelRouteAvailability::Available => None,
        ModelRouteAvailability::Unavailable(ModelRouteUnavailable::CredentialMissing) => {
            Some(UnavailableReason::new(
                "credential_missing",
                "Credential missing",
                format!(
                    "Model connection {:?} does not have a usable credential.",
                    row.connection_name
                ),
                Some(connection_configuration_action(row)),
            ))
        }
        ModelRouteAvailability::Unavailable(ModelRouteUnavailable::ConnectionInvalid) => {
            Some(UnavailableReason::new(
                "connection_invalid",
                "Connection invalid",
                format!(
                    "Model connection {:?} is not configured for safe model access.",
                    row.connection_name
                ),
                Some(connection_configuration_action(row)),
            ))
        }
    };
    RouteProjection {
        thinking_options: row.thinking_options.0.clone(),
        id: row.route_id,
        display_label: format!("{} · {}", row.model_label, row.connection_name),
        selectable: unavailable_reason.is_none(),
        unavailable_reason,
        model: RouteModel {
            id: row.model_id,
            model_key: row.model_key.clone(),
            name: row.model_name.clone(),
            label: row.model_label.clone(),
            description: row.model_description.clone(),
        },
        connection: RouteConnection {
            id: row.connection_id,
            name: row.connection_name.clone(),
            scope: row.connection_scope.clone(),
        },
    }
}

async fn effective_routes_for(
    pool: &PgPool,
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    team_id: Uuid,
) -> Result<Vec<(RouteRow, RouteProjection)>, ApplicationError> {
    let rows = route_rows(pool, team_id).await.map_err(store_error)?;
    let mut routes = Vec::with_capacity(rows.len());
    for row in rows {
        let availability =
            preloaded_model_route_availability(cipher, inference, row.access_input())
                .map_err(store_error)?;
        let projection = project_route(&row, availability);
        routes.push((row, projection));
    }
    Ok(routes)
}

async fn effective_routes(
    state: &ModelCatalogApplication,
    team_id: Uuid,
) -> Result<Vec<(RouteRow, RouteProjection)>, ApplicationError> {
    effective_routes_for(
        state.store.pool(),
        state.cipher.as_deref(),
        &state.inference,
        team_id,
    )
    .await
}

#[derive(Debug, Serialize)]
struct SessionModelRoute {
    model_route_id: Uuid,
    thinking_options: Vec<athena_core_control::inference::ThinkingChoice>,
    model_key: String,
    connection: Option<String>,
    label: String,
}

fn session_model_routes(
    evaluated_routes: Vec<(RouteRow, RouteProjection)>,
) -> Vec<SessionModelRoute> {
    let candidates = evaluated_routes
        .into_iter()
        .filter_map(|(row, projection)| {
            let connection = match row.connection_scope.as_str() {
                "installation" => None,
                "team" => Some(row.connection_name.clone()),
                _ => return None,
            };
            let selector_identity = (
                row.model_key.clone(),
                connection.as_deref().map(str::to_lowercase),
            );
            Some((
                selector_identity,
                projection.selectable.then_some(SessionModelRoute {
                    model_route_id: projection.id,
                    thinking_options: projection.thinking_options,
                    model_key: row.model_key,
                    connection,
                    label: projection.display_label,
                }),
            ))
        })
        .collect::<Vec<_>>();
    let mut selector_counts = HashMap::new();
    for (selector, _) in &candidates {
        *selector_counts.entry(selector.clone()).or_insert(0usize) += 1;
    }
    candidates
        .into_iter()
        .filter_map(|(selector, route)| {
            if selector_counts.get(&selector) == Some(&1) {
                route
            } else {
                None
            }
        })
        .collect()
}

pub(crate) async fn list_session_model_routes_for_user(
    store: &PgCoreControlStore,
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<Value, ApplicationError> {
    let team_id = athena_core_control_service::store::lab_access::lab_team_id(store.pool(), lab_id)
        .await
        .map_err(|error| match error {
            StoreError::NotFound { .. } => app_error(StatusCode::NOT_FOUND, "Lab not found"),
            other => store_error(other),
        })?;
    store
        .authorize_team_action(team_id, user_id, TeamAction::ViewModelCatalog)
        .await
        .map_err(authorization_store_error)?;
    let routes = effective_routes_for(store.pool(), cipher, inference, team_id).await?;
    Ok(json!({ "routes": session_model_routes(routes) }))
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub(crate) struct AvailabilityQuery {
    #[serde(default)]
    include_unavailable: bool,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct LabModelRoutesResponse {
    routes: Vec<RouteProjection>,
    unrouted_models: Vec<RouteModel>,
    default_route_id: Option<Uuid>,
    effective_default_route_id: Option<Uuid>,
}

async fn list_lab_routes_response(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    lab_id: Uuid,
    query: AvailabilityQuery,
) -> Result<LabModelRoutesResponse, ApplicationError> {
    let team_id = lab_team_for_member(state, user_id, lab_id).await?;
    let default_route_id = configured_default_route_id(state.store.pool())
        .await
        .map_err(store_error)?;
    let evaluated_routes = effective_routes(state, team_id).await?;
    let effective_default_route_id = effective_default_route_id(
        default_route_id,
        evaluated_routes
            .iter()
            .map(|(row, projection)| EffectiveDefaultRouteCandidate {
                model_route_id: row.route_id,
                route_sort_order: row.route_sort_order,
                model_sort_order: row.model_sort_order,
                constructible: projection.selectable,
            }),
    );
    let routes: Vec<RouteProjection> = evaluated_routes
        .into_iter()
        .map(|(_, projection)| projection)
        .filter(|route| query.include_unavailable || route.selectable)
        .collect();
    let mut unrouted_models = Vec::new();
    if query.include_unavailable {
        let routed: HashSet<_> = routes.iter().map(|route| route.model.id).collect();
        for model in catalog_model_rows(state.store.pool(), team_id).await? {
            if !routed.contains(&model.id) {
                unrouted_models.push(RouteModel {
                    id: model.id,
                    model_key: model.model_key,
                    name: model.name,
                    label: model.label,
                    description: model.description,
                });
            }
        }
    }
    Ok(LabModelRoutesResponse {
        routes,
        unrouted_models,
        default_route_id,
        effective_default_route_id,
    })
}

#[cfg(test)]
pub(crate) async fn list_lab_routes_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    lab_id: Uuid,
    query: AvailabilityQuery,
) -> Result<Value, ApplicationError> {
    Ok(json!(
        list_lab_routes_response(state, user_id, lab_id, query).await?
    ))
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct CatalogModel {
    id: Uuid,
    model_key: String,
    name: String,
    label: String,
    description: Option<String>,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
    scope: String,
    provenance: String,
    routes: Vec<RouteProjection>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct TeamModelsResponse {
    models: Vec<CatalogModel>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct UpdatedCatalogModel {
    id: Uuid,
    model_key: String,
    name: String,
    label: String,
    description: Option<String>,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
    scope: &'static str,
    provenance: &'static str,
}

#[derive(Debug, sqlx::FromRow)]
struct CatalogModelRow {
    id: Uuid,
    model_key: String,
    name: String,
    label: String,
    description: Option<String>,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
    scope: String,
    provenance: String,
}

async fn catalog_model_rows(
    pool: &PgPool,
    team_id: Uuid,
) -> Result<Vec<CatalogModelRow>, ApplicationError> {
    athena_core_control_service::query_as_checked!(
        CatalogModelRow,
        "SELECT id, model_key, name, label, description, context_window_tokens, \
                auto_compact_input_tokens, scope, provenance \
         FROM models \
         WHERE is_active = true AND is_manifest_present = true \
           AND (scope = 'installation' OR (scope = 'team' AND team_id = $1)) \
         ORDER BY created_at, id",
        team_id,
    )
    .fetch_all(pool)
    .await
    .map_err(store_error)
}

async fn list_models_response(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    query: AvailabilityQuery,
) -> Result<TeamModelsResponse, ApplicationError> {
    require_team_action(state, user_id, team_id, TeamAction::ViewModelCatalog).await?;
    let include_unavailable = query.include_unavailable;
    let model_rows = catalog_model_rows(state.store.pool(), team_id).await?;
    let mut models: Vec<CatalogModel> = model_rows
        .into_iter()
        .map(|row| CatalogModel {
            id: row.id,
            model_key: row.model_key,
            name: row.name,
            label: row.label,
            description: row.description,
            context_window_tokens: row.context_window_tokens,
            auto_compact_input_tokens: row.auto_compact_input_tokens,
            scope: row.scope,
            provenance: row.provenance,
            routes: Vec::new(),
        })
        .collect();
    for (row, route) in effective_routes(state, team_id).await? {
        if !include_unavailable && !route.selectable {
            continue;
        }
        if let Some(model) = models.iter_mut().find(|model| model.id == row.model_id) {
            model.routes.push(route);
        }
    }
    if !include_unavailable {
        models.retain(|model| !model.routes.is_empty());
    }
    Ok(TeamModelsResponse { models })
}

pub(crate) async fn list_models_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    query: AvailabilityQuery,
) -> Result<Value, ApplicationError> {
    Ok(json!(
        list_models_response(state, user_id, team_id, query).await?
    ))
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateModelBody {
    model_key: String,
    label: String,
    description: Option<String>,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpdateModelBody {
    label: String,
    description: Option<String>,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
}

fn validate_model_fields(
    model_key: Option<&str>,
    label: &str,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
) -> Result<(), ApplicationError> {
    if let Some(model_key) = model_key {
        if model_key.is_empty() || model_key.len() > 255 {
            return Err(app_error(
                StatusCode::BAD_REQUEST,
                "model_key must contain 1 to 255 characters",
            ));
        }
    }
    if label.is_empty() || label.len() > 255 {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "label must contain 1 to 255 characters",
        ));
    }
    athena_core_control::model_context_policy::validate_model_context_policy(
        context_window_tokens,
        auto_compact_input_tokens,
    )
    .map_err(|error| app_error(StatusCode::BAD_REQUEST, error))?;
    Ok(())
}

fn normalize_description(description: Option<&str>) -> Option<String> {
    description
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

async fn create_model_response(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    body: CreateModelBody,
) -> Result<CatalogModel, ApplicationError> {
    require_team_action(state, user_id, team_id, TeamAction::ManageModelCatalog).await?;
    let model_key = body.model_key.trim();
    let label = body.label.trim();
    validate_model_fields(
        Some(model_key),
        label,
        body.context_window_tokens,
        body.auto_compact_input_tokens,
    )?;
    let description = normalize_description(body.description.as_deref());
    let id = Uuid::new_v4();
    let mut tx = state.store.pool().begin().await.map_err(store_error)?;
    state
        .store
        .authorize_team_action_tx(&mut tx, team_id, user_id, TeamAction::ManageModelCatalog)
        .await
        .map_err(authorization_store_error)?;
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("team-model-catalog:{team_id}")
    )
    .execute(&mut *tx)
    .await
    .map_err(store_error)?;
    let collision = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM models \
         WHERE model_key = $1 AND (scope = 'installation' OR team_id = $2)) AS \"exists!\"",
        model_key,
        team_id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(store_error)?;
    if collision {
        return Err(app_error(
            StatusCode::CONFLICT,
            format!("Model ID {model_key:?} already exists in this team catalog"),
        ));
    }
    let sort_order: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(sort_order) + 1, 0) AS \"value!\" FROM models \
         WHERE scope = 'team' AND team_id = $1",
        team_id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(store_error)?;
    sqlx::query!(
        "INSERT INTO models \
         (id, scope, team_id, model_key, name, label, description, \
          context_window_tokens, auto_compact_input_tokens, provenance, is_active, \
          sort_order, created_at, updated_at) \
         VALUES ($1, 'team', $2, $3, $3, $4, $5, $6, $7, 'team_admin', true, \
                 $8, now(), now())",
        id,
        team_id,
        model_key,
        label,
        description.as_deref(),
        body.context_window_tokens,
        body.auto_compact_input_tokens,
        sort_order,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    tx.commit().await.map_err(commit_error)?;
    Ok(CatalogModel {
        id,
        model_key: model_key.to_owned(),
        name: model_key.to_owned(),
        label: label.to_owned(),
        description,
        context_window_tokens: body.context_window_tokens,
        auto_compact_input_tokens: body.auto_compact_input_tokens,
        scope: "team".to_owned(),
        provenance: "team_admin".to_owned(),
        routes: Vec::new(),
    })
}

pub(crate) async fn create_model_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    body: CreateModelBody,
) -> Result<Value, ApplicationError> {
    Ok(json!(
        create_model_response(state, user_id, team_id, body).await?
    ))
}

async fn update_model_response(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    model_id: Uuid,
    body: UpdateModelBody,
) -> Result<UpdatedCatalogModel, ApplicationError> {
    require_team_action(state, user_id, team_id, TeamAction::ManageModelCatalog).await?;
    require_mutable_team_model(state.store.pool(), team_id, model_id).await?;
    let label = body.label.trim();
    validate_model_fields(
        None,
        label,
        body.context_window_tokens,
        body.auto_compact_input_tokens,
    )?;
    let description = normalize_description(body.description.as_deref());
    let mut tx = state.store.pool().begin().await.map_err(store_error)?;
    state
        .store
        .authorize_team_action_tx(&mut tx, team_id, user_id, TeamAction::ManageModelCatalog)
        .await
        .map_err(authorization_store_error)?;
    let row = athena_core_control_service::query_as_checked!(
        (String, String),
        "UPDATE models SET label = $3, description = $4, context_window_tokens = $5, \
                           auto_compact_input_tokens = $6, updated_at = now() \
         WHERE id = $1 AND team_id = $2 AND scope = 'team' AND is_active = true \
         RETURNING model_key, name",
        model_id,
        team_id,
        label,
        description.as_deref(),
        body.context_window_tokens,
        body.auto_compact_input_tokens,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(store_error)?
    .ok_or_else(|| app_error(StatusCode::NOT_FOUND, "Model not found"))?;
    tx.commit().await.map_err(commit_error)?;
    Ok(UpdatedCatalogModel {
        id: model_id,
        model_key: row.0,
        name: row.1,
        label: label.to_owned(),
        description,
        context_window_tokens: body.context_window_tokens,
        auto_compact_input_tokens: body.auto_compact_input_tokens,
        scope: "team",
        provenance: "team_admin",
    })
}

pub(crate) async fn update_model_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    model_id: Uuid,
    body: UpdateModelBody,
) -> Result<Value, ApplicationError> {
    Ok(json!(
        update_model_response(state, user_id, team_id, model_id, body).await?
    ))
}

pub(crate) async fn disable_model_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    model_id: Uuid,
) -> Result<(), ApplicationError> {
    require_team_action(state, user_id, team_id, TeamAction::ManageModelCatalog).await?;
    require_mutable_team_model(state.store.pool(), team_id, model_id).await?;
    let mut tx = state.store.pool().begin().await.map_err(store_error)?;
    state
        .store
        .authorize_team_action_tx(&mut tx, team_id, user_id, TeamAction::ManageModelCatalog)
        .await
        .map_err(authorization_store_error)?;
    let exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM models \
         WHERE id = $1 AND team_id = $2 AND scope = 'team' AND is_active = true) AS \"exists!\"",
        model_id,
        team_id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(store_error)?;
    if !exists {
        return Err(app_error(StatusCode::NOT_FOUND, "Model not found"));
    }
    sqlx::query!(
        "UPDATE model_routes SET is_active = false, updated_at = now() \
         WHERE model_id = $1 AND is_active = true",
        model_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(store_error)?;
    sqlx::query!(
        "UPDATE models SET is_active = false, updated_at = now() WHERE id = $1",
        model_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(store_error)?;
    tx.commit().await.map_err(commit_error)?;
    Ok(())
}

async fn require_mutable_team_model(
    pool: &PgPool,
    team_id: Uuid,
    model_id: Uuid,
) -> Result<(), ApplicationError> {
    let owner = athena_core_control_service::query_as_checked!(
        (String, Option<Uuid>),
        "SELECT scope, team_id FROM models WHERE id = $1 AND is_active = true",
        model_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(store_error)?;
    match owner {
        Some((scope, Some(owner_team_id))) if scope == "team" && owner_team_id == team_id => Ok(()),
        Some((scope, _)) if scope == "installation" => Err(app_error(
            StatusCode::FORBIDDEN,
            "Installation models are read only",
        )),
        _ => Err(app_error(StatusCode::NOT_FOUND, "Model not found")),
    }
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct ConnectionProjection {
    id: Uuid,
    name: String,
    scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    endpoint_url: Option<String>,
    auth_mode: String,
    auth_header_name: Option<String>,
    credential_configured: bool,
    is_active: bool,
    last_used_at: Option<DateTime<Utc>>,
    read_only: bool,
    routes: Vec<ConnectionRouteProjection>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct TeamConnectionsResponse {
    connections: Vec<ConnectionProjection>,
}

#[derive(Debug, sqlx::FromRow)]
struct ConnectionRow {
    id: Uuid,
    name: String,
    scope: String,
    endpoint_url: String,
    auth_mode: String,
    auth_header_name: Option<String>,
    secret_source: String,
    secret_env_var: Option<String>,
    encrypted_credential: Option<String>,
    is_active: bool,
    last_used_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
struct ConnectionRouteModel {
    id: Uuid,
    model_key: String,
    label: String,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
struct ConnectionRouteProjection {
    thinking_options: Vec<athena_core_control::inference::ThinkingChoice>,
    id: Uuid,
    model: ConnectionRouteModel,
    adapter: String,
}

#[derive(Debug, sqlx::FromRow)]
struct ConnectionRouteProjectionRow {
    thinking_options: sqlx::types::Json<Vec<athena_core_control::inference::ThinkingChoice>>,
    id: Uuid,
    inference_connection_id: Uuid,
    model_id: Uuid,
    model_key: String,
    model_label: String,
    adapter: String,
}

impl From<ConnectionRouteProjectionRow> for ConnectionRouteProjection {
    fn from(row: ConnectionRouteProjectionRow) -> Self {
        Self {
            thinking_options: row.thinking_options.0,
            id: row.id,
            model: ConnectionRouteModel {
                id: row.model_id,
                model_key: row.model_key,
                label: row.model_label,
            },
            adapter: row.adapter,
        }
    }
}

fn connection_projection(
    state: &ModelCatalogApplication,
    row: ConnectionRow,
    routes: Vec<ConnectionRouteProjection>,
) -> ConnectionProjection {
    let credential_configured = match row.secret_source.as_str() {
        "none" => true,
        "environment" => row
            .secret_env_var
            .as_ref()
            .is_some_and(|name| state.inference.secrets.contains_key(name)),
        "encrypted" => row.encrypted_credential.as_ref().is_some(),
        _ => false,
    };
    ConnectionProjection {
        id: row.id,
        name: row.name,
        scope: row.scope.clone(),
        endpoint_url: (row.scope == "team").then_some(row.endpoint_url),
        auth_mode: row.auth_mode,
        auth_header_name: row.auth_header_name,
        credential_configured,
        is_active: row.is_active,
        last_used_at: row.last_used_at,
        read_only: row.scope == "installation",
        routes,
    }
}

async fn connection_route_projection_rows(
    pool: &sqlx::PgPool,
    team_id: Uuid,
) -> Result<Vec<ConnectionRouteProjectionRow>, sqlx::Error> {
    athena_core_control_service::query_as_checked!(
        ConnectionRouteProjectionRow,
        r#"SELECT route.id, route.thinking_options,
                  route.inference_connection_id,
                  model.id AS model_id,
                  model.model_key,
                  model.label AS model_label,
                  route.adapter
           FROM model_routes route
           JOIN models model ON model.id = route.model_id
           JOIN inference_connections connection
             ON connection.id = route.inference_connection_id
           WHERE route.is_active = true
             AND (connection.scope = 'installation' OR connection.team_id = $1)
           ORDER BY connection.created_at, connection.id, route.sort_order, route.id"#,
        team_id,
    )
    .fetch_all(pool)
    .await
}

async fn fetch_connection_projection(
    state: &ModelCatalogApplication,
    tx: &mut Transaction<'_, Postgres>,
    connection_id: Uuid,
) -> Result<ConnectionProjection, ApplicationError> {
    let row = athena_core_control_service::query_as_checked!(
        ConnectionRow,
        "SELECT id, name, scope, endpoint_url, auth_mode, auth_header_name, \
                secret_source, secret_env_var, encrypted_credential, is_active, last_used_at \
         FROM inference_connections WHERE id = $1",
        connection_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(store_error)?;
    let route_rows = athena_core_control_service::query_as_checked!(
        ConnectionRouteProjectionRow,
        r#"SELECT route.id, route.thinking_options,
                  route.inference_connection_id,
                  model.id AS model_id,
                  model.model_key,
                  model.label AS model_label,
                  route.adapter
           FROM model_routes route
           JOIN models model ON model.id = route.model_id
           WHERE route.inference_connection_id = $1
             AND route.is_active = true
           ORDER BY route.sort_order, route.id"#,
        connection_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(store_error)?;
    Ok(connection_projection(
        state,
        row,
        route_rows.into_iter().map(Into::into).collect(),
    ))
}

async fn list_connections_response(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
) -> Result<TeamConnectionsResponse, ApplicationError> {
    require_team_action(state, user_id, team_id, TeamAction::ViewModelConnections).await?;
    let rows = athena_core_control_service::query_as_checked!(
        ConnectionRow,
        "SELECT id, name, scope, endpoint_url, auth_mode, auth_header_name, \
                secret_source, secret_env_var, encrypted_credential, is_active, last_used_at \
         FROM inference_connections \
         WHERE is_active = true \
           AND (scope = 'installation' OR team_id = $1) \
         ORDER BY scope, created_at, id",
        team_id,
    )
    .fetch_all(state.store.pool())
    .await
    .map_err(store_error)?;
    let route_rows = connection_route_projection_rows(state.store.pool(), team_id)
        .await
        .map_err(store_error)?;
    let mut routes_by_connection: HashMap<Uuid, Vec<ConnectionRouteProjection>> = HashMap::new();
    for row in route_rows {
        let connection_id = row.inference_connection_id;
        routes_by_connection
            .entry(connection_id)
            .or_default()
            .push(row.into());
    }
    let connections: Vec<_> = rows
        .into_iter()
        .map(|row| {
            let routes = routes_by_connection.remove(&row.id).unwrap_or_default();
            connection_projection(state, row, routes)
        })
        .collect();
    Ok(TeamConnectionsResponse { connections })
}

pub(crate) async fn list_connections_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
) -> Result<Value, ApplicationError> {
    Ok(json!(
        list_connections_response(state, user_id, team_id).await?
    ))
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateConnectionBody {
    name: String,
    endpoint_url: String,
    #[schemars(with = "String")]
    auth_mode: InferenceConnectionAuthMode,
    auth_header_name: Option<String>,
    credential: Option<String>,
    routes: Vec<ConnectionRouteInput>,
}

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConnectionRouteInput {
    #[serde(default)]
    thinking_options: Vec<athena_core_control::inference::ThinkingChoice>,
    model_id: Uuid,
    adapter: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct NormalizedConnectionRoute {
    thinking_options: Vec<athena_core_control::inference::ThinkingChoice>,
    model_id: Uuid,
    adapter: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpdateConnectionRoutesBody {
    routes: Vec<ConnectionRouteInput>,
}

fn normalize_connection_routes(
    routes: &[ConnectionRouteInput],
) -> Result<Vec<NormalizedConnectionRoute>, ApplicationError> {
    if routes.is_empty() {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "at least one route is required",
        ));
    }
    let mut normalized = Vec::with_capacity(routes.len());
    let mut model_ids = HashSet::with_capacity(routes.len());
    for route in routes {
        let adapter = route.adapter.trim();
        if inference_adapter_from_storage(adapter).is_err() {
            return Err(app_error(
                StatusCode::BAD_REQUEST,
                "adapter must be anthropic_messages, openai_responses, or openai_chat_completions",
            ));
        }
        athena_core_control::inference::validate_thinking_options(adapter, &route.thinking_options)
            .map_err(|reason| app_error(StatusCode::BAD_REQUEST, reason))?;
        let route = NormalizedConnectionRoute {
            thinking_options: route.thinking_options.clone(),
            model_id: route.model_id,
            adapter: adapter.to_string(),
        };
        if !model_ids.insert(route.model_id) {
            return Err(app_error(
                StatusCode::BAD_REQUEST,
                "a connection may expose each model once",
            ));
        }
        normalized.push(route);
    }
    Ok(normalized)
}

fn validate_connection(
    inference: &crate::config::InferenceConfig,
    body: &CreateConnectionBody,
) -> Result<Vec<NormalizedConnectionRoute>, ApplicationError> {
    if body.name.trim().is_empty() {
        return Err(app_error(StatusCode::BAD_REQUEST, "name is required"));
    }
    inference
        .validate_endpoint(body.endpoint_url.trim())
        .map_err(|message| app_error(StatusCode::BAD_REQUEST, message))?;
    let routes = normalize_connection_routes(&body.routes)?;
    let credential_present = body
        .credential
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty());
    let credential_valid = body.credential.as_deref().is_some_and(|value| {
        let value = value.trim();
        !value.is_empty() && validate_inference_credential_header_value(value).is_ok()
    });
    match body.auth_mode {
        InferenceConnectionAuthMode::None
            if !credential_present && body.auth_header_name.is_none() =>
        {
            Ok(routes)
        }
        InferenceConnectionAuthMode::Bearer
            if credential_valid && body.auth_header_name.is_none() =>
        {
            Ok(routes)
        }
        InferenceConnectionAuthMode::ApiKeyHeader
            if credential_valid
                && body
                    .auth_header_name
                    .as_deref()
                    .is_some_and(|value| validate_inference_auth_header_name(value).is_ok()) =>
        {
            Ok(routes)
        }
        _ => Err(app_error(
            StatusCode::BAD_REQUEST,
            "auth_mode and credential fields are inconsistent",
        )),
    }
}

#[cfg(test)]
mod tests;
