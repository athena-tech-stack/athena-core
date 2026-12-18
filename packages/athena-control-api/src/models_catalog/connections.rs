use super::{
    app_error, authorization_store_error, commit_error, fetch_connection_projection,
    normalize_connection_routes, require_team_action, store_error,
    team_connection_safety_limit_reached, validate_connection, ConnectionProjection,
    CreateConnectionBody, ModelCatalogApplication, NormalizedConnectionRoute,
    UpdateConnectionRoutesBody, TEAM_CONNECTION_SAFETY_LIMIT,
};
use crate::{inference_auth::InferenceConnectionAuthMode, ApplicationError};
use athena_core_control::TeamAction;
use athena_core_control_service::store::StoreError;
use axum::http::StatusCode;
use serde_json::{json, Value};
use sqlx::{Postgres, Transaction};
use std::collections::HashSet;
use uuid::Uuid;

#[derive(Debug, sqlx::FromRow)]
struct ExistingConnectionRoute {
    id: Uuid,
    model_id: Uuid,
    adapter: String,
    is_active: bool,
}

/// Atomically replace one team Connection's active Route set.
///
/// The mapping tuple is immutable identity: exact inactive mappings are
/// reactivated, changed mappings get a new Route, and removed mappings remain
/// durable but inactive for historical Agent and usage references.
pub(super) async fn reconcile_connection_routes(
    tx: &mut Transaction<'_, Postgres>,
    team_id: Uuid,
    lab_id: Option<Uuid>,
    connection_id: Uuid,
    requested: &[NormalizedConnectionRoute],
) -> Result<(), ApplicationError> {
    let connection = athena_core_control_service::query_as_checked!(
        (String, Option<Uuid>, Option<Uuid>),
        "SELECT scope, team_id, lab_id FROM inference_connections \
         WHERE id = $1 AND is_active = true FOR UPDATE",
        connection_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(store_error)?;
    let Some((scope, owner_team_id, owner_lab_id)) = connection else {
        return Err(app_error(StatusCode::NOT_FOUND, "Connection not found"));
    };
    if scope == "installation" {
        return Err(app_error(
            StatusCode::FORBIDDEN,
            "Installation connections are read only",
        ));
    }
    if match lab_id {
        Some(lab) => scope != "lab" || owner_lab_id != Some(lab),
        None => scope != "team" || owner_team_id != Some(team_id),
    } {
        return Err(app_error(StatusCode::NOT_FOUND, "Connection not found"));
    }

    let mut model_keys = HashSet::with_capacity(requested.len());
    for route in requested {
        let model_key = sqlx::query_scalar!(
            "SELECT model_key FROM models \
             WHERE id = $1 AND is_active = true AND is_manifest_present = true \
               AND (scope = 'installation' OR (scope = 'team' AND team_id = $2) OR lab_id = $3) \
             FOR SHARE",
            route.model_id,
            team_id,
            lab_id,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(store_error)?;
        let Some(model_key) = model_key else {
            return Err(app_error(StatusCode::NOT_FOUND, "Model not found"));
        };
        if !model_keys.insert(model_key) {
            return Err(app_error(
                StatusCode::CONFLICT,
                "a connection may expose each model selector once",
            ));
        }
    }

    let existing = athena_core_control_service::query_as_checked!(
        ExistingConnectionRoute,
        "SELECT id, model_id, adapter, is_active \
         FROM model_routes WHERE inference_connection_id = $1 \
         ORDER BY created_at, id FOR UPDATE",
        connection_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(store_error)?;

    for route in existing.iter().filter(|route| route.is_active) {
        let remains_active = requested.iter().any(|requested| {
            requested.model_id == route.model_id && requested.adapter == route.adapter
        });
        if !remains_active {
            sqlx::query!(
                "UPDATE model_routes SET is_active = false, updated_at = now() WHERE id = $1",
                route.id,
            )
            .execute(&mut **tx)
            .await
            .map_err(store_error)?;
        }
    }

    for requested_route in requested {
        let options = json!(requested_route.thinking_options);
        if let Some(route) = existing.iter().find(|route| {
            route.model_id == requested_route.model_id && route.adapter == requested_route.adapter
        }) {
            sqlx::query!(
                    "UPDATE model_routes SET is_active = true, thinking_options = $2, updated_at = now() WHERE id = $1 AND (NOT is_active OR thinking_options <> $2)",
                    route.id, options,
                )
                .execute(&mut **tx)
                .await
                .map_err(store_error)?;
            continue;
        }

        sqlx::query!(
            "INSERT INTO model_routes \
                 (id, model_id, inference_connection_id, adapter, thinking_options, \
                  is_active, sort_order, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, true, \
                     COALESCE((SELECT MAX(sort_order) + 1 FROM model_routes WHERE model_id = $2), 0), \
                     now(), now())",
            Uuid::new_v4(),
            requested_route.model_id,
            connection_id,
            requested_route.adapter,
            options,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    }
    Ok(())
}

pub(super) enum ConnectionOwner {
    Team(Uuid),
    Lab(Uuid),
}

pub(super) async fn insert_connection_tx(
    state: &ModelCatalogApplication,
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
    user_id: Uuid,
    owner: ConnectionOwner,
    body: &CreateConnectionBody,
) -> Result<(), ApplicationError> {
    let (scope, owner_team_id, lab_id) = match owner {
        ConnectionOwner::Team(id) => ("team", Some(id), None),
        ConnectionOwner::Lab(id) => ("lab", None, Some(id)),
    };
    let (secret_source, encrypted_credential) =
        if body.auth_mode == InferenceConnectionAuthMode::None {
            ("none", None)
        } else {
            let cipher = state.cipher.as_deref().ok_or_else(|| {
                app_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Server encryption is not configured",
                )
            })?;
            let credential = body
                .credential
                .as_deref()
                .expect("validated credential")
                .trim();
            ("encrypted", Some(cipher.encrypt(credential)))
        };
    sqlx::query!(
        "INSERT INTO inference_connections \
         (id, scope, team_id, lab_id, name, endpoint_url, auth_mode, auth_header_name, \
          secret_source, encrypted_credential, is_active, created_by, created_at, updated_at) \
         VALUES ($1, $10, $2, $11, $3, $4, $5, $6, $7, $8, true, $9, now(), now())",
        id,
        owner_team_id,
        body.name.trim(),
        body.endpoint_url.trim(),
        body.auth_mode.as_str(),
        body.auth_header_name.as_deref().map(str::trim),
        secret_source,
        encrypted_credential,
        user_id,
        scope,
        lab_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    Ok(())
}

pub(super) async fn create_connection_response(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    body: CreateConnectionBody,
) -> Result<ConnectionProjection, ApplicationError> {
    require_team_action(state, user_id, team_id, TeamAction::ManageModelConnections).await?;
    let routes = validate_connection(&state.inference, &body)?;
    let connection_name = body.name.trim();
    let id = Uuid::new_v4();
    let mut tx = state.store.pool().begin().await.map_err(store_error)?;
    state
        .store
        .authorize_team_action_tx(
            &mut tx,
            team_id,
            user_id,
            TeamAction::ManageModelConnections,
        )
        .await
        .map_err(authorization_store_error)?;
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("inference-connection-admission:{team_id}")
    )
    .execute(&mut *tx)
    .await
    .map_err(store_error)?;
    let name_exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM inference_connections \
         WHERE team_id = $1 AND scope = 'team' AND lower(name) = lower($2)) AS \"exists!\"",
        team_id,
        connection_name,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(store_error)?;
    if name_exists {
        return Err(app_error(
            StatusCode::CONFLICT,
            format!("Connection name {connection_name:?} is already reserved for this team"),
        ));
    }
    let active_connections: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM inference_connections \
         WHERE team_id = $1 AND scope = 'team' AND is_active = true",
        team_id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(store_error)?;
    if team_connection_safety_limit_reached(active_connections) {
        return Err(app_error(
            StatusCode::CONFLICT,
            format!(
                "Inference connection safety limit reached for team ({TEAM_CONNECTION_SAFETY_LIMIT})"
            ),
        ));
    }
    insert_connection_tx(
        state,
        &mut tx,
        id,
        user_id,
        ConnectionOwner::Team(team_id),
        &body,
    )
    .await?;
    reconcile_connection_routes(&mut tx, team_id, None, id, &routes).await?;
    let connection = fetch_connection_projection(state, &mut tx, id).await?;
    tx.commit().await.map_err(commit_error)?;
    Ok(connection)
}

pub(crate) async fn create_connection_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    body: CreateConnectionBody,
) -> Result<Value, ApplicationError> {
    Ok(json!(
        create_connection_response(state, user_id, team_id, body).await?
    ))
}

pub(super) async fn update_connection_routes_response(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    connection_id: Uuid,
    body: UpdateConnectionRoutesBody,
) -> Result<ConnectionProjection, ApplicationError> {
    require_team_action(state, user_id, team_id, TeamAction::ManageModelConnections).await?;
    let routes = normalize_connection_routes(&body.routes)?;
    let mut tx = state.store.pool().begin().await.map_err(store_error)?;
    state
        .store
        .authorize_team_action_tx(
            &mut tx,
            team_id,
            user_id,
            TeamAction::ManageModelConnections,
        )
        .await
        .map_err(authorization_store_error)?;
    reconcile_connection_routes(&mut tx, team_id, None, connection_id, &routes).await?;
    let connection = fetch_connection_projection(state, &mut tx, connection_id).await?;
    tx.commit().await.map_err(commit_error)?;
    Ok(connection)
}

pub(crate) async fn update_connection_routes_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    connection_id: Uuid,
    body: UpdateConnectionRoutesBody,
) -> Result<Value, ApplicationError> {
    Ok(json!(
        update_connection_routes_response(state, user_id, team_id, connection_id, body).await?
    ))
}

pub(crate) async fn disable_connection_for_user(
    state: &ModelCatalogApplication,
    user_id: Uuid,
    team_id: Uuid,
    connection_id: Uuid,
) -> Result<(), ApplicationError> {
    require_team_action(state, user_id, team_id, TeamAction::ManageModelConnections).await?;
    let mut tx = state.store.pool().begin().await.map_err(store_error)?;
    state
        .store
        .authorize_team_action_tx(
            &mut tx,
            team_id,
            user_id,
            TeamAction::ManageModelConnections,
        )
        .await
        .map_err(authorization_store_error)?;
    let connection_exists = sqlx::query_scalar!(
        "SELECT EXISTS( \
           SELECT 1 FROM inference_connections \
           WHERE id = $1 AND team_id = $2 AND scope = 'team' AND is_active = true \
         ) AS \"exists!\"",
        connection_id,
        team_id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(store_error)?;
    if !connection_exists {
        return Err(app_error(StatusCode::NOT_FOUND, "Connection not found"));
    }
    disable_connection_tx(&mut tx, connection_id).await?;
    tx.commit().await.map_err(commit_error)?;
    Ok(())
}

pub(super) async fn disable_connection_tx(
    tx: &mut Transaction<'_, Postgres>,
    connection_id: Uuid,
) -> Result<(), ApplicationError> {
    sqlx::query!(
        "UPDATE model_routes SET is_active = false, updated_at = now() \
         WHERE inference_connection_id = $1 AND is_active = true",
        connection_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(store_error)?;
    sqlx::query!(
        "UPDATE inference_connections SET is_active = false, updated_at = now() \
         WHERE id = $1",
        connection_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(store_error)?;
    Ok(())
}
