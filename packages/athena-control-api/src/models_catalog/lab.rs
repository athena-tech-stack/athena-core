//! Lab-owned experiment endpoints registered by authenticated research clients.

use super::*;
use athena_core_control::{inference::ThinkingChoice, LabAction};
use athena_core_control_service::store::{
    session_api_authority::{authorize_lab_tx, SessionApiPrincipal},
    session_idempotency::{self, LedgerIdentity},
};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RegisterConnection {
    pub name: String,
    pub endpoint_url: String,
    pub auth_mode: InferenceConnectionAuthMode,
    pub auth_header_name: Option<String>,
    pub credential: Option<String>,
    pub model_key: String,
    pub adapter: String,
    pub context_window_tokens: Option<i64>,
    pub auto_compact_input_tokens: Option<i64>,
    #[serde(default)]
    pub thinking_options: Vec<ThinkingChoice>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct RegisteredConnection {
    pub connection_id: Uuid,
    pub model_route_id: Uuid,
    pub thinking_options: Vec<ThinkingChoice>,
}

pub(crate) async fn register(
    state: &ModelCatalogApplication,
    principal: SessionApiPrincipal,
    requested_lab: Option<Uuid>,
    key: &str,
    input: RegisterConnection,
) -> Result<RegisteredConnection, ApplicationError> {
    crate::session_api::validate_idempotency_key(key)?;
    let digest = crate::session_api::canonical_digest(json!(input))?;
    let mut tx = state.store.pool().begin().await.map_err(store_error)?;
    let lab_id =
        crate::session_api::requested_or_action_lab(&mut tx, &principal, requested_lab).await?;
    let authority = authorize_lab_tx(
        &mut tx,
        state.store.authorization(),
        &principal,
        lab_id,
        LabAction::ManageInferenceConnections,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    let scope = session_idempotency::mutation_scope(&authority, lab_id.to_string());
    let ledger = LedgerIdentity {
        key,
        command_scope: &scope,
        command_kind: "register_inference_connection",
        lab_id,
        principal_user_id: authority.principal_user_id,
        request_digest: &digest,
    };
    if let Some(receipt) = session_idempotency::lock_and_replay_tx(&mut tx, &ledger)
        .await
        .map_err(ApplicationError::known_from_store_error)?
    {
        tx.commit().await.map_err(commit_error)?;
        return Ok(receipt);
    }
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(store_error)?;
    let model_id = resolve_model(&mut tx, lab_id, team_id, &input).await?;
    let body = CreateConnectionBody {
        name: input.name,
        endpoint_url: input.endpoint_url,
        auth_mode: input.auth_mode,
        auth_header_name: input.auth_header_name,
        credential: input.credential,
        routes: vec![ConnectionRouteInput {
            model_id,
            adapter: input.adapter,
            thinking_options: input.thinking_options.clone(),
        }],
    };
    let routes = validate_connection(&state.inference, &body)?;
    let connection_id = Uuid::new_v4();
    insert_connection_tx(
        state,
        &mut tx,
        connection_id,
        authority.principal_user_id,
        ConnectionOwner::Lab(lab_id),
        &body,
    )
    .await?;
    reconcile_connection_routes(&mut tx, team_id, Some(lab_id), connection_id, &routes).await?;
    let model_route_id = sqlx::query_scalar!("SELECT id FROM model_routes WHERE inference_connection_id = $1 AND model_id = $2 AND is_active", connection_id, model_id)
        .fetch_one(&mut *tx).await.map_err(store_error)?;
    let receipt = RegisteredConnection {
        connection_id,
        model_route_id,
        thinking_options: input.thinking_options,
    };
    session_idempotency::record_tx(&mut tx, &ledger, &receipt)
        .await
        .map_err(store_error)?;
    tx.commit().await.map_err(commit_error)?;
    Ok(receipt)
}

async fn resolve_model(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    team_id: Uuid,
    input: &RegisterConnection,
) -> Result<Uuid, ApplicationError> {
    let key = input.model_key.trim();
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("lab-inference-model:{lab_id}:{key}")
    )
    .execute(&mut **tx)
    .await
    .map_err(store_error)?;
    let existing = sqlx::query!(
        "SELECT id, context_window_tokens, auto_compact_input_tokens FROM models
         WHERE model_key = $1 AND (scope = 'installation' OR team_id = $2 OR lab_id = $3)
         AND is_active AND is_manifest_present ORDER BY (lab_id IS NOT NULL) DESC, id LIMIT 1 FOR SHARE",
        key, team_id, lab_id
    ).fetch_optional(&mut **tx).await.map_err(store_error)?;
    if let Some(model) = existing {
        if input
            .context_window_tokens
            .is_some_and(|n| n != model.context_window_tokens)
            || input
                .auto_compact_input_tokens
                .is_some_and(|n| n != model.auto_compact_input_tokens)
        {
            return Err(app_error(
                StatusCode::CONFLICT,
                "context policy differs from the registered model",
            ));
        }
        return Ok(model.id);
    }
    let (Some(window), Some(compact)) =
        (input.context_window_tokens, input.auto_compact_input_tokens)
    else {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "a new model needs context_window_tokens and auto_compact_input_tokens",
        ));
    };
    validate_model_fields(Some(key), key, window, compact)?;
    let id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models (id, scope, lab_id, model_key, name, label, context_window_tokens,
         auto_compact_input_tokens, provenance, is_active, sort_order)
         VALUES ($1, 'lab', $2, $3, $3, $3, $4, $5, 'experiment', true, 0)",
        id,
        lab_id,
        key,
        window,
        compact
    )
    .execute(&mut **tx)
    .await
    .map_err(store_error)?;
    Ok(id)
}

pub(crate) async fn disable(
    state: &ModelCatalogApplication,
    principal: SessionApiPrincipal,
    requested_lab: Option<Uuid>,
    connection_id: Uuid,
) -> Result<(), ApplicationError> {
    let mut tx = state.store.pool().begin().await.map_err(store_error)?;
    let lab_id =
        crate::session_api::requested_or_action_lab(&mut tx, &principal, requested_lab).await?;
    authorize_lab_tx(
        &mut tx,
        state.store.authorization(),
        &principal,
        lab_id,
        LabAction::ManageInferenceConnections,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    let active = sqlx::query_scalar!("SELECT is_active FROM inference_connections WHERE id = $1 AND lab_id = $2 AND scope = 'lab' FOR UPDATE", connection_id, lab_id)
        .fetch_optional(&mut *tx).await.map_err(store_error)?.ok_or_else(|| app_error(StatusCode::NOT_FOUND, "Connection not found"))?;
    if active {
        disable_connection_tx(&mut tx, connection_id).await?;
    }
    tx.commit().await.map_err(commit_error)
}
