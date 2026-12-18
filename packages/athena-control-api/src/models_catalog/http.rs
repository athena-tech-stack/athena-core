//! HTTP decoding and response envelopes for the shared model catalog.

use super::*;
use crate::auth::{
    authenticate_api_caller, authorize_api_lab_action, authorize_api_team_action, AuthConfig,
};
use athena_core_control::LabAction;
use axum::{extract::State, http::HeaderMap, Json, Router};

#[derive(Clone)]
struct ModelsState {
    application: ModelCatalogApplication,
    auth: AuthConfig,
}

impl ModelsState {
    async fn authorize_team(
        &self,
        headers: &HeaderMap,
        team_id: Uuid,
        action: TeamAction,
    ) -> Result<Uuid, ApplicationError> {
        let principal =
            authenticate_api_caller(self.application.store.pool(), &self.auth, headers).await?;
        authorize_api_team_action(&self.application.store, &principal, team_id, action).await
    }

    async fn authorize_lab(
        &self,
        headers: &HeaderMap,
        lab_id: Uuid,
    ) -> Result<Uuid, ApplicationError> {
        let principal =
            authenticate_api_caller(self.application.store.pool(), &self.auth, headers).await?;
        authorize_api_lab_action(&self.application.store, &principal, lab_id, LabAction::View).await
    }
}

pub fn public_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    inference: Arc<crate::config::InferenceConfig>,
    cipher: Option<Arc<CredentialCipher>>,
) -> aide::axum::ApiRouter {
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/teams/:team_id/models",
            aide::axum::routing::get_with(list_models, |op| {
                op.id("list_team_models")
                    .tag("Models")
                    .summary("List models in a team catalog")
                    .description("List installation and team-defined inference models visible to a team.")
                    .security_requirement("bearerAuth")
            })
            .post_with(create_model, |op| {
                op.id("create_team_model")
                    .tag("Models")
                    .summary("Create a custom team model")
                    .description("Register a team-scoped inference model definition.")
                    .response::<201, Json<CatalogModel>>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/teams/:team_id/models/:model_id",
            aide::axum::routing::patch_with(update_model, |op| {
                op.id("update_team_model")
                    .tag("Models")
                    .summary("Update a custom team model")
                    .description("Update metadata or context-window settings on a team-scoped model.")
                    .security_requirement("bearerAuth")
            })
            .delete_with(disable_model, |op| {
                op.id("disable_team_model")
                    .tag("Models")
                    .summary("Disable a custom team model")
                    .description("Disable a team-scoped inference model and retire its routes.")
                    .response::<204, ()>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/teams/:team_id/inference-connections",
            aide::axum::routing::get_with(list_connections, |op| {
                op.id("list_team_inference_connections")
                    .tag("Models")
                    .summary("List team inference connections")
                    .description("List managed and team-owned inference provider connections.")
                    .security_requirement("bearerAuth")
            })
            .post_with(create_connection, |op| {
                op.id("create_team_inference_connection")
                    .tag("Models")
                    .summary("Create a team inference connection")
                    .description("Register a team-owned inference endpoint and its model routes.")
                    .response::<201, Json<ConnectionProjection>>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/teams/:team_id/inference-connections/:connection_id",
            aide::axum::routing::delete_with(disable_connection, |op| {
                op.id("disable_team_inference_connection")
                    .tag("Models")
                    .summary("Disable a team inference connection")
                    .description("Disable a team-owned inference connection and retire its routes.")
                    .response::<204, ()>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/teams/:team_id/inference-connections/:connection_id/routes",
            aide::axum::routing::put_with(update_connection_routes, |op| {
                op.id("update_team_inference_connection_routes")
                    .tag("Models")
                    .summary("Update routes on a team inference connection")
                    .description("Replace the active model routes exposed by a team inference connection.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/model-routes",
            aide::axum::routing::get_with(list_lab_routes, |op| {
                op.id("list_lab_model_routes")
                    .tag("Models")
                    .summary("List available model routes for a lab")
                    .description("List selectable inference routes, adapters, and thinking options visible to a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(ModelsState {
            application: ModelCatalogApplication::new(store, inference, cipher),
            auth,
        })
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    inference: Arc<crate::config::InferenceConfig>,
    cipher: Option<Arc<CredentialCipher>>,
) -> Router {
    public_api_routes(store, auth, inference, cipher).into()
}

async fn list_lab_routes(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(query): crate::ApiQuery<AvailabilityQuery>,
) -> Result<Json<LabModelRoutesResponse>, ApplicationError> {
    let user_id = state.authorize_lab(&headers, lab_id).await?;
    list_lab_routes_response(&state.application, user_id, lab_id, query)
        .await
        .map(Json)
}

async fn list_models(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(query): crate::ApiQuery<AvailabilityQuery>,
) -> Result<Json<TeamModelsResponse>, ApplicationError> {
    let user_id = state
        .authorize_team(&headers, team_id, TeamAction::ViewModelCatalog)
        .await?;
    list_models_response(&state.application, user_id, team_id, query)
        .await
        .map(Json)
}

async fn create_model(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreateModelBody>,
) -> Result<(StatusCode, Json<CatalogModel>), ApplicationError> {
    let user_id = state
        .authorize_team(&headers, team_id, TeamAction::ManageModelCatalog)
        .await?;
    let result = create_model_response(&state.application, user_id, team_id, body).await?;
    Ok((StatusCode::CREATED, Json(result)))
}

async fn update_model(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, model_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<UpdateModelBody>,
) -> Result<Json<UpdatedCatalogModel>, ApplicationError> {
    let user_id = state
        .authorize_team(&headers, team_id, TeamAction::ManageModelCatalog)
        .await?;
    update_model_response(&state.application, user_id, team_id, model_id, body)
        .await
        .map(Json)
}

async fn disable_model(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, model_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<StatusCode, ApplicationError> {
    let user_id = state
        .authorize_team(&headers, team_id, TeamAction::ManageModelCatalog)
        .await?;
    disable_model_for_user(&state.application, user_id, team_id, model_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_connections(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<TeamConnectionsResponse>, ApplicationError> {
    let user_id = state
        .authorize_team(&headers, team_id, TeamAction::ViewModelCatalog)
        .await?;
    list_connections_response(&state.application, user_id, team_id)
        .await
        .map(Json)
}

async fn create_connection(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreateConnectionBody>,
) -> Result<(StatusCode, Json<ConnectionProjection>), ApplicationError> {
    let user_id = state
        .authorize_team(&headers, team_id, TeamAction::ManageModelCatalog)
        .await?;
    let result = create_connection_response(&state.application, user_id, team_id, body).await?;
    Ok((StatusCode::CREATED, Json(result)))
}

async fn update_connection_routes(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, connection_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<UpdateConnectionRoutesBody>,
) -> Result<Json<ConnectionProjection>, ApplicationError> {
    let user_id = state
        .authorize_team(&headers, team_id, TeamAction::ManageModelCatalog)
        .await?;
    update_connection_routes_response(&state.application, user_id, team_id, connection_id, body)
        .await
        .map(Json)
}

async fn disable_connection(
    State(state): State<ModelsState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, connection_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<StatusCode, ApplicationError> {
    let user_id = state
        .authorize_team(&headers, team_id, TeamAction::ManageModelCatalog)
        .await?;
    disable_connection_for_user(&state.application, user_id, team_id, connection_id).await?;
    Ok(StatusCode::NO_CONTENT)
}
