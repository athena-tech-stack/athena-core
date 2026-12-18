//! One reference service for browser resolution and managed/external link tools.

use crate::{
    auth::{authenticate_human_user, AuthConfig},
    ApplicationError,
};
use athena_core_control::references::{
    ReferenceLink, ReferenceLocation, ReferenceTarget, ReferenceUrls, ReferenceView,
};
use athena_core_control_service::store::PgCoreControlStore;
use axum::{extract::State, http::HeaderMap, routing::post, Json, Router};
use serde::Deserialize;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BuildReference {
    pub target: ReferenceTarget,
    pub view: Option<ReferenceView>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReferenceUrl {
    pub url: String,
}
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum ReferenceRequest {
    Url(ReferenceUrl),
    Target(BuildReference),
}

#[derive(Clone)]
pub(crate) struct ReferenceService {
    store: PgCoreControlStore,
    pub urls: ReferenceUrls,
}
impl ReferenceService {
    pub fn new(store: PgCoreControlStore, urls: ReferenceUrls) -> Self {
        Self { store, urls }
    }
    pub async fn resolve(
        &self,
        lab: Uuid,
        user: Uuid,
        input: ReferenceRequest,
    ) -> Result<ReferenceLocation, ApplicationError> {
        self.resolve_in_scope(lab, user, None, input).await
    }

    pub async fn resolve_in_scope(
        &self,
        lab: Uuid,
        user: Uuid,
        agent_id: Option<Uuid>,
        input: ReferenceRequest,
    ) -> Result<ReferenceLocation, ApplicationError> {
        let invalid = |error| ApplicationError::known_invalid("invalid_reference", "input", error);
        let link = match input {
            ReferenceRequest::Target(input) => ReferenceLink {
                lab_id: lab,
                target: input.target,
                view: input.view,
            }
            .normalize()
            .map_err(invalid)?,
            ReferenceRequest::Url(input) => self
                .urls
                .parse(&input.url)
                .map_err(invalid)?
                .ok_or_else(|| {
                    invalid("This URL is not an Athena reference on this deployment".into())
                })?,
        };
        self.store
            .resolve_reference_in_scope(lab, user, agent_id, link, &self.urls)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }
}

#[derive(Clone)]
struct ReferenceState {
    service: ReferenceService,
    auth: AuthConfig,
}

pub fn routes(store: PgCoreControlStore, auth: AuthConfig, urls: ReferenceUrls) -> Router {
    Router::new()
        .route("/api/labs/:lab_id/references/resolve", post(resolve))
        .with_state(ReferenceState {
            service: ReferenceService::new(store, urls),
            auth,
        })
}
async fn resolve(
    State(state): State<ReferenceState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
    crate::ApiJson(input): crate::ApiJson<ReferenceRequest>,
) -> Result<Json<ReferenceLocation>, ApplicationError> {
    let user = authenticate_human_user(state.service.store.pool(), &state.auth, &headers).await?;
    state
        .service
        .resolve(lab, user.user_id, input)
        .await
        .map(Json)
}
