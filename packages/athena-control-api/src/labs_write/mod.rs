//! Native lab writes, including transactionally admitted team-scoped creation.

use athena_core_control::{FailureCertainty, LabAction, PrincipalRef, TeamAction};
use athena_core_control_service::store::{ApiCallerPrincipal, PgCoreControlStore, StoreError};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json, Router,
};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use uuid::Uuid;

use crate::auth::{authenticate_api_caller, AuthConfig, AuthenticatedPrincipal};
use crate::labs_read::{lab_summary, LabRow, LabSummary};
use crate::ApplicationError;

pub const MODULE_OWNER: &str = "lab writes";

#[derive(Clone)]
struct LabsWriteState {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
}

#[derive(Clone)]
struct LabMutationState {
    auth: AuthConfig,
    inner: LabsWriteState,
    managed_upload_url_expiry: std::time::Duration,
}

pub fn public_mutation_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    managed_upload_url_expiry: std::time::Duration,
) -> aide::axum::ApiRouter {
    let state = LabMutationState {
        auth,
        inner: LabsWriteState { store, runtime },
        managed_upload_url_expiry,
    };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs/:lab_id",
            aide::axum::routing::patch_with(update_lab, |op| {
                op.id("update_lab")
                    .tag("Labs")
                    .summary("Update a lab")
                    .description(
                        "Update a lab's name and/or description. Omitting `description` leaves it unchanged; setting `description` to `null` clears it.",
                    )
                    .security_requirement("bearerAuth")
            })
            .delete_with(delete_lab, |op| {
                op.id("delete_lab")
                    .tag("Labs")
                    .summary("Delete a lab")
                    .description(
                        "Permanently delete a lab and its terminal runs. Returns `204 No Content` on success.",
                    )
                    .security_requirement("bearerAuth")
                    .response::<204, ()>()
            }),
        )
        .with_state(state)
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    managed_upload_url_expiry: std::time::Duration,
) -> Router {
    public_mutation_api_routes(store, auth, runtime, managed_upload_url_expiry).into()
}

fn error_response(status: StatusCode, detail: String) -> ApplicationError {
    error_response_with_certainty(status, detail, FailureCertainty::Known)
}

fn error_response_with_certainty(
    status: StatusCode,
    detail: String,
    certainty: FailureCertainty,
) -> ApplicationError {
    crate::ApplicationError::known_from_status(status, detail).with_certainty(certainty)
}

fn store_error_with_certainty(error: StoreError, certainty: FailureCertainty) -> ApplicationError {
    ApplicationError::from_store_error_with_certainty(error, certainty)
}

fn store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

fn outcome_unknown_store_error(error: StoreError) -> ApplicationError {
    ApplicationError::outcome_unknown_from_store_error(error)
}

fn dispatched_store_error(error: StoreError) -> ApplicationError {
    ApplicationError::from_dispatched_store_mutation(error)
}

async fn selected_team_id(pool: &sqlx::PgPool, user_id: Uuid) -> Result<Uuid, ApplicationError> {
    sqlx::query_scalar!(
        "SELECT user_row.selected_team_id \
         FROM users AS user_row \
         JOIN team_members AS membership \
           ON membership.user_id = user_row.id \
          AND membership.team_id = user_row.selected_team_id \
         WHERE user_row.id = $1",
        user_id
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .ok_or_else(|| {
        error_response(
            StatusCode::FORBIDDEN,
            "Selected team membership invariant violated".to_owned(),
        )
    })
}

async fn serialized_lab_summary(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<LabSummary, ApplicationError> {
    let authorized = store
        .authorize_lab_action(lab_id, user_id, LabAction::View)
        .await
        .map_err(|error| store_error_with_certainty(error, FailureCertainty::Unknown))?;
    let row: Option<LabRow> = athena_core_control_service::query_as_checked!(
        LabRow,
        "SELECT lab.id, lab.creator_id, lab.team_id, lab.name, lab.slug, \
                lab.description, lab.default_branch, lab.created_at, lab.updated_at \
         FROM labs lab \
         WHERE lab.id = $1",
        lab_id
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let Some(row) = row else {
        return Err(error_response_with_certainty(
            StatusCode::NOT_FOUND,
            format!("Lab {lab_id} not found"),
            FailureCertainty::Unknown,
        ));
    };
    let statuses = crate::labs_read::daemon_statuses(
        store,
        runtime,
        &[lab_id],
        user_id,
        FailureCertainty::Unknown,
    )
    .await
    .map_err(ApplicationError::from)?;
    let status = statuses.get(&lab_id).copied().unwrap_or("disconnected");
    let capabilities = store
        .authorization()
        .effective_lab_capabilities(
            PrincipalRef::HumanUser(user_id),
            lab_id,
            &authorized.effective_role,
        )
        .map_err(|error| store_error_with_certainty(error, FailureCertainty::Unknown))?;
    Ok(lab_summary(row, status, capabilities))
}

async fn update_lab(
    State(state): State<LabMutationState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiJson(patch): crate::ApiJson<LabPatch>,
) -> Result<Json<LabSummary>, ApplicationError> {
    let principal = authenticate_api_caller(state.inner.store.pool(), &state.auth, &headers)
        .await
        .map_err(ApplicationError::from)?;
    let user_id = crate::auth::authorize_api_lab_action(
        &state.inner.store,
        &principal,
        lab_id,
        LabAction::Update,
    )
    .await?;
    update_summary_for_user(
        &state.inner.store,
        &state.inner.runtime,
        user_id,
        lab_id,
        patch,
    )
    .await
    .map(Json)
}

async fn update_summary_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    user_id: Uuid,
    lab_id: Uuid,
    patch: LabPatch,
) -> Result<LabSummary, ApplicationError> {
    store
        .update_lab(user_id, lab_id, patch.name, patch.description)
        .await
        .map_err(|error| store_error_with_certainty(error.error, error.certainty))?;
    serialized_lab_summary(store, runtime, lab_id, user_id).await
}

pub(crate) async fn update_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    user_id: Uuid,
    lab_id: Uuid,
    patch: LabPatch,
) -> Result<Value, ApplicationError> {
    let summary = update_summary_for_user(store, runtime, user_id, lab_id, patch).await?;
    Ok(serde_json::json!(summary))
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LabPatch {
    /// New lab display name.
    name: Option<String>,
    /// New lab description. Omit to leave unchanged, or pass `null` to clear.
    #[serde(default, deserialize_with = "deserialize_present_option")]
    description: Option<Option<String>>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct CreateLabRequest {
    /// Display name for the new lab (must be non-empty).
    pub name: String,
    /// Optional human-readable description.
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub struct CreatedLabResponse {
    #[serde(flatten)]
    pub lab: LabSummary,
    /// ID of the default session created alongside the lab.
    pub initial_session_id: Uuid,
}

/// Preserve the distinction a PATCH needs: omitted, explicitly cleared, and
/// supplied with a value. Serde otherwise maps an omitted field and JSON null
/// to the same outer `None` for `Option<Option<T>>`.
fn deserialize_present_option<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use super::LabPatch;

    #[test]
    fn lab_patch_preserves_description_field_presence() {
        let omitted: LabPatch = serde_json::from_str("{}").expect("deserialize omitted patch");
        assert!(omitted.description.is_none());

        let cleared: LabPatch =
            serde_json::from_str(r#"{"description":null}"#).expect("deserialize null patch");
        assert!(matches!(cleared.description, Some(None)));

        let supplied: LabPatch = serde_json::from_str(r#"{"description":"Notes"}"#)
            .expect("deserialize description patch");
        assert!(matches!(supplied.description, Some(Some(ref value)) if value == "Notes"));
    }
}

async fn delete_lab(
    State(state): State<LabMutationState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
) -> Result<StatusCode, ApplicationError> {
    let caller = authenticate_api_caller(state.inner.store.pool(), &state.auth, &headers)
        .await?
        .into_caller_principal()?;
    delete_for_principal(
        &state.inner.store,
        &state.inner.runtime,
        &caller,
        lab_id,
        state.managed_upload_url_expiry,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn delete_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    user_id: Uuid,
    lab_id: Uuid,
    managed_upload_url_expiry: std::time::Duration,
) -> Result<(), ApplicationError> {
    delete_for_principal(
        store,
        runtime,
        &ApiCallerPrincipal::HumanUser(user_id),
        lab_id,
        managed_upload_url_expiry,
    )
    .await
}

async fn delete_for_principal(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    caller: &ApiCallerPrincipal,
    lab_id: Uuid,
    managed_upload_url_expiry: std::time::Duration,
) -> Result<(), ApplicationError> {
    let outcome = store
        .delete_lab_with_terminal_runs_for_principal(
            caller,
            lab_id,
            chrono::Utc::now()
                + chrono::Duration::from_std(managed_upload_url_expiry)
                    .expect("managed upload URL expiry fits chrono duration"),
        )
        .await
        .map_err(dispatched_store_error)?;
    for notification in &outcome.notifications {
        crate::run_notifications::publish_run_notification(runtime, Some(notification));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Lab create: quota over the edition seam, slug uniquification, and the
// team-backed create shared with the sync path. A new lab receives one
// ordinary, empty default session in the same aggregate transaction.
// ---------------------------------------------------------------------------

pub fn public_create_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    edition: crate::edition::EditionExtension,
) -> aide::axum::ApiRouter {
    let state = LabsCreateState {
        auth,
        inner: LabsWriteState { store, runtime },
        edition,
    };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs",
            aide::axum::routing::post_with(create_lab, |op| {
                op.id("create_lab")
                    .tag("Labs")
                    .summary("Create a lab")
                    .description(
                        "Create a new lab in the caller's active team (requires a Team API key `ath_team_...` or human user session). Also creates an initial default session.",
                    )
                    .security_requirement("bearerAuth")
                    .response::<201, Json<CreatedLabResponse>>()
            }),
        )
        .with_state(state)
}

pub fn create_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    edition: crate::edition::EditionExtension,
) -> Router {
    public_create_api_routes(store, auth, runtime, edition).into()
}

#[derive(Clone)]
struct LabsCreateState {
    auth: AuthConfig,
    inner: LabsWriteState,
    edition: crate::edition::EditionExtension,
}

async fn create_lab(
    State(state): State<LabsCreateState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<CreateLabRequest>,
) -> Result<(StatusCode, Json<CreatedLabResponse>), ApplicationError> {
    let principal = authenticate_api_caller(state.inner.store.pool(), &state.auth, &headers)
        .await
        .map_err(ApplicationError::from)?;
    let team_id = match &principal {
        AuthenticatedPrincipal::HumanUser(user) => {
            selected_team_id(state.inner.store.pool(), user.user_id).await?
        }
        AuthenticatedPrincipal::ApiCredential(cred) => {
            if cred.kind != athena_core_control::ApiCredentialKind::TeamApiKey {
                return Err(error_response(
                    StatusCode::FORBIDDEN,
                    "Creating a lab requires a Team API key or user session".to_owned(),
                ));
            }
            cred.team_id
        }
    };
    let user_id = crate::auth::authorize_api_team_action(
        &state.inner.store,
        &principal,
        team_id,
        TeamAction::CreateLab,
    )
    .await?;
    create_lab_for_team(&state, user_id, team_id, &body).await
}

async fn create_lab_for_team(
    state: &LabsCreateState,
    user_id: Uuid,
    team_id: Uuid,
    body: &CreateLabRequest,
) -> Result<(StatusCode, Json<CreatedLabResponse>), ApplicationError> {
    let payload = create_typed_for_user(
        &state.inner.store,
        &state.inner.runtime,
        &state.edition,
        user_id,
        team_id,
        &body.name,
        body.description.as_deref(),
    )
    .await?;
    Ok((StatusCode::CREATED, Json(payload)))
}

async fn create_typed_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    edition: &crate::edition::EditionExtension,
    user_id: Uuid,
    team_id: Uuid,
    raw_name: &str,
    description: Option<&str>,
) -> Result<CreatedLabResponse, ApplicationError> {
    let name = raw_name.trim();
    if name.is_empty() {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "name is required".to_string(),
        ));
    }
    let max_labs = edition
        .limits
        .team_limits(store.pool(), team_id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .max_labs_per_team;
    let created = store
        .create_team_lab(user_id, team_id, name, description, max_labs)
        .await
        .map_err(|error| store_error_with_certainty(error.error, error.certainty))?;
    let lab = serialized_lab_summary(store, runtime, created.lab_id, user_id).await?;
    Ok(CreatedLabResponse {
        lab,
        initial_session_id: created.initial_session_id,
    })
}

pub(crate) async fn create_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    edition: &crate::edition::EditionExtension,
    user_id: Uuid,
    team_id: Uuid,
    body: &Value,
) -> Result<Value, ApplicationError> {
    let Some(name) = body
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
    else {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "name is required".to_string(),
        ));
    };
    let description = body.get("description").and_then(Value::as_str);
    let created =
        create_typed_for_user(store, runtime, edition, user_id, team_id, name, description).await?;
    Ok(serde_json::json!(created))
}

// ---------------------------------------------------------------------------
// Team-scoped lab surface: the web's `/teams/{team_id}/labs` list and create.
// ---------------------------------------------------------------------------

pub fn public_team_scoped_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    edition: crate::edition::EditionExtension,
) -> aide::axum::ApiRouter {
    let state = LabsCreateState {
        auth,
        inner: LabsWriteState { store, runtime },
        edition,
    };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/teams/:team_id/labs",
            aide::axum::routing::post_with(create_team_lab, |op| {
                op.id("create_team_lab")
                    .tag("Labs")
                    .summary("Create a lab in a specific team")
                    .description(
                        "Create a new lab in the specified team (requires a Team API key `ath_team_...` bound to that team, or a human user session with `CreateLab` permission).",
                    )
                    .security_requirement("bearerAuth")
                    .response::<201, Json<CreatedLabResponse>>()
            }),
        )
        .with_state(state)
}

pub fn team_scoped_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    edition: crate::edition::EditionExtension,
) -> Router {
    public_team_scoped_api_routes(store, auth, runtime, edition).into()
}

async fn team_member_check(
    state: &LabsCreateState,
    headers: &HeaderMap,
    team_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    let principal = authenticate_api_caller(state.inner.store.pool(), &state.auth, headers)
        .await
        .map_err(ApplicationError::from)?;
    crate::auth::authorize_api_team_action(
        &state.inner.store,
        &principal,
        team_id,
        TeamAction::CreateLab,
    )
    .await
}

async fn create_team_lab(
    State(state): State<LabsCreateState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreateLabRequest>,
) -> Result<(StatusCode, Json<CreatedLabResponse>), ApplicationError> {
    let user_id = team_member_check(&state, &headers, team_id).await?;
    create_lab_for_team(&state, user_id, team_id, &body).await
}
