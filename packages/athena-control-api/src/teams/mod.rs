//! Native team CRUD, membership, and invites.

pub(crate) mod service;

use athena_core_control::{
    EffectiveTeamRole, FailureCertainty, PrincipalRef, TeamAction, TeamRole, TeamRoleRef,
};
use athena_core_control_service::store::{
    authorization::AuthorizedTeam, teams as team_store, PgCoreControlStore, StoreError,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post},
    Json, Router,
};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};
use crate::edition::EditionExtension;

pub const MODULE_OWNER: &str = "team CRUD and membership";

#[derive(Clone)]
struct TeamsState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
}

#[derive(Clone)]
struct InviteRoutesState {
    inner: TeamsState,
    frontend_url: String,
    email: crate::config::EmailConfig,
}

impl std::ops::Deref for InviteRoutesState {
    type Target = TeamsState;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub fn routes(store: PgCoreControlStore, auth: AuthConfig, edition: EditionExtension) -> Router {
    let state = TeamsState {
        store,
        auth,
        edition,
    };
    Router::new()
        .route("/api/teams", post(create_team).get(list_teams))
        .route("/api/teams/:team_id", get(get_team).patch(update_team))
        .route("/api/teams/:team_id/select", post(select_team))
        .route(
            "/api/teams/:team_id/members",
            get(list_members).post(add_member),
        )
        .route(
            "/api/teams/:team_id/members/:user_id",
            patch(update_member_role).delete(remove_member),
        )
        .with_state(state)
}

fn app_error(status: StatusCode, detail: String) -> crate::ApplicationError {
    crate::ApplicationError::known_from_status(status, detail)
}

fn store_error(error: StoreError) -> crate::ApplicationError {
    crate::ApplicationError::known_from_store_error(error)
}

fn outcome_unknown_store_error(error: StoreError) -> crate::ApplicationError {
    crate::ApplicationError::outcome_unknown_from_store_error(error)
}

fn unresolved_mutation_error(error: crate::ApplicationError) -> crate::ApplicationError {
    error.with_certainty(FailureCertainty::Unknown)
}

pub(crate) fn team_service_error(error: team_store::TeamStoreError) -> crate::ApplicationError {
    match error {
        team_store::TeamStoreError::BadRequest(message) => {
            app_error(StatusCode::BAD_REQUEST, message)
        }
        team_store::TeamStoreError::NotFound(message) => app_error(StatusCode::NOT_FOUND, message),
        team_store::TeamStoreError::Conflict(message) => app_error(StatusCode::CONFLICT, message),
        team_store::TeamStoreError::Forbidden(message) => app_error(StatusCode::FORBIDDEN, message),
        team_store::TeamStoreError::Configuration(message) => {
            app_error(StatusCode::INTERNAL_SERVER_ERROR, message)
        }
        team_store::TeamStoreError::Database(error) => store_error(StoreError::from(error)),
        team_store::TeamStoreError::Authorization(error) => store_error(error),
        team_store::TeamStoreError::Commit(error) => {
            outcome_unknown_store_error(StoreError::from(error))
        }
    }
}

async fn current_user(
    state: &TeamsState,
    headers: &HeaderMap,
) -> Result<Uuid, crate::ApplicationError> {
    authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map(|user| user.user_id)
        .map_err(Into::into)
}

async fn authorize_team(
    state: &TeamsState,
    team_id: Uuid,
    user_id: Uuid,
    action: TeamAction,
) -> Result<AuthorizedTeam, crate::ApplicationError> {
    state
        .store
        .authorize_team_action(team_id, user_id, action)
        .await
        .map_err(store_error)
}

async fn max_seats(
    state: &TeamsState,
    team_id: Uuid,
) -> Result<Option<i64>, crate::ApplicationError> {
    service::effective_max_seats(state.store.pool(), &state.edition, team_id)
        .await
        .map_err(team_service_error)
}

fn member_payload(member: &team_store::MemberRecord) -> Value {
    json!({
        "id": member.id.to_string(),
        "team_id": member.team_id.to_string(),
        "user_id": member.user_id.to_string(),
        "user_email": member.user_email,
        "user_display_name": member.user_display_name,
        "role": member.role,
        "created_at": member.created_at.to_rfc3339(),
    })
}

fn invite_payload(invite: &team_store::InviteRecord) -> Value {
    json!({
        "id": invite.id.to_string(),
        "team_id": invite.team_id.to_string(),
        "email": invite.email,
        "role": invite.role,
        "status": invite.status,
        "created_at": invite.created_at.to_rfc3339(),
        "expires_at": invite.expires_at.to_rfc3339(),
    })
}

#[derive(Debug, sqlx::FromRow)]
struct TeamRow {
    id: Uuid,
    name: String,
    slug: String,
    created_at: chrono::DateTime<chrono::Utc>,
}

async fn team_row(state: &TeamsState, team_id: Uuid) -> Result<TeamRow, crate::ApplicationError> {
    sqlx::query_as!(
        TeamRow,
        "SELECT id, name, slug, created_at FROM teams WHERE id = $1",
        team_id,
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .ok_or_else(|| app_error(StatusCode::NOT_FOUND, format!("Team {team_id} not found")))
}

async fn selected_team_id(
    store: &PgCoreControlStore,
    user_id: Uuid,
) -> Result<Uuid, crate::ApplicationError> {
    sqlx::query_scalar!("SELECT selected_team_id FROM users WHERE id = $1", user_id)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| store_error(StoreError::from(error)))
        .and_then(|team_id| {
            team_id.ok_or_else(|| {
                app_error(StatusCode::NOT_FOUND, format!("User {user_id} not found"))
            })
        })
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct TeamSummary {
    pub id: Uuid,
    pub name: String,
    pub slug: String,
    pub role: TeamRole,
    pub role_name: String,
    pub capabilities: athena_core_control_service::store::authorization::TeamCapabilities,
    pub is_selected: bool,
    pub max_seats: Option<i64>,
    pub occupied_seats: i64,
    pub created_at: String,
}

async fn team_summary(
    store: &PgCoreControlStore,
    edition: &EditionExtension,
    team: &TeamRow,
    user_id: Uuid,
    effective_role: &EffectiveTeamRole,
    is_selected: bool,
) -> Result<TeamSummary, crate::ApplicationError> {
    let max_seats = service::effective_max_seats(store.pool(), edition, team.id)
        .await
        .map_err(team_service_error)?;
    let occupied_seats = team_store::occupied_seats(store.pool(), team.id)
        .await
        .map_err(team_service_error)?;
    let capabilities = store
        .authorization()
        .effective_team_capabilities(PrincipalRef::HumanUser(user_id), team.id, effective_role)
        .map_err(store_error)?;
    Ok(TeamSummary {
        id: team.id,
        name: team.name.clone(),
        slug: team.slug.clone(),
        role: effective_role.built_in().unwrap_or(TeamRole::Member),
        role_name: effective_role.name().to_owned(),
        capabilities,
        is_selected,
        max_seats,
        occupied_seats,
        created_at: team.created_at.to_rfc3339(),
    })
}

fn slugify(name: &str) -> String {
    let base: String = name
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let trimmed = base
        .split('-')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("-");
    let suffix: String = Uuid::new_v4().simple().to_string()[..8].to_string();
    format!("{trimmed}-{suffix}")
}

async fn create_team(
    State(state): State<TeamsState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Response, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    if !state.edition.team_creation_enabled {
        return Err(app_error(
            StatusCode::FORBIDDEN,
            "Team creation is disabled for this deployment".to_string(),
        ));
    }
    let Some(name) = body
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
    else {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "name is required".to_string(),
        ));
    };
    let team_id = Uuid::new_v4();
    let slug = slugify(name);
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let created =
        team_store::create_team_with_admin(&mut transaction, team_id, name, &slug, user_id)
            .await
            .map_err(team_service_error)?;
    state
        .edition
        .team_hooks
        .initialize_team(&mut transaction, team_id)
        .await
        .map_err(|error| app_error(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    sqlx::query!(
        "UPDATE users SET selected_team_id = $2 WHERE id = $1",
        user_id,
        team_id
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let team = TeamRow {
        id: created.id,
        name: created.name,
        slug: created.slug,
        created_at: created.created_at,
    };
    let payload = team_summary(
        &state.store,
        &state.edition,
        &team,
        user_id,
        &EffectiveTeamRole::BuiltIn(TeamRole::Admin),
        true,
    )
    .await
    .map_err(unresolved_mutation_error)?;
    Ok((StatusCode::CREATED, Json(payload)).into_response())
}

async fn list_teams(
    State(state): State<TeamsState>,
    headers: HeaderMap,
) -> Result<Json<Vec<TeamSummary>>, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    list_teams_for_user(&state.store, &state.edition, user_id)
        .await
        .map(Json)
}

pub(crate) async fn list_teams_for_user(
    store: &PgCoreControlStore,
    edition: &EditionExtension,
    user_id: Uuid,
) -> Result<Vec<TeamSummary>, crate::ApplicationError> {
    let selected_team = selected_team_id(store, user_id).await?;
    let rows: Vec<(Uuid, String, String, chrono::DateTime<chrono::Utc>, String)> =
        athena_core_control_service::query_as_checked!(
            "SELECT t.id, t.name, t.slug, t.created_at, m.role \
             FROM teams t JOIN team_members m ON m.team_id = t.id \
             WHERE m.user_id = $1 \
             ORDER BY m.created_at ASC, t.id ASC",
            user_id
        )
        .fetch_all(store.pool())
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let mut teams = Vec::with_capacity(rows.len());
    for (id, name, slug, created_at, _role) in rows {
        let team = TeamRow {
            id,
            name,
            slug,
            created_at,
        };
        let authorization = match store
            .authorize_team_action(id, user_id, TeamAction::View)
            .await
        {
            Ok(auth) => auth,
            Err(StoreError::Forbidden(_)) => continue,
            Err(error) => return Err(store_error(error)),
        };
        teams.push(
            team_summary(
                store,
                edition,
                &team,
                user_id,
                &authorization.effective_role,
                selected_team == id,
            )
            .await?,
        );
    }
    Ok(teams)
}

async fn get_team(
    State(state): State<TeamsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<TeamSummary>, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let authorization = authorize_team(&state, team_id, user_id, TeamAction::View).await?;
    let team = team_row(&state, team_id).await?;
    let selected_team = selected_team_id(&state.store, user_id).await?;
    let payload = team_summary(
        &state.store,
        &state.edition,
        &team,
        user_id,
        &authorization.effective_role,
        selected_team == team_id,
    )
    .await?;
    Ok(Json(payload))
}

async fn update_team(
    State(state): State<TeamsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<TeamSummary>, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let authorization = state
        .store
        .authorize_team_action_tx(&mut transaction, team_id, user_id, TeamAction::Update)
        .await
        .map_err(store_error)?;
    if let Some(name) = body
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        sqlx::query!("UPDATE teams SET name = $2 WHERE id = $1", team_id, name)
            .execute(&mut *transaction)
            .await
            .map_err(|error| store_error(StoreError::from(error)))?;
    }
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let team = team_row(&state, team_id)
        .await
        .map_err(unresolved_mutation_error)?;
    let selected_team = selected_team_id(&state.store, user_id)
        .await
        .map_err(unresolved_mutation_error)?;
    let payload = team_summary(
        &state.store,
        &state.edition,
        &team,
        user_id,
        &authorization.effective_role,
        selected_team == team_id,
    )
    .await
    .map_err(unresolved_mutation_error)?;
    Ok(Json(payload))
}

async fn select_team(
    State(state): State<TeamsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    // Lock `users` before `team_members` to match `update_member_role_tx` and
    // `remove_member_tx` lock ordering and prevent 40P01 deadlocks.
    sqlx::query_scalar!("SELECT id FROM users WHERE id = $1 FOR UPDATE", user_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| store_error(StoreError::from(error)))?
        .ok_or_else(|| {
            store_error(StoreError::NotFound {
                entity: "User",
                id: user_id,
            })
        })?;
    state
        .store
        .authorize_team_action_tx(&mut transaction, team_id, user_id, TeamAction::View)
        .await
        .map_err(store_error)?;
    sqlx::query!(
        "UPDATE users SET selected_team_id = $2 WHERE id = $1",
        user_id,
        team_id,
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok(Json(json!({ "selected_team_id": team_id.to_string() })))
}

#[derive(Debug, sqlx::FromRow)]
struct TeamMemberListRow {
    id: Uuid,
    team_id: Uuid,
    user_id: Uuid,
    user_email: Option<String>,
    user_display_name: Option<String>,
    role: String,
    custom_role_id: Option<Uuid>,
    custom_role_name: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
}

async fn list_members(
    State(state): State<TeamsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    authorize_team(&state, team_id, user_id, TeamAction::ListMembers).await?;
    let rows = sqlx::query_as!(
        TeamMemberListRow,
        "SELECT m.id, m.team_id, m.user_id, u.email AS user_email, \
                u.display_name AS user_display_name, m.role, \
                m.custom_role_id, tr.name AS \"custom_role_name?\", m.created_at \
         FROM team_members m \
         JOIN users u ON u.id = m.user_id \
         LEFT JOIN team_roles tr ON tr.id = m.custom_role_id \
         WHERE m.team_id = $1 ORDER BY m.role ASC, u.email ASC",
        team_id
    )
    .fetch_all(state.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    let members: Vec<Value> = rows
        .iter()
        .map(|member| {
            json!({
                "id": member.id.to_string(),
                "team_id": member.team_id.to_string(),
                "user_id": member.user_id.to_string(),
                "user_email": member.user_email,
                "user_display_name": member.user_display_name,
                "role": member.role,
                "custom_role_id": member.custom_role_id.map(|id| id.to_string()),
                "custom_role_name": member.custom_role_name,
                "created_at": member.created_at.to_rfc3339(),
            })
        })
        .collect();
    Ok(Json(json!(members)))
}

async fn add_member(
    State(state): State<TeamsState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Response, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let Some(target) = body
        .get("user_id")
        .and_then(Value::as_str)
        .and_then(|value| Uuid::parse_str(value).ok())
    else {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "user_id is required".to_string(),
        ));
    };
    let Some(role) = body.get("role").and_then(Value::as_str) else {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "role is required".to_string(),
        ));
    };
    let role = service::normalize_role(role).map_err(team_service_error)?;
    let member = service::add_member(&state.store, &state.edition, team_id, user_id, target, role)
        .await
        .map_err(team_service_error)?;
    Ok((StatusCode::CREATED, Json(member_payload(&member))).into_response())
}

async fn update_member_role(
    State(state): State<TeamsState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, target)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Response, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let Some(raw_role) = body.get("role") else {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "role must be admin, member, or a custom team role reference".to_string(),
        ));
    };
    let role_ref: TeamRoleRef = if let Some(role_str) = raw_role.as_str() {
        let role = service::normalize_role(role_str).map_err(team_service_error)?;
        TeamRoleRef::BuiltIn { role }
    } else {
        serde_json::from_value::<TeamRoleRef>(raw_role.clone()).map_err(|_| {
            app_error(
                StatusCode::BAD_REQUEST,
                "role must be admin, member, or a valid team role reference".to_string(),
            )
        })?
    };
    state
        .store
        .update_team_member_role_ref(team_id, user_id, target, role_ref)
        .await
        .map_err(store_error)?;
    let rows = sqlx::query_as!(
        TeamMemberListRow,
        "SELECT m.id, m.team_id, m.user_id, u.email AS user_email, \
                u.display_name AS user_display_name, m.role, \
                m.custom_role_id, tr.name AS \"custom_role_name?\", m.created_at \
         FROM team_members m \
         JOIN users u ON u.id = m.user_id \
         LEFT JOIN team_roles tr ON tr.id = m.custom_role_id \
         WHERE m.team_id = $1 ORDER BY m.role ASC, u.email ASC",
        team_id
    )
    .fetch_all(state.store.pool())
    .await
    .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let member = rows
        .into_iter()
        .find(|row| row.user_id == target)
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                format!("Team member {target} not found"),
            )
        })?;
    Ok(Json(json!({
        "id": member.id.to_string(),
        "team_id": member.team_id.to_string(),
        "user_id": member.user_id.to_string(),
        "user_email": member.user_email,
        "user_display_name": member.user_display_name,
        "role": member.role,
        "custom_role_id": member.custom_role_id.map(|id| id.to_string()),
        "custom_role_name": member.custom_role_name,
        "created_at": member.created_at.to_rfc3339(),
    }))
    .into_response())
}

async fn remove_member(
    State(state): State<TeamsState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, target)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<Response, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    service::remove_member(&state.store, &state.edition, team_id, user_id, target)
        .await
        .map_err(team_service_error)?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

// ---------------------------------------------------------------------------
// Invites: send (admin, Resend egress), list/revoke (admin), accept
// (email-matched token), and status (authed).
// ---------------------------------------------------------------------------

pub fn invite_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    frontend_url: String,
    email: crate::config::EmailConfig,
) -> Router {
    let state = InviteRoutesState {
        inner: TeamsState {
            store,
            auth,
            edition,
        },
        frontend_url,
        email,
    };
    Router::new()
        .route(
            "/api/teams/:team_id/invites",
            post(send_invite).get(list_invites),
        )
        .route(
            "/api/teams/:team_id/invites/:invite_id",
            delete(revoke_invite),
        )
        .route("/api/teams/invites/accept", post(accept_invite))
        .route("/api/teams/invites/:token/status", get(invite_status))
        .with_state(state)
}

fn invite_token() -> String {
    use base64::Engine as _;
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// Transactional invite email; an unconfigured provider leaves the durable
/// invite intact and records the skipped delivery.
async fn send_invite_email(
    email: &crate::config::EmailConfig,
    to: &str,
    team_name: &str,
    invite_url: &str,
) {
    let Some(api_key) = email.resend_api_key.as_deref() else {
        tracing::warn!("RESEND_API_KEY not configured — skipping email to {to}");
        return;
    };
    if let Err(error) = deliver_invite_email(
        &reqwest::Client::new(),
        "https://api.resend.com/emails",
        api_key,
        &email.from,
        to,
        team_name,
        invite_url,
    )
    .await
    {
        tracing::warn!("invite email send failed: {error}");
    }
}

async fn deliver_invite_email(
    client: &reqwest::Client,
    api_url: &str,
    api_key: &str,
    from: &str,
    to: &str,
    team_name: &str,
    invite_url: &str,
) -> Result<(), reqwest::Error> {
    let body = json!({
        "from": from,
        "to": [to],
        "subject": format!("You're invited to join {team_name} on Athena"),
        "html": format!(
            "<p>You've been invited to join <b>{team_name}</b> on Athena.</p>\
             <p><a href=\"{invite_url}\">Accept the invite</a></p>"
        ),
    });
    client
        .post(api_url)
        .bearer_auth(api_key)
        .json(&body)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn send_invite(
    State(state): State<InviteRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Response, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let Some(email) = body
        .get("email")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|email| email.contains('@'))
    else {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "a valid email is required".to_string(),
        ));
    };
    let Some(role) = body.get("role").and_then(Value::as_str) else {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "role is required".to_string(),
        ));
    };
    let role = service::normalize_role(role).map_err(team_service_error)?;
    let token = invite_token();
    let max_seats = max_seats(&state, team_id).await?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    state
        .store
        .authorize_team_action_tx(
            &mut transaction,
            team_id,
            user_id,
            TeamAction::ManageInvites,
        )
        .await
        .map_err(store_error)?;
    let invite = service::create_invite(
        &mut transaction,
        team_id,
        email,
        role,
        user_id,
        &token,
        max_seats,
    )
    .await
    .map_err(team_service_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let team = team_row(&state, team_id)
        .await
        .map_err(unresolved_mutation_error)?;
    let invite_url = format!("{}/invite/{token}", state.frontend_url);
    service::sync_seats_best_effort(&state.store, &state.edition, team_id, "invite created").await;
    send_invite_email(&state.email, email, &team.name, &invite_url).await;
    Ok((StatusCode::CREATED, Json(invite_payload(&invite))).into_response())
}

async fn list_invites(
    State(state): State<InviteRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    state
        .store
        .authorize_team_action_tx(&mut transaction, team_id, user_id, TeamAction::ListInvites)
        .await
        .map_err(store_error)?;
    let rows = team_store::list_pending_invites(&mut transaction, team_id)
        .await
        .map_err(team_service_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let invites: Vec<Value> = rows.iter().map(invite_payload).collect();
    Ok(Json(json!(invites)))
}

async fn revoke_invite(
    State(state): State<InviteRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, invite_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<Response, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    state
        .store
        .authorize_team_action_tx(
            &mut transaction,
            team_id,
            user_id,
            TeamAction::ManageInvites,
        )
        .await
        .map_err(store_error)?;
    team_store::revoke_invite(&mut transaction, team_id, invite_id)
        .await
        .map_err(team_service_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    service::sync_seats_best_effort(&state.store, &state.edition, team_id, "invite revoked").await;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn accept_invite(
    State(state): State<InviteRoutesState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<Value>, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let Some(token) = body.get("token").and_then(Value::as_str) else {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "token is required".to_string(),
        ));
    };
    let team_id = team_store::invite_team_id(state.store.pool(), token)
        .await
        .map_err(team_service_error)?;
    let max_seats = max_seats(&state, team_id).await?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let member = team_store::accept_invite(
        &mut transaction,
        state.store.authorization(),
        token,
        user_id,
        max_seats,
    )
    .await
    .map_err(team_service_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    service::sync_seats_best_effort(&state.store, &state.edition, team_id, "invite accepted").await;
    Ok(Json(member_payload(&member)))
}

async fn invite_status(
    State(state): State<InviteRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(token): crate::ApiPath<String>,
) -> Result<Response, crate::ApplicationError> {
    let user_id = current_user(&state, &headers).await?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let status = team_store::invite_status_view(&mut transaction, &token, user_id)
        .await
        .map_err(team_service_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let body = match status {
        team_store::InviteStatusView::Ready {
            team_name,
            role,
            expires_at,
        } => json!({
            "state": "ready",
            "team_name": team_name,
            "role": role,
            "expires_at": expires_at.to_rfc3339(),
        }),
        team_store::InviteStatusView::AlreadyMember { team_name } => json!({
            "state": "already_member",
            "team_name": team_name,
        }),
        team_store::InviteStatusView::BlockedEmailMismatch => json!({
            "state": "blocked_email_mismatch",
        }),
        team_store::InviteStatusView::Unavailable => json!({
            "state": "unavailable",
        }),
    };
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

#[cfg(test)]
mod tests;
