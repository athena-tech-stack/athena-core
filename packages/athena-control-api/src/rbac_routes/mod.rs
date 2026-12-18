//! RBAC Engine, Lab Settings, Scoped Credentials (Team/Lab API Keys & Lab MCP),
//! Agent Authority (`/role`), and External SDK credential introspection routes.

use athena_core_control::{
    lab_mcp_tools_for_actions, AgentAuthority, ApiCredentialKind, LabAction, LabRole, LabRoleRef,
    TeamAction, TeamRole, TeamRoleRef,
};
use athena_core_control_service::store::{
    rbac::CustomLabRoleRecord, PgCoreControlStore, StoreError,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{delete, get, patch, put},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{
    auth::{authenticate_api_caller, authenticate_human_user, AuthConfig, AuthenticatedPrincipal},
    ApplicationError,
};

pub const MODULE_OWNER: &str = "RBAC engine, custom lab roles, lab access, and scoped credentials";

#[derive(Clone)]
struct RbacRoutesState {
    store: PgCoreControlStore,
    auth: AuthConfig,
}

pub fn public_api_routes(store: PgCoreControlStore, auth: AuthConfig) -> aide::axum::ApiRouter {
    let state = RbacRoutesState { store, auth };
    aide::axum::ApiRouter::new()
        // External SDK caller introspection (works for Team API key, Lab API key, and JWT)
        .api_route(
            "/api/v1/whoami",
            aide::axum::routing::get_with(whoami, |op| {
                op.id("whoami")
                    .tag("Identity")
                    .summary("Inspect the authenticated caller")
                    .description(
                        "Returns the authenticated caller's identity, credential scope, and effective team/lab roles. Accepts a Team API key (`ath_team_...`), Lab API key (`ath_lab_...`), or human bearer JWT.",
                    )
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(state)
}

pub fn internal_routes(store: PgCoreControlStore, auth: AuthConfig) -> Router {
    let state = RbacRoutesState { store, auth };
    Router::new()
        // Lab Settings: Access & Members
        .route(
            "/api/labs/:lab_id/access",
            get(get_lab_access).patch(update_lab_access),
        )
        .route(
            "/api/labs/:lab_id/members/:user_id",
            put(upsert_lab_member).delete(remove_lab_member),
        )
        // Lab Settings: Roles (built-in + custom + action catalog + assignable for /role)
        .route(
            "/api/labs/:lab_id/roles",
            get(list_lab_roles).post(create_lab_role),
        )
        .route(
            "/api/labs/:lab_id/roles/assignable",
            get(list_assignable_lab_roles),
        )
        .route(
            "/api/labs/:lab_id/roles/:role_id",
            patch(update_lab_role).delete(delete_lab_role),
        )
        // Lab Settings: Lab API Keys & Lab MCP Connections
        .route(
            "/api/labs/:lab_id/api-credentials",
            get(list_lab_credentials).post(create_lab_credential),
        )
        .route(
            "/api/labs/:lab_id/api-credentials/:credential_id",
            delete(revoke_lab_credential),
        )
        // Team Settings: Roles (built-in + custom + action catalog)
        .route(
            "/api/teams/:team_id/roles",
            get(list_team_roles).post(create_team_role),
        )
        .route(
            "/api/teams/:team_id/roles/:role_id",
            patch(update_team_role).delete(delete_team_role),
        )
        // Team Settings: Team API Keys
        .route(
            "/api/teams/:team_id/api-credentials",
            get(list_team_credentials).post(create_team_credential),
        )
        .route(
            "/api/teams/:team_id/api-credentials/:credential_id",
            delete(revoke_team_credential),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/authority",
            get(read_owned_agent_authority).patch(update_agent_authority),
        )
        .with_state(state)
}

pub fn routes(store: PgCoreControlStore, auth: AuthConfig) -> Router {
    internal_routes(store.clone(), auth.clone()).merge(public_api_routes(store, auth))
}

fn store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

async fn require_human(
    state: &RbacRoutesState,
    headers: &HeaderMap,
) -> Result<Uuid, ApplicationError> {
    authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map(|user| user.user_id)
        .map_err(Into::into)
}

#[derive(Debug, Serialize)]
struct LabActionCatalogItem {
    id: &'static str,
    group: &'static str,
    label: &'static str,
    is_read_only: bool,
}

#[derive(Debug, Serialize)]
struct BuiltInLabRoleProjection {
    role: LabRole,
    name: &'static str,
    description: &'static str,
    actions: Vec<&'static str>,
    mcp_tools: Vec<String>,
}

pub(crate) fn project_custom_lab_role(role: CustomLabRoleRecord) -> Value {
    let actions_set = role
        .actions
        .iter()
        .filter_map(|id| id.parse::<LabAction>().ok())
        .collect();
    let mcp_tools = lab_mcp_tools_for_actions(&actions_set);
    json!({
        "id": role.id,
        "lab_id": role.lab_id,
        "name": role.name,
        "description": role.description,
        "actions": role.actions,
        "usage_count": role.usage_count,
        "mcp_tools": mcp_tools,
        "created_at": role.created_at.to_rfc3339(),
        "updated_at": role.updated_at.to_rfc3339(),
    })
}

pub(crate) fn project_lab_roles_list(custom_roles: Vec<CustomLabRoleRecord>) -> Value {
    let built_in_roles: Vec<BuiltInLabRoleProjection> = LabRole::ALL
        .into_iter()
        .map(|role| {
            let actions_set = role.actions();
            let actions = actions_set.iter().map(|a| a.id()).collect();
            let mcp_tools = lab_mcp_tools_for_actions(&actions_set);
            let description = match role {
                LabRole::Admin => "Full lab control including settings, access, custom roles, API keys, and MCP connections.",
                LabRole::Editor => "Create and manage runs, edit workspace code, sessions, memory, compute, and credentials.",
                LabRole::Viewer => "Read-only access to runs, files, artifacts, memory, and personal interactive sessions.",
            };
            BuiltInLabRoleProjection {
                role,
                name: role.as_str(),
                description,
                actions,
                mcp_tools,
            }
        })
        .collect();

    let custom_with_tools: Vec<Value> = custom_roles
        .into_iter()
        .map(project_custom_lab_role)
        .collect();

    let action_catalog: Vec<LabActionCatalogItem> = LabAction::ALL
        .into_iter()
        .map(|action| LabActionCatalogItem {
            id: action.id(),
            group: action.group(),
            label: action.label(),
            is_read_only: action.is_read_only(),
        })
        .collect();

    json!({
        "built_in_roles": built_in_roles,
        "custom_roles": custom_with_tools,
        "action_catalog": action_catalog,
    })
}

async fn list_lab_roles(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let custom_roles = state
        .store
        .list_lab_roles(lab_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(Json(project_lab_roles_list(custom_roles)))
}

async fn list_assignable_lab_roles(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let (caller_role, roles) = state
        .store
        .list_assignable_lab_roles(lab_id, user_id)
        .await
        .map_err(store_error)?;

    let role_items: Vec<Value> = roles
        .into_iter()
        .map(|(role_ref, name, actions, assignable)| {
            json!({
                "role": role_ref,
                "name": name,
                "action_count": actions.len(),
                "assignable": assignable,
            })
        })
        .collect();

    Ok(Json(json!({
        "caller_role_name": caller_role.name(),
        "caller_role": caller_role.role_ref(),
        "roles": role_items,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateLabRoleRequest {
    name: String,
    description: Option<String>,
    actions: Vec<String>,
}

async fn create_lab_role(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreateLabRoleRequest>,
) -> Result<(StatusCode, Json<Value>), ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let role = state
        .store
        .create_lab_role(
            lab_id,
            user_id,
            &body.name,
            body.description.as_deref(),
            &body.actions,
        )
        .await
        .map_err(store_error)?;
    Ok((StatusCode::CREATED, Json(json!(role))))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateLabRoleRequest {
    name: Option<String>,
    description: Option<Option<String>>,
    actions: Option<Vec<String>>,
}

async fn update_lab_role(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, role_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<UpdateLabRoleRequest>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let description = body.description.as_ref().map(|inner| inner.as_deref());
    let role = state
        .store
        .update_lab_role(
            lab_id,
            role_id,
            user_id,
            body.name.as_deref(),
            description,
            body.actions.as_deref(),
        )
        .await
        .map_err(store_error)?;
    Ok(Json(json!(role)))
}

async fn delete_lab_role(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, role_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<StatusCode, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    state
        .store
        .delete_lab_role(lab_id, role_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_lab_access(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let access = state
        .store
        .get_lab_access(lab_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(Json(json!(access)))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateLabAccessRequest {
    default_team_role: Option<LabRoleRef>,
}

async fn update_lab_access(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<UpdateLabAccessRequest>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    state
        .store
        .update_lab_default_team_role(lab_id, user_id, body.default_team_role)
        .await
        .map_err(store_error)?;
    let access = state
        .store
        .get_lab_access(lab_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(Json(json!(access)))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpsertLabMemberRequest {
    role: LabRoleRef,
}

async fn upsert_lab_member(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, target_user_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<UpsertLabMemberRequest>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    state
        .store
        .upsert_lab_member(lab_id, user_id, target_user_id, body.role)
        .await
        .map_err(store_error)?;
    let access = state
        .store
        .get_lab_access(lab_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(Json(json!(access)))
}

async fn remove_lab_member(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, target_user_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<StatusCode, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    state
        .store
        .remove_lab_member_override(lab_id, user_id, target_user_id)
        .await
        .map_err(store_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Default, Deserialize)]
struct ListCredentialsQuery {
    kind: Option<ApiCredentialKind>,
}

async fn list_lab_credentials(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(query): crate::ApiQuery<ListCredentialsQuery>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let credentials = state
        .store
        .list_lab_credentials(lab_id, user_id, query.kind)
        .await
        .map_err(store_error)?;
    Ok(Json(json!({ "credentials": credentials })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateLabCredentialRequest {
    kind: ApiCredentialKind,
    name: String,
    role: LabRoleRef,
    expires_at: Option<DateTime<Utc>>,
}

async fn create_lab_credential(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreateLabCredentialRequest>,
) -> Result<(StatusCode, Json<Value>), ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let created = state
        .store
        .create_lab_credential(
            lab_id,
            user_id,
            body.kind,
            &body.name,
            body.role,
            body.expires_at,
        )
        .await
        .map_err(store_error)?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

async fn revoke_lab_credential(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, credential_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<StatusCode, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    state
        .store
        .revoke_lab_credential(lab_id, credential_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_team_credentials(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let credentials = state
        .store
        .list_team_credentials(team_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(Json(json!({ "credentials": credentials })))
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum TeamRoleInput {
    BuiltIn(TeamRole),
    Ref(TeamRoleRef),
}

impl From<TeamRoleInput> for TeamRoleRef {
    fn from(input: TeamRoleInput) -> Self {
        match input {
            TeamRoleInput::BuiltIn(role) => TeamRoleRef::BuiltIn { role },
            TeamRoleInput::Ref(role_ref) => role_ref,
        }
    }
}

#[derive(Debug, Serialize)]
struct TeamActionCatalogItem {
    id: &'static str,
    group: &'static str,
    label: &'static str,
    is_read_only: bool,
}

#[derive(Debug, Serialize)]
struct BuiltInTeamRoleProjection {
    role: TeamRole,
    name: &'static str,
    description: &'static str,
    actions: Vec<&'static str>,
}

async fn list_team_roles(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let custom_roles = state
        .store
        .list_team_roles(team_id, user_id)
        .await
        .map_err(store_error)?;

    let built_in_roles: Vec<BuiltInTeamRoleProjection> = [TeamRole::Admin, TeamRole::Member]
        .into_iter()
        .map(|role| {
            let actions = role.actions().iter().map(|a| a.id()).collect();
            let description = match role {
                TeamRole::Admin => "Full team administration including members, invites, custom team roles, model connections, API keys, and implicit Lab Admin access.",
                TeamRole::Member => "Standard team member with access to view team members, create labs, view usage, and use configured models.",
            };
            BuiltInTeamRoleProjection {
                role,
                name: role.as_str(),
                description,
                actions,
            }
        })
        .collect();

    let action_catalog: Vec<TeamActionCatalogItem> = TeamAction::ALL
        .into_iter()
        .map(|action| TeamActionCatalogItem {
            id: action.id(),
            group: action.group(),
            label: action.label(),
            is_read_only: action.is_read_only(),
        })
        .collect();

    Ok(Json(json!({
        "built_in_roles": built_in_roles,
        "custom_roles": custom_roles,
        "action_catalog": action_catalog,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTeamRoleRequest {
    name: String,
    description: Option<String>,
    actions: Vec<String>,
}

async fn create_team_role(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreateTeamRoleRequest>,
) -> Result<(StatusCode, Json<Value>), ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let role = state
        .store
        .create_team_role(
            team_id,
            user_id,
            &body.name,
            body.description.as_deref(),
            &body.actions,
        )
        .await
        .map_err(store_error)?;
    Ok((StatusCode::CREATED, Json(json!(role))))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateTeamRoleRequest {
    name: Option<String>,
    description: Option<Option<String>>,
    actions: Option<Vec<String>>,
}

async fn update_team_role(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, role_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<UpdateTeamRoleRequest>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let description = body.description.as_ref().map(|inner| inner.as_deref());
    let role = state
        .store
        .update_team_role(
            team_id,
            role_id,
            user_id,
            body.name.as_deref(),
            description,
            body.actions.as_deref(),
        )
        .await
        .map_err(store_error)?;
    Ok(Json(json!(role)))
}

async fn delete_team_role(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, role_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<StatusCode, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    state
        .store
        .delete_team_role(team_id, role_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTeamCredentialRequest {
    name: String,
    role: TeamRoleInput,
    expires_at: Option<DateTime<Utc>>,
}

async fn create_team_credential(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreateTeamCredentialRequest>,
) -> Result<(StatusCode, Json<Value>), ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let created = state
        .store
        .create_team_credential(
            team_id,
            user_id,
            &body.name,
            body.role.into(),
            body.expires_at,
        )
        .await
        .map_err(store_error)?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

async fn revoke_team_credential(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((team_id, credential_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<StatusCode, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    state
        .store
        .revoke_team_credential(team_id, credential_id, user_id)
        .await
        .map_err(store_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateAgentAuthorityRequest {
    authority: AgentAuthority,
}

async fn read_owned_agent_authority(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, agent_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
) -> Result<Json<AgentAuthority>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    state
        .store
        .read_owned_agent_authority(lab_id, session_id, agent_id, user_id)
        .await
        .map(Json)
        .map_err(store_error)
}

async fn update_agent_authority(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, agent_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<UpdateAgentAuthorityRequest>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = require_human(&state, &headers).await?;
    let projection = state
        .store
        .update_agent_authority(lab_id, session_id, agent_id, user_id, body.authority)
        .await
        .map_err(store_error)?;
    Ok(Json(json!(projection)))
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum WhoamiResponse {
    /// Authenticated human user session.
    HumanUser {
        /// Always `"human_user"`.
        kind: String,
        /// Authenticated user ID.
        user_id: Uuid,
    },
    /// Authenticated Team or Lab API key.
    ApiCredential {
        /// Credential kind (`"team_api_key"` or `"lab_api_key"`).
        kind: String,
        /// API credential ID.
        credential_id: Uuid,
        /// Display name of the API key.
        name: String,
        /// Owning team ID.
        team_id: Uuid,
        /// Bound lab ID (present for Lab API keys; `null` for Team API keys).
        lab_id: Option<Uuid>,
        /// Effective team role name, when present.
        team_role_name: Option<String>,
        /// Effective lab role name, when present.
        lab_role_name: Option<String>,
    },
}

async fn whoami(
    State(state): State<RbacRoutesState>,
    headers: HeaderMap,
) -> Result<Json<WhoamiResponse>, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    match principal {
        AuthenticatedPrincipal::HumanUser(user) => Ok(Json(WhoamiResponse::HumanUser {
            kind: "human_user".to_owned(),
            user_id: user.user_id,
        })),
        AuthenticatedPrincipal::ApiCredential(cred) => Ok(Json(WhoamiResponse::ApiCredential {
            kind: cred.kind.as_str().to_owned(),
            credential_id: cred.id,
            name: cred.name,
            team_id: cred.team_id,
            lab_id: cred.lab_id,
            team_role_name: cred
                .effective_team_role
                .as_ref()
                .map(|r| r.name().to_owned()),
            lab_role_name: cred
                .effective_lab_role
                .as_ref()
                .map(|r| r.name().to_owned()),
        })),
    }
}
