//! Lab read family: selected-team list, team-scoped list, and get. The per-lab
//! `daemon_status` projection combines durable workspace/compute-endpoint rows
//! with the in-process live runtime registry.

use athena_core_control::{LabAction, PrincipalRef, TeamAction};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::get,
    Json, Router,
};
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use uuid::Uuid;

use crate::auth::{
    authenticate_api_caller, authenticate_human_user, AuthConfig, AuthenticatedPrincipal,
};
use crate::ApplicationError;

pub const MODULE_OWNER: &str = "lab metadata reads with live daemon status";

#[derive(Clone)]
pub(crate) struct LabsReadState {
    pub(crate) store: PgCoreControlStore,
    pub(crate) runtime_state: RuntimePlaneState,
    pub(crate) auth: AuthConfig,
}

pub fn public_api_routes(
    store: PgCoreControlStore,
    runtime_state: RuntimePlaneState,
    auth: AuthConfig,
) -> aide::axum::ApiRouter {
    let state = LabsReadState {
        store,
        runtime_state,
        auth,
    };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs",
            aide::axum::routing::get_with(list_labs, |op| {
                op.id("list_labs")
                    .tag("Labs")
                    .summary("List visible labs")
                    .description(
                        "List labs visible to the authenticated caller's active team (for Team/Lab API keys, scoped to the key's team).",
                    )
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id",
            aide::axum::routing::get_with(get_lab, |op| {
                op.id("get_lab")
                    .tag("Labs")
                    .summary("Get a lab by ID")
                    .description("Fetch metadata, live daemon status, and effective capabilities for one lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/teams/:team_id/labs",
            aide::axum::routing::get_with(list_team_labs, |op| {
                op.id("list_team_labs")
                    .tag("Labs")
                    .summary("List labs in a team")
                    .description("List all visible labs belonging to a specific team.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(state)
}

pub fn internal_routes(
    store: PgCoreControlStore,
    runtime_state: RuntimePlaneState,
    auth: AuthConfig,
) -> Router {
    let state = LabsReadState {
        store,
        runtime_state,
        auth,
    };
    Router::new()
        .route("/api/labs/:lab_id/people", get(list_people))
        .with_state(state)
}

pub fn routes(
    store: PgCoreControlStore,
    runtime_state: RuntimePlaneState,
    auth: AuthConfig,
) -> Router {
    internal_routes(store.clone(), runtime_state.clone(), auth.clone()).merge(public_api_routes(
        store,
        runtime_state,
        auth,
    ))
}

#[derive(sqlx::FromRow)]
pub(crate) struct LabRow {
    pub(crate) id: Uuid,
    pub(crate) creator_id: Uuid,
    pub(crate) team_id: Uuid,
    pub(crate) name: String,
    pub(crate) slug: String,
    pub(crate) description: Option<String>,
    pub(crate) default_branch: String,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub struct LabSummary {
    pub id: Uuid,
    pub creator_id: Uuid,
    pub team_id: Uuid,
    pub name: String,
    pub slug: String,
    pub description: Option<String>,
    pub default_branch: String,
    pub created_at: String,
    pub updated_at: Option<String>,
    pub daemon_status: String,
    pub capabilities: LabSummaryCapabilities,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub struct LabSummaryCapabilities {
    pub can_manage_sessions: bool,
    pub can_manage_notes: bool,
    pub can_update_lab: bool,
    pub can_delete_lab: bool,
    pub can_view_access: bool,
    pub can_view_roles: bool,
    pub can_view_api_credentials: bool,
    pub can_manage_access: bool,
    pub can_manage_roles: bool,
    pub can_manage_api_credentials: bool,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub struct LabListResponse {
    pub total: usize,
    pub labs: Vec<LabSummary>,
}

pub(crate) fn lab_summary(
    row: LabRow,
    daemon_status: &str,
    capabilities: athena_core_control_service::store::authorization::LabCapabilities,
) -> LabSummary {
    LabSummary {
        id: row.id,
        creator_id: row.creator_id,
        team_id: row.team_id,
        name: row.name,
        slug: row.slug,
        description: row.description,
        default_branch: row.default_branch,
        created_at: row.created_at.to_rfc3339(),
        updated_at: row.updated_at.map(|value| value.to_rfc3339()),
        daemon_status: daemon_status.to_owned(),
        capabilities: LabSummaryCapabilities {
            can_manage_sessions: capabilities.can_manage_sessions,
            can_manage_notes: capabilities.can_manage_notes,
            can_update_lab: capabilities.can_update_lab,
            can_delete_lab: capabilities.can_delete_lab,
            can_view_access: capabilities.can_view_access,
            can_view_roles: capabilities.can_view_roles,
            can_view_api_credentials: capabilities.can_view_api_credentials,
            can_manage_access: capabilities.can_manage_access,
            can_manage_roles: capabilities.can_manage_roles,
            can_manage_api_credentials: capabilities.can_manage_api_credentials,
        },
    }
}

fn detail(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    crate::ApplicationError::known_from_status(status, message)
}

fn detail_with_certainty(
    status: StatusCode,
    message: impl Into<String>,
    certainty: athena_core_control::FailureCertainty,
) -> ApplicationError {
    crate::ApplicationError::known_from_status(status, message).with_certainty(certainty)
}

/// Default disconnected; a visible daemon-kind compute endpoint live in the
/// runtime registry makes its lab connected. Lab-scoped endpoints are visible
/// to every lab member, while personal endpoints are visible only to their
/// owner.
pub(crate) async fn daemon_statuses(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_ids: &[Uuid],
    user_id: Uuid,
    certainty: athena_core_control::FailureCertainty,
) -> Result<HashMap<Uuid, &'static str>, ApplicationError> {
    let mut statuses: HashMap<Uuid, &'static str> =
        lab_ids.iter().map(|id| (*id, "disconnected")).collect();
    if lab_ids.is_empty() {
        return Ok(statuses);
    }
    let rows: Vec<(Uuid, Uuid)> = sqlx::query!(
        "SELECT DISTINCT w.lab_id, endpoint.id AS \"compute_endpoint_id!\" \
         FROM workspaces w \
         JOIN compute_endpoint_repository_mounts mount ON mount.workspace_id = w.id \
         JOIN compute_endpoints endpoint ON endpoint.id = mount.compute_endpoint_id \
         JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id \
                AND pool.lab_id = w.lab_id \
         WHERE w.lab_id = ANY($1) AND endpoint.kind = 'daemon' \
           AND (pool.scope = 'lab' OR \
                (pool.scope = 'personal' AND pool.owner_user_id = $2)) \
         ORDER BY 1 ASC, 2 ASC",
        lab_ids,
        user_id,
    )
    .fetch_all(store.pool())
    .await
    .map_err(|error| {
        detail_with_certainty(
            StatusCode::INTERNAL_SERVER_ERROR,
            error.to_string(),
            certainty,
        )
    })?
    .into_iter()
    .map(|row| (row.lab_id, row.compute_endpoint_id))
    .collect();

    {
        let endpoints = runtime.endpoints.snapshot().map_err(|_| {
            detail_with_certainty(
                StatusCode::INTERNAL_SERVER_ERROR,
                "registry poisoned",
                certainty,
            )
        })?;
        for (lab_id, compute_endpoint_id) in rows {
            if endpoints
                .connection_generation(compute_endpoint_id)
                .is_some()
            {
                statuses.insert(lab_id, "connected");
            }
        }
    }
    Ok(statuses)
}

/// Resolve the exact selected team. Membership changes update this pointer in
/// the same transaction, so reads never guess a replacement team.
async fn selected_team_id(
    store: &PgCoreControlStore,
    user_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    sqlx::query_scalar!(
        "SELECT user_row.selected_team_id \
         FROM users AS user_row \
         JOIN team_members AS member \
           ON member.user_id = user_row.id \
          AND member.team_id = user_row.selected_team_id \
         WHERE user_row.id = $1",
        user_id
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
    .ok_or_else(|| {
        detail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Selected team membership invariant violated",
        )
    })
}

async fn team_member_or_forbidden(
    store: &PgCoreControlStore,
    team_id: Uuid,
    user_id: Uuid,
) -> Result<(), ApplicationError> {
    store
        .authorize_team_action(team_id, user_id, TeamAction::ListLabs)
        .await
        .map(|_| ())
        .map_err(|error| match error {
            StoreError::Forbidden(_) => {
                detail(StatusCode::FORBIDDEN, "You do not have access to this team")
            }
            error => detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
        })
}

async fn team_labs_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    team_id: Uuid,
    user_id: Uuid,
) -> Result<Vec<LabSummary>, ApplicationError> {
    team_member_or_forbidden(store, team_id, user_id).await?;
    let team_can_delete_labs = store
        .authorize_team_action(team_id, user_id, TeamAction::DeleteLab)
        .await
        .is_ok();
    let rows: Vec<LabRow> = athena_core_control_service::query_as_checked!(
        LabRow,
        "SELECT l.id, l.creator_id, l.team_id, l.name, l.slug, l.description, \
                l.default_branch, l.created_at, l.updated_at \
         FROM labs l \
         WHERE l.team_id = $1 \
         ORDER BY l.created_at DESC",
        team_id
    )
    .fetch_all(store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut visible_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let authorized = match store
            .authorize_lab_action(row.id, user_id, LabAction::View)
            .await
        {
            Ok(authorized) => authorized,
            Err(StoreError::Forbidden(_)) => continue,
            Err(error) => return Err(detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())),
        };
        let mut capabilities = store
            .authorization()
            .effective_lab_capabilities(
                PrincipalRef::HumanUser(user_id),
                row.id,
                &authorized.effective_role,
            )
            .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
        capabilities.can_delete_lab |= team_can_delete_labs;
        visible_rows.push((row, capabilities));
    }
    let lab_ids: Vec<Uuid> = visible_rows.iter().map(|(row, _)| row.id).collect();
    let statuses = daemon_statuses(
        store,
        runtime,
        &lab_ids,
        user_id,
        athena_core_control::FailureCertainty::Known,
    )
    .await?;
    let labs = visible_rows
        .into_iter()
        .map(|(row, capabilities)| {
            let status = statuses.get(&row.id).copied().unwrap_or("disconnected");
            lab_summary(row, status, capabilities)
        })
        .collect::<Vec<_>>();
    Ok(labs)
}

async fn list_labs(
    State(state): State<LabsReadState>,
    headers: HeaderMap,
) -> Result<Json<LabListResponse>, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    match &principal {
        AuthenticatedPrincipal::HumanUser(user) => {
            list_labs_for_user(&state.store, &state.runtime_state, user.user_id, None)
                .await
                .map(|labs| {
                    Json(LabListResponse {
                        total: labs.len(),
                        labs,
                    })
                })
        }
        AuthenticatedPrincipal::ApiCredential(cred) => match cred.kind {
            athena_core_control::ApiCredentialKind::TeamApiKey => {
                let caller = principal.clone().into_caller_principal()?;
                athena_core_control_service::store::authorization::authorize_principal_team_action(
                    state.store.pool(),
                    state.store.authorization(),
                    &caller,
                    cred.team_id,
                    TeamAction::ListLabs,
                )
                .await
                .map_err(|error| match error {
                    StoreError::Forbidden(message) => detail(StatusCode::FORBIDDEN, message),
                    other => detail(StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
                })?;
                team_labs_for_user(
                    &state.store,
                    &state.runtime_state,
                    cred.team_id,
                    cred.created_by_user_id,
                )
                .await
                .map(|labs| {
                    Json(LabListResponse {
                        total: labs.len(),
                        labs,
                    })
                })
            }
            athena_core_control::ApiCredentialKind::LabApiKey => {
                let bound_lab = cred
                    .lab_id
                    .ok_or_else(|| detail(StatusCode::FORBIDDEN, "Lab API key has no bound lab"))?;
                crate::auth::enforce_credential_lab_action(
                    &state.store,
                    cred,
                    Some(bound_lab),
                    LabAction::View,
                )
                .await?;
                let lab = get_lab_for_user(
                    &state.store,
                    &state.runtime_state,
                    bound_lab,
                    cred.created_by_user_id,
                )
                .await?;
                Ok(Json(LabListResponse {
                    total: 1,
                    labs: vec![lab],
                }))
            }
            athena_core_control::ApiCredentialKind::LabMcp => Err(detail(
                StatusCode::FORBIDDEN,
                "MCP credentials cannot list labs",
            )),
        },
    }
}

pub(crate) async fn list_labs_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    user_id: Uuid,
    team_id: Option<Uuid>,
) -> Result<Vec<LabSummary>, ApplicationError> {
    let team_id = match team_id {
        Some(id) => id,
        None => selected_team_id(store, user_id).await?,
    };
    team_labs_for_user(store, runtime, team_id, user_id).await
}

async fn list_team_labs(
    State(state): State<LabsReadState>,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
) -> Result<Json<LabListResponse>, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let user_id = crate::auth::authorize_api_team_action(
        &state.store,
        &principal,
        team_id,
        TeamAction::ListLabs,
    )
    .await?;
    team_labs_for_user(&state.store, &state.runtime_state, team_id, user_id)
        .await
        .map(|labs| {
            Json(LabListResponse {
                total: labs.len(),
                labs,
            })
        })
}

async fn get_lab(
    State(state): State<LabsReadState>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
) -> Result<Json<LabSummary>, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let user_id =
        crate::auth::authorize_api_lab_action(&state.store, &principal, lab_id, LabAction::View)
            .await?;
    get_lab_for_user(&state.store, &state.runtime_state, lab_id, user_id)
        .await
        .map(Json)
}

pub(crate) async fn get_lab_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<LabSummary, ApplicationError> {
    let authorized = store
        .authorize_lab_action(lab_id, user_id, LabAction::View)
        .await
        .map_err(|error| match error {
            athena_core_control_service::store::StoreError::Forbidden(message) => {
                detail(StatusCode::FORBIDDEN, message)
            }
            other => detail(StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
        })?;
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
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(row) = row else {
        return Err(detail(StatusCode::NOT_FOUND, "Lab not found"));
    };
    let statuses = daemon_statuses(
        &store,
        runtime,
        &[lab_id],
        user_id,
        athena_core_control::FailureCertainty::Known,
    )
    .await?;
    let status = statuses.get(&lab_id).copied().unwrap_or("disconnected");
    let mut capabilities = store
        .authorization()
        .effective_lab_capabilities(
            PrincipalRef::HumanUser(user_id),
            lab_id,
            &authorized.effective_role,
        )
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    if !capabilities.can_delete_lab {
        capabilities.can_delete_lab = store
            .authorize_team_action(row.team_id, user_id, TeamAction::DeleteLab)
            .await
            .is_ok();
    }
    Ok(lab_summary(row, status, capabilities))
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LabPeopleQuery {
    query: Option<String>,
    user_id: Option<Uuid>,
    limit: Option<i64>,
    offset: Option<i64>,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct LabPerson {
    user_id: Uuid,
    display_name: Option<String>,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct LabPeoplePage {
    people: Vec<LabPerson>,
    next_offset: Option<i64>,
}

async fn list_people(
    State(state): State<LabsReadState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(query): crate::ApiQuery<LabPeopleQuery>,
) -> Result<Json<LabPeoplePage>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    list_people_for_user(&state.store, lab_id, user.user_id, query)
        .await
        .map(Json)
}

pub(crate) async fn list_people_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    viewer_id: Uuid,
    query: LabPeopleQuery,
) -> Result<LabPeoplePage, ApplicationError> {
    store
        .authorize_lab_action(lab_id, viewer_id, LabAction::View)
        .await
        .map_err(|error| match error {
            StoreError::Forbidden(message) => detail(StatusCode::FORBIDDEN, message),
            other => detail(StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
        })?;
    let limit = query.limit.unwrap_or(30);
    let offset = query.offset.unwrap_or(0);
    if !(1..=100).contains(&limit) || offset < 0 || offset.checked_add(limit).is_none() {
        return Err(detail(
            StatusCode::BAD_REQUEST,
            "limit must be 1..100 and offset must be a nonnegative page offset",
        ));
    }
    let name = query.query.as_deref().unwrap_or("").trim();
    if name.chars().count() > 200 {
        return Err(detail(
            StatusCode::BAD_REQUEST,
            "query must be at most 200 characters",
        ));
    }
    let mut people = sqlx::query_as!(
        LabPerson,
        r#"SELECT u.id AS user_id, NULLIF(btrim(u.display_name), '') AS "display_name?"
           FROM effective_lab_members m JOIN users u ON u.id = m.user_id
           WHERE m.lab_id = $1
             AND ($2::uuid IS NULL OR u.id = $2)
             AND strpos(lower(COALESCE(u.display_name, '')), lower($3)) > 0
           ORDER BY lower(COALESCE(u.display_name, '')), u.id
           LIMIT $4 OFFSET $5"#,
        lab_id,
        query.user_id,
        name,
        limit + 1,
        offset
    )
    .fetch_all(store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let next_offset = (people.len() > limit as usize).then_some(offset + limit);
    people.truncate(limit as usize);
    Ok(LabPeoplePage {
        people,
        next_offset,
    })
}

#[cfg(test)]
mod people_tests {
    use super::*;

    #[tokio::test]
    async fn people_lookup_is_lab_scoped_paginated_and_does_not_guess_duplicate_names() {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            return;
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect(&url)
            .await
            .unwrap();
        let team = Uuid::new_v4();
        let lab = Uuid::new_v4();
        let users = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
        sqlx::query!(
            "INSERT INTO teams (id, name, slug) VALUES ($1, 'People test', $2)",
            team,
            format!("people-{team}")
        )
        .execute(&pool)
        .await
        .unwrap();
        for user in users {
            crate::test_support::seed_user_with_personal_team(
                &pool,
                user,
                format!("{user}@example.test"),
            )
            .await;
            sqlx::query!("UPDATE users SET display_name = 'JJ' WHERE id = $1", user)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'People', $4, 'main')", lab, users[0], team, format!("people-{lab}"))
            .execute(&pool).await.unwrap();
        for user in &users[..2] {
            sqlx::query!(
                "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'viewer')",
                Uuid::new_v4(),
                lab,
                user
            )
            .execute(&pool)
            .await
            .unwrap();
        }
        let store = PgCoreControlStore::new(pool);
        let search = |offset| LabPeopleQuery {
            query: Some("jj".into()),
            limit: Some(1),
            offset: Some(offset),
            ..Default::default()
        };
        let first = list_people_for_user(&store, lab, users[0], search(0))
            .await
            .unwrap();
        let second =
            list_people_for_user(&store, lab, users[0], search(first.next_offset.unwrap()))
                .await
                .unwrap();
        assert_eq!(first.people.len(), 1);
        assert_eq!(second.people.len(), 1);
        assert_ne!(first.people[0].user_id, second.people[0].user_id);
        assert_eq!(first.people[0].display_name.as_deref(), Some("JJ"));
        assert!(second.next_offset.is_none());
        assert!(
            list_people_for_user(&store, lab, users[2], LabPeopleQuery::default())
                .await
                .is_err()
        );
        let outsider = list_people_for_user(
            &store,
            lab,
            users[0],
            LabPeopleQuery {
                user_id: Some(users[2]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(outsider.people.is_empty());
        let literal = list_people_for_user(
            &store,
            lab,
            users[0],
            LabPeopleQuery {
                query: Some("%".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(literal.people.is_empty());
        let exact = list_people_for_user(
            &store,
            lab,
            users[0],
            LabPeopleQuery {
                user_id: Some(users[1]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(exact.people.len(), 1);
        assert_eq!(exact.people[0].user_id, users[1]);
    }
}
