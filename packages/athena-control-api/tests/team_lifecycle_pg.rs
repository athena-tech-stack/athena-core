use athena_core_control::workflow_model::executable_test_support as xt;
#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use athena_control_api::{
    auth::AuthConfig,
    auth_routes, compute,
    edition::{
        core_edition, DeploymentLimitsProvider, DeploymentTeamHooks, EditionExtension,
        ResolvedTeamLimits,
    },
    labs_read, labs_write, teams,
};
use athena_core_control::{
    AuthorizationDecision, AuthorizationReason, BuiltInRolePolicy, LabAction,
    PolicyEvaluationError, PublishedRefSelector, RolePolicyEvaluator, RolePolicyRequest,
    RunLaunchSource, ScopeAction, ScopeResourceRef, BUILTIN_ROLE_POLICY_REVISION,
};
use athena_core_control_service::store::storage_usage::StorageAdmissionPolicy;
use athena_core_control_service::store::{
    authorization::AuthorizationService, EventAppend, PgCoreControlStore, PreparedRunAdmission,
    PreparedRunCreate,
};
use athena_runtime_plane::{ComputeEndpointConnectionGeneration, EndpointRegistration};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    Router,
};
use jsonwebtoken::Algorithm;
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgConnection, PgPool};
use tower::ServiceExt;
use uuid::Uuid;

#[derive(Debug)]
struct DenyOneLabView {
    lab_id: Uuid,
}

impl RolePolicyEvaluator for DenyOneLabView {
    fn policy_revision(&self) -> &str {
        BUILTIN_ROLE_POLICY_REVISION
    }

    fn evaluate(
        &self,
        request: &RolePolicyRequest,
    ) -> Result<AuthorizationDecision, PolicyEvaluationError> {
        if request.action() == ScopeAction::Lab(LabAction::View)
            && request.resource() == ScopeResourceRef::Lab(self.lab_id)
        {
            return Ok(AuthorizationDecision::deny(
                self.policy_revision(),
                AuthorizationReason::ActionNotGranted,
            ));
        }
        BuiltInRolePolicy.evaluate(request)
    }
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(8)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

#[derive(Debug)]
struct DenyTeamMembership {
    team_id: Uuid,
}

impl RolePolicyEvaluator for DenyTeamMembership {
    fn policy_revision(&self) -> &str {
        BUILTIN_ROLE_POLICY_REVISION
    }

    fn evaluate(
        &self,
        request: &RolePolicyRequest,
    ) -> Result<AuthorizationDecision, PolicyEvaluationError> {
        if request.action() == ScopeAction::Team(athena_core_control::TeamAction::ManageMembers)
            && request.resource() == ScopeResourceRef::Team(self.team_id)
        {
            return Ok(AuthorizationDecision::deny(
                self.policy_revision(),
                AuthorizationReason::ActionNotGranted,
            ));
        }
        BuiltInRolePolicy.evaluate(request)
    }
}

#[tokio::test]
async fn membership_commands_enforce_actor_scope_and_policy_without_http() {
    use athena_core_control::TeamRole;
    use athena_core_control_service::store::{teams as membership, StoreError};

    let Some(pool) = connect().await else { return };
    let admin = Uuid::new_v4();
    let member = Uuid::new_v4();
    let outsider = Uuid::new_v4();
    for user in [admin, member, outsider] {
        test_support::seed_user_with_personal_team(
            &pool,
            user,
            format!("membership-operation-{user}@test.local"),
        )
        .await;
    }
    let team_id = Uuid::new_v4();
    let mut tx = pool.begin().await.unwrap();
    membership::create_team_with_admin(
        &mut tx,
        team_id,
        "Membership operations",
        &format!("membership-operations-{team_id}"),
        admin,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    membership::add_member(&store, team_id, admin, member, TeamRole::Member, None)
        .await
        .unwrap();

    let denied_store = PgCoreControlStore::with_authorization(
        pool.clone(),
        AuthorizationService::new(Arc::new(DenyTeamMembership { team_id })),
    );
    for (actor, service) in [(member, &store), (outsider, &store), (admin, &denied_store)] {
        assert!(matches!(
            membership::add_member(service, team_id, actor, outsider, TeamRole::Admin, None).await,
            Err(membership::TeamStoreError::Authorization(
                StoreError::Forbidden(_)
            ))
        ));
        assert!(matches!(
            membership::update_member_role(service, team_id, actor, member, TeamRole::Admin).await,
            Err(membership::TeamStoreError::Forbidden(_))
        ));
        assert!(matches!(
            membership::remove_member(service, team_id, actor, member).await,
            Err(membership::TeamStoreError::Authorization(
                StoreError::Forbidden(_)
            ))
        ));
    }

    let mut connection = pool.acquire().await.unwrap();
    assert_eq!(
        membership::member_record(&mut connection, team_id, member)
            .await
            .unwrap()
            .role,
        "member"
    );
    assert!(matches!(
        membership::member_record(&mut connection, team_id, outsider).await,
        Err(membership::TeamStoreError::NotFound(_))
    ));
    drop(connection);
    assert!(matches!(
        membership::update_member_role(&store, team_id, admin, admin, TeamRole::Member).await,
        Err(membership::TeamStoreError::Conflict(_))
    ));

    let promoted = membership::update_member_role(&store, team_id, admin, member, TeamRole::Admin)
        .await
        .unwrap();
    assert_eq!(promoted.role, "admin");
    membership::remove_member(&store, team_id, admin, member)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    assert!(matches!(
        membership::member_record(&mut connection, team_id, member).await,
        Err(membership::TeamStoreError::NotFound(_))
    ));
}

async fn seed_team_storage_usage(pool: &PgPool, team_id: Uuid) {
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0) ON CONFLICT (team_id) DO NOTHING",
        Uuid::new_v4(),
        team_id,
    )
    .execute(pool)
    .await
    .expect("seed canonical team storage usage");
}

#[tokio::test]
async fn concurrent_events_do_not_change_managed_storage_usage() {
    let Some(pool) = connect().await else {
        return;
    };
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Event Storage', $2, now())",
        team_id,
        format!("event-storage-{team_id}")
    )
    .execute(&pool)
    .await
    .expect("team");
    sqlx::query!(
        "INSERT INTO users \
             (id, email, display_name, is_active, email_verified, personal_team_id, selected_team_id) \
         VALUES ($1, $2, 'Event Storage', true, true, $3, $3)",
        user_id,
        format!("event-storage-{user_id}@example.test"),
        team_id
    )
    .execute(&pool)
    .await
    .expect("user");
    seed_team_storage_usage(&pool, team_id).await;
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Event Storage', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("event-storage-{lab_id}")
    )
    .execute(&pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id,
    )
    .execute(&pool)
    .await
    .expect("lab editor");
    let store = PgCoreControlStore::new(pool.clone());
    let repo_url = "https://example.com/event-storage.git".to_string();
    let commit_sha = "abc123".to_string();
    let mut run_ids = Vec::new();
    for index in 0..2 {
        let launch_source = RunLaunchSource::PublishedRef {
            repo_id: athena_core_control::normalize_repo_identity(&repo_url),
            repo_url: repo_url.clone(),
            requested_ref: PublishedRefSelector::Commit {
                commit_sha: commit_sha.clone(),
            },
            commit_sha: commit_sha.clone(),
        };
        let created = store
            .create_prepared_run(
                &format!("event-storage-run-{index}-{}", Uuid::new_v4()),
                PreparedRunCreate {
                    admission: PreparedRunAdmission {
                        max_concurrent_runs_for_team: i64::MAX,
                        storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX)
                            .expect("unbounded test storage policy"),
                    },
                    lab_id,
                    experiment_id: None,
                    principal_user_id: user_id,
                    principal_credential_id: None,
                    authority: athena_core_control::AgentAuthority::Owner,
                    launch_source,
                    root_selection_fence: None,
                    name: Some("event storage".to_string()),
                    workflow_key: format!("event-storage-{index}"),
                    launch_session_id: None,
                    launch_transcript_id: None,
                    wake_transcript_seed: None,
                    compiled_plan: {
                        let mut plan = xt::workflow(std::collections::BTreeMap::new());
                        plan.root_code_ref = serde_json::from_value(serde_json::json!({
                            "repo_url": repo_url,
                            "commit_sha": commit_sha,
                        }))
                        .unwrap();
                        plan.root_code_ref = athena_core_control::cross_repo::CodeRef::try_new(
                            &plan.root_code_ref.repo_url,
                            &plan.root_code_ref.commit_sha,
                        )
                        .unwrap();
                        plan
                    },
                    gates: Vec::new(),
                    initial_attempts: Vec::new(),
                    launch_command: None,
                },
            )
            .await
            .expect("create canonical event-storage run");
        run_ids.push(created.run_id);
    }
    let initial_managed_bytes: i64 = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        team_id
    )
    .fetch_one(&pool)
    .await
    .expect("initial managed storage usage");

    let payloads = [
        serde_json::json!({"level": "info", "message": "a".repeat(700)}),
        serde_json::json!({"level": "info", "message": "b".repeat(900)}),
    ];
    let left_request_id = Uuid::new_v4().to_string();
    let right_request_id = Uuid::new_v4().to_string();
    let left = store.append_event(
        &left_request_id,
        EventAppend {
            run_id: run_ids[0],
            execution_attempt_id: None,
            event_type: "log".to_string(),
            event_name: Some("left".to_string()),
            node_id: None,
            payload: payloads[0].clone(),
        },
    );
    let right = store.append_event(
        &right_request_id,
        EventAppend {
            run_id: run_ids[1],
            execution_attempt_id: None,
            event_type: "log".to_string(),
            event_name: Some("right".to_string()),
            node_id: None,
            payload: payloads[1].clone(),
        },
    );
    let (left, right) = tokio::join!(left, right);
    left.expect("left event");
    right.expect("right event");

    let managed_bytes: i64 = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        team_id
    )
    .fetch_one(&pool)
    .await
    .expect("managed storage usage after events");
    assert_eq!(managed_bytes, initial_managed_bytes);

    sqlx::query!("DELETE FROM runs WHERE id = ANY($1)", &run_ids)
        .execute(&pool)
        .await
        .expect("run cleanup");
    sqlx::query!("DELETE FROM labs WHERE id = $1", lab_id)
        .execute(&pool)
        .await
        .expect("lab cleanup");
    sqlx::query!("DELETE FROM users WHERE id = $1", user_id)
        .execute(&pool)
        .await
        .expect("user cleanup");
    sqlx::query!("DELETE FROM teams WHERE id = $1", team_id)
        .execute(&pool)
        .await
        .expect("team cleanup");
}

fn auth() -> AuthConfig {
    AuthConfig {
        secret_key: "team-lifecycle-test-secret".to_string(),
        algorithm: Algorithm::HS384,
        secure_cookies: true,
        ..AuthConfig::default()
    }
}

struct FiveSeatLimits;

#[tonic::async_trait]
impl DeploymentLimitsProvider for FiveSeatLimits {
    async fn default_team_limits(
        &self,
        _pool: &PgPool,
    ) -> Result<ResolvedTeamLimits, athena_core_control_service::store::StoreError> {
        Ok(ResolvedTeamLimits {
            max_seats: Some(5),
            max_labs_per_team: 1,
            ..ResolvedTeamLimits::core_defaults()
        })
    }
}

struct FailingTeamHooks;

#[tonic::async_trait]
impl DeploymentTeamHooks for FailingTeamHooks {
    async fn initialize_team(
        &self,
        _connection: &mut PgConnection,
        _team_id: Uuid,
    ) -> Result<(), String> {
        Err("injected team initialization failure".to_string())
    }
}

fn edition(failing_hooks: bool) -> EditionExtension {
    let mut edition = core_edition();
    edition.team_creation_enabled = false;
    edition.limits = Arc::new(FiveSeatLimits);
    if failing_hooks {
        edition.team_hooks = Arc::new(FailingTeamHooks);
    }
    edition
}

async fn seed_invite(pool: &PgPool, email: &str, token: &str) -> (Uuid, Uuid) {
    let inviter_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Inviting Team', $2, now())",
        team_id,
        format!("inviting-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    seed_team_storage_usage(pool, team_id).await;
    sqlx::query!(
        "INSERT INTO users \
             (id, email, is_active, email_verified, personal_team_id, selected_team_id, created_at) \
         VALUES ($1, $2, true, true, $3, $3, now())",
        inviter_id,
        format!("inviter-{inviter_id}@test.local"),
        team_id,
    )
    .execute(pool)
    .await
    .expect("inviter");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        inviter_id
    )
    .execute(pool)
    .await
    .expect("admin");
    let invite_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO team_invites \
             (id, team_id, email, role, token, status, invited_by, created_at, expires_at) \
         VALUES ($1, $2, $3, 'member', $4, 'pending', $5, now(), now() + interval '7 days')",
        invite_id,
        team_id,
        email,
        token,
        inviter_id
    )
    .execute(pool)
    .await
    .expect("invite");
    (team_id, invite_id)
}

fn register_router(pool: &PgPool, failing_hooks: bool) -> Router {
    auth_routes::register_routes(
        PgCoreControlStore::new(pool.clone()),
        auth(),
        edition(failing_hooks),
        "http://frontend.test".to_string(),
        athena_control_api::config::EmailConfig {
            resend_api_key: None,
            from: "noreply@test.local".to_string(),
        },
    )
}

async fn post_json(router: Router, path: &str, body: Value) -> (StatusCode, Value, String) {
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .expect("response");
    let status = response.status();
    let cookie = response
        .headers()
        .get(header::SET_COOKIE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, body, cookie)
}

async fn post_authorized_json(
    router: Router,
    path: &str,
    access_token: &str,
    body: Value,
) -> (StatusCode, Value) {
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .expect("response");
    let status = response.status();
    let body = serde_json::from_slice(
        &to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body"),
    )
    .unwrap_or(Value::Null);
    (status, body)
}

async fn get_authorized_json(
    router: Router,
    path: &str,
    access_token: &str,
) -> (StatusCode, Value, Option<String>) {
    let response = router
        .oneshot(
            Request::builder()
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("response");
    let status = response.status();
    let cache_control = response
        .headers()
        .get(header::CACHE_CONTROL)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = serde_json::from_slice(
        &to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body"),
    )
    .unwrap_or(Value::Null);
    (status, body, cache_control)
}

async fn patch_authorized_json(
    router: Router,
    path: &str,
    access_token: &str,
    body: Value,
) -> (StatusCode, Value) {
    let response = router
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .expect("response");
    let status = response.status();
    let body = serde_json::from_slice(
        &to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body"),
    )
    .unwrap_or(Value::Null);
    (status, body)
}

#[tokio::test]
async fn team_creation_policy_controls_only_explicit_creation() {
    let Some(pool) = connect().await else { return };
    let (personal_team_id, user_id) = seed_guard_identity(&pool).await;
    let (access_token, _) = auth_routes::issue_browser_session(&pool, &auth(), user_id)
        .await
        .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let disabled = teams::routes(store.clone(), auth(), edition(false));
    let (status, before, _) =
        get_authorized_json(disabled.clone(), "/api/teams", &access_token).await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, _) = post_json(
        disabled.clone(),
        "/api/teams",
        json!({"name": "Unauthorized"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, body) = post_authorized_json(
        disabled.clone(),
        "/api/teams",
        &access_token,
        json!({"name": "Blocked team"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["failure"]["kind"], "permission_denied");
    assert_eq!(body["failure"]["code"], "permission_denied");
    assert_eq!(body["failure"]["certainty"], "known");
    assert_eq!(
        body["failure"]["message"],
        "Team creation is disabled for this deployment"
    );
    let (status, after, _) =
        get_authorized_json(disabled.clone(), "/api/teams", &access_token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        after, before,
        "denial preserves membership and selected team"
    );

    let enabled = teams::routes(store, auth(), core_edition());
    let (status, created) = post_authorized_json(
        enabled,
        "/api/teams",
        &access_token,
        json!({"name": "Additional team"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let created_id = created["id"].as_str().unwrap();
    let (status, teams, _) =
        get_authorized_json(disabled.clone(), "/api/teams", &access_token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(teams.as_array().unwrap().len(), 2);
    assert!(teams
        .as_array()
        .unwrap()
        .iter()
        .any(|team| team["id"] == created_id && team["is_selected"] == true));
    let (status, _) = post_authorized_json(
        disabled,
        &format!("/api/teams/{personal_team_id}/select"),
        &access_token,
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn signup_and_invites_work_when_additional_team_creation_is_disabled() {
    let Some(pool) = connect().await else { return };
    let store = PgCoreControlStore::new(pool.clone());
    let auth = AuthConfig {
        email_verification_required: false,
        ..auth()
    };
    let edition = edition(false);
    let email = format!("creation-disabled-{}@test.local", Uuid::new_v4());
    let router = auth_routes::register_routes(
        store.clone(),
        auth.clone(),
        edition.clone(),
        "http://frontend.test".to_string(),
        athena_control_api::config::EmailConfig::default(),
    )
    .merge(teams::routes(store.clone(), auth.clone(), edition.clone()))
    .merge(teams::invite_routes(
        store,
        auth.clone(),
        edition,
        "http://frontend.test".to_string(),
        athena_control_api::config::EmailConfig::default(),
    ));
    let (status, body, _) = post_json(
        router.clone(),
        "/api/auth/register",
        json!({
            "email": email,
            "password": "Securepassword123",
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let user_id = Uuid::parse_str(body["id"].as_str().unwrap()).unwrap();
    let (token, _) = auth_routes::issue_browser_session(&pool, &auth, user_id)
        .await
        .unwrap();
    let (status, teams, _) = get_authorized_json(router.clone(), "/api/teams", &token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(teams.as_array().unwrap().len(), 1);
    assert_eq!(teams[0]["is_selected"], true);
    let (status, _) = post_authorized_json(
        router.clone(),
        "/api/teams",
        &token,
        json!({"name": "Extra"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let invite_token = format!("creation-disabled-invite-{}", Uuid::new_v4());
    let (invited_team_id, _) = seed_invite(&pool, &email, &invite_token).await;
    let (status, member) = post_authorized_json(
        router.clone(),
        "/api/teams/invites/accept",
        &token,
        json!({"token": invite_token}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{member}");
    let (status, teams, _) = get_authorized_json(router, "/api/teams", &token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(teams.as_array().unwrap().len(), 2);
    assert!(teams
        .as_array()
        .unwrap()
        .iter()
        .any(|team| team["id"] == invited_team_id.to_string() && team["is_selected"] == true));
}

#[tokio::test]
async fn register_from_invite_commits_the_complete_identity_graph() {
    let Some(pool) = connect().await else { return };
    let email = format!("invite-registration-{}@test.local", Uuid::new_v4());
    let token = format!("invite-token-{}", Uuid::new_v4());
    let (team_id, invite_id) = seed_invite(&pool, &email, &token).await;

    let (status, body, cookie) = post_json(
        register_router(&pool, false),
        "/api/auth/register-from-invite",
        json!({
            "token": token,
            "password": "Securepassword123",
            "display_name": "Invite Joiner",
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(body.get("access_token").and_then(Value::as_str).is_some());
    assert!(cookie.contains("refresh_token="));
    assert!(cookie.contains("; Secure"));

    let user_id: Uuid = sqlx::query_scalar!("SELECT id FROM users WHERE email = $1", &email)
        .fetch_one(&pool)
        .await
        .expect("user");
    let user: (bool, Uuid, Uuid) = athena_core_control_service::query_as_checked!(
        "SELECT email_verified, selected_team_id, personal_team_id FROM users WHERE id = $1",
        user_id
    )
    .fetch_one(&pool)
    .await
    .expect("user state");
    assert!(user.0);
    assert_eq!(user.1, team_id);
    let memberships: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM team_members WHERE user_id = $1",
        user_id
    )
    .fetch_one(&pool)
    .await
    .expect("memberships");
    assert_eq!(memberships, 2, "personal and invited memberships");
    let personal_team_id = user.2;
    let storage_usage: (i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT COUNT(*)::bigint, COALESCE(SUM(managed_blob_bytes), 0)::bigint \
         FROM team_storage_usage WHERE team_id = $1",
        personal_team_id,
    )
    .fetch_one(&pool)
    .await
    .expect("personal team storage aggregate");
    assert_eq!(
        storage_usage,
        (1, 0),
        "team creation atomically creates one exact zero storage aggregate"
    );
    let invite_status: String =
        sqlx::query_scalar!("SELECT status FROM team_invites WHERE id = $1", invite_id)
            .fetch_one(&pool)
            .await
            .expect("invite status");
    assert_eq!(invite_status, "accepted");
    let refresh_rows: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM refresh_tokens WHERE user_id = $1",
        user_id
    )
    .fetch_one(&pool)
    .await
    .expect("refresh rows");
    assert_eq!(refresh_rows, 1);
}

#[tokio::test]
async fn concurrent_invite_registration_creates_exactly_one_account() {
    let Some(pool) = connect().await else { return };
    let email = format!("invite-race-{}@test.local", Uuid::new_v4());
    let token = format!("invite-race-token-{}", Uuid::new_v4());
    seed_invite(&pool, &email, &token).await;
    let router = register_router(&pool, false);
    let body = json!({ "token": token, "password": "Securepassword123" });
    let (left, right) = tokio::join!(
        post_json(
            router.clone(),
            "/api/auth/register-from-invite",
            body.clone()
        ),
        post_json(router, "/api/auth/register-from-invite", body),
    );
    let mut statuses = [left.0, right.0];
    statuses.sort_by_key(|status| status.as_u16());
    assert_eq!(statuses, [StatusCode::CREATED, StatusCode::CONFLICT]);
    let users: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM users WHERE email = $1",
        &email
    )
    .fetch_one(&pool)
    .await
    .expect("user count");
    assert_eq!(users, 1);
}

#[tokio::test]
async fn edition_initialization_failure_rolls_back_every_invite_side_effect() {
    let Some(pool) = connect().await else { return };
    let email = format!("invite-rollback-{}@test.local", Uuid::new_v4());
    let token = format!("invite-rollback-token-{}", Uuid::new_v4());
    let (_, invite_id) = seed_invite(&pool, &email, &token).await;

    let (status, _, _) = post_json(
        register_router(&pool, true),
        "/api/auth/register-from-invite",
        json!({ "token": token, "password": "Securepassword123" }),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let users: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM users WHERE email = $1",
        &email
    )
    .fetch_one(&pool)
    .await
    .expect("user count");
    assert_eq!(users, 0);
    let attempted_team_name = format!("{}'s Team", email.split('@').next().unwrap());
    let attempted_teams: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM teams WHERE name = $1",
        attempted_team_name
    )
    .fetch_one(&pool)
    .await
    .expect("team count");
    assert_eq!(attempted_teams, 0);
    let invite_status: String =
        sqlx::query_scalar!("SELECT status FROM team_invites WHERE id = $1", invite_id)
            .fetch_one(&pool)
            .await
            .expect("invite status");
    assert_eq!(invite_status, "pending");
}

#[tokio::test]
async fn team_summary_projects_the_authoritative_occupied_seat_count() {
    let Some(pool) = connect().await else { return };
    let (team_id, admin_id) = seed_guard_identity(&pool).await;
    sqlx::query!(
        "INSERT INTO team_invites \
             (id, team_id, email, role, token, status, invited_by, created_at, expires_at) \
         VALUES ($1, $2, $3, 'member', $4, 'pending', $5, now(), now() + interval '7 days')",
        Uuid::new_v4(),
        team_id,
        format!("seat-active-{team_id}@test.local"),
        format!("seat-active-{team_id}"),
        admin_id,
    )
    .execute(&pool)
    .await
    .expect("active invite");
    let (access_token, _) = auth_routes::issue_browser_session(&pool, &auth(), admin_id)
        .await
        .expect("admin session");
    let router = teams::routes(
        PgCoreControlStore::new(pool.clone()),
        auth(),
        edition(false),
    );

    let (status, body, _) = get_authorized_json(router, "/api/teams", &access_token).await;

    assert_eq!(status, StatusCode::OK);
    let team = body
        .as_array()
        .and_then(|teams| teams.iter().find(|team| team["id"] == team_id.to_string()))
        .expect("team summary");
    assert_eq!(team["occupied_seats"], 2);
    assert_eq!(team["max_seats"], 5);
}

#[tokio::test]
async fn selecting_a_team_does_not_reorder_the_team_list() {
    let Some(pool) = connect().await else { return };
    let (first_team_id, user_id) = seed_guard_identity(&pool).await;
    let second_team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Second Team', $2, now())",
        second_team_id,
        format!("second-{second_team_id}")
    )
    .execute(&pool)
    .await
    .expect("second team");
    seed_team_storage_usage(&pool, second_team_id).await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role, created_at) \
         VALUES ($1, $2, $3, 'admin', now() + interval '1 minute')",
        Uuid::new_v4(),
        second_team_id,
        user_id
    )
    .execute(&pool)
    .await
    .expect("second membership");

    let (access_token, _) = auth_routes::issue_browser_session(&pool, &auth(), user_id)
        .await
        .expect("user session");
    let router = teams::routes(
        PgCoreControlStore::new(pool.clone()),
        auth(),
        edition(false),
    );
    let (status, before, _) =
        get_authorized_json(router.clone(), "/api/teams", &access_token).await;
    assert_eq!(status, StatusCode::OK);
    let before = before.as_array().expect("team list");
    let team_ids = |teams: &[Value]| {
        teams
            .iter()
            .map(|team| team["id"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        team_ids(before),
        vec![json!(first_team_id), json!(second_team_id)]
    );

    let (status, _) = post_authorized_json(
        router.clone(),
        &format!("/api/teams/{second_team_id}/select"),
        &access_token,
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, after, _) = get_authorized_json(router, "/api/teams", &access_token).await;
    assert_eq!(status, StatusCode::OK);
    let after = after.as_array().expect("team list after selection");
    assert_eq!(
        team_ids(after),
        vec![json!(first_team_id), json!(second_team_id)]
    );
    assert_eq!(after[0]["is_selected"], false);
    assert_eq!(after[1]["is_selected"], true);
}

#[tokio::test]
async fn invite_details_are_private_to_the_matching_account() {
    let Some(pool) = connect().await else { return };
    let email = format!("invite-private-{}@test.local", Uuid::new_v4());
    let token = format!("invite-private-token-{}", Uuid::new_v4());
    let (team_id, invite_id) = seed_invite(&pool, &email, &token).await;
    let matching_user_id = Uuid::new_v4();
    let other_user_id = Uuid::new_v4();
    let other_email = format!("other-invite-user-{}@test.local", Uuid::new_v4());
    for (user_id, user_email) in [
        (matching_user_id, email.as_str()),
        (other_user_id, other_email.as_str()),
    ] {
        test_support::seed_user_with_personal_team(&pool, user_id, user_email).await;
    }
    let router = teams::invite_routes(
        PgCoreControlStore::new(pool.clone()),
        auth(),
        edition(false),
        "http://frontend.test".to_string(),
        athena_control_api::config::EmailConfig {
            resend_api_key: None,
            from: "noreply@test.local".to_string(),
        },
    );
    let (matching_token, _) = auth_routes::issue_browser_session(&pool, &auth(), matching_user_id)
        .await
        .expect("matching session");
    let (other_token, _) = auth_routes::issue_browser_session(&pool, &auth(), other_user_id)
        .await
        .expect("other session");

    let (status, body, cache_control) = get_authorized_json(
        router.clone(),
        &format!("/api/teams/invites/{token}/status"),
        &matching_token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cache_control.as_deref(), Some("no-store"));
    assert_eq!(body["state"], "ready");
    assert_eq!(body["team_name"], "Inviting Team");
    assert_eq!(body["role"], "member");
    assert!(body.get("email").is_none());
    assert!(body.get("team_id").is_none());

    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        team_id,
        other_user_id
    )
    .execute(&pool)
    .await
    .expect("other membership");
    sqlx::query!(
        "UPDATE team_invites SET status = 'accepted' WHERE id = $1",
        invite_id
    )
    .execute(&pool)
    .await
    .expect("accept invite");

    let (status, body, cache_control) = get_authorized_json(
        router.clone(),
        &format!("/api/teams/invites/{token}/status"),
        &other_token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cache_control.as_deref(), Some("no-store"));
    assert_eq!(body, json!({ "state": "blocked_email_mismatch" }));

    sqlx::query!(
        "UPDATE team_invites SET status = 'revoked' WHERE id = $1",
        invite_id
    )
    .execute(&pool)
    .await
    .expect("revoke invite");
    let (status, body, _) = get_authorized_json(
        router.clone(),
        &format!("/api/teams/invites/{token}/status"),
        &matching_token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({ "state": "unavailable" }));

    let response = router
        .oneshot(
            Request::builder()
                .uri(format!("/api/teams/invites/{token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn team_invite_requires_an_explicit_role() {
    let Some(pool) = connect().await else { return };
    let (team_id, admin_id) = seed_guard_identity(&pool).await;
    let (access_token, _) = auth_routes::issue_browser_session(&pool, &auth(), admin_id)
        .await
        .expect("admin session");
    let router = teams::invite_routes(
        PgCoreControlStore::new(pool.clone()),
        auth(),
        edition(false),
        "http://frontend.test".to_string(),
        athena_control_api::config::EmailConfig {
            resend_api_key: None,
            from: "noreply@test.local".to_string(),
        },
    );
    let (status, body) = post_authorized_json(
        router,
        &format!("/api/teams/{team_id}/invites"),
        &access_token,
        json!({ "email": "explicit-role@example.test" }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["failure"]["message"], "role is required");
}

#[tokio::test]
async fn membership_writes_preserve_inherited_lab_access_and_team_safety_invariants() {
    let Some(pool) = connect().await else { return };
    let admin_id = Uuid::new_v4();
    let target_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Membership Team', $2, now())",
        team_id,
        format!("membership-{team_id}")
    )
    .execute(&pool)
    .await
    .expect("team");
    seed_team_storage_usage(&pool, team_id).await;
    sqlx::query!(
        "INSERT INTO users \
             (id, email, is_active, email_verified, personal_team_id, selected_team_id, created_at) \
         VALUES ($1, $2, true, true, $3, $3, now())",
        admin_id,
        format!("member-admin-{admin_id}@test.local"),
        team_id,
    )
    .execute(&pool)
    .await
    .expect("admin user");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        admin_id
    )
    .execute(&pool)
    .await
    .expect("admin member");
    let target_personal_team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Target Personal Team', $2, now())",
        target_personal_team_id,
        format!("target-personal-{target_personal_team_id}")
    )
    .execute(&pool)
    .await
    .expect("target personal team");
    seed_team_storage_usage(&pool, target_personal_team_id).await;
    sqlx::query!(
        "INSERT INTO users \
             (id, email, is_active, email_verified, personal_team_id, selected_team_id, created_at) \
         VALUES ($1, $2, true, true, $3, $3, now())",
        target_id,
        format!("member-target-{target_id}@test.local"),
        target_personal_team_id,
    )
    .execute(&pool)
    .await
    .expect("target user");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        target_personal_team_id,
        target_id,
    )
    .execute(&pool)
    .await
    .expect("target personal membership");
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Membership Lab', $4, 'main', now())",
        lab_id,
        admin_id,
        team_id,
        format!("membership-lab-{lab_id}")
    )
    .execute(&pool)
    .await
    .expect("lab");
    let (access_token, _) = auth_routes::issue_browser_session(&pool, &auth(), admin_id)
        .await
        .expect("session");
    let router = teams::routes(
        PgCoreControlStore::new(pool.clone()),
        auth(),
        edition(false),
    );
    let (missing_role_status, missing_role_body) = post_authorized_json(
        router.clone(),
        &format!("/api/teams/{team_id}/members"),
        &access_token,
        json!({ "user_id": target_id }),
    )
    .await;
    assert_eq!(missing_role_status, StatusCode::BAD_REQUEST);
    assert_eq!(missing_role_body["failure"]["message"], "role is required");
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/teams/{team_id}/members"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::from(
                    json!({ "user_id": target_id, "role": "admin" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("add member");
    assert_eq!(response.status(), StatusCode::CREATED);
    let member: Value = serde_json::from_slice(
        &to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body"),
    )
    .expect("member json");
    assert_eq!(member["team_id"], team_id.to_string());
    assert_eq!(member["user_id"], target_id.to_string());
    assert!(member.get("id").is_some());
    assert!(member.get("created_at").is_some());
    let lab_role = sqlx::query_scalar!(
        "SELECT role FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        lab_id,
        target_id
    )
    .fetch_optional(&pool)
    .await
    .expect("explicit lab grant");
    assert_eq!(lab_role, None, "team access must not copy lab memberships");
    let (_, effective) =
        athena_core_control_service::store::authorization::resolve_effective_lab_role(
            &pool, lab_id, target_id,
        )
        .await
        .unwrap();
    assert_eq!(
        effective,
        athena_core_control::EffectiveLabRole::BuiltIn(athena_core_control::LabRole::Admin)
    );

    let demotion = router
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/api/teams/{team_id}/members/{admin_id}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::from(json!({ "role": "member" }).to_string()))
                .unwrap(),
        )
        .await
        .expect("demotion");
    assert_eq!(demotion.status(), StatusCode::FORBIDDEN);

    let self_removal = router
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/teams/{team_id}/members/{admin_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("self removal");
    assert_eq!(self_removal.status(), StatusCode::FORBIDDEN);

    let (target_access_token, _) = auth_routes::issue_browser_session(&pool, &auth(), target_id)
        .await
        .expect("target session");
    let owner_removal = router
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/teams/{team_id}/members/{admin_id}"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {target_access_token}"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("owner removal");
    assert_eq!(owner_removal.status(), StatusCode::FORBIDDEN);

    sqlx::query!(
        "UPDATE users SET selected_team_id = $2 WHERE id = $1",
        target_id,
        team_id,
    )
    .execute(&pool)
    .await
    .expect("select removable team");
    let removal = router
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/teams/{team_id}/members/{target_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("removal");
    assert_eq!(removal.status(), StatusCode::NO_CONTENT);
    let selected_team_id = sqlx::query_scalar!(
        "SELECT selected_team_id FROM users WHERE id = $1",
        target_id,
    )
    .fetch_one(&pool)
    .await
    .expect("target selection");
    assert_eq!(selected_team_id, target_personal_team_id);
    let removed_membership = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM team_members WHERE team_id = $1 AND user_id = $2) AS \"value!\"",
        team_id,
        target_id,
    )
    .fetch_one(&pool)
    .await
    .expect("removed membership state");
    assert!(!removed_membership);

    let shared_team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Shared Guard Team', $2, now())",
        shared_team_id,
        format!("shared-guard-{shared_team_id}"),
    )
    .execute(&pool)
    .await
    .expect("shared team");
    seed_team_storage_usage(&pool, shared_team_id).await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        shared_team_id,
        admin_id,
    )
    .execute(&pool)
    .await
    .expect("shared final admin");
    let final_admin_demotion = router
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/api/teams/{shared_team_id}/members/{admin_id}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::from(json!({ "role": "member" }).to_string()))
                .unwrap(),
        )
        .await
        .expect("final admin demotion");
    assert_eq!(final_admin_demotion.status(), StatusCode::CONFLICT);
}

async fn seed_guard_identity(pool: &PgPool) -> (Uuid, Uuid) {
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Guard Team', $2, now())",
        team_id,
        format!("guard-{team_id}")
    )
    .execute(pool)
    .await
    .expect("guard team");
    seed_team_storage_usage(pool, team_id).await;
    sqlx::query!(
        "INSERT INTO users \
             (id, email, is_active, email_verified, personal_team_id, selected_team_id, created_at) \
         VALUES ($1, $2, true, true, $3, $3, now())",
        user_id,
        format!("guard-{user_id}@test.local"),
        team_id,
    )
    .execute(pool)
    .await
    .expect("guard user");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("guard member");
    (team_id, user_id)
}

fn lab_create_router(pool: &PgPool) -> Router {
    let store = PgCoreControlStore::new(pool.clone());
    labs_write::create_routes(
        store.clone(),
        auth(),
        RuntimePlaneState::default(),
        edition(false),
    )
    .merge(labs_write::team_scoped_routes(
        store.clone(),
        auth(),
        RuntimePlaneState::default(),
        edition(false),
    ))
    .merge(labs_write::routes(
        store,
        auth(),
        RuntimePlaneState::default(),
        Duration::from_secs(24 * 60 * 60),
    ))
}

fn lab_read_router(pool: &PgPool) -> Router {
    lab_read_router_with_store(PgCoreControlStore::new(pool.clone()))
}

fn lab_read_router_with_store(store: PgCoreControlStore) -> Router {
    labs_read::routes(store, RuntimePlaneState::default(), auth())
}

#[tokio::test]
async fn team_scoped_lab_creation_pins_the_requested_team() {
    let Some(pool) = connect().await else { return };
    let (selected_team_id, user_id) = seed_guard_identity(&pool).await;
    let requested_team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Requested Team', $2, now())",
        requested_team_id,
        format!("requested-{requested_team_id}")
    )
    .execute(&pool)
    .await
    .expect("requested team");
    seed_team_storage_usage(&pool, requested_team_id).await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        requested_team_id,
        user_id
    )
    .execute(&pool)
    .await
    .expect("requested member");
    sqlx::query!(
        "UPDATE users SET selected_team_id = $2 WHERE id = $1",
        user_id,
        selected_team_id
    )
    .execute(&pool)
    .await
    .expect("selected team");
    let (token, _) = auth_routes::issue_browser_session(&pool, &auth(), user_id)
        .await
        .expect("browser session");

    let (status, body) = post_authorized_json(
        lab_create_router(&pool),
        &format!("/api/v1/teams/{requested_team_id}/labs"),
        &token,
        json!({"name": "Explicit Team Lab"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body: {body}");
    let lab_id = Uuid::parse_str(body["id"].as_str().expect("lab id")).expect("uuid");
    let initial_session_id = Uuid::parse_str(
        body["initial_session_id"]
            .as_str()
            .expect("initial session id"),
    )
    .expect("uuid");
    let actual_team: Uuid = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
        .fetch_one(&pool)
        .await
        .expect("created lab");
    assert_eq!(actual_team, requested_team_id);
    let initial_session: (Uuid, i64) = athena_core_control_service::query_as_checked!(
        (Uuid, i64),
        "SELECT session.lab_id, COUNT(attachment.id)::bigint \
         FROM athena_sessions session \
         LEFT JOIN session_attachments attachment ON attachment.session_id = session.id \
         WHERE session.id = $1 \
         GROUP BY session.lab_id",
        initial_session_id
    )
    .fetch_one(&pool)
    .await
    .expect("created empty initial session");
    assert_eq!(initial_session, (lab_id, 0));
}

#[tokio::test]
async fn lab_patch_explicit_null_clears_description_and_omission_preserves_it() {
    let Some(pool) = connect().await else { return };
    let (team_id, user_id) = seed_guard_identity(&pool).await;
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, description, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Patch Lab', $4, 'Existing description', 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("patch-lab-{lab_id}")
    )
    .execute(&pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES (gen_random_uuid(), $1, $2, 'editor', now())",
        lab_id,
        user_id
    )
    .execute(&pool)
    .await
    .expect("lab member");
    let (token, _) = auth_routes::issue_browser_session(&pool, &auth(), user_id)
        .await
        .expect("browser session");
    let path = format!("/api/v1/labs/{lab_id}");

    let (status, body) = patch_authorized_json(
        lab_create_router(&pool),
        &path,
        &token,
        json!({ "description": null }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(body["description"].is_null());
    let description: Option<String> =
        sqlx::query_scalar!("SELECT description FROM labs WHERE id = $1", lab_id)
            .fetch_one(&pool)
            .await
            .expect("cleared description");
    assert!(description.is_none());

    sqlx::query!(
        "UPDATE labs SET description = 'Keep this description' WHERE id = $1",
        lab_id
    )
    .execute(&pool)
    .await
    .expect("restore description");
    let (status, body) = patch_authorized_json(
        lab_create_router(&pool),
        &path,
        &token,
        json!({ "name": "Renamed Lab" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["description"], "Keep this description");
}

#[tokio::test]
async fn lab_reads_project_the_callers_session_management_capability() {
    let Some(pool) = connect().await else { return };
    let (team_id, admin_user_id) = seed_guard_identity(&pool).await;
    let viewer_user_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team_selection(
        &pool,
        viewer_user_id,
        format!("lab-capability-{viewer_user_id}@example.test"),
        team_id,
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        team_id,
        viewer_user_id
    )
    .execute(&pool)
    .await
    .expect("viewer team membership");
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Capability Lab', $4, 'main', now())",
        lab_id,
        admin_user_id,
        team_id,
        format!("capability-lab-{lab_id}")
    )
    .execute(&pool)
    .await
    .expect("lab");
    for (user_id, role) in [(admin_user_id, "editor"), (viewer_user_id, "viewer")] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
             VALUES ($1, $2, $3, $4, now())",
            Uuid::new_v4(),
            lab_id,
            user_id,
            role
        )
        .execute(&pool)
        .await
        .expect("lab membership");
    }
    let (admin_token, _) = auth_routes::issue_browser_session(&pool, &auth(), admin_user_id)
        .await
        .expect("editor token");
    let (viewer_token, _) = auth_routes::issue_browser_session(&pool, &auth(), viewer_user_id)
        .await
        .expect("viewer token");
    let path = format!("/api/v1/labs/{lab_id}");

    let (admin_status, admin_lab, _) =
        get_authorized_json(lab_read_router(&pool), &path, &admin_token).await;
    assert_eq!(admin_status, StatusCode::OK, "{admin_lab}");
    assert_eq!(admin_lab["capabilities"]["can_manage_sessions"], true);
    assert_eq!(admin_lab["capabilities"]["can_manage_notes"], true);

    let (viewer_status, viewer_lab, _) =
        get_authorized_json(lab_read_router(&pool), &path, &viewer_token).await;
    assert_eq!(viewer_status, StatusCode::OK, "{viewer_lab}");
    assert_eq!(viewer_lab["capabilities"]["can_manage_sessions"], false);
    assert_eq!(viewer_lab["capabilities"]["can_manage_notes"], false);

    let (list_status, viewer_labs, _) =
        get_authorized_json(lab_read_router(&pool), "/api/v1/labs", &viewer_token).await;
    assert_eq!(list_status, StatusCode::OK, "{viewer_labs}");
    assert_eq!(
        viewer_labs["labs"][0]["capabilities"],
        viewer_lab["capabilities"]
    );
}

#[tokio::test]
async fn lab_daemon_status_respects_personal_pool_ownership_and_lab_scope() {
    let Some(pool) = connect().await else { return };
    let (team_id, viewer_user_id) = seed_guard_identity(&pool).await;
    let other_user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        other_user_id,
        format!("other-endpoint-{other_user_id}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        team_id,
        other_user_id
    )
    .execute(&pool)
    .await
    .expect("other team membership");

    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Endpoint Visibility Lab', $4, 'main', now())",
        lab_id,
        viewer_user_id,
        team_id,
        format!("endpoint-visibility-{lab_id}")
    )
    .execute(&pool)
    .await
    .expect("lab");
    for (user_id, role) in [(viewer_user_id, "editor"), (other_user_id, "editor")] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
             VALUES ($1, $2, $3, $4, now())",
            Uuid::new_v4(),
            lab_id,
            user_id,
            role
        )
        .execute(&pool)
        .await
        .expect("lab membership");
    }

    let viewer_pool_id = Uuid::new_v4();
    let other_pool_id = Uuid::new_v4();
    let shared_pool_id = Uuid::new_v4();
    for (pool_id, scope, owner_user_id, name) in [
        (
            viewer_pool_id,
            "personal",
            Some(viewer_user_id),
            "viewer-personal",
        ),
        (
            other_pool_id,
            "personal",
            Some(other_user_id),
            "other-personal",
        ),
        (shared_pool_id, "lab", None, "shared"),
    ] {
        sqlx::query!(
            "INSERT INTO compute_pools \
                 (id, lab_id, scope, owner_user_id, name, metadata) \
             VALUES ($1, $2, $3, $4, $5, '{}'::jsonb)",
            pool_id,
            lab_id,
            scope,
            owner_user_id,
            name
        )
        .execute(&pool)
        .await
        .expect("compute pool");
    }

    let viewer_endpoint_id = Uuid::new_v4();
    let other_endpoint_id = Uuid::new_v4();
    let shared_endpoint_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url, created_at) \
         VALUES ($1, $2, 'shared-workspace', 'https://example.test/repo.git', now())",
        workspace_id,
        lab_id
    )
    .execute(&pool)
    .await
    .expect("workspace");
    for (endpoint_id, pool_id, enrolled_by_user_id, name) in [
        (
            viewer_endpoint_id,
            viewer_pool_id,
            viewer_user_id,
            "viewer-daemon",
        ),
        (
            other_endpoint_id,
            other_pool_id,
            other_user_id,
            "other-daemon",
        ),
        (
            shared_endpoint_id,
            shared_pool_id,
            viewer_user_id,
            "shared-daemon",
        ),
    ] {
        sqlx::query!(
            "INSERT INTO compute_endpoints \
                 (id, compute_pool_id, enrolled_by_user_id, kind, machine_id, \
                  endpoint_instance_id, launch_id, name, status, telemetry_json) \
             VALUES ($1, $2, $3, 'daemon', $4, $5, $6, $7, 'connected', '{}'::jsonb)",
            endpoint_id,
            pool_id,
            enrolled_by_user_id,
            format!("machine-{endpoint_id}"),
            Uuid::new_v4(),
            Uuid::new_v4(),
            name
        )
        .execute(&pool)
        .await
        .expect("compute endpoint");
        sqlx::query!(
            "INSERT INTO compute_endpoint_repository_mounts \
                 (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
             VALUES ($1, $2, $3, $4, 'origin')",
            Uuid::new_v4(),
            endpoint_id,
            workspace_id,
            format!("/tmp/{endpoint_id}")
        )
        .execute(&pool)
        .await
        .expect("repository mount");
    }

    let runtime = RuntimePlaneState::default();
    let register = |endpoint_id: Uuid, generation: u64| EndpointRegistration {
        compute_endpoint_id: endpoint_id,
        lab_id,
        connection_generation: ComputeEndpointConnectionGeneration::new(generation)
            .expect("positive generation"),
        workspace_ids: BTreeSet::from([workspace_id]),
    };
    runtime
        .endpoints
        .register(register(other_endpoint_id, 1), chrono::Utc::now())
        .expect("register other personal endpoint");
    let router = labs_read::routes(
        PgCoreControlStore::new(pool.clone()),
        runtime.clone(),
        auth(),
    );
    let (token, _) = auth_routes::issue_browser_session(&pool, &auth(), viewer_user_id)
        .await
        .expect("viewer token");
    let path = format!("/api/v1/labs/{lab_id}");

    let (status, body, _) = get_authorized_json(router.clone(), &path, &token).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["daemon_status"], "disconnected");

    runtime
        .endpoints
        .register(register(viewer_endpoint_id, 2), chrono::Utc::now())
        .expect("register viewer personal endpoint");
    let (status, body, _) = get_authorized_json(router.clone(), &path, &token).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["daemon_status"], "connected");

    runtime.endpoints.unregister_connection(
        viewer_endpoint_id,
        &ComputeEndpointConnectionGeneration::new(2).unwrap(),
        chrono::Utc::now(),
    );
    runtime
        .endpoints
        .register(register(shared_endpoint_id, 3), chrono::Utc::now())
        .expect("register shared lab endpoint");
    let (status, body, _) = get_authorized_json(router, &path, &token).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["daemon_status"], "connected");
}

#[tokio::test]
async fn lab_lists_filter_each_candidate_through_view_and_count_only_visible_rows() {
    let Some(pool) = connect().await else { return };
    let (team_id, user_id) = seed_guard_identity(&pool).await;
    sqlx::query!(
        "UPDATE users SET selected_team_id = $2 WHERE id = $1",
        user_id,
        team_id,
    )
    .execute(&pool)
    .await
    .expect("select team");
    let visible_lab_id = Uuid::new_v4();
    let denied_lab_id = Uuid::new_v4();
    for (lab_id, name) in [
        (visible_lab_id, "Visible Policy Lab"),
        (denied_lab_id, "Denied Policy Lab"),
    ] {
        sqlx::query!(
            "INSERT INTO labs \
                 (id, creator_id, team_id, name, slug, default_branch, created_at) \
             VALUES ($1, $2, $3, $4, $5, 'main', now())",
            lab_id,
            user_id,
            team_id,
            name,
            format!("policy-lab-{lab_id}"),
        )
        .execute(&pool)
        .await
        .expect("lab");
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
             VALUES ($1, $2, $3, 'viewer', now())",
            Uuid::new_v4(),
            lab_id,
            user_id,
        )
        .execute(&pool)
        .await
        .expect("lab member");
    }
    let (token, _) = auth_routes::issue_browser_session(&pool, &auth(), user_id)
        .await
        .expect("browser session");
    let store = PgCoreControlStore::with_authorization(
        pool.clone(),
        AuthorizationService::new(Arc::new(DenyOneLabView {
            lab_id: denied_lab_id,
        })),
    );

    for path in [
        "/api/v1/labs".to_string(),
        format!("/api/v1/teams/{team_id}/labs"),
    ] {
        let (status, body, _) =
            get_authorized_json(lab_read_router_with_store(store.clone()), &path, &token).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["total"], 1);
        assert_eq!(body["labs"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["labs"][0]["id"], visible_lab_id.to_string());
    }
}

#[tokio::test]
async fn lab_patch_authorization_takes_the_final_write_lock_before_mutation() {
    let Some(pool) = connect().await else { return };
    let (team_id, user_id) = seed_guard_identity(&pool).await;
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Serialized Patch Lab', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("serialized-patch-{lab_id}"),
    )
    .execute(&pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES ($1, $2, $3, 'editor', now())",
        Uuid::new_v4(),
        lab_id,
        user_id,
    )
    .execute(&pool)
    .await
    .expect("lab member");
    let store = PgCoreControlStore::new(pool.clone());
    let mut first = pool.begin().await.expect("first patch transaction");
    store
        .authorize_lab_action_for_update_tx(&mut first, lab_id, user_id, LabAction::Update)
        .await
        .expect("first patch authorization");

    let second_store = store.clone();
    let second = tokio::spawn(async move {
        let mut transaction = second_store.pool().begin().await.expect("second patch");
        second_store
            .authorize_lab_action_for_update_tx(
                &mut transaction,
                lab_id,
                user_id,
                LabAction::Update,
            )
            .await
            .expect("second patch authorization");
        sqlx::query!(
            "UPDATE labs SET description = 'second' WHERE id = $1",
            lab_id
        )
        .execute(&mut *transaction)
        .await
        .expect("second patch update");
        transaction.commit().await.expect("second patch commit");
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !second.is_finished(),
        "the second PATCH must wait during authorization, before attempting an UPDATE upgrade"
    );
    sqlx::query!(
        "UPDATE labs SET description = 'first' WHERE id = $1",
        lab_id
    )
    .execute(&mut *first)
    .await
    .expect("first patch update");
    first.commit().await.expect("first patch commit");
    tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("second patch completes without deadlock")
        .expect("second patch task");
    let description = sqlx::query_scalar!("SELECT description FROM labs WHERE id = $1", lab_id)
        .fetch_one(&pool)
        .await
        .expect("final lab");
    assert_eq!(description.as_deref(), Some("second"));
}

#[tokio::test]
async fn lab_quota_is_serialized_across_replicas() {
    let Some(left) = connect().await else { return };
    let Some(right) = connect().await else { return };
    let (team_id, user_id) = seed_guard_identity(&left).await;
    sqlx::query!(
        "UPDATE users SET selected_team_id = $2 WHERE id = $1",
        user_id,
        team_id
    )
    .execute(&left)
    .await
    .expect("selected team");
    let (token, _) = auth_routes::issue_browser_session(&left, &auth(), user_id)
        .await
        .expect("browser session");
    let (first, second) = tokio::join!(
        post_authorized_json(
            lab_create_router(&left),
            "/api/v1/labs",
            &token,
            json!({"name": "Quota A"}),
        ),
        post_authorized_json(
            lab_create_router(&right),
            "/api/v1/labs",
            &token,
            json!({"name": "Quota B"}),
        )
    );
    let statuses = [first.0, second.0];
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == StatusCode::CREATED)
            .count(),
        1,
        "outcomes: {first:?} {second:?}"
    );
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == StatusCode::FORBIDDEN)
            .count(),
        1,
        "outcomes: {first:?} {second:?}"
    );
    let team_labs: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM labs WHERE team_id = $1",
        team_id
    )
    .fetch_one(&left)
    .await
    .expect("team lab count");
    assert_eq!(team_labs, 1);
}

#[tokio::test]
async fn interactive_compute_enrollment_persists_endpoint_topology() {
    let Some(pool) = connect().await else { return };
    let (team_id, user_id) = seed_guard_identity(&pool).await;
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Sync Contract', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("sync-contract-{lab_id}")
    )
    .execute(&pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(&pool)
    .await
    .expect("lab member");
    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'default', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(&pool)
    .await
    .expect("personal compute pool");
    let (token, _) = auth_routes::issue_browser_session(&pool, &auth(), user_id)
        .await
        .expect("browser session");
    let runtime = RuntimePlaneState::default();
    let router = compute::enrollment_routes(
        PgCoreControlStore::new(pool.clone()),
        runtime,
        edition(false),
        auth(),
        "http://localhost:5173".to_owned(),
    );
    let head = "b".repeat(40);
    let (status, body) = post_authorized_json(
        router,
        "/api/compute/enroll",
        &token,
        json!({
            "kind": "daemon",
            "endpoint_instance_id": Uuid::new_v4(),
            "lab_id": lab_id,
            "pool_ref": {"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "default"},
            "machine_id": "machine-a",
            "launch_id": Uuid::new_v4(),
            "name": "Primary Daemon",
            "limit": null,
            "backends": [{"backend": "process", "limit": null}],
            "repositories": [{
                "git_remote": "https://github.com/Athena/World.git",
                "canonical_remote_name": "upstream",
                "name": "World",
                "local_path": "/tmp/world",
                "last_commit_sha": head,
                "current_branch": "main",
                "is_dirty": true
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body: {body}");
    assert_eq!(body["runtime_auth"]["actor_type"], "compute_endpoint");
    assert_eq!(body["runtime_auth"]["actor_id"], body["endpoint"]["id"]);
    assert!(body["runtime_auth"]["expires_at"].is_string());
    assert_eq!(body["endpoint"]["pool_id"], compute_pool_id.to_string());
    assert_eq!(body["endpoint"]["backends"][0]["backend"], "process");

    let workspace_id = Uuid::parse_str(
        body["repositories"][0]["workspace_id"]
            .as_str()
            .expect("workspace id"),
    )
    .expect("workspace uuid");
    let compute_endpoint_id =
        Uuid::parse_str(body["endpoint"]["id"].as_str().expect("endpoint id"))
            .expect("endpoint uuid");
    let context: (Uuid, Uuid, Option<String>) = athena_core_control_service::query_as_checked!(
        "SELECT id, lab_id, branch_name FROM authoring_contexts \
         WHERE workspace_id = $1",
        workspace_id
    )
    .fetch_one(&pool)
    .await
    .expect("authoring context");
    assert_eq!(context.1, lab_id);
    assert_eq!(context.2.as_deref(), Some("main"));
    let observation: (Option<String>, bool) = athena_core_control_service::query_as_checked!(
        "SELECT observation.observed_head_sha, observation.observed_is_dirty \
         FROM context_materialization_observations observation \
         JOIN context_materialization_bindings binding \
           ON binding.id = observation.materialization_binding_id \
         WHERE binding.authoring_context_id = $1 \
           AND binding.compute_endpoint_id = $2 \
           AND binding.binding_kind = 'repository_root' \
           AND binding.binding_state = 'active'",
        context.0,
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("materialization observation");
    assert_eq!(observation, (Some(head), true));
    let materialized: bool = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
           AND binding_kind = 'repository_root' AND binding_state = 'active') AS \"value!\"",
        context.0,
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("materialization");
    assert!(materialized);
    let remote_name: String = sqlx::query_scalar!(
        "SELECT canonical_remote_name FROM compute_endpoint_repository_mounts \
         WHERE compute_endpoint_id = $1 AND workspace_id = $2",
        compute_endpoint_id,
        workspace_id
    )
    .fetch_one(&pool)
    .await
    .expect("daemon binding");
    assert_eq!(remote_name, "upstream");
    let endpoint_owner: (Uuid, Option<Uuid>, String) =
        athena_core_control_service::query_as_checked!(
            "SELECT compute_pool_id, enrolled_by_user_id, status \
         FROM compute_endpoints WHERE id = $1",
            compute_endpoint_id
        )
        .fetch_one(&pool)
        .await
        .expect("compute endpoint");
    assert_eq!(
        endpoint_owner,
        (compute_pool_id, Some(user_id), "connected".to_owned())
    );
}

#[tokio::test]
async fn interactive_guard_is_shared_and_crash_expirable_across_replicas() {
    let Some(left) = connect().await else { return };
    let Some(right) = connect().await else { return };
    let (team_id, user_id) = seed_guard_identity(&left).await;
    let (other_team_id, other_user_id) = seed_guard_identity(&right).await;
    let left_process = Uuid::new_v4();
    let right_process = Uuid::new_v4();
    let first = athena_control_api::interactive_guard::acquire_connection(
        &left,
        left_process,
        team_id,
        user_id,
        "agent_watch",
        "session_transcript:a",
        1,
    )
    .await
    .expect("first admission");
    let first_lease = first.lease_id.expect("first lease");
    let denied = athena_control_api::interactive_guard::acquire_connection(
        &right,
        right_process,
        other_team_id,
        other_user_id,
        "notification_watch",
        "user:notifications",
        1,
    )
    .await
    .expect("second admission");
    assert!(denied.lease_id.is_none());

    athena_control_api::interactive_guard::release_connection(&right, first_lease)
        .await
        .expect("cross-replica release");
    let replacement = athena_control_api::interactive_guard::acquire_connection(
        &right,
        right_process,
        other_team_id,
        other_user_id,
        "notification_watch",
        "user:notifications",
        1,
    )
    .await
    .expect("replacement admission");
    assert!(replacement.lease_id.is_some());
}

#[tokio::test]
async fn notes_http_shares_the_canonical_tool_contract() {
    let Some(pool) = connect().await else { return };
    let (team, user) = seed_guard_identity(&pool).await;
    let lab = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Notes test', $4, 'main')",
        lab, user, team, format!("notes-{lab}")
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab,
        user
    )
    .execute(&pool)
    .await
    .unwrap();

    let store = PgCoreControlStore::new(pool.clone());
    let router = athena_control_api::notes::routes(
        store,
        auth(),
        athena_runtime_plane_service::state::RuntimePlaneState::default(),
        athena_core_control::references::ReferenceUrls::new("https://athena.example").unwrap(),
    );
    let (token, _) = auth_routes::issue_browser_session(&pool, &auth(), user)
        .await
        .unwrap();
    let (status, invalid) = post_authorized_json(
        router.clone(),
        &format!("/api/v1/labs/{lab}/notes/save"),
        &token,
        json!({"title":"", "body":"invalid"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(invalid["failure"]["certainty"], "known");
    let (status, saved) = post_authorized_json(
        router.clone(),
        &format!("/api/v1/labs/{lab}/notes/save"),
        &token,
        json!({"title":"Attention", "body":"Qualified result"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{saved}");
    athena_core_control::session_tool_catalog::validate_session_tool_output("athena_note", &saved)
        .unwrap();
    let id = saved["note"]["id"].clone();
    for (operation, input) in [
        ("list", json!({"query":"attention"})),
        ("get", json!({"note_id":id})),
        ("history", json!({"note_id":id})),
        ("delete", json!({"note_id":id})),
    ] {
        let (status, body) = post_authorized_json(
            router.clone(),
            &format!("/api/v1/labs/{lab}/notes/{operation}"),
            &token,
            input,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{operation}: {body}");
        athena_core_control::session_tool_catalog::validate_session_tool_output(
            "athena_note",
            &body,
        )
        .unwrap();
    }
    let (status, _) = post_authorized_json(
        router,
        &format!("/api/v1/labs/{lab}/notes/get"),
        &token,
        json!({"note_id":id}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
