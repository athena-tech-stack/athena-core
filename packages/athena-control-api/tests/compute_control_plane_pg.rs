//! Fresh-Postgres API contracts for compute pools, enrollment identities, and
//! endpoint-principal lifecycle. Skips when ATHENA_TEST_DATABASE_URL is unset.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::{
    auth::AuthConfig,
    auth_routes::{compute_endpoint_auth_routes, issue_browser_session},
    compute::{enrollment_routes, management_routes, summary_routes},
    edition::core_edition,
};
use athena_core_control_service::store::{
    compute_endpoints::{
        enroll_and_connect_compute_endpoint, list_compute_endpoint_connection_backends,
        ComputeEndpointBackendRegistration, EnrollAndConnectComputeEndpoint, EnrollComputeEndpoint,
    },
    ComputeEndpointConnectionTeardown, PgCoreControlStore,
};

use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    Router,
};
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tower::ServiceExt;
use uuid::Uuid;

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

fn auth() -> AuthConfig {
    AuthConfig {
        secret_key: "compute-control-plane-pg-secret".to_owned(),
        secure_cookies: false,
        ..AuthConfig::default()
    }
}

fn app(pool: &PgPool, runtime: RuntimePlaneState) -> Router {
    let store = PgCoreControlStore::new(pool.clone());
    let auth = auth();
    Router::new()
        .merge(management_routes(
            store.clone(),
            auth.clone(),
            runtime.clone(),
        ))
        .merge(enrollment_routes(
            store.clone(),
            runtime,
            core_edition(),
            auth.clone(),
            "http://athena.test".to_owned(),
        ))
        .merge(summary_routes(store.clone(), auth.clone()))
        .merge(compute_endpoint_auth_routes(store, auth))
}

#[derive(Debug)]
struct ApiResponse {
    status: StatusCode,
    body: Value,
}

async fn api(
    app: &Router,
    method: Method,
    uri: String,
    bearer: Option<&str>,
    body: Option<Value>,
) -> ApiResponse {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(token) = bearer {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let request_body = match body {
        Some(body) => {
            request = request.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&body).expect("serialize request body"))
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(request.body(request_body).expect("build request"))
        .await
        .expect("route response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    ApiResponse { status, body }
}

fn expect_status(response: &ApiResponse, expected: StatusCode, operation: &str) {
    assert_eq!(
        response.status, expected,
        "{operation} returned {}: {}",
        response.status, response.body
    );
}

struct LabFixture {
    lab_id: Uuid,
    owner_id: Uuid,
    member_id: Uuid,
    owner_token: String,
    member_token: String,
}

async fn seed_lab(pool: &PgPool) -> LabFixture {
    let owner_id = Uuid::new_v4();
    let member_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    for (user_id, label) in [(owner_id, "owner"), (member_id, "member")] {
        test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("compute-{label}-{user_id}@test.local"),
        )
        .await;
    }
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'compute API', $2, now())",
        team_id,
        format!("compute-api-{team_id}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    for (user_id, role) in [(owner_id, "admin"), (member_id, "member")] {
        sqlx::query!(
            "INSERT INTO team_members (id, team_id, user_id, role, created_at) \
             VALUES ($1, $2, $3, $4, now())",
            Uuid::new_v4(),
            team_id,
            user_id,
            role
        )
        .execute(pool)
        .await
        .expect("seed team member");
    }
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'compute API', $4, 'main', now())",
        lab_id,
        owner_id,
        team_id,
        format!("compute-api-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    for (user_id, role) in [(owner_id, "editor"), (member_id, "editor")] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
             VALUES ($1, $2, $3, $4, now())",
            Uuid::new_v4(),
            lab_id,
            user_id,
            role
        )
        .execute(pool)
        .await
        .expect("seed lab member");
    }
    let owner_token = issue_browser_session(pool, &auth(), owner_id)
        .await
        .expect("issue owner session")
        .0;
    let member_token = issue_browser_session(pool, &auth(), member_id)
        .await
        .expect("issue member session")
        .0;
    LabFixture {
        lab_id,
        owner_id,
        member_id,
        owner_token,
        member_token,
    }
}

async fn create_pool(app: &Router, lab_id: Uuid, token: &str, scope: &str, name: &str) -> Value {
    let response = api(
        app,
        Method::POST,
        format!("/api/labs/{lab_id}/compute-pools"),
        Some(token),
        Some(json!({"scope": scope, "name": name})),
    )
    .await;
    expect_status(&response, StatusCode::CREATED, "create compute pool");
    response.body
}

fn pool_ids(response: &ApiResponse) -> Vec<Uuid> {
    response.body["pools"]
        .as_array()
        .expect("pool array")
        .iter()
        .map(|pool| {
            Uuid::parse_str(pool["id"].as_str().expect("pool id string")).expect("pool UUID")
        })
        .collect()
}

fn runner_enrollment(label: &str, backend: &str) -> Value {
    runner_enrollment_with_launch_id(label, backend, Uuid::new_v4())
}

fn runner_enrollment_with_launch_id(label: &str, backend: &str, launch_id: Uuid) -> Value {
    runner_enrollment_with_profile(label, backend, Uuid::new_v4(), launch_id, None)
}

fn runner_enrollment_with_profile(
    label: &str,
    backend: &str,
    endpoint_instance_id: Uuid,
    launch_id: Uuid,
    expected_connection_generation: Option<i64>,
) -> Value {
    let mut body = json!({
        "kind": "runner",
        "endpoint_instance_id": endpoint_instance_id,
        "launch_id": launch_id,
        "name": format!("runner-{label}"),
        "machine_id": format!("machine-{label}"),
        "limit": null,
        "backends": [{"backend": backend, "limit": null}],
        "repositories": [],
    });
    if let Some(generation) = expected_connection_generation {
        body["expected_connection_generation"] = json!(generation);
    }
    body
}

fn daemon_enrollment_with_launch(
    label: &str,
    endpoint_instance_id: Uuid,
    launch_id: Uuid,
    expected_connection_generation: Option<i64>,
) -> Value {
    let mut body = json!({
        "kind": "daemon",
        "endpoint_instance_id": endpoint_instance_id,
        "launch_id": launch_id,
        "name": format!("daemon-{label}"),
        "machine_id": format!("machine-{label}"),
        "limit": 2,
        "backends": [{"backend": "process", "limit": 2}],
        "repositories": [{
            "git_remote": format!("https://example.test/{label}.git"),
            "canonical_remote_name": "origin",
            "local_path": format!("/tmp/{label}"),
            "last_commit_sha": "0123456789abcdef0123456789abcdef01234567",
            "current_branch": "main",
            "is_dirty": false,
        }],
    });
    if let Some(generation) = expected_connection_generation {
        body["expected_connection_generation"] = json!(generation);
    }
    body
}

async fn disconnect_endpoint(
    app: &Router,
    endpoint_id: Uuid,
    access_token: &str,
    generation: i64,
) -> ApiResponse {
    api(
        app,
        Method::POST,
        format!("/api/compute/endpoints/{endpoint_id}/disconnect"),
        Some(access_token),
        Some(json!({"connection_generation": generation})),
    )
    .await
}

#[tokio::test]
async fn launch_id_is_private_race_safe_and_conflict_checked() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    let personal_pool = create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "launches",
    )
    .await;
    let personal_pool_id =
        Uuid::parse_str(personal_pool["id"].as_str().expect("pool id")).expect("pool UUID");
    let launch_id = Uuid::new_v4();
    let mut body = runner_enrollment_with_launch_id("parallel", "docker", launch_id);
    body["lab_id"] = json!(fixture.lab_id);
    body["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "launches"});

    let first_request = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(body.clone()),
    );
    let second_request = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(body.clone()),
    );
    let (first, second) = tokio::join!(first_request, second_request);
    expect_status(&first, StatusCode::CREATED, "first concurrent enrollment");
    expect_status(&second, StatusCode::CREATED, "second concurrent enrollment");
    assert_eq!(first.body["endpoint"]["id"], second.body["endpoint"]["id"]);
    assert_eq!(
        first.body["endpoint"]["connection_generation"],
        second.body["endpoint"]["connection_generation"],
    );
    assert_ne!(
        first.body["runtime_auth"]["access_token"],
        second.body["runtime_auth"]["access_token"],
    );
    for response in [&first, &second] {
        assert!(response.body["endpoint"].get("launch_id").is_none());
        assert!(response.body["endpoint"].get("endpoint_key").is_none());
    }

    let endpoint_id = Uuid::parse_str(first.body["endpoint"]["id"].as_str().expect("endpoint id"))
        .expect("endpoint UUID");
    let enrolled = athena_core_control_service::query_as_checked!(
        (i64, String, String, i64),
        "SELECT count(*) OVER ()::bigint, kind, machine_id, connection_generation \
         FROM compute_endpoints \
         WHERE compute_pool_id = $1 AND enrolled_by_user_id = $2 AND launch_id = $3",
        personal_pool_id,
        fixture.owner_id,
        launch_id
    )
    .fetch_one(&pool)
    .await
    .expect("load launch endpoint");
    assert_eq!(enrolled.0, 1);
    assert_eq!(enrolled.1, "runner");
    assert_eq!(enrolled.2, "machine-parallel");
    let live_credential_count: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoint_credentials \
         WHERE compute_endpoint_id = $1 AND revoked_at IS NULL",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("count live credentials");
    assert_eq!(live_credential_count, 4);

    let mut conflict = body.clone();
    conflict["machine_id"] = json!("different-machine");
    let conflict = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(conflict),
    )
    .await;
    expect_status(
        &conflict,
        StatusCode::CONFLICT,
        "launch id with conflicting machine",
    );
    let mut conflicting_kind = body.clone();
    conflicting_kind["kind"] = json!("daemon");
    conflicting_kind["endpoint_instance_id"] = json!(Uuid::new_v4());
    conflicting_kind["backends"] = json!([{"backend": "process", "limit": null}]);
    conflicting_kind["repositories"] = json!([{
        "git_remote": "https://example.com/conflict.git",
        "canonical_remote_name": "origin",
        "local_path": "/tmp/conflict",
    }]);
    let conflicting_kind = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(conflicting_kind),
    )
    .await;
    expect_status(
        &conflicting_kind,
        StatusCode::CONFLICT,
        "launch id with conflicting kind",
    );
    let unchanged = athena_core_control_service::query_as_checked!(
        (String, String, i64),
        "SELECT kind, machine_id, connection_generation \
         FROM compute_endpoints WHERE id = $1",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load unchanged endpoint");
    assert_eq!(
        unchanged,
        (
            "runner".to_owned(),
            "machine-parallel".to_owned(),
            enrolled.3
        )
    );

    let member_pool = create_pool(
        &app,
        fixture.lab_id,
        &fixture.member_token,
        "personal",
        "launches",
    )
    .await;
    let member_pool_id =
        Uuid::parse_str(member_pool["id"].as_str().expect("member pool id")).expect("pool UUID");
    let mut independently_scoped_body = body.clone();
    independently_scoped_body["endpoint_instance_id"] = json!(Uuid::new_v4());
    let independently_scoped = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.member_token),
        Some(independently_scoped_body),
    )
    .await;
    expect_status(
        &independently_scoped,
        StatusCode::CREATED,
        "same launch id under a different interactive owner",
    );
    assert_ne!(
        independently_scoped.body["endpoint"]["id"],
        first.body["endpoint"]["id"]
    );
    assert_eq!(
        independently_scoped.body["endpoint"]["pool_id"],
        json!(member_pool_id)
    );

    let mut legacy = body;
    legacy
        .as_object_mut()
        .expect("enrollment object")
        .remove("launch_id");
    legacy["endpoint_key"] = json!("retired-key");
    let legacy = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(legacy),
    )
    .await;
    expect_status(
        &legacy,
        StatusCode::UNPROCESSABLE_ENTITY,
        "retired endpoint_key enrollment",
    );
}

#[tokio::test]
async fn daemon_profile_reuses_one_endpoint_and_fences_replaced_launches() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    let daemon_profile_pool = create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "daemon-profile",
    )
    .await;
    let daemon_profile_pool_id = Uuid::parse_str(
        daemon_profile_pool["id"]
            .as_str()
            .expect("daemon profile pool id"),
    )
    .expect("daemon profile pool UUID");

    let endpoint_instance_id = Uuid::new_v4();
    let first_launch = Uuid::new_v4();
    let mut first_body =
        daemon_enrollment_with_launch("durable-profile", endpoint_instance_id, first_launch, None);
    first_body["lab_id"] = json!(fixture.lab_id);
    first_body["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "daemon-profile"});
    first_body["limit"] = json!(0);
    first_body["backends"] = json!([]);
    let first = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(first_body.clone()),
    )
    .await;
    expect_status(&first, StatusCode::CREATED, "initial daemon enrollment");
    let endpoint_id = first.body["endpoint"]["id"].clone();
    assert_eq!(first.body["endpoint"]["connection_generation"], json!(1));

    let retry = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(first_body),
    )
    .await;
    expect_status(&retry, StatusCode::CREATED, "same daemon launch retry");
    assert_eq!(retry.body["endpoint"]["id"], endpoint_id);
    assert_eq!(retry.body["endpoint"]["connection_generation"], json!(1));

    let refresh = |response: &ApiResponse| {
        api(
            &app,
            Method::POST,
            "/api/compute/auth/refresh".into(),
            None,
            Some(json!({"refresh_token": response.body["runtime_auth"]["refresh_token"]})),
        )
    };
    let rotated = refresh(&first).await;
    expect_status(
        &rotated,
        StatusCode::OK,
        "rotate the first launch's credentials",
    );

    let mut replacement = daemon_enrollment_with_launch(
        "durable-profile",
        endpoint_instance_id,
        Uuid::new_v4(),
        Some(1),
    );
    replacement["lab_id"] = json!(fixture.lab_id);
    replacement["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "daemon-profile"});
    replacement["limit"] = json!(0);
    replacement["backends"] = json!([]);
    let replaced = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(replacement.clone()),
    )
    .await;
    expect_status(&replaced, StatusCode::CREATED, "daemon launch takeover");
    assert_eq!(replaced.body["endpoint"]["id"], endpoint_id);
    assert_eq!(replaced.body["endpoint"]["connection_generation"], json!(2));
    assert_eq!(replaced.body["endpoint"]["limit"], json!(0));
    assert_eq!(replaced.body["endpoint"]["backends"], json!([]));
    assert_eq!(
        replaced.body["dashboard_url"],
        json!(format!("http://athena.test/app/labs/{}", fixture.lab_id))
    );
    let endpoint_uuid =
        Uuid::parse_str(endpoint_id.as_str().expect("endpoint id")).expect("endpoint UUID");

    athena_core_control_service::store::compute_endpoints::adopt_compute_endpoint_connection(
        &pool,
        endpoint_uuid,
        2,
        Uuid::new_v4(),
        chrono::Utc::now() + chrono::Duration::seconds(60),
    )
    .await
    .expect("adopt authoring-only daemon without reviving historical backends");

    let summary = api(
        &app,
        Method::GET,
        format!("/api/v1/labs/{}/compute-summary", fixture.lab_id),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &summary,
        StatusCode::OK,
        "read authoring-only compute summary",
    );
    let daemon_profile_summary = summary.body["pools"]
        .as_array()
        .expect("summary pools")
        .iter()
        .find(|pool| pool["id"] == json!(daemon_profile_pool_id))
        .expect("daemon profile pool summary");
    assert_eq!(
        daemon_profile_summary["connected_authoring_daemon_count"],
        json!(1)
    );
    let endpoints = daemon_profile_summary["endpoints"]
        .as_array()
        .expect("daemon profile endpoints");
    assert_eq!(endpoints.len(), 1);
    assert_eq!(endpoints[0]["id"], endpoint_id);
    assert_eq!(endpoints[0]["limit"], 0);
    assert_eq!(endpoints[0]["active_count"], 0);
    assert_eq!(endpoints[0]["backends"], json!([]));
    assert_eq!(
        summary.body["pools"]
            .as_array()
            .expect("summary pools")
            .iter()
            .flat_map(|pool| {
                pool["endpoints"]
                    .as_array()
                    .expect("summary endpoints")
                    .iter()
            })
            .filter(|endpoint| endpoint["id"] == endpoint_id)
            .count(),
        1
    );

    let durable_capacity = athena_core_control_service::query_as_checked!(
        (i32, i64),
        "SELECT endpoint.worker_limit AS \"worker_limit!\", \
                count(backend.id) FILTER (WHERE backend.status = 'connected')::bigint AS \"connected_backends!\" \
         FROM compute_endpoints endpoint \
         LEFT JOIN compute_endpoint_backends backend ON backend.compute_endpoint_id = endpoint.id \
         WHERE endpoint.id = $1 GROUP BY endpoint.worker_limit",
        endpoint_uuid
    )
    .fetch_one(&pool)
    .await
    .expect("load authoring-only capacity");
    assert_eq!(durable_capacity, (0, 0));

    let replacement_retry = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(replacement.clone()),
    )
    .await;
    expect_status(
        &replacement_retry,
        StatusCode::CREATED,
        "same replacement launch retry",
    );
    assert_eq!(replacement_retry.body["endpoint"]["id"], endpoint_id);
    assert_eq!(
        replacement_retry.body["endpoint"]["connection_generation"],
        json!(2)
    );

    // Finish the credential step of a delayed enrollment after its retry succeeded.
    let identity = athena_control_api::auth_routes::ComputeEndpointIdentity {
        id: endpoint_uuid,
        lab_id: fixture.lab_id,
        compute_pool_id: daemon_profile_pool_id,
        compute_identity_id: None,
        kind: "daemon".into(),
        name: "durable-profile".into(),
    };
    let config = auth();
    let finish = |generation| {
        athena_control_api::auth_routes::issue_compute_endpoint_runtime_tokens(
            &pool,
            &config,
            &identity,
            generation,
            athena_core_control::FailureCertainty::Unknown,
        )
    };
    finish(2)
        .await
        .expect("delayed current launch may issue credentials");
    assert_eq!(finish(1).await.unwrap_err().status(), StatusCode::CONFLICT);
    // Even an already rotated token from the predecessor must leave the new family usable.
    expect_status(
        &refresh(&first).await,
        StatusCode::UNAUTHORIZED,
        "superseded refresh",
    );
    athena_control_api::auth::authenticate_compute_endpoint_token(
        &PgCoreControlStore::new(pool.clone()),
        &config,
        replacement_retry.body["runtime_auth"]["access_token"]
            .as_str()
            .unwrap(),
    )
    .await
    .expect("retry access token still works");
    expect_status(
        &refresh(&replacement_retry).await,
        StatusCode::OK,
        "retry refresh token still works",
    );

    let mut stale_launch = daemon_enrollment_with_launch(
        "durable-profile",
        endpoint_instance_id,
        Uuid::new_v4(),
        Some(1),
    );
    stale_launch["lab_id"] = json!(fixture.lab_id);
    stale_launch["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "daemon-profile"});
    stale_launch["limit"] = json!(0);
    stale_launch["backends"] = json!([]);
    let stale = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(stale_launch),
    )
    .await;
    expect_status(&stale, StatusCode::CONFLICT, "stale daemon launch takeover");
    assert_eq!(
        stale.body["failure"]["message"].as_str(),
        Some("endpoint_superseded"),
        "the profile CAS is the only endpoint ownership authority"
    );

    let durable_rows: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoints WHERE endpoint_instance_id = $1",
        endpoint_instance_id
    )
    .fetch_one(&pool)
    .await
    .expect("count durable daemon endpoint");
    assert_eq!(durable_rows, 1);
}

#[tokio::test]
async fn daemon_profile_capacity_changes_only_between_launch_generations() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "mutable-capacity",
    )
    .await;

    let endpoint_instance_id = Uuid::new_v4();
    let mut first = daemon_enrollment_with_launch(
        "mutable-capacity",
        endpoint_instance_id,
        Uuid::new_v4(),
        None,
    );
    first["lab_id"] = json!(fixture.lab_id);
    first["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "mutable-capacity"});
    first["limit"] = json!(1);
    first["backends"] = json!([{"backend": "process", "limit": 1}]);
    let first = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(first),
    )
    .await;
    expect_status(&first, StatusCode::CREATED, "initial capacity enrollment");
    let endpoint_id = Uuid::parse_str(first.body["endpoint"]["id"].as_str().expect("endpoint id"))
        .expect("endpoint UUID");
    let backend_id = Uuid::parse_str(
        first.body["endpoint"]["backends"][0]["id"]
            .as_str()
            .expect("backend id"),
    )
    .expect("backend UUID");

    let second_launch = Uuid::new_v4();
    let mut fifty = daemon_enrollment_with_launch(
        "mutable-capacity",
        endpoint_instance_id,
        second_launch,
        Some(1),
    );
    fifty["lab_id"] = json!(fixture.lab_id);
    fifty["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "mutable-capacity"});
    fifty["limit"] = json!(50);
    fifty["backends"] = json!([{"backend": "process", "limit": 50}]);
    let fifty_response = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(fifty.clone()),
    )
    .await;
    expect_status(
        &fifty_response,
        StatusCode::CREATED,
        "replacement raises capacity",
    );
    assert_eq!(fifty_response.body["endpoint"]["id"], json!(endpoint_id));
    assert_eq!(
        fifty_response.body["endpoint"]["connection_generation"],
        json!(2)
    );
    assert_eq!(fifty_response.body["endpoint"]["limit"], json!(50));
    assert_eq!(
        fifty_response.body["endpoint"]["backends"][0]["id"],
        json!(backend_id)
    );
    assert_eq!(
        fifty_response.body["endpoint"]["backends"][0]["limit"],
        json!(50)
    );

    let exact_retry = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(fifty.clone()),
    )
    .await;
    expect_status(&exact_retry, StatusCode::CREATED, "exact launch retry");
    assert_eq!(
        exact_retry.body["endpoint"]["connection_generation"],
        json!(2)
    );

    let mut changed_retry = fifty;
    changed_retry["backends"] = json!([{"backend": "process", "limit": 49}]);
    let changed_retry = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(changed_retry),
    )
    .await;
    expect_status(
        &changed_retry,
        StatusCode::CONFLICT,
        "same launch cannot change capacity",
    );

    let mut authoring_only = daemon_enrollment_with_launch(
        "mutable-capacity",
        endpoint_instance_id,
        Uuid::new_v4(),
        Some(2),
    );
    authoring_only["lab_id"] = json!(fixture.lab_id);
    authoring_only["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "mutable-capacity"});
    authoring_only["limit"] = json!(0);
    authoring_only["backends"] = json!([]);
    let authoring_only = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(authoring_only),
    )
    .await;
    expect_status(
        &authoring_only,
        StatusCode::CREATED,
        "replacement removes execution capacity",
    );
    assert_eq!(
        authoring_only.body["endpoint"]["connection_generation"],
        json!(3)
    );
    assert_eq!(authoring_only.body["endpoint"]["backends"], json!([]));
    let historical_backend = sqlx::query!(
        "SELECT id, status, lane_limit FROM compute_endpoint_backends \
         WHERE compute_endpoint_id = $1 AND backend = 'process'",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load historical process backend");
    assert_eq!(historical_backend.id, backend_id);
    assert_eq!(historical_backend.status, "disconnected");
    assert_eq!(historical_backend.lane_limit, Some(50));
    assert!(
        list_compute_endpoint_connection_backends(&pool, &[endpoint_id])
            .await
            .expect("list authoring-only connection backends")
            .is_empty(),
        "historical disconnected lanes must stay out of the current handshake"
    );

    let mut seven = daemon_enrollment_with_launch(
        "mutable-capacity",
        endpoint_instance_id,
        Uuid::new_v4(),
        Some(3),
    );
    seven["lab_id"] = json!(fixture.lab_id);
    seven["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "mutable-capacity"});
    seven["limit"] = json!(7);
    seven["backends"] = json!([{"backend": "process", "limit": 7}]);
    let seven = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(seven),
    )
    .await;
    expect_status(
        &seven,
        StatusCode::CREATED,
        "replacement restores execution capacity",
    );
    assert_eq!(seven.body["endpoint"]["connection_generation"], json!(4));
    assert_eq!(
        seven.body["endpoint"]["backends"][0]["id"],
        json!(backend_id)
    );
    assert_eq!(seven.body["endpoint"]["backends"][0]["limit"], json!(7));
    let current_backends = list_compute_endpoint_connection_backends(&pool, &[endpoint_id])
        .await
        .expect("list restored connection backends");
    assert_eq!(current_backends.len(), 1);
    assert_eq!(current_backends[0].id, backend_id);
}

#[tokio::test]
async fn incomplete_legacy_generation_can_finish_backend_reconciliation() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "partial-generation",
    )
    .await;

    let endpoint_instance_id = Uuid::new_v4();
    let mut first = daemon_enrollment_with_launch(
        "partial-generation",
        endpoint_instance_id,
        Uuid::new_v4(),
        None,
    );
    first["lab_id"] = json!(fixture.lab_id);
    first["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "partial-generation"});
    first["limit"] = json!(1);
    first["backends"] = json!([{"backend": "process", "limit": 1}]);
    let first = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(first),
    )
    .await;
    expect_status(&first, StatusCode::CREATED, "seed complete generation");
    let endpoint_id = Uuid::parse_str(first.body["endpoint"]["id"].as_str().expect("endpoint id"))
        .expect("endpoint UUID");
    let backend_id = Uuid::parse_str(
        first.body["endpoint"]["backends"][0]["id"]
            .as_str()
            .expect("backend id"),
    )
    .expect("backend UUID");

    // Reproduce the pre-fix two-transaction failure: durable endpoint fields
    // advanced, but backend reconciliation never completed a heartbeat.
    let partial_launch = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints SET launch_id = $2, connection_generation = 2, \
             worker_limit = 50, status = 'disconnected', connected_at = NULL, \
             last_heartbeat_at = NULL, disconnected_at = now(), \
             connection_owner_id = NULL, connection_lease_expires_at = NULL \
         WHERE id = $1",
        endpoint_id,
        partial_launch
    )
    .execute(&pool)
    .await
    .expect("seed incomplete endpoint generation");
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET status = 'disconnected', disconnected_at = now() \
         WHERE id = $1",
        backend_id
    )
    .execute(&pool)
    .await
    .expect("seed incomplete backend reconciliation");

    let mut retry = daemon_enrollment_with_launch(
        "partial-generation",
        endpoint_instance_id,
        partial_launch,
        Some(1),
    );
    retry["lab_id"] = json!(fixture.lab_id);
    retry["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "partial-generation"});
    retry["limit"] = json!(50);
    retry["backends"] = json!([{"backend": "process", "limit": 50}]);
    let retry = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(retry),
    )
    .await;
    expect_status(&retry, StatusCode::CREATED, "finish incomplete generation");
    assert_eq!(retry.body["endpoint"]["id"], json!(endpoint_id));
    assert_eq!(retry.body["endpoint"]["connection_generation"], json!(2));
    assert_eq!(retry.body["endpoint"]["limit"], json!(50));
    assert_eq!(
        retry.body["endpoint"]["backends"][0]["id"],
        json!(backend_id)
    );
    assert_eq!(retry.body["endpoint"]["backends"][0]["limit"], json!(50));
}

#[tokio::test]
async fn failed_capacity_admission_rolls_back_generation_and_backend_changes() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    let compute_pool = create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "atomic-admission",
    )
    .await;
    let compute_pool_id = Uuid::parse_str(compute_pool["id"].as_str().expect("compute pool id"))
        .expect("compute pool UUID");
    let endpoint_instance_id = Uuid::new_v4();
    let first_launch = Uuid::new_v4();
    let mut first =
        daemon_enrollment_with_launch("atomic-admission", endpoint_instance_id, first_launch, None);
    first["lab_id"] = json!(fixture.lab_id);
    first["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "atomic-admission"});
    first["limit"] = json!(1);
    first["backends"] = json!([{"backend": "process", "limit": 1}]);
    let first = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(first),
    )
    .await;
    expect_status(&first, StatusCode::CREATED, "seed admitted generation");
    let endpoint_id = Uuid::parse_str(first.body["endpoint"]["id"].as_str().expect("endpoint id"))
        .expect("endpoint UUID");

    let rejected = enroll_and_connect_compute_endpoint(
        &pool,
        &Default::default(),
        EnrollAndConnectComputeEndpoint {
            enrollment: EnrollComputeEndpoint {
                kubernetes_config: None,
                compute_pool_id,
                authority: athena_core_control_service::store::compute_endpoints::ComputeEnrollmentAuthority::Human { user_id: fixture.owner_id },
                kind: "daemon".to_owned(),
                machine_id: "machine-atomic-admission".to_owned(),
                endpoint_instance_id,
                expected_connection_generation: Some(1),
                launch_id: Uuid::new_v4(),
                name: "daemon-atomic-admission".to_owned(),
                worker_limit: Some(50),
                telemetry: json!({}),
                initial_status: "disconnected".to_owned(),
                reservation_expires_at: None,
            },
            connection_owner_id: Uuid::new_v4(),
            connection_lease_expires_at: chrono::Utc::now() + chrono::Duration::seconds(60),
            backends: vec![ComputeEndpointBackendRegistration {
                backend: athena_core_control::discovery_model::ExecutionBackend::Process,
                lane_limit: Some(50),
            }],
            // Invalid by construction, and checked only after the durable
            // endpoint row has been locked and tentatively advanced.
            live_endpoint_limit_per_team: Some(0),
        },
    )
    .await;
    assert!(rejected.is_err(), "invalid admission must be rejected");

    let durable = sqlx::query!(
        "SELECT launch_id, connection_generation, worker_limit \
         FROM compute_endpoints WHERE id = $1",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load endpoint after rejected admission");
    assert_eq!(durable.launch_id, first_launch);
    assert_eq!(durable.connection_generation, Some(1));
    assert_eq!(durable.worker_limit, Some(1));
    let backend = sqlx::query!(
        "SELECT status, lane_limit FROM compute_endpoint_backends \
         WHERE compute_endpoint_id = $1 AND backend = 'process'",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load backend after rejected admission");
    assert_eq!(backend.status, "connected");
    assert_eq!(backend.lane_limit, Some(1));
}

#[tokio::test]
async fn runner_profile_second_start_keeps_endpoint_and_advances_generation() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "runner-profile",
    )
    .await;
    let endpoint_instance_id = Uuid::new_v4();
    let mut first = runner_enrollment_with_profile(
        "restart",
        "docker",
        endpoint_instance_id,
        Uuid::new_v4(),
        None,
    );
    first["lab_id"] = json!(fixture.lab_id);
    first["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "runner-profile"});
    let first = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(first),
    )
    .await;
    expect_status(&first, StatusCode::CREATED, "initial runner profile");
    let endpoint_id = first.body["endpoint"]["id"].clone();
    assert_eq!(first.body["endpoint"]["connection_generation"], json!(1));

    let mut restarted = runner_enrollment_with_profile(
        "restart",
        "docker",
        endpoint_instance_id,
        Uuid::new_v4(),
        Some(1),
    );
    restarted["lab_id"] = json!(fixture.lab_id);
    restarted["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "runner-profile"});
    restarted["limit"] = json!(4);
    restarted["backends"] = json!([{"backend": "docker", "limit": 3}]);
    let restarted = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(restarted),
    )
    .await;
    expect_status(&restarted, StatusCode::CREATED, "restarted runner profile");
    assert_eq!(restarted.body["endpoint"]["id"], endpoint_id);
    assert_eq!(
        restarted.body["endpoint"]["connection_generation"],
        json!(2)
    );
    assert_eq!(restarted.body["endpoint"]["limit"], json!(4));
    assert_eq!(restarted.body["endpoint"]["backends"][0]["limit"], json!(3));
}

#[tokio::test]
async fn endpoint_disconnect_converges_after_gateway_release_and_fences_replacement() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let runtime = RuntimePlaneState::default();
    let app = app(&pool, runtime.clone());
    create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "disconnect-race",
    )
    .await;

    let endpoint_instance_id = Uuid::new_v4();
    let mut initial = runner_enrollment_with_profile(
        "disconnect-race",
        "docker",
        endpoint_instance_id,
        Uuid::new_v4(),
        None,
    );
    initial["lab_id"] = json!(fixture.lab_id);
    initial["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "disconnect-race"});
    let initial = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(initial),
    )
    .await;
    expect_status(&initial, StatusCode::CREATED, "initial endpoint enrollment");
    let endpoint_id = Uuid::parse_str(
        initial.body["endpoint"]["id"]
            .as_str()
            .expect("endpoint id"),
    )
    .expect("endpoint UUID");
    let compute_pool_id = Uuid::parse_str(
        initial.body["endpoint"]["pool_id"]
            .as_str()
            .expect("compute pool id"),
    )
    .expect("compute pool UUID");
    let generation = initial.body["endpoint"]["connection_generation"]
        .as_i64()
        .expect("connection generation");
    let access_token = initial.body["runtime_auth"]["access_token"]
        .as_str()
        .expect("endpoint access token")
        .to_owned();
    let connection_owner_id = sqlx::query_scalar!(
        "SELECT connection_owner_id FROM compute_endpoints WHERE id = $1",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load endpoint connection owner")
    .expect("connected endpoint owner");

    let gateway_teardown = PgCoreControlStore::new(pool.clone())
        .teardown_compute_endpoint_connection(ComputeEndpointConnectionTeardown {
            compute_endpoint_id: endpoint_id,
            connection_owner_id,
            connection_generation: generation,
            disconnected_at: chrono::Utc::now(),
        })
        .await
        .expect("gateway-style endpoint teardown");
    assert!(
        gateway_teardown.is_some(),
        "the exact owner and generation must apply the durable teardown"
    );

    let subscriber_id = Uuid::new_v4();
    {
        runtime
            .live_events
            .subscribe("lab-notifications", [fixture.lab_id], subscriber_id)
            .unwrap();
    }
    let after_gateway = disconnect_endpoint(&app, endpoint_id, &access_token, generation).await;
    expect_status(
        &after_gateway,
        StatusCode::OK,
        "confirm disconnect after gateway teardown",
    );
    assert_eq!(
        after_gateway.body,
        json!({
            "endpoint_id": endpoint_id,
            "status": "disconnected",
            "connection_generation": generation,
        })
    );
    let repeated = disconnect_endpoint(&app, endpoint_id, &access_token, generation).await;
    expect_status(
        &repeated,
        StatusCode::OK,
        "repeat same-generation disconnect",
    );
    assert_eq!(repeated.body, after_gateway.body);
    {
        let next = |id| runtime.live_events.next("lab-notifications", id);
        for operation in ["gateway-won confirmation", "repeated confirmation"] {
            let notification = next(subscriber_id)
                .envelope
                .unwrap_or_else(|| panic!("{operation} compute notification"));
            assert_eq!(notification.key, fixture.lab_id);
            assert_eq!(
                notification.payload["computeStatus"]["computePoolId"],
                compute_pool_id.to_string()
            );
            assert_eq!(
                notification.payload["computeStatus"]["computeEndpointId"],
                endpoint_id.to_string()
            );
        }
    }

    let mut replacement = runner_enrollment_with_profile(
        "disconnect-race",
        "docker",
        endpoint_instance_id,
        Uuid::new_v4(),
        Some(generation),
    );
    replacement["lab_id"] = json!(fixture.lab_id);
    replacement["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "disconnect-race"});
    let replacement = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(replacement),
    )
    .await;
    expect_status(&replacement, StatusCode::CREATED, "replacement enrollment");
    assert_eq!(replacement.body["endpoint"]["id"], json!(endpoint_id));
    let replacement_generation = replacement.body["endpoint"]["connection_generation"]
        .as_i64()
        .expect("replacement connection generation");
    assert_eq!(replacement_generation, generation + 1);
    let replacement_access_token = replacement.body["runtime_auth"]["access_token"]
        .as_str()
        .expect("replacement endpoint access token")
        .to_owned();
    let replacement_before = athena_core_control_service::query_as_checked!(
        (String, Option<i64>, Option<Uuid>),
        "SELECT status, connection_generation, connection_owner_id \
         FROM compute_endpoints WHERE id = $1",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load replacement connection fence");
    assert_eq!(replacement_before.0, "connected");
    assert_eq!(replacement_before.1, Some(replacement_generation));
    assert!(replacement_before.2.is_some());
    let connected_backends_before: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoint_backends \
         WHERE compute_endpoint_id = $1 AND status = 'connected'",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("count replacement backends");
    assert_eq!(connected_backends_before, 1);

    let stale = disconnect_endpoint(&app, endpoint_id, &replacement_access_token, generation).await;
    expect_status(
        &stale,
        StatusCode::CONFLICT,
        "reject old-generation disconnect after replacement",
    );
    let replacement_after = athena_core_control_service::query_as_checked!(
        (String, Option<i64>, Option<Uuid>),
        "SELECT status, connection_generation, connection_owner_id \
         FROM compute_endpoints WHERE id = $1",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("reload replacement connection fence");
    assert_eq!(replacement_after, replacement_before);
    let connected_backends_after: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoint_backends \
         WHERE compute_endpoint_id = $1 AND status = 'connected'",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("recount replacement backends");
    assert_eq!(connected_backends_after, connected_backends_before);
}

#[tokio::test]
async fn interactive_enrollment_creates_and_recreates_the_personal_default_pool() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    let mut first_enrollment = runner_enrollment("first-default-pool", "docker");
    first_enrollment["lab_id"] = json!(fixture.lab_id);
    first_enrollment["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "default"});
    let first = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(first_enrollment),
    )
    .await;
    expect_status(
        &first,
        StatusCode::CREATED,
        "first interactive default-pool enrollment",
    );
    let first_pool_id = Uuid::parse_str(
        first.body["endpoint"]["pool_id"]
            .as_str()
            .expect("first pool id"),
    )
    .expect("first pool UUID");
    let first_endpoint_id = Uuid::parse_str(
        first.body["endpoint"]["id"]
            .as_str()
            .expect("first endpoint id"),
    )
    .expect("first endpoint UUID");
    let first_generation = first.body["endpoint"]["connection_generation"]
        .as_i64()
        .expect("first connection generation");
    let first_access_token = first.body["runtime_auth"]["access_token"]
        .as_str()
        .expect("first endpoint access token");
    let disconnected = disconnect_endpoint(
        &app,
        first_endpoint_id,
        first_access_token,
        first_generation,
    )
    .await;
    expect_status(
        &disconnected,
        StatusCode::OK,
        "disconnect first default-pool endpoint",
    );
    let retired = api(
        &app,
        Method::DELETE,
        format!("/api/labs/{}/compute-pools/{first_pool_id}", fixture.lab_id),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(&retired, StatusCode::NO_CONTENT, "retire default pool");

    let mut second_enrollment = runner_enrollment("second-default-pool", "docker");
    second_enrollment["lab_id"] = json!(fixture.lab_id);
    second_enrollment["pool_ref"] =
        json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "default"});
    let second = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(second_enrollment),
    )
    .await;
    expect_status(
        &second,
        StatusCode::CREATED,
        "second interactive default-pool enrollment",
    );
    let second_pool_id = Uuid::parse_str(
        second.body["endpoint"]["pool_id"]
            .as_str()
            .expect("second pool id"),
    )
    .expect("second pool UUID");
    assert_ne!(second_pool_id, first_pool_id);
}

#[tokio::test]
async fn pool_visibility_and_interactive_endpoint_ownership_are_scoped() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let runtime = RuntimePlaneState::default();
    let app = app(&pool, runtime);

    let owner_pool = create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "personal",
    )
    .await;
    let lab_pool = create_pool(&app, fixture.lab_id, &fixture.owner_token, "lab", "shared").await;
    let member_pool = create_pool(
        &app,
        fixture.lab_id,
        &fixture.member_token,
        "personal",
        "personal",
    )
    .await;
    let owner_pool_id = Uuid::parse_str(owner_pool["id"].as_str().unwrap()).unwrap();
    let lab_pool_id = Uuid::parse_str(lab_pool["id"].as_str().unwrap()).unwrap();
    let member_pool_id = Uuid::parse_str(member_pool["id"].as_str().unwrap()).unwrap();

    let owner_list = api(
        &app,
        Method::GET,
        format!("/api/labs/{}/compute-pools", fixture.lab_id),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(&owner_list, StatusCode::OK, "list owner pools");
    let owner_visible = pool_ids(&owner_list);
    assert_eq!(owner_visible.len(), 2);
    assert!(owner_visible.contains(&owner_pool_id));
    assert!(owner_visible.contains(&lab_pool_id));
    assert!(!owner_visible.contains(&member_pool_id));

    let member_list = api(
        &app,
        Method::GET,
        format!("/api/labs/{}/compute-pools", fixture.lab_id),
        Some(&fixture.member_token),
        None,
    )
    .await;
    expect_status(&member_list, StatusCode::OK, "list member pools");
    let member_visible = pool_ids(&member_list);
    assert_eq!(member_visible.len(), 2);
    assert!(member_visible.contains(&member_pool_id));
    assert!(member_visible.contains(&lab_pool_id));
    assert!(!member_visible.contains(&owner_pool_id));

    let hidden_mutation = api(
        &app,
        Method::PATCH,
        format!("/api/labs/{}/compute-pools/{owner_pool_id}", fixture.lab_id),
        Some(&fixture.member_token),
        Some(json!({"metadata": {"hidden": false}})),
    )
    .await;
    expect_status(
        &hidden_mutation,
        StatusCode::NOT_FOUND,
        "mutate another user's personal pool",
    );

    let mut interactive = runner_enrollment("interactive", "docker");
    interactive["lab_id"] = json!(fixture.lab_id);
    interactive["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "personal"});
    let enrolled = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(interactive),
    )
    .await;
    expect_status(&enrolled, StatusCode::CREATED, "interactive enrollment");
    assert!(enrolled.body["endpoint"]["compute_identity_id"].is_null());
    assert_eq!(enrolled.body["endpoint"]["pool_id"], json!(owner_pool_id));
    assert_eq!(
        enrolled.body["runtime_auth"]["actor_type"],
        "compute_endpoint"
    );
    let endpoint_id = Uuid::parse_str(
        enrolled.body["endpoint"]["id"]
            .as_str()
            .expect("endpoint id"),
    )
    .expect("endpoint UUID");
    let generation = enrolled.body["endpoint"]["connection_generation"]
        .as_i64()
        .expect("connection generation");
    let access_token = enrolled.body["runtime_auth"]["access_token"]
        .as_str()
        .expect("endpoint access token")
        .to_owned();
    assert!(enrolled.body["runtime_auth"]["refresh_token"]
        .as_str()
        .is_some_and(|token| !token.is_empty()));

    let ownership = athena_core_control_service::query_as_checked!(
        (Uuid, Option<Uuid>, Option<Uuid>),
        "SELECT compute_pool_id, compute_identity_id, enrolled_by_user_id \
         FROM compute_endpoints WHERE id = $1",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load interactive endpoint owner");
    assert_eq!(ownership, (owner_pool_id, None, Some(fixture.owner_id)));
    let live_credentials: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoint_credentials \
         WHERE compute_endpoint_id = $1 AND revoked_at IS NULL",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("count endpoint credentials");
    assert_eq!(live_credentials, 2, "access and refresh are endpoint-owned");

    let stale = disconnect_endpoint(&app, endpoint_id, &access_token, generation + 1).await;
    expect_status(
        &stale,
        StatusCode::CONFLICT,
        "disconnect with stale generation",
    );
    let current = disconnect_endpoint(&app, endpoint_id, &access_token, generation).await;
    expect_status(
        &current,
        StatusCode::OK,
        "disconnect with current generation",
    );

    let durable_row = athena_core_control_service::query_as_checked!(
        (String, bool),
        "SELECT status, revoked_at IS NOT NULL FROM compute_endpoints WHERE id = $1",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("disconnected endpoint remains durable");
    assert_eq!(durable_row, ("disconnected".to_owned(), false));
    let live_credentials: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoint_credentials \
         WHERE compute_endpoint_id = $1 AND revoked_at IS NULL",
        endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("count disconnected endpoint credentials");
    assert_eq!(
        live_credentials, 2,
        "disconnect keeps the endpoint reconnectable"
    );
}

#[tokio::test]
async fn pool_retirement_readiness_requires_a_live_direct_runner_to_stop() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let runtime = RuntimePlaneState::default();
    let app = app(&pool, runtime.clone());
    let pool_row = create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "personal",
        "retire-me",
    )
    .await;
    let pool_id = Uuid::parse_str(pool_row["id"].as_str().expect("pool id")).expect("pool UUID");

    let empty = api(
        &app,
        Method::GET,
        format!(
            "/api/labs/{}/compute-pools/{pool_id}/retirement-readiness",
            fixture.lab_id
        ),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &empty,
        StatusCode::OK,
        "read empty pool retirement readiness",
    );
    assert_eq!(empty.body["can_retire"], true);

    let mut runner = runner_enrollment("retirement", "docker");
    runner["lab_id"] = json!(fixture.lab_id);
    runner["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "retire-me"});
    let enrolled = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&fixture.owner_token),
        Some(runner),
    )
    .await;
    expect_status(&enrolled, StatusCode::CREATED, "enroll direct runner");
    let blocked = api(
        &app,
        Method::GET,
        format!(
            "/api/labs/{}/compute-pools/{pool_id}/retirement-readiness",
            fixture.lab_id
        ),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &blocked,
        StatusCode::OK,
        "read blocked pool retirement readiness",
    );
    assert_eq!(blocked.body["can_retire"], false);
    assert_eq!(blocked.body["active_endpoint_count"], 1);

    let rejected = api(
        &app,
        Method::DELETE,
        format!("/api/labs/{}/compute-pools/{pool_id}", fixture.lab_id),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &rejected,
        StatusCode::CONFLICT,
        "reject pool retirement with direct runner",
    );

    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_lease_expires_at = NULL \
        WHERE compute_pool_id = $1 AND enrolled_by_user_id = $2",
        pool_id,
        fixture.owner_id
    )
    .execute(&pool)
    .await
    .expect("stop direct runner");

    let subscriber_id = Uuid::new_v4();
    {
        runtime
            .live_events
            .subscribe("lab-notifications", [fixture.lab_id], subscriber_id)
            .unwrap();
    }
    let retired = api(
        &app,
        Method::DELETE,
        format!("/api/labs/{}/compute-pools/{pool_id}", fixture.lab_id),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(&retired, StatusCode::NO_CONTENT, "retire empty pool");
    let notification = runtime
        .live_events
        .next("lab-notifications", subscriber_id)
        .envelope
        .expect("pool retirement compute notification");
    assert_eq!(
        notification.payload["computeStatus"]["computePoolId"],
        pool_id.to_string()
    );
    assert!(notification.payload["computeStatus"]["computeEndpointId"].is_null());
    let refresh = api(
        &app,
        Method::POST,
        "/api/compute/auth/refresh".into(),
        None,
        Some(json!({"refresh_token":enrolled.body["runtime_auth"]["refresh_token"]})),
    )
    .await;
    expect_status(
        &refresh,
        StatusCode::UNAUTHORIZED,
        "retired pool denies direct endpoint refresh",
    );
    let store = PgCoreControlStore::new(pool.clone());
    assert!(
        athena_control_api::auth::authenticate_compute_endpoint_token(
            &store,
            &auth(),
            enrolled.body["runtime_auth"]["access_token"]
                .as_str()
                .unwrap()
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn identity_tokens_self_resolve_rotate_and_revoke_the_endpoint_fleet() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let runtime = RuntimePlaneState::default();
    let app = app(&pool, runtime);
    let lab_pool = create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "lab",
        "headless",
    )
    .await;
    let lab_pool_id = Uuid::parse_str(lab_pool["id"].as_str().unwrap()).unwrap();

    let created = api(
        &app,
        Method::POST,
        format!("/api/labs/{}/compute-identities", fixture.lab_id),
        Some(&fixture.owner_token),
        Some(json!({
            "compute_pool_id": lab_pool_id,
            "name": "docker-fleet",
            "daemon_enabled": false,
            "allowed_backends": ["docker"],
        })),
    )
    .await;
    expect_status(&created, StatusCode::CREATED, "create compute identity");
    let identity_id = Uuid::parse_str(created.body["id"].as_str().unwrap()).unwrap();
    let original_token = created.body["token"]
        .as_str()
        .expect("one-time identity token")
        .to_owned();
    assert!(original_token.starts_with("athena_ct_"));

    let listed = api(
        &app,
        Method::GET,
        format!("/api/labs/{}/compute-identities", fixture.lab_id),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(&listed, StatusCode::OK, "list compute identities");
    let listed_identity = listed.body["identities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|identity| identity["id"] == json!(identity_id))
        .expect("listed identity");
    assert!(listed_identity.get("token").is_none());

    let active_listed = api(
        &app,
        Method::GET,
        format!(
            "/api/labs/{}/compute-identities?active_only=true",
            fixture.lab_id
        ),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &active_listed,
        StatusCode::OK,
        "list active compute identities",
    );
    assert_eq!(active_listed.body["total"], 1);
    assert_eq!(
        active_listed.body["identities"][0]["id"],
        json!(identity_id)
    );

    let mut explicit_placement = runner_enrollment("explicit-placement", "docker");
    explicit_placement["lab_id"] = json!(Uuid::new_v4());
    explicit_placement["pool_ref"] = json!({"scope": "COMPUTE_POOL_SCOPE_LAB", "name": "wrong"});
    let explicit_placement = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&original_token),
        Some(explicit_placement),
    )
    .await;
    expect_status(
        &explicit_placement,
        StatusCode::BAD_REQUEST,
        "headless enrollment with caller-selected placement",
    );

    let daemon_denied = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&original_token),
        Some(json!({
            "kind": "daemon",
            "endpoint_instance_id": Uuid::new_v4(),
            "launch_id": Uuid::new_v4(),
            "name": "daemon denied",
            "machine_id": "machine-daemon-denied",
            "limit": null,
            "backends": [{"backend": "process", "limit": null}],
            "repositories": [{
                "git_remote": "https://example.com/denied.git",
                "canonical_remote_name": "origin",
                "local_path": "/tmp/denied"
            }],
        })),
    )
    .await;
    expect_status(
        &daemon_denied,
        StatusCode::FORBIDDEN,
        "identity without daemon capability",
    );
    let mut denied_backend = runner_enrollment("kubernetes-denied", "kubernetes");
    denied_backend["kubernetes_config"] = json!({
        "cluster": "https://cluster.example.test",
        "namespace": "compute",
        "namespace_uid": Uuid::new_v4(),
    });
    let backend_denied = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&original_token),
        Some(denied_backend),
    )
    .await;
    expect_status(
        &backend_denied,
        StatusCode::FORBIDDEN,
        "identity without requested runner backend",
    );

    let headless_launch_id = Uuid::new_v4();
    let headless_body =
        runner_enrollment_with_launch_id("headless-one", "docker", headless_launch_id);
    let first_request = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&original_token),
        Some(headless_body.clone()),
    );
    let retry_request = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&original_token),
        Some(headless_body),
    );
    let (first, retry) = tokio::join!(first_request, retry_request);
    expect_status(&first, StatusCode::CREATED, "headless enrollment");
    expect_status(
        &retry,
        StatusCode::CREATED,
        "concurrent headless enrollment retry",
    );
    assert_eq!(first.body["endpoint"]["id"], retry.body["endpoint"]["id"]);
    assert_eq!(
        first.body["endpoint"]["connection_generation"],
        retry.body["endpoint"]["connection_generation"],
    );
    assert_eq!(first.body["endpoint"]["lab_id"], json!(fixture.lab_id));
    assert_eq!(first.body["endpoint"]["pool_id"], json!(lab_pool_id));
    assert_eq!(
        first.body["endpoint"]["compute_identity_id"],
        json!(identity_id)
    );
    let first_endpoint_id =
        Uuid::parse_str(first.body["endpoint"]["id"].as_str().unwrap()).unwrap();
    let first_generation = first.body["endpoint"]["connection_generation"]
        .as_i64()
        .unwrap();
    let first_access = first.body["runtime_auth"]["access_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let first_owner = athena_core_control_service::query_as_checked!(
        (Uuid, Option<Uuid>, Option<Uuid>),
        "SELECT compute_pool_id, compute_identity_id, enrolled_by_user_id \
         FROM compute_endpoints WHERE id = $1",
        first_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load headless endpoint owner");
    assert_eq!(first_owner, (lab_pool_id, Some(identity_id), None));

    let rotated = api(
        &app,
        Method::POST,
        format!(
            "/api/labs/{}/compute-identities/{identity_id}/token",
            fixture.lab_id
        ),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(&rotated, StatusCode::OK, "rotate identity token");
    let rotated_token = rotated.body["token"]
        .as_str()
        .expect("rotated identity token")
        .to_owned();
    assert!(rotated_token.starts_with("athena_ct_"));
    assert_ne!(rotated_token, original_token);
    let active_endpoint_credentials: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoint_credentials \
         WHERE compute_endpoint_id = $1 AND revoked_at IS NULL",
        first_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("count endpoint credentials after identity rotation");
    assert_eq!(active_endpoint_credentials, 4);

    let stale_generation =
        disconnect_endpoint(&app, first_endpoint_id, &first_access, first_generation + 1).await;
    expect_status(
        &stale_generation,
        StatusCode::CONFLICT,
        "rotated identity does not bypass endpoint generation fence",
    );
    let existing_endpoint =
        disconnect_endpoint(&app, first_endpoint_id, &first_access, first_generation).await;
    expect_status(
        &existing_endpoint,
        StatusCode::OK,
        "identity rotation preserves enrolled endpoint credentials",
    );

    let old_token_enrollment = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&original_token),
        Some(runner_enrollment("old-token", "docker")),
    )
    .await;
    expect_status(
        &old_token_enrollment,
        StatusCode::FORBIDDEN,
        "future enrollment with rotated token",
    );
    let second = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&rotated_token),
        Some(runner_enrollment("headless-two", "docker")),
    )
    .await;
    expect_status(
        &second,
        StatusCode::CREATED,
        "future enrollment with current token",
    );
    let second_endpoint_id =
        Uuid::parse_str(second.body["endpoint"]["id"].as_str().unwrap()).unwrap();

    let revoked = api(
        &app,
        Method::DELETE,
        format!(
            "/api/labs/{}/compute-identities/{identity_id}",
            fixture.lab_id
        ),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(&revoked, StatusCode::OK, "revoke compute identity");
    assert_eq!(revoked.body["status"], "revoked");
    assert!(revoked.body.get("token").is_none());

    let audit_listed = api(
        &app,
        Method::GET,
        format!("/api/labs/{}/compute-identities", fixture.lab_id),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &audit_listed,
        StatusCode::OK,
        "list durable compute identity audit rows",
    );
    assert_eq!(audit_listed.body["total"], 1);
    assert_eq!(audit_listed.body["identities"][0]["status"], "revoked");

    let active_after_revoke = api(
        &app,
        Method::GET,
        format!(
            "/api/labs/{}/compute-identities?active_only=true",
            fixture.lab_id
        ),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &active_after_revoke,
        StatusCode::OK,
        "exclude revoked compute identities from active list",
    );
    assert_eq!(active_after_revoke.body["total"], 0);
    assert_eq!(active_after_revoke.body["identities"], json!([]));

    let identity_state = athena_core_control_service::query_as_checked!(
        (String, bool),
        "SELECT status, revoked_at IS NOT NULL FROM compute_identities WHERE id = $1",
        identity_id
    )
    .fetch_one(&pool)
    .await
    .expect("revoked identity remains durable");
    assert_eq!(identity_state, ("revoked".to_owned(), true));
    let token_states = athena_core_control_service::query_as_checked!(
        (i64, i64),
        "SELECT count(*)::bigint, \
                count(*) FILTER (WHERE revoked_at IS NOT NULL)::bigint \
         FROM compute_identity_tokens WHERE compute_identity_id = $1",
        identity_id
    )
    .fetch_one(&pool)
    .await
    .expect("load identity token states");
    assert_eq!(token_states, (2, 2));
    let endpoint_states = athena_core_control_service::query_as_checked!(
        (i64, i64, i64),
        "SELECT count(*)::bigint, \
                count(*) FILTER (WHERE status = 'revoked')::bigint, \
                count(*) FILTER (WHERE connection_generation IS NOT NULL)::bigint \
         FROM compute_endpoints WHERE compute_identity_id = $1",
        identity_id
    )
    .fetch_one(&pool)
    .await
    .expect("load identity endpoint fleet");
    assert_eq!(endpoint_states, (2, 2, 2));
    let live_fleet_credentials: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoint_credentials credential \
         JOIN compute_endpoints endpoint ON endpoint.id = credential.compute_endpoint_id \
         WHERE endpoint.compute_identity_id = $1 AND credential.revoked_at IS NULL",
        identity_id
    )
    .fetch_one(&pool)
    .await
    .expect("count live fleet credentials");
    assert_eq!(live_fleet_credentials, 0);
    let fleet_endpoint_ids = vec![first_endpoint_id, second_endpoint_id];
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoints WHERE id = ANY($1)",
            &fleet_endpoint_ids
        )
        .fetch_one(&pool)
        .await
        .expect("revoked endpoint rows remain durable"),
        2
    );
    let revoked_credential =
        disconnect_endpoint(&app, first_endpoint_id, &first_access, first_generation).await;
    expect_status(
        &revoked_credential,
        StatusCode::UNAUTHORIZED,
        "endpoint access after identity fleet revoke",
    );
    let revoked_identity_token = api(
        &app,
        Method::POST,
        "/api/compute/enroll".to_owned(),
        Some(&rotated_token),
        Some(runner_enrollment("after-revoke", "docker")),
    )
    .await;
    expect_status(
        &revoked_identity_token,
        StatusCode::FORBIDDEN,
        "enrollment after identity revoke",
    );

    let peer_listed = api(
        &app,
        Method::GET,
        format!("/api/labs/{}/compute-identities", fixture.lab_id),
        Some(&fixture.member_token),
        None,
    )
    .await;
    expect_status(&peer_listed, StatusCode::OK, "private identity audit rows");
    assert_eq!(peer_listed.body["identities"], json!([]));
}

#[tokio::test]
async fn identity_ownership_is_independent_of_shared_pool_placement() {
    use athena_core_control_service::store::compute_identities::{
        hash_compute_identity_token, revoke_compute_identity, rotate_compute_identity_token,
    };
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    let shared = create_pool(&app, fixture.lab_id, &fixture.owner_token, "lab", "shared").await;
    let identities_path = format!("/api/labs/{}/compute-identities", fixture.lab_id);
    let request =
        json!({"compute_pool_id":shared["id"], "name":"runner", "allowed_backends":["docker"]});
    let first = api(
        &app,
        Method::POST,
        identities_path.clone(),
        Some(&fixture.owner_token),
        Some(request.clone()),
    )
    .await;
    let second = api(
        &app,
        Method::POST,
        identities_path.clone(),
        Some(&fixture.member_token),
        Some(request.clone()),
    )
    .await;
    expect_status(&first, StatusCode::CREATED, "admin's own user identity");
    expect_status(
        &second,
        StatusCode::CREATED,
        "peer identity with the same name and pool",
    );
    assert_eq!(first.body["owner_user_id"], json!(fixture.owner_id));
    assert_eq!(second.body["owner_user_id"], json!(fixture.member_id));
    assert_ne!(first.body["token"], second.body["token"]);
    let first_id = Uuid::parse_str(first.body["id"].as_str().unwrap()).unwrap();
    let second_id = Uuid::parse_str(second.body["id"].as_str().unwrap()).unwrap();
    for (token, target) in [
        (&fixture.owner_token, second_id),
        (&fixture.member_token, first_id),
    ] {
        let denied = api(
            &app,
            Method::POST,
            format!("{identities_path}/{target}/token"),
            Some(token),
            None,
        )
        .await;
        expect_status(
            &denied,
            StatusCode::NOT_FOUND,
            "no user can rotate another user's credential",
        );
    }
    // Enforce ownership at the durable boundary even without the HTTP adapter.
    let authorization = Default::default();
    assert!(rotate_compute_identity_token(
        &pool,
        &authorization,
        fixture.lab_id,
        fixture.owner_id,
        second_id,
        hash_compute_identity_token("forbidden")
    )
    .await
    .is_err());
    assert!(revoke_compute_identity(
        &pool,
        &authorization,
        fixture.lab_id,
        fixture.member_id,
        first_id
    )
    .await
    .is_err());

    let listed = api(
        &app,
        Method::GET,
        identities_path.clone(),
        Some(&fixture.member_token),
        None,
    )
    .await;
    expect_status(&listed, StatusCode::OK, "private identities");
    assert_eq!(listed.body["total"], 1);
    assert_eq!(listed.body["identities"][0]["id"], second.body["id"]);
    assert!(listed.body["identities"][0].get("token").is_none());
    let admin_list = api(
        &app,
        Method::GET,
        identities_path.clone(),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    assert_eq!(
        admin_list.body["total"], 1,
        "administration never reveals another user's identity"
    );
    assert_eq!(admin_list.body["identities"][0]["id"], first.body["id"]);
    assert_eq!(listed.body["permissions"]["can_create_identity"], true);

    let enrolled = api(
        &app,
        Method::POST,
        "/api/compute/enroll".into(),
        first.body["token"].as_str(),
        Some(runner_enrollment("shared-capacity", "docker")),
    )
    .await;
    expect_status(
        &enrolled,
        StatusCode::CREATED,
        "private identity contributes shared capacity",
    );
    for (token, owns_identity) in [(&fixture.owner_token, true), (&fixture.member_token, false)] {
        let summary = api(
            &app,
            Method::GET,
            format!("/api/v1/labs/{}/compute-summary", fixture.lab_id),
            Some(token),
            None,
        )
        .await;
        expect_status(&summary, StatusCode::OK, "shared capacity summary");
        let endpoint = summary.body["pools"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|pool| pool["endpoints"].as_array().unwrap())
            .find(|endpoint| endpoint["id"] == enrolled.body["endpoint"]["id"])
            .unwrap();
        if owns_identity {
            assert_eq!(endpoint["compute_identity_id"], first.body["id"]);
            assert_eq!(endpoint["compute_identity_name"], first.body["name"]);
        } else {
            assert!(endpoint["compute_identity_id"].is_null());
            assert!(endpoint["compute_identity_name"].is_null());
            assert!(!summary.body.to_string().contains(&first_id.to_string()));
        }
    }
    for field in ["owner_user_id", "owner_kind"] {
        let mut spoofed = request.clone();
        spoofed[field] = json!(fixture.member_id);
        let rejected = api(
            &app,
            Method::POST,
            identities_path.clone(),
            Some(&fixture.owner_token),
            Some(spoofed),
        )
        .await;
        assert!(
            !rejected.status.is_success(),
            "ownership cannot be supplied by a client"
        );
    }
    let revoked = api(
        &app,
        Method::DELETE,
        format!("{identities_path}/{second_id}"),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &revoked,
        StatusCode::NOT_FOUND,
        "administrators cannot address another user's private identity",
    );
    let revoked = api(
        &app,
        Method::DELETE,
        format!("{identities_path}/{second_id}"),
        Some(&fixture.member_token),
        None,
    )
    .await;
    expect_status(&revoked, StatusCode::OK, "owner revokes own identity");
}

#[tokio::test]
async fn identity_owner_access_loss_blocks_enrollment_and_existing_runtime_credentials() {
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    PgCoreControlStore::new(pool.clone())
        .update_lab_default_team_role(fixture.lab_id, fixture.owner_id, None)
        .await
        .unwrap();
    let app = app(&pool, RuntimePlaneState::default());
    let shared = create_pool(&app, fixture.lab_id, &fixture.member_token, "lab", "shared").await;
    let identities_path = format!("/api/labs/{}/compute-identities", fixture.lab_id);
    let created = api(
        &app,
        Method::POST,
        identities_path,
        Some(&fixture.member_token),
        Some(json!({"compute_pool_id":shared["id"],"allowed_backends":["docker"]})),
    )
    .await;
    expect_status(&created, StatusCode::CREATED, "create owned identity");
    let token = created.body["token"].as_str().unwrap();
    let enrolled = api(
        &app,
        Method::POST,
        "/api/compute/enroll".into(),
        Some(token),
        Some(runner_enrollment("owned", "docker")),
    )
    .await;
    expect_status(&enrolled, StatusCode::CREATED, "enroll owned endpoint");
    let store = PgCoreControlStore::new(pool.clone());
    let user_access = enrolled.body["runtime_auth"]["access_token"]
        .as_str()
        .unwrap();
    assert!(
        athena_control_api::auth::authenticate_compute_endpoint_token(&store, &auth(), user_access)
            .await
            .is_ok()
    );
    sqlx::query!(
        "UPDATE lab_members SET role = 'viewer' WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.member_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        athena_control_api::auth::authenticate_compute_endpoint_token(&store, &auth(), user_access)
            .await
            .is_err()
    );
    let user_identity_id = Uuid::parse_str(
        enrolled.body["endpoint"]["compute_identity_id"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert!(
        athena_core_control_service::store::compute_identities::require_identity_use(
            &pool,
            store.authorization(),
            user_identity_id
        )
        .await
        .is_err()
    );
    let refresh = api(
        &app,
        Method::POST,
        "/api/compute/auth/refresh".into(),
        None,
        Some(json!({"refresh_token":enrolled.body["runtime_auth"]["refresh_token"]})),
    )
    .await;
    expect_status(
        &refresh,
        StatusCode::UNAUTHORIZED,
        "user endpoint cannot refresh after losing compute access",
    );
    let denied = api(
        &app,
        Method::POST,
        "/api/compute/enroll".into(),
        Some(token),
        Some(runner_enrollment("denied", "docker")),
    )
    .await;
    expect_status(
        &denied,
        StatusCode::FORBIDDEN,
        "lost user authority blocks enrollment",
    );
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.member_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        athena_control_api::auth::authenticate_compute_endpoint_token(&store, &auth(), user_access)
            .await
            .is_err()
    );
    let denied = api(
        &app,
        Method::POST,
        "/api/compute/enroll".into(),
        Some(token),
        Some(runner_enrollment("removed-owner", "docker")),
    )
    .await;
    expect_status(
        &denied,
        StatusCode::FORBIDDEN,
        "removed membership blocks enrollment",
    );
}

#[tokio::test]
async fn interactive_endpoint_use_requires_current_owner_authority() {
    use athena_control_api::endpoint_transport::{
        new_response_waiters, EndpointSessionAuthority, PgEndpointSessionAuthority,
    };
    use athena_proto::runtime::endpoint::v1::{
        BackendCapability, EndpointRole, Hello, ResourceInventory, SessionFence,
    };
    let Some(pool) = connect().await else { return };
    for (scope, wire_scope) in [
        ("personal", "COMPUTE_POOL_SCOPE_PERSONAL"),
        ("lab", "COMPUTE_POOL_SCOPE_LAB"),
    ] {
        for loss in ["membership", "role", "inactive"] {
            let fixture = seed_lab(&pool).await;
            PgCoreControlStore::new(pool.clone())
                .update_lab_default_team_role(fixture.lab_id, fixture.owner_id, None)
                .await
                .unwrap();
            let runtime = RuntimePlaneState::default();
            let app = app(&pool, runtime.clone());
            create_pool(&app, fixture.lab_id, &fixture.member_token, scope, "owned").await;
            let mut input = runner_enrollment("interactive-owner", "docker");
            input["lab_id"] = json!(fixture.lab_id);
            input["pool_ref"] = json!({"scope": wire_scope, "name": "owned"});
            let enrolled = api(
                &app,
                Method::POST,
                "/api/compute/enroll".into(),
                Some(&fixture.member_token),
                Some(input),
            )
            .await;
            expect_status(&enrolled, StatusCode::CREATED, "interactive enrollment");
            assert!(enrolled.body["endpoint"]["compute_identity_id"].is_null());
            let endpoint_id =
                Uuid::parse_str(enrolled.body["endpoint"]["id"].as_str().unwrap()).unwrap();
            let access = enrolled.body["runtime_auth"]["access_token"]
                .as_str()
                .unwrap();
            let store = PgCoreControlStore::new(pool.clone());
            assert!(
                athena_control_api::auth::authenticate_compute_endpoint_token(
                    &store,
                    &auth(),
                    access
                )
                .await
                .is_ok()
            );
            let gateway = PgEndpointSessionAuthority::new(
                store.clone(),
                runtime,
                auth(),
                Default::default(),
                new_response_waiters(),
            );
            let principal = gateway.authenticate(access).await.unwrap();
            let backend = list_compute_endpoint_connection_backends(&pool, &[endpoint_id])
                .await
                .unwrap()
                .remove(0);
            let identity = gateway
                .adopt(
                    &principal,
                    &Hello {
                        compute_endpoint_id: endpoint_id.to_string(),
                        machine_id: "machine-interactive-owner".into(),
                        connection_generation: enrolled.body["endpoint"]["connection_generation"]
                            .as_u64()
                            .unwrap(),
                        role: EndpointRole::Runner as i32,
                        protocol_revision:
                            athena_proto::transport::CURRENT_ENDPOINT_PROTOCOL_REVISION as i32,
                        backend: Some(BackendCapability {
                            compute_endpoint_backend_id: backend.id.to_string(),
                            backend: athena_proto::execution::v1::ExecutionBackend::Docker as i32,
                            lane_limit: None,
                            resources: Some(ResourceInventory {
                                cpu_millis: 2000,
                                memory_bytes: 1024 * 1024 * 1024,
                                ..Default::default()
                            }),
                        }),
                        ..Default::default()
                    },
                    Uuid::new_v4(),
                )
                .await
                .unwrap();
            let fence = SessionFence {
                compute_endpoint_id: endpoint_id.to_string(),
                connection_generation: identity.connection_generation,
                transport_session_id: identity.transport_session_id.to_string(),
            };
            gateway.verify(&identity, &fence).await.unwrap();
            match loss {
                "membership" => {
                    sqlx::query!(
                        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
                        fixture.lab_id,
                        fixture.member_id
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                "role" => {
                    sqlx::query!(
                        "UPDATE lab_members SET role = 'viewer' WHERE lab_id = $1 AND user_id = $2",
                        fixture.lab_id,
                        fixture.member_id
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                "inactive" => {
                    sqlx::query!(
                        "UPDATE users SET is_active = false WHERE id = $1",
                        fixture.member_id
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                _ => unreachable!(),
            }
            assert!(
                athena_control_api::auth::authenticate_compute_endpoint_token(
                    &store,
                    &auth(),
                    access
                )
                .await
                .is_err(),
                "{scope} endpoint must reject access after {loss}"
            );
            assert_eq!(
                gateway.verify(&identity, &fence).await.unwrap_err().code(),
                tonic::Code::PermissionDenied,
                "existing live session must lose authority after {loss}"
            );
            // The live gateway and dispatch admission use this same store boundary.
            assert!(
                athena_core_control_service::store::compute_endpoints::require_endpoint_use(
                    &pool,
                    store.authorization(),
                    endpoint_id
                )
                .await
                .is_err()
            );
            let refreshed = api(
                &app,
                Method::POST,
                "/api/compute/auth/refresh".into(),
                None,
                Some(json!({"refresh_token": enrolled.body["runtime_auth"]["refresh_token"]})),
            )
            .await;
            expect_status(
                &refreshed,
                StatusCode::UNAUTHORIZED,
                "refresh after owner access loss",
            );
        }
    }
}

#[tokio::test]
async fn pool_retirement_drains_identity_endpoints_without_requiring_private_credential_revocation()
{
    let Some(pool) = connect().await else { return };
    let fixture = seed_lab(&pool).await;
    let app = app(&pool, RuntimePlaneState::default());
    let shared = create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "lab",
        "retire-private",
    )
    .await;
    let path = format!(
        "/api/labs/{}/compute-pools/{}",
        fixture.lab_id,
        shared["id"].as_str().unwrap()
    );
    let created = api(
        &app,
        Method::POST,
        format!("/api/labs/{}/compute-identities", fixture.lab_id),
        Some(&fixture.member_token),
        Some(json!({"compute_pool_id":shared["id"], "allowed_backends":["docker"]})),
    )
    .await;
    expect_status(&created, StatusCode::CREATED, "member's private credential");
    let token = created.body["token"].as_str().unwrap();
    let enrolled = api(
        &app,
        Method::POST,
        "/api/compute/enroll".into(),
        Some(token),
        Some(runner_enrollment("private-capacity", "docker")),
    )
    .await;
    expect_status(&enrolled, StatusCode::CREATED, "identity endpoint");
    let blocked = api(
        &app,
        Method::GET,
        format!("{path}/retirement-readiness"),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    assert_eq!(blocked.body["active_endpoint_count"], 1);
    assert_eq!(blocked.body["can_retire"], false);
    assert!(blocked.body.get("active_identity_count").is_none());
    assert!(blocked.body.get("active_direct_endpoint_count").is_none());
    let rejected = api(
        &app,
        Method::DELETE,
        path.clone(),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    expect_status(
        &rejected,
        StatusCode::CONFLICT,
        "live identity endpoint blocks retirement",
    );
    let endpoint_id = Uuid::parse_str(enrolled.body["endpoint"]["id"].as_str().unwrap()).unwrap();
    let access = enrolled.body["runtime_auth"]["access_token"]
        .as_str()
        .unwrap();
    let disconnected = disconnect_endpoint(
        &app,
        endpoint_id,
        access,
        enrolled.body["endpoint"]["connection_generation"]
            .as_i64()
            .unwrap(),
    )
    .await;
    expect_status(&disconnected, StatusCode::OK, "drain identity endpoint");
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.member_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let ready = api(
        &app,
        Method::GET,
        format!("{path}/retirement-readiness"),
        Some(&fixture.owner_token),
        None,
    )
    .await;
    assert_eq!(
        ready.body["can_retire"], true,
        "departed owner's idle credential cannot strand pool"
    );
    let retired = api(&app, Method::DELETE, path, Some(&fixture.owner_token), None).await;
    expect_status(
        &retired,
        StatusCode::NO_CONTENT,
        "retire pool without accessing private identities",
    );
    // Even if the owner returns, pool retirement permanently fences the old credentials.
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        fixture.lab_id,
        fixture.member_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let denied = api(
        &app,
        Method::POST,
        "/api/compute/enroll".into(),
        Some(token),
        Some(runner_enrollment("retired-capacity", "docker")),
    )
    .await;
    expect_status(
        &denied,
        StatusCode::FORBIDDEN,
        "retired pool denies enrollment",
    );
    let refresh = api(
        &app,
        Method::POST,
        "/api/compute/auth/refresh".into(),
        None,
        Some(json!({"refresh_token":enrolled.body["runtime_auth"]["refresh_token"]})),
    )
    .await;
    expect_status(
        &refresh,
        StatusCode::UNAUTHORIZED,
        "retired pool denies refresh",
    );
    let store = PgCoreControlStore::new(pool.clone());
    assert!(
        athena_control_api::auth::authenticate_compute_endpoint_token(&store, &auth(), access)
            .await
            .is_err()
    );
    let replacement = create_pool(
        &app,
        fixture.lab_id,
        &fixture.owner_token,
        "lab",
        "retire-private",
    )
    .await;
    assert_ne!(
        replacement["id"], shared["id"],
        "name reuse never revives the old pool"
    );
}
