use athena_core_control::workflow_model::executable_test_support as xt;
use athena_core_control::{AttemptStatus, PublishedRefSelector, RunLaunchSource, RunStatus};
use athena_core_control_service::store::{
    AttemptProjectionRow, ExecutionOutputOwner, ExecutionOutputProjectionRow, PgCoreControlStore,
    RunBrowserProjectionRow,
};
use axum::{
    body::{to_bytes, Body},
    http::{header::AUTHORIZATION, Request, StatusCode},
};
use chrono::{DateTime, Utc};
use jsonwebtoken::{encode, EncodingKey, Header};
use serde::Serialize;
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;
use uuid::Uuid;

use crate::auth::AuthConfig;
use crate::runs_browser::projections::browser_run_attempts_response;

use super::{responses::browser_run_node_artifacts_response, routes};

fn test_routes(store: PgCoreControlStore) -> axum::Router {
    routes(
        store,
        AuthConfig::default(),
        crate::data_plane::DataPlaneState::default(),
    )
}

#[derive(Serialize)]
struct TestClaims {
    sub: String,
    #[serde(rename = "type")]
    token_type: String,
    exp: usize,
}

fn test_auth(user_id: Uuid) -> String {
    let claims = TestClaims {
        sub: user_id.to_string(),
        token_type: "access".to_string(),
        exp: 4_102_444_800,
    };
    format!(
        "Bearer {}",
        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(b"dev-secret-key-change-in-production"),
        )
        .expect("token")
    )
}

#[tokio::test]
async fn product_run_diagnostic_routes_are_rust_control_api_owned() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let router = test_routes(PgCoreControlStore::new(pool));
    let _ = router;
}

#[tokio::test]
async fn product_run_diagnostic_routes_reject_missing_auth_before_store_work() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let response = test_routes(PgCoreControlStore::new(pool))
        .oneshot(
            Request::builder()
                .uri("/api/runs/11111111-2222-3333-4444-555555555555/debug")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn product_run_diagnostic_routes_validate_path_before_auth_db_lookup() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let response = test_routes(PgCoreControlStore::new(pool))
        .oneshot(
            Request::builder()
                .uri("/api/runs/not-a-uuid/debug")
                .header(AUTHORIZATION, test_auth(Uuid::new_v4()))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(value["failure"]["message"], "run_id must be a UUID");
}

#[tokio::test]
async fn attempt_io_route_validates_exact_attempt_identity_before_store_work() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let response = test_routes(PgCoreControlStore::new(pool))
        .oneshot(
            Request::builder()
                .uri("/api/runs/11111111-2222-3333-4444-555555555555/attempts/not-a-uuid/io")
                .header(AUTHORIZATION, test_auth(Uuid::new_v4()))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(value["failure"]["message"], "attempt_id must be a UUID");
}

#[tokio::test]
async fn attempt_io_route_requires_a_viewer_before_store_projection() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let response = test_routes(PgCoreControlStore::new(pool))
        .oneshot(
            Request::builder()
                .uri(
                    "/api/runs/11111111-2222-3333-4444-555555555555/attempts/aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee/io",
                )
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[test]
fn browser_run_node_artifacts_response_shape_is_owned_in_control_api() {
    let run_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let lab_id = Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap();
    let artifact_id = Uuid::parse_str("33333333-2222-3333-4444-555555555555").unwrap();
    let output_id = Uuid::parse_str("44444444-2222-3333-4444-555555555555").unwrap();
    let attempt_id = Uuid::parse_str("aaaaaaaa-2222-3333-4444-555555555555").unwrap();
    let principal_user_id = Uuid::parse_str("55555555-2222-3333-4444-555555555555").unwrap();
    let created_at = DateTime::parse_from_rfc3339("2026-06-26T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let attempt = AttemptProjectionRow {
        execution_attempt_id: attempt_id,
        run_id,
        node_id: "train".to_string(),
        parent_node_id: None,
        parent_attempt_id: None,
        runtime_call_id: None,
        attempt_number: 1,
        status: AttemptStatus::Succeeded,
        resolution: Some("computed".to_string()),
        materialized_node: None,
        error_message: None,
        started_at: None,
        completed_at: Some(created_at),
        created_at: Some(created_at),
        dispatch_id: None,
        claimed_connection_generation: None,
        execution_backend: Some(athena_core_control::discovery_model::ExecutionBackend::Process),
        workspace_id: None,
        compute_pool_id: None,
        compute_endpoint_id: None,
        compute_endpoint_backend_id: None,
        effective_cache_key: None,
        pending_expansion: None,
        expansion_state: None,
        source_run_id: None,
        node_inputs: None,
        placement_failures: Some(serde_json::json!([])),
        enqueued_at: None,
        queue_expires_at: None,
        queue_timeout_seconds: Some(60),
        priority: Some(0),
        claimed_at: None,
        lease_expires_at: None,
        system_retry_count: Some(0),
        block_retry_count: Some(0),
        system_retry_limit: Some(0),
        block_retry_limit: Some(0),
        backend_handle: None,
        resource_allocation: None,
        last_observed_at: None,
        node_config: None,
        node_environment: None,
        input_artifact_ids: Vec::new(),
        placement_backends: Vec::new(),
        max_execution_seconds: None,
        runner_reconnect_grace_seconds: None,
        unschedulable_timeout_seconds: None,
    };
    let projection = RunBrowserProjectionRow {
        overview: athena_core_control_service::store::RunOverviewProjectionRow {
            summary: athena_core_control_service::store::RunSummaryProjectionRow {
                run_id,
                lab_id,
                principal_user_id: Some(principal_user_id),
                principal_display_name: None,
                launch_source: RunLaunchSource::PublishedRef {
                    repo_id: "example.com/repo".to_string(),
                    repo_url: "https://example.com/repo.git".to_string(),
                    requested_ref: PublishedRefSelector::Commit {
                        commit_sha: "abc123".to_string(),
                    },
                    commit_sha: "abc123".to_string(),
                },
                launch_session_id: None,
                name: Some("diagnostic run".to_string()),
                run_number: 1,
                workflow_key: "workflow".to_string(),
                status: RunStatus::Running,
                started_at: None,
                completed_at: None,
                failure: None,
                created_at,
                node_count: Some(0),
                has_held_nodes: false,
                has_pause_gate: false,
                latest_attempt_statuses: vec![attempt.status],
            },
            held_nodes: None,
            pause_gate: None,
            pause_review_id: None,
            pause_input_schema: None,
            placement: None,
            attempts: vec![
                athena_core_control_service::store::RunOverviewAttemptRow::from(&attempt),
            ],
        },
        plan: athena_core_control_service::store::RunInspectionPlan {
            execution_plan_id: Some(Uuid::new_v4()),
            compiled_plan: Some(xt::workflow(Default::default())),
        },
        experiment_id: Uuid::new_v4(),
        attempts: vec![attempt.clone()],
        latest_attempts: vec![attempt],
        outputs: vec![ExecutionOutputProjectionRow {
            execution_output_id: output_id,
            owner: ExecutionOutputOwner::Attempt(attempt_id),
            lab_id,
            run_id,
            node_id: "train".to_string(),
            output_name: "model".to_string(),
            resolution_origin: "computed".to_string(),
            effective_cache_key: None,
            output_generation_id: Uuid::new_v4(),
            value: athena_core_control::logical_value::LogicalValue::ArtifactRef(
                athena_core_control::logical_value::ArtifactRef {
                    artifact_id: artifact_id.to_string(),
                    name: Some("model".into()),
                    external_uri: None,
                    content: None,
                },
            ),
            references: vec![
                athena_core_control_service::store::ExecutionOutputReferenceRow {
                    path: String::new(),
                    artifact_id: Some(artifact_id),
                    content_hash: None,
                },
            ],
            name: Some("model".to_string()),
            tags: serde_json::json!({}),
            metadata: serde_json::json!({}),
            source_execution_output_id: None,
            code_sha: None,
            deleted_at: None,
            deleted_reason: None,
            created_at,
        }],
        compute_pool_names_by_id: Default::default(),
        compute_endpoint_names_by_id: Default::default(),
    };
    let response = browser_run_node_artifacts_response(projection.clone(), "train");
    assert_eq!(
        response.artifacts.get("model").map(String::as_str),
        Some(artifact_id.to_string().as_str())
    );

    for status in [RunStatus::Preparing, RunStatus::Failed] {
        let mut planless = projection.clone();
        planless.overview.summary.status = status;
        planless.overview.summary.node_count = None;
        planless.overview.summary.latest_attempt_statuses.clear();
        planless.overview.attempts.clear();
        planless.plan.execution_plan_id = None;
        planless.plan.compiled_plan = None;
        planless.attempts.clear();
        planless.latest_attempts.clear();
        let debug = serde_json::to_value(super::responses::browser_run_debug_response(
            planless.clone().try_into().unwrap(),
        ))
        .expect("serialize planless diagnostics");
        assert_eq!(
            debug["status"],
            athena_core_control::run_status_wire(status)
        );
        assert_eq!(debug["attempts"], serde_json::json!([]));
        assert!(browser_run_attempts_response(planless.try_into().unwrap()).is_empty());
    }

    let mut terminal_history = projection;
    terminal_history.overview.summary.status = RunStatus::Succeeded;
    terminal_history.overview.summary.principal_user_id = None;
    let debug = serde_json::to_value(super::responses::browser_run_debug_response(
        terminal_history.try_into().unwrap(),
    ))
    .expect("serialize terminal history diagnostics");
    assert_eq!(debug["status"], "succeeded");
}

#[tokio::test]
async fn scoped_debug_read_matches_full_response_and_preserves_access_denial() {
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let old = fixture
        .store
        .get_run_browser_inspection(fixture.run_id)
        .await
        .unwrap();
    let expected = serde_json::to_value(super::responses::browser_run_debug_response(
        old.try_into().unwrap(),
    ))
    .unwrap();
    let router = test_routes(fixture.store.clone());
    let uri = format!("/api/runs/{}/debug", fixture.run_id);
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(&uri)
                .header(AUTHORIZATION, test_auth(fixture.user_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let actual: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(actual, expected);
    crate::test_support::require_explicit_lab_membership(
        fixture.store.pool(),
        fixture.lab_id,
        fixture.user_id,
    )
    .await;
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.user_id
    )
    .execute(fixture.store.pool())
    .await
    .unwrap();
    let response = router
        .oneshot(
            Request::builder()
                .uri(&uri)
                .header(AUTHORIZATION, test_auth(fixture.user_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}
