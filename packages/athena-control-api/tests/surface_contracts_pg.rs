//! PostgreSQL-backed contracts for destructive browser surface operations.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::{auth::AuthConfig, events, gates, runs_browser};
use athena_core_control::{cross_repo::CodeRef, workflow_model::executable_test_support as xt};
use athena_core_control_service::store::PgCoreControlStore;
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{body::Body, http::Request};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tower::ServiceExt;
use uuid::Uuid;

#[test]
fn session_lifecycle_routes_do_not_own_durable_lifecycle_dml() {
    let transcript_routes = include_str!("../src/sessions_read/transcripts.rs");
    let archive_route = include_str!("../src/session_attachments/session_delete.rs");
    let forbidden = [
        "UPDATE session_transcripts",
        "INSERT INTO session_transcripts",
        "UPDATE session_directives",
        "UPDATE athena_sessions",
        "UPDATE session_attachments",
        "UPDATE context_materialization_bindings",
        "DELETE FROM runs",
    ];
    for sql in forbidden {
        assert!(
            !transcript_routes.contains(sql),
            "transcript route regained durable lifecycle DML: {sql}"
        );
        assert!(
            !archive_route.contains(sql),
            "session archive route regained durable lifecycle DML: {sql}"
        );
    }
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

struct Seed {
    user_id: Uuid,
    team_id: Uuid,
    lab_id: Uuid,
    run_id: Uuid,
}

async fn seed_run(pool: &PgPool) -> Seed {
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let experiment_id = Uuid::new_v4();
    let run_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("surface-{user_id}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'surface', $2, now())",
        team_id,
        format!("surface-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'surface', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("surface-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES (gen_random_uuid(), $1, $2, 'editor', now())",
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("lab member");
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url, created_at) \
         VALUES ($1, $2, 'surface', $3, now())",
        workspace_id,
        lab_id,
        format!("https://example.com/{workspace_id}.git")
    )
    .execute(pool)
    .await
    .expect("workspace");
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan, created_by) \
         VALUES ($1, $2, 'surface', 'active', '{}'::jsonb, $3)",
        experiment_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("experiment");
    let launch_source = serde_json::json!({
        "kind": "published_ref",
        "repo_id": "example.com/surface",
        "repo_url": "https://example.com/surface.git",
        "requested_ref": {"kind": "commit", "commit_sha": "abc123"},
        "commit_sha": "abc123"
    });
    sqlx::query!(
        "INSERT INTO runs \
             (id, lab_id, experiment_id, principal_user_id, launch_source, name, \
              run_number, workflow_key, status, created_at) \
         VALUES ($1, $2, $3, $4, $5, 'surface', 1, 'workflow', 'created', now())",
        run_id,
        lab_id,
        experiment_id,
        user_id,
        launch_source
    )
    .execute(pool)
    .await
    .expect("run");
    sqlx::query!("INSERT INTO run_event_heads (run_id) VALUES ($1)", run_id)
        .execute(pool)
        .await
        .expect("run event head");
    sqlx::query!("INSERT INTO run_policy_state (run_id) VALUES ($1)", run_id)
        .execute(pool)
        .await
        .expect("run policy state");
    let mut compiled_plan = xt::workflow(Default::default());
    compiled_plan.root_code_ref =
        CodeRef::try_new("https://example.com/surface.git", "abc123").expect("code reference");
    let compiled_plan =
        serde_json::to_value(compiled_plan).expect("compiled execution plan payload");
    sqlx::query!(
        "INSERT INTO compiled_execution_plans (id, run_id, workflow_key, payload) \
         VALUES ($1, $2, 'workflow', $3)",
        Uuid::new_v4(),
        run_id,
        compiled_plan
    )
    .execute(pool)
    .await
    .expect("compiled execution plan");
    Seed {
        user_id,
        team_id,
        lab_id,
        run_id,
    }
}

async fn token(pool: &PgPool, user_id: Uuid) -> String {
    athena_control_api::auth_routes::issue_browser_session(pool, &AuthConfig::default(), user_id)
        .await
        .expect("browser session")
        .0
}

#[tokio::test]
async fn bulk_delete_rejects_everything_before_deleting_any_run() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "surface-contract-secret");
    let seed = seed_run(&pool).await;
    let access_token = token(&pool, seed.user_id).await;
    let router = runs_browser::bulk_routes(
        PgCoreControlStore::new(pool.clone()),
        AuthConfig::default(),
        RuntimePlaneState::default(),
    );
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/runs/bulk-delete")
                .header("authorization", format!("Bearer {access_token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"run_ids": [seed.run_id, "not-a-uuid"]}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("response");
    assert_eq!(
        response.status(),
        axum::http::StatusCode::UNPROCESSABLE_ENTITY
    );
    assert!(sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1) AS \"value!\"",
        seed.run_id
    )
    .fetch_one(&pool)
    .await
    .unwrap());
}

#[tokio::test]
async fn gate_retirement_is_exactly_204_no_content() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "surface-contract-secret");
    let seed = seed_run(&pool).await;
    let access_token = token(&pool, seed.user_id).await;
    let store = PgCoreControlStore::new(pool.clone());
    let router = gates::routes(
        store.clone(),
        AuthConfig::default(),
        None,
        Default::default(),
    );
    let created = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/runs/{}/overlay/gates", seed.run_id))
                .header("authorization", format!("Bearer {access_token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "idempotency_key": Uuid::new_v4().to_string(),
                        "name": "review",
                        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
                        "actions": [{"pause": {}}],
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("create response");
    assert_eq!(created.status(), axum::http::StatusCode::CREATED);
    let created: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(created.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let gate_id = created["id"].as_str().unwrap();
    loop {
        let outcome = store
            .evaluate_next_policy_batch(512)
            .await
            .expect("evaluate gate-create audit event")
            .expect("gate-create audit event is pending");
        if outcome.run_id == seed.run_id {
            break;
        }
    }

    let response = router
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!(
                    "/api/v1/runs/{}/overlay/gates/{gate_id}",
                    seed.run_id
                ))
                .header("authorization", format!("Bearer {access_token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "idempotency_key": Uuid::new_v4().to_string(),
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), axum::http::StatusCode::NO_CONTENT);
    assert!(axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT retired_from_sequence FROM gates WHERE id = $1",
            Uuid::parse_str(gate_id).unwrap()
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        Some(3)
    );
    assert!(sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM gates WHERE id = $1) AS \"value!\"",
        Uuid::parse_str(gate_id).unwrap()
    )
    .fetch_one(&pool)
    .await
    .unwrap());
}

#[tokio::test]
async fn gate_predicates_are_validated_before_write_and_stored_canonically() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "surface-contract-secret");
    let seed = seed_run(&pool).await;
    let access_token = token(&pool, seed.user_id).await;
    let router = gates::routes(
        PgCoreControlStore::new(pool.clone()),
        AuthConfig::default(),
        None,
        Default::default(),
    );

    let invalid_predicates = [
        serde_json::json!({
            "metricThreshold": {"metricName": "loss", "operator": "METRIC_COMPARISON_OPERATOR_LESS_THAN",
                "threshold": "invalid-number"}
        }),
        serde_json::json!({
            "compound": {"operator": "COMPOUND_OPERATOR_AND", "predicates": [{
                "attemptStatus": {"node": "review", "status": "ATTEMPT_STATUS_SUCCEEDED", "unexpected": true}
            }]}
        }),
    ];
    for (index, predicate) in invalid_predicates.into_iter().enumerate() {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/runs/{}/overlay/gates", seed.run_id))
                    .header("authorization", format!("Bearer {access_token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "idempotency_key": Uuid::new_v4().to_string(),
                            "name": format!("invalid-{index}"),
                            "predicate": predicate,
                            "actions": [{"pause": {}}]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .expect("response");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::UNPROCESSABLE_ENTITY
        );
    }
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT count(*) AS \"value!\" FROM gates WHERE run_id = $1",
            seed.run_id
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );

    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/runs/{}/overlay/gates", seed.run_id))
                .header("authorization", format!("Bearer {access_token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "idempotency_key": Uuid::new_v4().to_string(),
                        "name": "canonical",
                        "predicate": {"attemptStatus": {"node": "review", "status": "ATTEMPT_STATUS_SUCCEEDED"}},
                        "actions": [{"pause": {}}]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), axum::http::StatusCode::CREATED);
    let stored = sqlx::query_scalar!(
        "SELECT predicate FROM gates \
         WHERE run_id = $1 AND name = 'canonical'",
        seed.run_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        serde_json::json!({
            "type": "attempt_status",
            "node": "review",
            "status": "succeeded"
        })
    );
}

#[tokio::test]
async fn scoped_lab_api_keys_enforced_across_rest_run_event_and_gate_routes() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "surface-contract-secret");
    let seed = seed_run(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());

    // Promote user to admin on lab A and seed a second lab B where the same user is also admin.
    sqlx::query!(
        "UPDATE lab_members SET role = 'admin' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .execute(&pool)
    .await
    .expect("promote seed user to admin");
    let other_lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'surface-other', $4, 'main', now())",
        other_lab_id,
        seed.user_id,
        seed.team_id,
        format!("surface-other-{other_lab_id}"),
    )
    .execute(&pool)
    .await
    .expect("seed other lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES (gen_random_uuid(), $1, $2, 'admin', now())",
        other_lab_id,
        seed.user_id,
    )
    .execute(&pool)
    .await
    .expect("seed other lab admin");

    let viewer_key = store
        .create_lab_credential(
            seed.lab_id,
            seed.user_id,
            athena_core_control::ApiCredentialKind::LabApiKey,
            "Surface Viewer Key",
            athena_core_control::LabRoleRef::built_in(athena_core_control::LabRole::Viewer),
            None,
        )
        .await
        .expect("create viewer lab key");
    let other_lab_editor_key = store
        .create_lab_credential(
            other_lab_id,
            seed.user_id,
            athena_core_control::ApiCredentialKind::LabApiKey,
            "Surface Other Lab Editor Key",
            athena_core_control::LabRoleRef::built_in(athena_core_control::LabRole::Editor),
            None,
        )
        .await
        .expect("create other-lab editor key");

    let auth = AuthConfig::default();
    let run_read_router =
        runs_browser::read_routes(store.clone(), auth.clone(), RuntimePlaneState::default());
    let run_command_router =
        runs_browser::lifecycle_routes(store.clone(), auth.clone(), RuntimePlaneState::default());
    let run_tail_router = runs_browser::command_tail_routes(
        store.clone(),
        auth.clone(),
        RuntimePlaneState::default(),
    );
    let events_router = events::routes(store.clone(), auth.clone());
    let gates_router = gates::routes(store.clone(), auth, None, Default::default());

    // Viewer key on lab A: reads succeed, mutations fail with 403 Forbidden.
    let get_run_ok = run_read_router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/v1/runs/{}", seed.run_id))
                .header("authorization", format!("Bearer {}", viewer_key.token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("viewer get_run");
    assert_eq!(get_run_ok.status(), axum::http::StatusCode::OK);

    let progress_ok = events_router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v1/events/progress/latest?run_id={}",
                    seed.run_id
                ))
                .header("authorization", format!("Bearer {}", viewer_key.token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("viewer latest_progress");
    assert_eq!(progress_ok.status(), axum::http::StatusCode::OK);

    let list_gates_ok = gates_router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/v1/runs/{}/overlay/gates", seed.run_id))
                .header("authorization", format!("Bearer {}", viewer_key.token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("viewer list_gates");
    assert_eq!(list_gates_ok.status(), axum::http::StatusCode::OK);

    let pause_denied = run_command_router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/runs/{}/pause", seed.run_id))
                .header("authorization", format!("Bearer {}", viewer_key.token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("viewer pause_run");
    assert_eq!(pause_denied.status(), axum::http::StatusCode::FORBIDDEN);

    let fail_denied = run_tail_router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/runs/{}/fail", seed.run_id))
                .header("authorization", format!("Bearer {}", viewer_key.token))
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .expect("viewer fail_run");
    assert_eq!(fail_denied.status(), axum::http::StatusCode::FORBIDDEN);

    let gate_create_denied = gates_router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/runs/{}/overlay/gates", seed.run_id))
                .header("authorization", format!("Bearer {}", viewer_key.token))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "idempotency_key": Uuid::new_v4().to_string(),
                        "name": "viewer-denied",
                        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
                        "actions": [{"pause": {}}],
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("viewer create_gate");
    assert_eq!(
        gate_create_denied.status(),
        axum::http::StatusCode::FORBIDDEN
    );

    // Cross-lab Editor key (bound to lab B, same admin creator): denied on lab A across all 3 surfaces.
    let cross_run_read = run_read_router
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/v1/runs/{}", seed.run_id))
                .header(
                    "authorization",
                    format!("Bearer {}", other_lab_editor_key.token),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("cross-lab get_run");
    assert_eq!(cross_run_read.status(), axum::http::StatusCode::FORBIDDEN);

    let cross_run_fail = run_tail_router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/runs/{}/fail", seed.run_id))
                .header(
                    "authorization",
                    format!("Bearer {}", other_lab_editor_key.token),
                )
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .expect("cross-lab fail_run");
    assert_eq!(cross_run_fail.status(), axum::http::StatusCode::FORBIDDEN);

    let cross_events = events_router
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v1/events/progress/latest?run_id={}",
                    seed.run_id
                ))
                .header(
                    "authorization",
                    format!("Bearer {}", other_lab_editor_key.token),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("cross-lab latest_progress");
    assert_eq!(cross_events.status(), axum::http::StatusCode::FORBIDDEN);

    let cross_gates_read = gates_router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/v1/runs/{}/overlay/gates", seed.run_id))
                .header(
                    "authorization",
                    format!("Bearer {}", other_lab_editor_key.token),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("cross-lab list_gates");
    assert_eq!(cross_gates_read.status(), axum::http::StatusCode::FORBIDDEN);

    let cross_gates_write = gates_router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/runs/{}/overlay/gates", seed.run_id))
                .header(
                    "authorization",
                    format!("Bearer {}", other_lab_editor_key.token),
                )
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "idempotency_key": Uuid::new_v4().to_string(),
                        "name": "cross-lab-denied",
                        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
                        "actions": [{"pause": {}}],
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("cross-lab create_gate");
    assert_eq!(
        cross_gates_write.status(),
        axum::http::StatusCode::FORBIDDEN
    );
}
