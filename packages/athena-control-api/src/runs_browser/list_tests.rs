use super::*;
use axum::{
    body::{to_bytes, Body},
    http::Request,
};
use tower::ServiceExt;

#[tokio::test]
async fn browser_and_agent_lists_share_filtered_authorized_summaries() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .unwrap();
    let viewer = Uuid::new_v4();
    let peer = Uuid::new_v4();
    for user in [viewer, peer] {
        crate::test_support::seed_user_with_personal_team(
            &pool,
            user,
            format!("{user}@example.test"),
        )
        .await;
    }
    sqlx::query!("UPDATE users SET display_name = 'JJ' WHERE id = $1", peer)
        .execute(&pool)
        .await
        .unwrap();
    let team = sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", viewer)
        .fetch_one(&pool)
        .await
        .unwrap();
    let labs = [Uuid::new_v4(), Uuid::new_v4()];
    let sessions = [Uuid::new_v4(), Uuid::new_v4()];
    let mut expected = Uuid::nil();
    for (index, lab) in labs.iter().enumerate() {
        sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'List test', $4, 'main')", lab, viewer, team, format!("list-{lab}")).execute(&pool).await.unwrap();
        if index == 0 {
            sqlx::query!(
                "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'viewer')",
                Uuid::new_v4(),
                lab,
                viewer
            )
            .execute(&pool)
            .await
            .unwrap();
        }
        let session = sessions[index];
        sqlx::query!("INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd) VALUES ($1, $2, $3, 'List test', 0, 0, 0, 0)", session, lab, viewer).execute(&pool).await.unwrap();
        let experiment = Uuid::new_v4();
        sqlx::query!("INSERT INTO experiments (id, lab_id, name, status, plan, created_by) VALUES ($1, $2, 'List test', 'active', '{}'::jsonb, $3)", experiment, lab, viewer).execute(&pool).await.unwrap();
        for (number, principal) in [(1, peer), (2, viewer)] {
            let run = Uuid::new_v4();
            if index == 0 && number == 1 {
                expected = run;
            }
            let source = json!({"kind":"published_ref", "repo_id":"example.test/list", "repo_url":"https://example.test/list.git", "requested_ref":{"kind":"branch","branch_name":"main"}, "commit_sha":"a".repeat(40)});
            sqlx::query!("INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, launch_session_id, launch_transcript_id, run_number, workflow_key, status) VALUES ($1, $2, $3, $4, $5, $6, NULL, $7, 'workflow', 'preparing')", run, lab, experiment, principal, source, session, number).execute(&pool).await.unwrap();
        }
    }
    for lab in labs {
        PgCoreControlStore::new(pool.clone())
            .update_lab_default_team_role(lab, viewer, None)
            .await
            .unwrap();
    }
    sqlx::query!(
        "UPDATE team_members SET role = 'member' WHERE team_id = $1 AND user_id = $2",
        team,
        viewer
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = PgCoreControlStore::new(pool);
    let state = RunsBrowserState {
        store: store.clone(),
        runtime: RuntimePlaneState::default(),
    };
    let claims = json!({"sub":viewer.to_string(),"type":"access","exp":4102444800u64});
    let token = jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(b"dev-secret-key-change-in-production"),
    )
    .unwrap();
    let router = list_routes(store, AuthConfig::default(), state.runtime.clone());
    let uri = format!(
        "/api/v1/labs/{}/runs?principal_user_id={peer}&status=preparing&limit=1",
        labs[0]
    );
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .header("Authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let browser: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    // MCP lab scope and the in-app session scope reach this same application path.
    for session in [None, Some(sessions[0])] {
        let tool = session_tool_list_runs(
            &state,
            labs[0],
            session,
            viewer,
            &json!({"principal_user_id":peer,"statuses":["preparing"],"limit":1}),
        )
        .await
        .unwrap();
        assert_eq!(tool, browser);
        athena_core_control::validate_session_tool_output("athena_run_get", &tool).unwrap();
    }
    assert_eq!(browser["runs"][0]["id"], json!(expected));
    assert_eq!(browser["runs"][0]["principal_display_name"], "JJ");
    assert_eq!(browser["total"], 1);
    assert_eq!(browser["has_more"], false);
    let empty = session_tool_list_runs(
        &state,
        labs[0],
        None,
        viewer,
        &json!({"principal_user_id":peer,"offset":1}),
    )
    .await
    .unwrap();
    assert_eq!(empty["total"], 1);
    assert_eq!(empty["runs"], json!([]));
    assert!(
        session_tool_list_runs(&state, labs[1], None, viewer, &json!({}))
            .await
            .is_err()
    );
    assert!(
        session_tool_list_runs(&state, labs[0], Some(sessions[1]), viewer, &json!({}))
            .await
            .is_err()
    );
    let response = router
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/labs/{}/runs", labs[1]))
                .header("Authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn scoped_browser_detail_and_inspection_match_full_documents() {
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let old = fixture
        .store
        .get_run_browser_inspection(fixture.run_id)
        .await
        .unwrap();
    let graph = graph_from_plan(old.plan.compiled_plan.as_ref()).unwrap();
    let mut expected_detail =
        serde_json::to_value(browser_run_detail_base_response(old.clone())).unwrap();
    expected_detail["graph"] = graph.clone();
    expected_detail["attempts"] = serde_json::to_value(browser_run_attempts_response(
        old.clone().try_into().unwrap(),
    ))
    .unwrap();
    let expected_inspection = run_inspect_payload(old, graph, None).unwrap();
    let claims = json!({"sub":fixture.user_id.to_string(),"type":"access","exp":4102444800u64});
    let token = jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(b"dev-secret-key-change-in-production"),
    )
    .unwrap();
    let router = read_routes(
        fixture.store.clone(),
        AuthConfig::default(),
        RuntimePlaneState::default(),
    )
    .merge(inspect_routes(
        fixture.store.clone(),
        AuthConfig::default(),
        RuntimePlaneState::default(),
    ));
    for (suffix, expected) in [("", expected_detail), ("/inspect", expected_inspection)] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/runs/{}{suffix}", fixture.run_id))
                    .header("Authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let actual: Value = serde_json::from_slice(
            &to_bytes(response.into_body(), 8 * 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(actual, expected, "{suffix}");
    }
}

#[tokio::test]
async fn invalid_steps_fail_detail_and_steps_routes_consistently() {
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let router = read_routes(
        fixture.store.clone(),
        AuthConfig::default(),
        RuntimePlaneState::default(),
    )
    .merge(crate::runs::routes(
        fixture.store.clone(),
        AuthConfig::default(),
        Default::default(),
    ));
    let token = jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &json!({"sub":fixture.user_id.to_string(),"type":"access","exp":4102444800u64}),
        &jsonwebtoken::EncodingKey::from_secret(b"dev-secret-key-change-in-production"),
    )
    .unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET placement_failures = '[true]'::jsonb WHERE run_id = $1",
        fixture.run_id
    )
    .execute(fixture.store.pool())
    .await
    .unwrap();
    let Json(control) = control_state(
        &RunsBrowserState {
            store: fixture.store.clone(),
            runtime: RuntimePlaneState::default(),
        },
        fixture.run_id,
    )
    .await
    .unwrap();
    let control = serde_json::to_value(control).unwrap();
    assert_eq!(control["run_id"], json!(fixture.run_id));
    for path in [
        format!("/api/v1/runs/{}", fixture.run_id),
        format!("/api/runs/{}/attempts", fixture.run_id),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(&path)
                    .header("Authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT, "{path}");
    }
}
