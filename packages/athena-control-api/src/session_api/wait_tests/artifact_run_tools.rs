use super::*;
use athena_core_control::{validate_and_classify_session_tool, ToolSurface};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn with_artifact_links(mut value: Value, lab_id: Uuid) -> Value {
    fn link(value: &mut Value, lab_id: Uuid, key: &str) {
        let id = value[key].as_str().expect("artifact identity");
        value["url"] = json!(format!(
            "https://athena.example/app/labs/{lab_id}/open/artifact/{id}"
        ));
    }
    if value.get("artifact_id").is_some() {
        link(&mut value, lab_id, "artifact_id");
    }
    for key in ["artifacts", "inputs", "outputs"] {
        if let Some(items) = value.get_mut(key).and_then(Value::as_array_mut) {
            for item in items {
                link(item, lab_id, "id");
            }
        }
    }
    value
}

async fn session_call(
    app: &crate::tool_application::execution::ToolApplication,
    seed: &Seed,
    command_id: Uuid,
    name: &str,
    input: Value,
) -> Result<Value, crate::ApplicationError> {
    app.execute_resource(crate::tool_application::execution::ResourceToolRequest {
        command_id,
        principal: crate::tool_application::ToolPrincipal::Human {
            grant: None,
            user_id: seed.owner_user_id,
        },
        scope: crate::tool_application::execution::ToolScope::Session {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
        },
        transcript_id: None,
        surface: ToolSurface::SessionAgent,
        tool_name: name.into(),
        invocation_meta: validate_and_classify_session_tool(name, &input).unwrap(),
        tool_input: input,
        attachment_route: None,
        attachment_snapshot: Vec::new(),
        cancellation: CancellationToken::new(),
    })
    .await
}

#[tokio::test]
async fn artifact_sorting_is_shared_before_pagination_and_unknown_sizes_are_last() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let mut rows = Vec::new();
    for index in 0..12i64 {
        let id = Uuid::new_v4();
        let name = format!("artifact-{:02}", index / 2);
        let size = (index < 11).then_some((index / 2) * 100);
        let created_at = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc)
            + chrono::Duration::days(5 - index / 2);
        sqlx::query!(
            "INSERT INTO artifacts (id, lab_id, name, size_bytes, source_kind, external_uri, tags, metadata, created_at) \
             VALUES ($1, $2, $3, $4, 'external', 'https://example.test/artifact', ARRAY[]::varchar[], '{}'::jsonb, $5)",
            id, seed.lab_id, name, size, created_at,
        ).execute(&pool).await.unwrap();
        rows.push((id, name, size, created_at));
    }
    let auth = AuthConfig::default();
    let (token, _) = crate::auth_routes::issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap();
    let router = crate::artifacts_read::routes(app.store.clone(), auth, None);
    for sort_by in ["created_at", "size_bytes", "name"] {
        for order in ["asc", "desc"] {
            let mut expected = rows.clone();
            expected.sort_by(|a, b| {
                let cmp = match sort_by {
                    "size_bytes" => match (a.2, b.2) {
                        (None, Some(_)) => return std::cmp::Ordering::Greater,
                        (Some(_), None) => return std::cmp::Ordering::Less,
                        _ => a.2.cmp(&b.2),
                    },
                    "name" => a.1.cmp(&b.1),
                    _ => a.3.cmp(&b.3),
                };
                (if order == "desc" { cmp.reverse() } else { cmp }).then(a.0.cmp(&b.0))
            });
            let input = json!({"action":"search", "sort_by":sort_by, "sort_order":order, "offset":2, "limit":4});
            let session = session_call(
                &app,
                &seed,
                Uuid::new_v4(),
                "athena_artifact",
                input.clone(),
            )
            .await
            .unwrap();
            let mut external_input = input.clone();
            external_input["lab_id"] = json!(seed.lab_id);
            let external = app
                .execute_external(
                    seed.owner_user_id,
                    "athena_artifact".into(),
                    external_input.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            external_input.as_object_mut().unwrap().remove("action");
            let response = router
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/api/v1/artifacts/search")
                        .header("Authorization", format!("Bearer {token}"))
                        .header("Content-Type", "application/json")
                        .body(axum::body::Body::from(external_input.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let http: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(session, external);
            assert_eq!(session, with_artifact_links(http, seed.lab_id));
            let response = router.clone().oneshot(axum::http::Request::builder()
                .uri(format!("/api/v1/artifacts?lab_id={}&sort_by={sort_by}&sort_order={order}&offset=2&limit=4", seed.lab_id))
                .header("Authorization", format!("Bearer {token}"))
                .body(axum::body::Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(
                session,
                with_artifact_links(
                    serde_json::from_slice::<Value>(&bytes).unwrap(),
                    seed.lab_id
                )
            );
            let ids: Vec<_> = session["artifacts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["id"].as_str().unwrap().to_string())
                .collect();
            assert_eq!(
                ids,
                expected[2..6]
                    .iter()
                    .map(|row| row.0.to_string())
                    .collect::<Vec<_>>()
            );
            let mut last_page = input.clone();
            last_page["offset"] = json!(10);
            let last = session_call(&app, &seed, Uuid::new_v4(), "athena_artifact", last_page)
                .await
                .unwrap();
            assert_eq!(last["artifacts"][1]["id"], expected[11].0.to_string());
        }
    }
    let default = session_call(
        &app,
        &seed,
        Uuid::new_v4(),
        "athena_artifact",
        json!({"action":"search"}),
    )
    .await
    .unwrap();
    assert_eq!(default["artifacts"].as_array().unwrap().len(), 10);
    let explicit = session_call(
        &app,
        &seed,
        Uuid::new_v4(),
        "athena_artifact",
        json!({"action":"search", "sort_by":"created_at", "sort_order":"desc"}),
    )
    .await
    .unwrap();
    assert_eq!(default, explicit);
    for extra in [
        json!({"sort_by":"storage"}),
        json!({"sort_order":"sideways"}),
        json!({"limit":101}),
    ] {
        let mut input = json!({"action":"search", "lab_id":seed.lab_id});
        input
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert!(app
            .execute_external(
                seed.owner_user_id,
                "athena_artifact".into(),
                input,
                CancellationToken::new()
            )
            .await
            .is_err());
    }
}

async fn deletion_run(
    pool: &PgPool,
    seed: &Seed,
    number: i32,
    status: &str,
    parent: Option<Uuid>,
) -> Uuid {
    let experiment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan, created_by) VALUES ($1, $2, 'delete tool test', 'running', '{}'::jsonb, $3)",
        experiment_id, seed.lab_id, seed.owner_user_id,
    ).execute(pool).await.unwrap();
    let id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO runs (id, lab_id, principal_user_id, launch_source, run_number, workflow_key, status, parent_run_id, experiment_id) \
         VALUES ($1, $2, $3, '{\"kind\":\"published_ref\"}'::jsonb, $4, 'test-delete', $5, $6, $7)",
        id, seed.lab_id, seed.owner_user_id, number, status, parent, experiment_id,
    ).execute(pool).await.unwrap();
    sqlx::query!("INSERT INTO run_policy_state (run_id) VALUES ($1)", id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query!("INSERT INTO run_event_heads (run_id) VALUES ($1)", id)
        .execute(pool)
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn run_delete_tools_preserve_authority_and_retry_receipts() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let foreign = super::seed(&pool).await;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", seed.lab_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        team_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let running = deletion_run(&pool, &seed, 1, "running", None).await;
    let terminal = deletion_run(&pool, &seed, 2, "succeeded", None).await;
    let child = deletion_run(&pool, &seed, 3, "succeeded", None).await;
    let external = |user, lab, run| {
        app.execute_external(
            user,
            "athena_run_control".into(),
            json!({"action":"delete", "lab_id":lab, "run_id":run}),
            CancellationToken::new(),
        )
    };
    assert!(external(seed.owner_user_id, seed.lab_id, running)
        .await
        .is_err());
    assert!(external(seed.peer_user_id, seed.lab_id, child)
        .await
        .is_err());
    assert!(external(seed.owner_user_id, foreign.lab_id, child)
        .await
        .is_err());
    assert!(session_call(
        &app,
        &foreign,
        Uuid::new_v4(),
        "athena_run_control",
        json!({"action":"delete", "run_id":child})
    )
    .await
    .is_err());
    assert_eq!(
        external(seed.owner_user_id, seed.lab_id, child)
            .await
            .unwrap()["deleted_runs"],
        1
    );
    let subscriber = Uuid::new_v4();
    let topic = crate::live_fanout::LAB_NOTIFICATION_SCOPE;
    app.runtime
        .live_events
        .subscribe(topic, [seed.lab_id], subscriber)
        .unwrap();
    let command_id = Uuid::new_v4();
    let input = json!({"action":"delete", "run_number":2});
    let deleted = session_call(&app, &seed, command_id, "athena_run_control", input.clone())
        .await
        .unwrap();
    let replay = session_call(&app, &seed, command_id, "athena_run_control", input)
        .await
        .unwrap();
    assert_eq!(deleted, replay);
    assert_eq!(deleted["deleted_runs"], 1);
    let event = app
        .runtime
        .live_events
        .next(topic, subscriber)
        .envelope
        .unwrap();
    assert_eq!(event.payload, json!({"runDeleted": {"runId":terminal}}));
    assert!(app
        .runtime
        .live_events
        .next(topic, subscriber)
        .envelope
        .is_none());
    assert!(session_call(
        &app,
        &seed,
        command_id,
        "athena_run_control",
        json!({"action":"delete", "run_number":1})
    )
    .await
    .is_err());
    let audit_count = sqlx::query_scalar!(
        "SELECT COUNT(*) FROM audit_logs WHERE action = 'run.delete' AND resource_id = $1",
        terminal.to_string()
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(audit_count, Some(1));
    assert!(app.store.get_run_status(running).await.is_ok());
    assert!(app.store.get_run_status(terminal).await.is_err());
}

#[tokio::test]
async fn artifact_lineage_is_shared_with_http_and_scoped_to_the_callers_lab() {
    let Some(pool) = connect().await else { return };
    let local = seed(&pool).await;
    let foreign = seed(&pool).await;
    let action = seed_current_action(&pool, &local).await;
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let input_id = Uuid::new_v4();
    let output_id = Uuid::new_v4();
    let foreign_id = Uuid::new_v4();
    let retained_id = Uuid::new_v4();
    for (id, lab_id, name, producer) in [
        (input_id, local.lab_id, "input", None),
        (output_id, local.lab_id, "output", Some(action.attempt_id)),
        (foreign_id, foreign.lab_id, "foreign", None),
        (retained_id, local.lab_id, "retained", Some(Uuid::new_v4())),
    ] {
        sqlx::query!(
            "INSERT INTO artifacts (id, lab_id, name, source_kind, external_uri, producer_attempt_id, run_id, node_id, tags, metadata) \
             VALUES ($1, $2, $3, 'external', 'https://example.test/artifact', $4, $5, $6, ARRAY[]::varchar[], '{}'::jsonb)",
            id, lab_id, name, producer, producer.map(|_| action.run_id), producer.map(|_| "controller"),
        ).execute(&pool).await.unwrap();
    }
    sqlx::query!(
        "UPDATE execution_attempts SET input_artifact_ids = $2 WHERE id = $1",
        action.attempt_id,
        json!([input_id]),
    )
    .execute(&pool)
    .await
    .unwrap();

    let auth = AuthConfig::default();
    let (token, _) = crate::auth_routes::issue_browser_session(&pool, &auth, local.owner_user_id)
        .await
        .unwrap();
    let router = crate::artifacts_read::routes(app.store.clone(), auth, None);
    for (artifact_id, name, availability, inputs, outputs) in [
        (
            input_id,
            "input",
            "no_producer",
            Vec::new(),
            vec![output_id],
        ),
        (output_id, "output", "available", vec![input_id], Vec::new()),
        (
            retained_id,
            "retained",
            "producer_history_deleted",
            Vec::new(),
            Vec::new(),
        ),
    ] {
        let input = json!({"action":"lineage", "artifact_id":artifact_id});
        let session = session_call(
            &app,
            &local,
            Uuid::new_v4(),
            "athena_artifact",
            input.clone(),
        )
        .await
        .unwrap();
        let mut external_input = input;
        external_input["lab_id"] = json!(local.lab_id);
        let external = app
            .execute_external(
                local.owner_user_id,
                "athena_artifact".into(),
                external_input,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri(format!("/api/v1/artifacts/{artifact_id}/lineage"))
                    .header("Authorization", format!("Bearer {token}"))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let http: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(session, external);
        assert_eq!(session, with_artifact_links(http, local.lab_id));
        athena_core_control::validate_session_tool_output("athena_artifact", &session).unwrap();
        assert_eq!(session["artifact_id"], artifact_id.to_string());
        assert_eq!(session["artifact_name"], name);
        assert_eq!(session["availability"], availability);
        let metadata = session_call(
            &app,
            &local,
            Uuid::new_v4(),
            "athena_artifact",
            json!({"action":"get", "artifact_id":artifact_id}),
        )
        .await
        .unwrap();
        athena_core_control::validate_session_tool_output("athena_artifact", &metadata).unwrap();
        assert_eq!(metadata["id"], artifact_id.to_string());
        assert_eq!(metadata["name"], name);
        assert!(metadata.get("inputs").is_none());
        assert!(metadata.get("outputs").is_none());
        for (field, expected) in [("inputs", inputs), ("outputs", outputs)] {
            let nodes = session[field].as_array().unwrap();
            assert_eq!(
                nodes
                    .iter()
                    .map(|node| node["id"].as_str().unwrap().to_owned())
                    .collect::<Vec<_>>(),
                expected.iter().map(Uuid::to_string).collect::<Vec<_>>(),
            );
            for node in nodes {
                assert!(node["name"].is_string());
                assert!(node["created_at"].is_string());
                assert!(node.get("run_id").is_some());
                assert!(node.get("node_id").is_some());
            }
        }
    }

    // Unknown and cross-lab IDs are indistinguishable on both agent surfaces.
    for artifact_id in [Uuid::new_v4(), foreign_id] {
        let input = json!({"action":"lineage", "artifact_id":artifact_id});
        let error = session_call(
            &app,
            &local,
            Uuid::new_v4(),
            "athena_artifact",
            input.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.http_status, Some(axum::http::StatusCode::NOT_FOUND));
        let mut external_input = input;
        external_input["lab_id"] = json!(local.lab_id);
        let error = app
            .execute_external(
                local.owner_user_id,
                "athena_artifact".into(),
                external_input,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.http_status, Some(axum::http::StatusCode::NOT_FOUND));
    }
    let error = app
        .execute_external(
            foreign.owner_user_id,
            "athena_artifact".into(),
            json!({"action":"lineage","artifact_id":input_id,"lab_id":local.lab_id}),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.http_status, Some(axum::http::StatusCode::FORBIDDEN));
}

#[tokio::test]
async fn artifact_delete_shares_http_result_and_enforces_agent_lab_and_user_scope() {
    let Some(pool) = connect().await else { return };
    let local = seed(&pool).await;
    let other = seed(&pool).await;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", local.lab_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        team_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let auth = AuthConfig::default();
    let (token, _) = crate::auth_routes::issue_browser_session(&pool, &auth, local.owner_user_id)
        .await
        .unwrap();
    let router = crate::artifacts_write::delete_routes(
        app.store.clone(),
        auth,
        crate::edition::core_edition(),
        crate::data_plane::DataPlaneState::default(),
        "http://localhost".into(),
    );
    for surface in ["session", "mcp", "http"] {
        let id = Uuid::new_v4();
        let name = "delete-fixture";
        let size = Some(100i64);
        let created_at = chrono::Utc::now();
        sqlx::query!(
            "INSERT INTO artifacts (id, lab_id, name, size_bytes, source_kind, external_uri, tags, metadata, created_at) \
             VALUES ($1, $2, $3, $4, 'external', 'https://example.test/artifact', ARRAY[]::varchar[], '{}'::jsonb, $5)",
            id, local.lab_id, name, size, created_at,
        ).execute(&pool).await.unwrap();
        let input = json!({"action":"delete", "artifact_id":id});
        let error = session_call(
            &app,
            &other,
            Uuid::new_v4(),
            "athena_artifact",
            input.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.http_status, Some(axum::http::StatusCode::NOT_FOUND));
        let error = app
            .execute_external(
                local.peer_user_id,
                "athena_artifact".into(),
                json!({"action":"delete", "artifact_id":id, "lab_id":local.lab_id}),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.failure.kind,
            athena_core_control::FailureKind::PermissionDenied
        );
        assert!(crate::artifacts_read::load_artifact_row(&pool, id)
            .await
            .unwrap()
            .is_some());
        let result = match surface {
            "session" => session_call(&app, &local, Uuid::new_v4(), "athena_artifact", input)
                .await
                .unwrap(),
            "mcp" => app
                .execute_external(
                    local.owner_user_id,
                    "athena_artifact".into(),
                    json!({"action":"delete", "artifact_id":id, "lab_id":local.lab_id}),
                    CancellationToken::new(),
                )
                .await
                .unwrap(),
            "http" => {
                let response = router
                    .clone()
                    .oneshot(
                        axum::http::Request::builder()
                            .method("DELETE")
                            .uri(format!("/api/artifacts/{id}"))
                            .header("Authorization", format!("Bearer {token}"))
                            .body(axum::body::Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), axum::http::StatusCode::OK);
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                serde_json::from_slice(&body).unwrap()
            }
            _ => unreachable!(),
        };
        let expected = json!({
            "artifact_id":id, "artifact_deleted":true, "execution_outputs_tombstoned":0,
            "managed_bytes_deleted":0, "managed_bytes_shared":false, "warnings":[],
        });
        let expected = if surface == "http" {
            expected
        } else {
            with_artifact_links(expected, local.lab_id)
        };
        assert_eq!(result, expected);
        athena_core_control::validate_session_tool_output("athena_artifact", &result).unwrap();
        assert!(crate::artifacts_read::load_artifact_row(&pool, id)
            .await
            .unwrap()
            .is_none());
    }
}
