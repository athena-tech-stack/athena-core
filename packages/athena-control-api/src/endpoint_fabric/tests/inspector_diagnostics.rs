//! Real-store bounds, lifecycle, authorization, and shared tool projection.
use super::*;
use athena_core_control::discovery_model::{InspectorBuildStatus, InspectorDescriptor};
use athena_core_control_service::store::overlay_inspectors::*;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

fn target(surface: &Surface) -> OverlaySurfaceTarget {
    OverlaySurfaceTarget {
        lab_id: surface.lab_id,
        attachment_id: surface.attachment_id,
        user_id: surface.user_id,
    }
}
async fn create(pool: &PgPool, surface: &Surface, name: &str) -> OverlayInspectorRow {
    create_overlay_inspector(
        pool,
        authorization(),
        CreateOverlayInspector {
            target: target(surface),
            package_name: name.into(),
            display_name: Some(name.into()),
            inputs: json!({"selected":"loss"}),
        },
    )
    .await
    .unwrap()
}
fn diagnostic(message: impl Into<String>) -> InspectorDiagnosticInput {
    InspectorDiagnosticInput {
        request_context: None,
        kind: InspectorDiagnosticKind::Runtime,
        recoverable: false,
        message: message.into(),
        stack: None,
        bundle_fingerprint: None,
        run_ids: vec![],
    }
}
async fn inspect(pool: &PgPool, surface: &Surface, id: Uuid) -> OverlayInspectorInspection {
    inspect_overlay_inspector(pool, surface.session_id, surface.user_id, id)
        .await
        .unwrap()
}
async fn call(
    app: &crate::tool_application::ToolApplication,
    surface: &Surface,
    mut input: Value,
) -> Value {
    input["session_id"] = json!(surface.session_id);
    app.execute_external(
        surface.user_id,
        "athena_inspector".into(),
        input,
        CancellationToken::new(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn inspector_diagnostics_append_concurrently_trim_encoded_bytes_and_preserve_configuration() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let owner = seed_surface(&pool).await;
    let row = create(&pool, &owner, "chart").await;
    let started = Utc::now();
    let writes = (0..20).map(|index| {
        append_diagnostic(
            &pool,
            authorization(),
            target(&owner),
            row.id,
            diagnostic(format!("error-{index}")),
        )
    });
    for write in futures_util::future::join_all(writes).await {
        write.unwrap();
    }
    let first = inspect(&pool, &owner, row.id).await;
    assert_eq!(
        first.recent_diagnostics.len(),
        20,
        "atomic append loses no concurrent observation"
    );
    let messages: std::collections::HashSet<_> = first
        .recent_diagnostics
        .iter()
        .map(|item| &item.message)
        .collect();
    assert_eq!(messages.len(), 20);
    assert!(first
        .recent_diagnostics
        .iter()
        .all(|item| item.received_at >= started && item.received_at <= Utc::now()));
    for index in 20..25 {
        append_diagnostic(
            &pool,
            authorization(),
            target(&owner),
            row.id,
            diagnostic(format!("error-{index}")),
        )
        .await
        .unwrap();
    }
    let retained = inspect(&pool, &owner, row.id).await;
    assert_eq!(retained.recent_diagnostics.len(), 20);
    assert_eq!(
        retained.recent_diagnostics.last().unwrap().message,
        "error-24"
    );
    assert_eq!(retained.inspector.created_at, row.created_at);
    assert_eq!(retained.inspector.updated_at, row.updated_at);
    assert_eq!(retained.inspector.inputs, row.inputs);

    for index in 0..20 {
        let mut input = diagnostic(format!("{index}:{}", "界\n\u{1}\0\"\\".repeat(10_000)));
        input.stack = Some("😀\u{2}\n\"".repeat(10_000));
        input.bundle_fingerprint = Some(format!("sha256:{}", "a".repeat(64)));
        append_diagnostic(&pool, authorization(), target(&owner), row.id, input)
            .await
            .unwrap();
    }
    let bytes = sqlx::query_scalar!(
        "SELECT octet_length(recent_diagnostics::text) FROM overlay_inspectors WHERE id = $1",
        row.id
    )
    .fetch_one(&pool)
    .await
    .unwrap()
    .unwrap();
    assert!(bytes <= 65536);
    let retained = inspect(&pool, &owner, row.id).await;
    assert!(
        retained.recent_diagnostics.len() < 20,
        "encoded byte bound also trims the oldest entries"
    );
    assert!(retained
        .recent_diagnostics
        .last()
        .unwrap()
        .message
        .starts_with("19:"));
    for item in &retained.recent_diagnostics {
        assert!(serde_json::to_vec(&item.message).unwrap().len() <= 4096);
        assert!(
            serde_json::to_vec(item.stack.as_ref().unwrap())
                .unwrap()
                .len()
                <= 8192
        );
        assert!(!item.message.contains('\0'));
    }
    assert_eq!(retained.inspector.updated_at, row.updated_at);
    assert_eq!(
        inspect(&pool, &owner, row.id).await.recent_diagnostics,
        retained.recent_diagnostics,
        "reopening a local view does not consume observations"
    );
    delete_overlay_inspector(&pool, authorization(), target(&owner), row.id)
        .await
        .unwrap();
    let replacement = create(&pool, &owner, "chart").await;
    assert_ne!(replacement.id, row.id);
    assert!(inspect(&pool, &owner, replacement.id)
        .await
        .recent_diagnostics
        .is_empty());
    append_diagnostic(
        &pool,
        authorization(),
        target(&owner),
        replacement.id,
        diagnostic("last before detach"),
    )
    .await
    .unwrap();
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        owner.attachment_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        inspect_overlay_inspector(&pool, owner.session_id, owner.user_id, replacement.id)
            .await
            .is_err()
    );
    let count = sqlx::query_scalar!(
        "SELECT count(*) FROM overlay_inspectors WHERE id = $1",
        replacement.id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, Some(0));
    let new_attachment = Uuid::new_v4();
    sqlx::query!("INSERT INTO session_attachments (id, session_id, user_id, workspace_id, position, seed_branch_name, selected_authoring_context_id) VALUES ($1, $2, $3, $4, 0, 'main', $5)", new_attachment, owner.session_id, owner.user_id, owner.workspace_id, owner.authoring_context_id).execute(&pool).await.unwrap();
    let owner = Surface {
        attachment_id: new_attachment,
        ..owner
    };
    let fresh = create(&pool, &owner, "chart").await;
    assert!(inspect(&pool, &owner, fresh.id)
        .await
        .recent_diagnostics
        .is_empty());
}

#[tokio::test]
async fn inspector_diagnostics_reject_forged_owners_sources_runs_and_server_timestamps() {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;
    let Some(pool) = test_pool().await else {
        return;
    };
    let owner = seed_surface(&pool).await;
    let peer = seed_surface(&pool).await;
    let row = create(&pool, &owner, "chart").await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        owner.lab_id,
        peer.user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(append_diagnostic(
        &pool,
        authorization(),
        OverlaySurfaceTarget {
            user_id: peer.user_id,
            ..target(&owner)
        },
        row.id,
        diagnostic("foreign owner")
    )
    .await
    .is_err());
    assert!(append_diagnostic(
        &pool,
        authorization(),
        target(&peer),
        row.id,
        diagnostic("foreign source")
    )
    .await
    .is_err());
    assert!(
        inspect_overlay_inspector(&pool, owner.session_id, peer.user_id, row.id)
            .await
            .is_err()
    );
    assert!(
        list_session_inspectors(&pool, owner.session_id, peer.user_id, None, 10, 0)
            .await
            .unwrap()
            .is_empty()
    );
    for run_surface in [&owner, &peer] {
        let experiment = Uuid::new_v4();
        let run = Uuid::new_v4();
        sqlx::query!("INSERT INTO experiments (id, lab_id, name, status, plan, created_by, created_at) VALUES ($1, $2, 'Diagnostic Run', 'running', '{}'::jsonb, $3, now())", experiment, run_surface.lab_id, run_surface.user_id).execute(&pool).await.unwrap();
        sqlx::query!("INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, run_number, workflow_key, status) VALUES ($1, $2, $3, $4, '{\"kind\":\"published_ref\"}'::jsonb, 1, 'workflow', 'created')", run, run_surface.lab_id, experiment, run_surface.user_id).execute(&pool).await.unwrap();
        let mut input = diagnostic("Run context");
        input.run_ids = vec![run, run];
        let context = json!({
            "failure_id": Uuid::new_v4(), "request_id": Uuid::new_v4(),
            "operation": "search_artifacts", "phase": "response_body",
            "subscription_id": "artifacts_1", "deadline_ms": 5000,
            "active_elapsed_ms": 5000, "queue_elapsed_ms": 0, "attempt": 1
        });
        input.request_context = Some(serde_json::from_value(context.clone()).unwrap());
        let result = append_diagnostic(&pool, authorization(), target(&owner), row.id, input).await;
        if run_surface.user_id == owner.user_id {
            result.unwrap();
            assert_eq!(
                inspect(&pool, &owner, row.id).await.recent_diagnostics[0].run_ids,
                vec![run]
            );
            assert_eq!(
                serde_json::to_value(
                    inspect(&pool, &owner, row.id).await.recent_diagnostics[0]
                        .request_context
                        .as_ref()
                        .unwrap()
                )
                .unwrap(),
                context
            );
        } else {
            assert!(result.is_err());
        }
    }
    let auth = crate::auth::AuthConfig::default();
    let token = jsonwebtoken::encode(&jsonwebtoken::Header::new(auth.algorithm), &json!({"sub":owner.user_id,"exp":(Utc::now()+ChronoDuration::minutes(5)).timestamp(),"type":"access"}), &jsonwebtoken::EncodingKey::from_secret(auth.secret_key.as_bytes())).unwrap();
    let router = crate::overlay_inspectors::routes(PgCoreControlStore::new(pool.clone()), auth);
    for extra in [
        json!({"received_at":"2000-01-01T00:00:00Z"}),
        json!({"source_id":format!("attachment:{}", peer.attachment_id)}),
        json!({"user_id":peer.user_id}),
        json!({"bundle_fingerprint":"browser-cache-buster-123"}),
    ] {
        let mut body =
            json!({"kind":"runtime","recoverable":false,"message":"forged","run_ids":[]});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/labs/{}/attachments/{}/inspectors/{}/diagnostics",
                        owner.lab_id, owner.attachment_id, row.id
                    ))
                    .header("Authorization", format!("Bearer {token}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            [StatusCode::BAD_REQUEST, StatusCode::UNPROCESSABLE_ENTITY]
                .contains(&response.status()),
            "unexpected status {}",
            response.status()
        );
    }
    let response = router.oneshot(Request::builder().method("POST")
        .uri(format!("/api/labs/{}/attachments/{}/inspectors/{}/diagnostics", owner.lab_id, owner.attachment_id, row.id))
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .body(Body::from(json!({"kind":"bridge","recoverable":true,"message":"HTTP observation","run_ids":[]}).to_string())).unwrap())
        .await.unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        inspect(&pool, &owner, row.id)
            .await
            .recent_diagnostics
            .len(),
        2
    );
}

#[tokio::test]
async fn inspector_tools_share_session_scope_bounded_reads_and_retained_offline_build_information()
{
    let Some(pool) = test_pool().await else {
        return;
    };
    let owner = seed_surface(&pool).await;
    let peer = seed_surface(&pool).await;
    let row = create(&pool, &owner, "chart").await;
    let second = create(&pool, &owner, "other").await;
    append_diagnostic(
        &pool,
        authorization(),
        target(&owner),
        row.id,
        diagnostic("renderer failed"),
    )
    .await
    .unwrap();
    let binding_id = seed_discovery_binding(
        &pool,
        &owner,
        owner.compute_endpoint_id,
        owner.generation,
        "inspector",
        "inspector",
    )
    .await;
    let mut snapshot = marked_discovery_snapshot("inspector");
    snapshot.inspectors.push(InspectorDescriptor {
        name: "chart".into(),
        display_name: None,
        description: None,
        path: None,
        entry: None,
        multi_run: Some(true),
        build_status: Some(InspectorBuildStatus::Failed),
        build_error: Some("compile error".into()),
        build_log: Some("界\n".repeat(20_000)),
        bundle_revision: Some("a".repeat(64)),
    });
    use athena_core_control_service::store::{
        discovery_projection::resolve_refresh_target,
        inspector_projection::{persist_inspector_catalog, InspectorProjectionWrite},
    };
    let materialization =
        resolve_refresh_target(&pool, owner.authoring_context_id, owner.compute_endpoint_id)
            .await
            .unwrap()
            .unwrap();
    crate::test_support::seed_registered_inspector_bundle(&pool, owner.lab_id, &"a".repeat(64))
        .await;
    persist_inspector_catalog(
        &pool,
        InspectorProjectionWrite {
            binding_id,
            authoring_context_id: owner.authoring_context_id,
            workspace_id: owner.workspace_id,
            endpoint_id: owner.compute_endpoint_id,
            generation: owner.generation,
            branch_name: &materialization.branch_name,
            materialized_path: &materialization.materialized_path,
            catalog: &athena_core_control::discovery_model::InspectorCatalog {
                sequence: 1,
                error: None,
                inspectors: snapshot.inspectors,
            },
        },
    )
    .await
    .unwrap();
    // No endpoint is registered in this application. Inspection cannot use it
    // to discover, build, or obtain diagnostic bodies.
    let app = crate::tool_application::execution::test_application(pool.clone(), 2).unwrap();
    let first = call(&app, &owner, json!({"action":"list","limit":1})).await;
    assert_eq!(first["inspectors"][0]["id"], json!(row.id));
    assert_eq!(first["inspectors"][0]["diagnostic_count"], 1);
    assert!(first["inspectors"][0].get("recent_diagnostics").is_none());
    assert_eq!(first["next_offset"], 1);
    let next = call(&app, &owner, json!({"action":"list","limit":1,"offset":1,"source_id":format!("attachment:{}",owner.attachment_id)})).await;
    assert_eq!(next["inspectors"][0]["id"], json!(second.id));
    assert_eq!(next["next_offset"], Value::Null);
    let input = json!({"action":"list","limit":1});
    let invocation_meta =
        athena_core_control::validate_and_classify_session_tool("athena_inspector", &input)
            .unwrap();
    let managed = app
        .execute_resource(crate::tool_application::execution::ResourceToolRequest {
            command_id: Uuid::new_v4(),
            principal: crate::tool_application::ToolPrincipal::Human {
                grant: None,
                user_id: owner.user_id,
            },
            scope: crate::tool_application::execution::ToolScope::Session {
                lab_id: owner.lab_id,
                session_id: owner.session_id,
            },
            transcript_id: None,
            surface: athena_core_control::ToolSurface::SessionAgent,
            tool_name: "athena_inspector".into(),
            tool_input: input,
            invocation_meta,
            attachment_route: None,
            attachment_snapshot: vec![],
            cancellation: CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(managed, first);
    let page = call(
        &app,
        &owner,
        json!({"action":"inspect","inspector_id":row.id,"path":"/recent_diagnostics/0"}),
    )
    .await;
    assert_eq!(page["data"]["message"], "renderer failed");
    let build = call(
        &app,
        &owner,
        json!({"action":"inspect","inspector_id":row.id,"path":"/build/inspector/build_error"}),
    )
    .await;
    assert_eq!(build["data"], "compile error");
    let revision = call(
        &app,
        &owner,
        json!({"action":"inspect","inspector_id":row.id,"path":"/build/inspector/bundle_revision"}),
    )
    .await;
    assert_eq!(revision["data"], "a".repeat(64));
    let mut input = json!({"action":"inspect","inspector_id":row.id,"path":"/build/inspector/build_log","read_mode":"text"});
    let first_text = call(&app, &owner, input.clone()).await;
    assert!(crate::tool_inspection::fits(&first_text));
    input["offset"] = first_text["next_offset"].clone();
    input["value_sha256"] = first_text["value_sha256"].clone();
    let next_text = call(&app, &owner, input.clone()).await;
    assert!(crate::tool_inspection::fits(&next_text));
    assert_eq!(next_text["value_sha256"], first_text["value_sha256"]);
    input["value_sha256"] = json!("0".repeat(64));
    input["session_id"] = json!(owner.session_id);
    assert!(app
        .execute_external(
            owner.user_id,
            "athena_inspector".into(),
            input,
            CancellationToken::new()
        )
        .await
        .is_err());
    for input in [
        json!({"action":"list"}),
        json!({"action":"inspect","session_id":peer.session_id,"inspector_id":row.id}),
        json!({"action":"list","session_id":owner.session_id,"source_id":format!("attachment:{}",peer.attachment_id)}),
    ] {
        assert!(app
            .execute_external(
                owner.user_id,
                "athena_inspector".into(),
                input,
                CancellationToken::new()
            )
            .await
            .is_err());
    }
    assert!(app
        .execute_external(
            peer.user_id,
            "athena_inspector".into(),
            json!({"action":"inspect","session_id":owner.session_id,"inspector_id":row.id}),
            CancellationToken::new()
        )
        .await
        .is_err());
    persist_inspector_catalog(
        &pool,
        InspectorProjectionWrite {
            binding_id,
            authoring_context_id: owner.authoring_context_id,
            workspace_id: owner.workspace_id,
            endpoint_id: owner.compute_endpoint_id,
            generation: owner.generation,
            branch_name: &materialization.branch_name,
            materialized_path: &materialization.materialized_path,
            catalog: &athena_core_control::discovery_model::InspectorCatalog {
                sequence: 2,
                error: Some("invalid inspector configuration".into()),
                inspectors: vec![],
            },
        },
    )
    .await
    .unwrap();
    let failure = call(
        &app,
        &owner,
        json!({"action":"inspect", "inspector_id":row.id, "path":"/build"}),
    )
    .await;
    assert_eq!(
        failure["data"]["catalog_error"],
        "invalid inspector configuration"
    );
    assert_eq!(failure["data"]["sequence"], 2);
    assert_eq!(
        failure["data"]["inspector"]["bundle_revision"],
        "a".repeat(64)
    );
    assert_eq!(failure["data"]["inspector"]["build_status"], "failed");
    assert_eq!(
        failure["data"]["inspector"]["build_error"],
        "invalid inspector configuration"
    );
}
