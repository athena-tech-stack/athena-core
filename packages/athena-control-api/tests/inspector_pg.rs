//! PG-backed proof of the inspector bootstrap data path — the mount-enabling
//! test. Seeds the full graph (user → team → lab → member → workspace →
//! experiment → runs → events → artifacts) and drives verify_inspector_
//! session_runs and scoped queries, asserting run admission by lab
//! access and exact artifact/metric/event relationships. Skips without
//! ATHENA_TEST_DATABASE_URL.

#[path = "inspector_pg/bundle_storage.rs"]
mod bundle_storage;
#[path = "inspector_pg/metric_step.rs"]
mod metric_step;
#[path = "inspector_pg/prepared_fixture.rs"]
mod prepared_fixture;
#[path = "inspector_pg/query_plans.rs"]
mod query_plans;
#[path = "inspector_pg/reliability.rs"]
mod reliability;
#[path = "inspector_pg/run_context.rs"]
mod run_context;
#[path = "inspector_pg/selection.rs"]
mod selection;
#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::inspector_proxy::{
    inspector_get_artifact_meta, inspector_latest_artifacts, inspector_query_events,
    inspector_search_artifacts, verify_inspector_session_runs,
};
use athena_core_control::workflow_model::{
    executable::ExecutableNodeKind, executable_test_support as xt,
};
use athena_core_control::{
    append_block_expansion_ancestry, root_expansion_ancestry, AttemptStatus, PublishedRefSelector,
    RunLaunchSource,
};
use athena_core_control_service::store::storage_usage::StorageAdmissionPolicy;
use athena_core_control_service::store::{
    EventAppend, ExecutionOutputCreate, ExecutionOutputOwner, ExecutionOutputTarget,
    InitialAttemptSpec, PgCoreControlStore, PreparedRunAdmission, PreparedRunCreate,
    RUN_OUTPUT_NODE_ID,
};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use uuid::Uuid;

const INSPECTOR_WORKFLOW_KEY: &str = "workflows/inspector.py:inspect";

fn inspector_origin() -> String {
    "https://inspectors.example.test".to_string()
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
    binding_id: Uuid,
    user_id: Uuid,
    lab_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    run_a: Uuid,
    run_b: Uuid,
    metric_attempt_id: Uuid,
    artifact_id: Uuid,
}

/// Seed a lab the user owns with two runs, then events + artifacts on run A.
async fn seed(pool: &PgPool) -> Seed {
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(pool, user_id, format!("insp-{user_id}@test.local"))
        .await;

    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'insp', $2, now())",
        team_id,
        format!("insp-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0) ON CONFLICT (team_id) DO NOTHING",
        Uuid::new_v4(),
        team_id,
    )
    .execute(pool)
    .await
    .expect("canonical team storage usage");

    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, \
             created_at) \
         VALUES ($1, $2, $3, 'insp lab', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("insp-lab-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("lab");

    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("member");

    let workspace_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url, last_seen_at, created_at) \
         VALUES ($1, $2, 'ws', 'https://example.com/repo.git', now(), now())",
        workspace_id,
        lab_id
    )
    .execute(pool)
    .await
    .expect("workspace");

    let authoring_context_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, 'https://example.com/repo.git', 'main', 'main')",
        authoring_context_id,
        lab_id,
        workspace_id,
        format!("repo-{authoring_context_id}")
    )
    .execute(pool)
    .await
    .expect("authoring context");

    let experiment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan, created_by) \
         VALUES ($1, $2, 'exp', 'active', '{}'::jsonb, $3)",
        experiment_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("experiment");

    let store = PgCoreControlStore::new(pool.clone());
    let repo_url = "https://example.com/inspector.git".to_string();
    let commit_sha = "abc123".to_string();
    let code_ref =
        athena_core_control::cross_repo::CodeRef::try_new(&repo_url, &commit_sha).unwrap();
    let root_ancestry = root_expansion_ancestry(&code_ref, INSPECTOR_WORKFLOW_KEY)
        .expect("build canonical inspector root ancestry");
    let metrics_ancestry = append_block_expansion_ancestry(
        &root_ancestry,
        &code_ref,
        "blocks/metrics.py:metrics",
        "inspector metrics fixture",
    )
    .expect("append canonical inspector metrics ancestry");
    let metrics_node = {
        let mut node = xt::leaf("metrics");
        node.code_ref = serde_json::from_value(serde_json::json!(code_ref)).unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.block_key = "blocks/metrics.py:metrics".to_string();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node.expansion_ancestry =
            serde_json::from_value(serde_json::json!(metrics_ancestry)).unwrap();
        node
    };
    let mut runs = Vec::new();
    for n in 0..2 {
        let initial_attempts = {
            vec![InitialAttemptSpec {
                node_id: "metrics".to_string(),
                parent_node_id: None,
                parent_attempt_id: None,
                status: AttemptStatus::Pending,
                resolution: "executed".to_string(),
                materialized_node: metrics_node.clone(),
                placement_backends: vec![
                    athena_core_control::discovery_model::ExecutionBackend::Process,
                ],
            }]
        };
        let execution =
            std::collections::BTreeMap::from([("metrics".into(), metrics_node.clone())]);
        let created = store
            .create_prepared_run(
                &format!("inspector-run-{n}-{}", Uuid::new_v4()),
                PreparedRunCreate {
                    admission: PreparedRunAdmission {
                        max_concurrent_runs_for_team: i64::MAX,
                        storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX)
                            .expect("unbounded inspector storage policy"),
                    },
                    lab_id,
                    experiment_id: Some(experiment_id),
                    principal_user_id: user_id,
                    principal_credential_id: None,
                    authority: athena_core_control::AgentAuthority::Owner,
                    launch_source: RunLaunchSource::PublishedRef {
                        repo_id: athena_core_control::normalize_repo_identity(&repo_url),
                        repo_url: repo_url.clone(),
                        requested_ref: PublishedRefSelector::Commit {
                            commit_sha: commit_sha.clone(),
                        },
                        commit_sha: commit_sha.clone(),
                    },
                    root_selection_fence: None,
                    name: Some(format!("run-{n}")),
                    workflow_key: INSPECTOR_WORKFLOW_KEY.to_string(),
                    launch_session_id: None,
                    launch_transcript_id: None,
                    wake_transcript_seed: None,
                    compiled_plan: {
                        let mut plan = xt::workflow(execution);
                        if n == 0 {
                            plan.launch_snapshot.insert(
                                "run_profile".to_owned(),
                                serde_json::json!({ "inputs": { "learning_rate": 0.1 } }),
                            );
                        }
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
                    initial_attempts,
                    launch_command: None,
                },
            )
            .await
            .expect("create canonical inspector run");
        runs.push(created.run_id);
    }
    let (run_a, run_b) = (runs[0], runs[1]);
    let metric_attempt_id = store
        .list_run_attempts(run_a)
        .await
        .expect("list inspector metric attempt")
        .into_iter()
        .next()
        .expect("inspector metric attempt")
        .execution_attempt_id;

    // Two distinct metric names + one non-metric event on run A.
    for (index, (event_type, event_name)) in [
        ("metric", Some("loss")),
        ("metric", Some("accuracy")),
        ("metric", Some("loss")), // duplicate name — distinct count stays 2
        ("log", None),
    ]
    .into_iter()
    .enumerate()
    {
        store
            .append_event(
                &format!("inspector-event-{index}-{}", Uuid::new_v4()),
                EventAppend {
                    run_id: run_a,
                    execution_attempt_id: (event_type == "metric").then_some(metric_attempt_id),
                    event_type: event_type.to_string(),
                    event_name: event_name.map(str::to_string),
                    node_id: (event_type == "metric").then(|| "metrics".to_string()),
                    payload: if event_type == "metric" {
                        serde_json::json!({"value": index as f64})
                    } else {
                        serde_json::json!({"message": "inspector log"})
                    },
                },
            )
            .await
            .expect("append canonical inspector event");
    }

    // One artifact on run A.
    let artifact_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts (id, content_hash, lab_id, name, source_kind, external_uri, \
             run_id, mime_type, tags, metadata, created_at) \
         VALUES ($1, $2, $3, 'art', 'managed', NULL, $4, \
                 'application/octet-stream', ARRAY['checkpoint']::varchar[], '{}'::jsonb, now())",
        artifact_id,
        "a".repeat(64),
        lab_id,
        run_a
    )
    .execute(pool)
    .await
    .expect("artifact");

    let binding_id = prepared_fixture::seed_prepared_inspector(
        pool,
        user_id,
        lab_id,
        workspace_id,
        authoring_context_id,
    )
    .await;
    Seed {
        binding_id,
        user_id,
        lab_id,
        workspace_id,
        authoring_context_id,
        run_a,
        run_b,
        metric_attempt_id,
        artifact_id,
    }
}

async fn seed_attachment(pool: &PgPool, seed: &Seed) -> Uuid {
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'inspector attachment', 0, 0, 0, 0)",
        session_id,
        seed.lab_id,
        seed.user_id
    )
    .execute(pool)
    .await
    .expect("session");
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session_id,
        seed.user_id
    )
    .execute(pool)
    .await
    .expect("session user state");
    let attachment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        attachment_id,
        session_id,
        seed.user_id,
        seed.workspace_id,
        seed.authoring_context_id
    )
    .execute(pool)
    .await
    .expect("attachment");
    attachment_id
}

async fn append_bulk_log_events(pool: &PgPool, run_id: Uuid, count: i64) {
    let mut tx = pool.begin().await.expect("bulk event transaction");
    let available_sequence = sqlx::query_scalar!(
        "SELECT available_sequence FROM run_event_heads WHERE run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_one(&mut *tx)
    .await
    .expect("event head");
    sqlx::query!(
        r#"
        INSERT INTO events (run_id, run_sequence, event_type, payload)
        SELECT $1,
               $2 + generated.sequence,
               'log',
               jsonb_build_object('message', 'inspector bulk log')
        FROM generate_series(1::bigint, $3::bigint) AS generated(sequence)
        "#,
        run_id,
        available_sequence,
        count,
    )
    .execute(&mut *tx)
    .await
    .expect("bulk events");
    sqlx::query!(
        "UPDATE run_event_heads SET available_sequence = $2, updated_at = now() WHERE run_id = $1",
        run_id,
        available_sequence + count,
    )
    .execute(&mut *tx)
    .await
    .expect("advance event head");
    tx.commit().await.expect("commit bulk events");
}

#[tokio::test]
async fn bootstrap_admits_accessible_runs_and_scopes_queries() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());

    // Both runs belong to the user's lab → both admitted.
    let admitted = verify_inspector_session_runs(
        &store,
        &[seed.run_a, seed.run_a, seed.run_b, seed.run_a],
        seed.user_id,
        seed.lab_id,
    )
    .await
    .expect("verify");
    assert_eq!(admitted, vec![seed.run_a, seed.run_b]);

    // query_events returns the run's events.
    let events = inspector_query_events(&store, &admitted, &[], None, None, 1000)
        .await
        .expect("query_events");
    assert_eq!(events.len(), 4);
    let filtered_events = inspector_query_events(
        &store,
        &admitted,
        &["metric".to_string()],
        Some("loss"),
        Some("metrics"),
        1000,
    )
    .await
    .expect("filtered backward query_events");
    assert_eq!(filtered_events.len(), 2);
    assert_eq!(filtered_events[0]["run_sequence"], "3");
    assert_eq!(filtered_events[1]["run_sequence"], "1");

    let clamped_events = inspector_query_events(&store, &admitted, &[], None, None, 0)
        .await
        .expect("clamped query_events");
    assert_eq!(clamped_events.len(), 1);
    // search_artifacts finds the run's artifact; get_artifact_meta resolves
    // it — but only within the session's scope.
    let page =
        inspector_search_artifacts(&store, &admitted, None, &[], None, None, 100, None, None)
            .await
            .expect("search");
    assert_eq!(page.artifacts.len(), 1);
    assert!(page.next_position.is_none());
    let checkpoint_tags = vec!["checkpoint".to_string()];
    let filtered = inspector_search_artifacts(
        &store,
        &admitted,
        None,
        &checkpoint_tags,
        Some("art"),
        Some("application/octet-stream"),
        100,
        None,
        None,
    )
    .await
    .expect("filtered search");
    assert_eq!(filtered.artifacts.len(), 1);
    assert_eq!(filtered.artifacts[0]["id"], seed.artifact_id.to_string());
    assert!(filtered.artifacts[0].get("artifact_id").is_none());
    let meta = inspector_get_artifact_meta(&store, &admitted, seed.artifact_id)
        .await
        .expect("meta");
    let meta = meta.expect("in-scope artifact resolves");
    assert_eq!(meta["id"], seed.artifact_id.to_string());
    assert!(meta.get("artifact_id").is_none());
    // The same artifact is invisible to a session scoped to only run B.
    let out_of_scope = inspector_get_artifact_meta(&store, &[seed.run_b], seed.artifact_id)
        .await
        .expect("meta scope");
    assert!(out_of_scope.is_none(), "out-of-scope artifact never leaks");

    let tied_artifact_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO artifacts (
            id, lab_id, name, source_kind, run_id, mime_type,
            tags, metadata, created_at
        )
        SELECT $1, lab_id, 'art-tied', source_kind, run_id, mime_type,
               tags, metadata, created_at
        FROM artifacts
        WHERE id = $2
        "#,
        tied_artifact_id,
        seed.artifact_id,
    )
    .execute(&pool)
    .await
    .expect("tied artifact");
    let mut expected_tied_order = [seed.artifact_id, tied_artifact_id];
    expected_tied_order.sort_by(|left, right| right.cmp(left));
    let first_page =
        inspector_search_artifacts(&store, &admitted, None, &[], None, None, 1, None, None)
            .await
            .expect("first deterministic artifact page");
    let second_page = inspector_search_artifacts(
        &store,
        &admitted,
        None,
        &[],
        None,
        None,
        1,
        first_page.next_position.as_ref(),
        None,
    )
    .await
    .expect("second deterministic artifact page");
    assert_eq!(
        first_page.artifacts[0]["id"],
        expected_tied_order[0].to_string()
    );
    assert_eq!(
        second_page.artifacts[0]["id"],
        expected_tied_order[1].to_string()
    );
    assert!(second_page.next_position.is_none());
    let latest = inspector_latest_artifacts(&store, &admitted, None, &[], None, None, None)
        .await
        .expect("latest artifact per run");
    assert_eq!(latest.len(), 1);
    assert_eq!(latest[0]["id"], expected_tied_order[0].to_string());

    let _ = seed.lab_id;
    let _ = seed.workspace_id;
}

#[tokio::test]
async fn inspector_scopes_original_artifacts_through_live_reused_outputs() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool);
    sqlx::query!(
        "UPDATE artifacts SET producer_attempt_id = $1, node_id = 'metrics' WHERE id = $2",
        seed.metric_attempt_id,
        seed.artifact_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    let source = store
        .create_execution_output(
            &format!("inspector-source-output:{}", Uuid::new_v4()),
            ExecutionOutputCreate {
                owner: ExecutionOutputOwner::Attempt(seed.metric_attempt_id),
                lab_id: seed.lab_id,
                run_id: seed.run_a,
                node_id: "metrics".to_string(),
                output_name: "checkpoint".to_string(),
                resolution_origin: "executed".to_string(),
                effective_cache_key: Some("inspector-cache".to_string()),
                output_generation_id: Uuid::new_v4(),

                name: Some("art".to_string()),
                tags: vec!["checkpoint".to_string()],
                metadata: serde_json::json!({}),

                source_execution_output_id: None,
                code_sha: None,

                value: athena_core_control::logical_value::LogicalValue::ArtifactRef(
                    athena_core_control::logical_value::ArtifactRef {
                        artifact_id: seed.artifact_id.to_string(),
                        name: None,
                        external_uri: None,
                        content: None,
                    },
                ),
                blob_sources: std::collections::BTreeMap::new(),
            },
        )
        .await
        .expect("create inspector source output")
        .output;
    let reused = store
        .clone_execution_output(
            &format!("inspector-reused-output:{}", Uuid::new_v4()),
            source.execution_output_id,
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Run,
                lab_id: seed.lab_id,
                run_id: seed.run_b,
                node_id: RUN_OUTPUT_NODE_ID.to_string(),
                output_name: "checkpoint".to_string(),
                resolution_origin: "cached".to_string(),
                effective_cache_key: Some("inspector-cache".to_string()),
                code_sha: None,
            },
        )
        .await
        .expect("reuse artifact output into inspector target run")
        .output;
    let target_artifact_id = reused
        .references
        .iter()
        .find_map(|reference| reference.artifact_id)
        .expect("reused output references the original artifact");
    assert_eq!(target_artifact_id, seed.artifact_id);
    assert_eq!(
        reused.source_execution_output_id,
        Some(source.execution_output_id)
    );

    let page = inspector_search_artifacts(
        &store,
        &[seed.run_b],
        None,
        &[],
        None,
        None,
        100,
        None,
        None,
    )
    .await
    .expect("search target run artifacts");
    assert_eq!(page.artifacts[0]["id"], target_artifact_id.to_string());
    assert!(
        inspector_get_artifact_meta(&store, &[seed.run_b], target_artifact_id)
            .await
            .expect("read target artifact metadata")
            .is_some()
    );
    let meta = inspector_get_artifact_meta(&store, &[seed.run_b], seed.artifact_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        meta["run_id"],
        seed.run_a.to_string(),
        "metadata retains the producer"
    );
    let latest = inspector_latest_artifacts(&store, &[seed.run_b], None, &[], None, None, None)
        .await
        .unwrap();
    assert_eq!(latest.len(), 1);
    assert_eq!(latest[0]["id"], seed.artifact_id.to_string());
    assert_eq!(latest[0]["matched_run_id"], seed.run_b.to_string());

    let combined = inspector_search_artifacts(
        &store,
        &[seed.run_a, seed.run_b],
        None,
        &[],
        None,
        None,
        100,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        combined.artifacts.len(),
        1,
        "shared artifacts are deduplicated"
    );

    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(store.pool(), &auth, seed.user_id)
            .await
            .unwrap();
    let router = athena_control_api::artifacts_read::routes(store.clone(), auth, None);
    for run_id in [seed.run_a, seed.run_b] {
        let response = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri(format!(
                        "/api/v1/artifacts?lab_id={}&run_id={run_id}",
                        seed.lab_id
                    ))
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
        let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(payload["total"], 1);
        let artifact = &payload["artifacts"][0];
        assert_eq!(artifact["id"], seed.artifact_id.to_string());
        assert_eq!(artifact["run_id"], seed.run_a.to_string());
        assert_eq!(
            artifact["producer_attempt"]["id"],
            seed.metric_attempt_id.to_string()
        );
        assert_eq!(artifact["producer_attempt"]["number"], 1);
        if run_id == seed.run_b {
            assert_eq!(artifact["output_node_id"], RUN_OUTPUT_NODE_ID);
            assert_eq!(
                artifact["reuse"]["source_artifact_id"],
                seed.artifact_id.to_string()
            );
        }
    }
    // Returning the same artifact within its producer Run is another usage, too.
    store
        .clone_execution_output(
            &format!("inspector-same-run-output:{}", Uuid::new_v4()),
            source.execution_output_id,
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Run,
                lab_id: seed.lab_id,
                run_id: seed.run_a,
                node_id: RUN_OUTPUT_NODE_ID.to_string(),
                output_name: "checkpoint".to_string(),
                resolution_origin: "executed".to_string(),
                effective_cache_key: None,
                code_sha: None,
            },
        )
        .await
        .unwrap();
    for node in [None, Some("metrics"), Some(RUN_OUTPUT_NODE_ID)] {
        let expected_count = if node.is_none() { 2 } else { 1 };
        for search in [false, true] {
            let request = if search {
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v1/artifacts/search")
                    .header("Content-Type", "application/json")
                    .header("Authorization", format!("Bearer {token}"))
                    .body(axum::body::Body::from(
                        serde_json::json!({
                            "lab_id": seed.lab_id, "run_ids": [seed.run_a], "node_id": node,
                        })
                        .to_string(),
                    ))
                    .unwrap()
            } else {
                axum::http::Request::builder()
                    .uri(format!(
                        "/api/v1/artifacts?lab_id={}&run_id={}{}",
                        seed.lab_id,
                        seed.run_a,
                        node.map(|id| format!("&node_id={id}")).unwrap_or_default()
                    ))
                    .header("Authorization", format!("Bearer {token}"))
                    .body(axum::body::Body::empty())
                    .unwrap()
            };
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(payload["total"], expected_count);
            assert_eq!(
                payload["artifacts"].as_array().unwrap().len(),
                expected_count as usize
            );
            for usage in payload["artifacts"].as_array().unwrap() {
                assert_eq!(usage["id"], seed.artifact_id.to_string());
                assert_eq!(usage["node_id"], "metrics");
                if let Some(node) = node {
                    assert_eq!(usage["output_node_id"], node);
                }
            }
        }
    }
    let same_run = inspector_search_artifacts(
        &store,
        &[seed.run_a],
        Some(RUN_OUTPUT_NODE_ID),
        &[],
        None,
        None,
        100,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(same_run.artifacts.len(), 1);
    assert_eq!(same_run.artifacts[0]["id"], seed.artifact_id.to_string());

    sqlx::query!("UPDATE execution_outputs SET deleted_at = now(), deleted_reason = 'test_deleted' WHERE id = $1", reused.execution_output_id)
        .execute(store.pool()).await.unwrap();
    assert!(
        inspector_get_artifact_meta(&store, &[seed.run_b], seed.artifact_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(inspector_search_artifacts(
        &store,
        &[seed.run_b],
        None,
        &[],
        None,
        None,
        100,
        None,
        None
    )
    .await
    .unwrap()
    .artifacts
    .is_empty());
    assert!(
        inspector_get_artifact_meta(&store, &[seed.run_a], seed.artifact_id)
            .await
            .unwrap()
            .is_some()
    );
    // An unrelated artifact in the producer run must never be admitted merely
    // because one of its siblings is consumed by B.
    let unrelated = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts (id, lab_id, run_id, name, source_kind, external_uri, tags, metadata) \
         VALUES ($1, $2, $3, 'unrelated', 'external', 's3://inspector/unrelated', '{}'::varchar[], '{}'::jsonb)",
        unrelated, seed.lab_id, seed.run_a
    ).execute(store.pool()).await.unwrap();
    let consumer = sqlx::query_scalar!(
        "SELECT id FROM execution_attempts WHERE run_id = $1 AND node_id = 'metrics' LIMIT 1",
        seed.run_b
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    let call = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO runtime_calls (id, parent_execution_attempt_id, run_id, call_key, request_hash, state, source, exact_code_ref, expected_output_names) \
         VALUES ($1, $2, (SELECT run_id FROM execution_attempts WHERE id = $2), 'inspector-scope', $3, 'pending', '{}'::jsonb, '{}'::jsonb, '[]'::jsonb)",
        call, consumer, "c".repeat(64)
    ).execute(store.pool()).await.unwrap();
    let attachment_id = seed_attachment(store.pool(), &seed).await;
    let auth = AuthConfig::default();
    let (access_token, _) =
        athena_control_api::auth_routes::issue_browser_session(store.pool(), &auth, seed.user_id)
            .await
            .unwrap();
    let content_router = athena_control_api::inspector_proxy::asset_routes(
        store.clone(),
        auth,
        athena_control_api::data_plane::DataPlaneState::from_pairs(vec![
            ("MANAGED_ARTIFACT_STORE_PROVIDER".into(), "s3".into()),
            (
                "MANAGED_ARTIFACT_STORE_S3_BUCKET".into(),
                "inspector-fixture".into(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL".into(),
                "https://storage.example.test".into(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID".into(),
                "test".into(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY".into(),
                "test-secret".into(),
            ),
        ]),
    );
    let context = serde_json::json!({
        "session_key": athena_control_api::inspector_proxy::build_inspector_session_key(attachment_id, "my_inspector", &[seed.run_b]),
        "context": {"package_name": "my_inspector", "run_ids": [seed.run_b]},
    });
    for edge in [
        "run_artifact",
        "run_output",
        "attempt",
        "call_artifact",
        "call_output",
    ] {
        match edge {
            "run_artifact" | "run_output" => {
                sqlx::query!(
                    "INSERT INTO run_input_lineage (run_id, input_path, artifact_id, source_execution_output_id) VALUES ($1, '/input', $2, $3)",
                    seed.run_b,
                    (edge == "run_artifact").then_some(seed.artifact_id),
                    (edge == "run_output").then_some(source.execution_output_id)
                ).execute(store.pool()).await.unwrap();
            }
            "attempt" => {
                sqlx::query!(
                    "UPDATE execution_attempts SET input_artifact_ids = $2 WHERE id = $1",
                    consumer,
                    // Multiple input leaves can resolve to the same artifact.
                    // A reference to a removed artifact must not expose others.
                    serde_json::json!([
                        seed.artifact_id.to_string(),
                        seed.artifact_id.to_string(),
                        Uuid::new_v4().to_string()
                    ])
                )
                .execute(store.pool())
                .await
                .unwrap();
            }
            _ => {
                sqlx::query!(
                    "INSERT INTO runtime_call_input_lineage (runtime_call_id, input_path, artifact_id, source_execution_output_id) VALUES ($1, '/input', $2, $3)",
                    call,
                    (edge == "call_artifact").then_some(seed.artifact_id),
                    (edge == "call_output").then_some(source.execution_output_id)
                ).execute(store.pool()).await.unwrap();
            }
        }
        let page = inspector_search_artifacts(
            &store,
            &[seed.run_b],
            None,
            &[],
            None,
            None,
            100,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(page.artifacts.len(), 1, "{edge}");
        assert_eq!(
            page.artifacts[0]["id"],
            seed.artifact_id.to_string(),
            "{edge}"
        );
        let meta = inspector_get_artifact_meta(&store, &[seed.run_b], seed.artifact_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(meta["run_id"], seed.run_a.to_string(), "{edge}");
        assert!(
            inspector_get_artifact_meta(&store, &[seed.run_b], unrelated)
                .await
                .unwrap()
                .is_none(),
            "{edge}"
        );
        assert!(inspector_get_artifact_meta(&store, &[], seed.artifact_id)
            .await
            .unwrap()
            .is_none());
        let latest = inspector_latest_artifacts(&store, &[seed.run_b], None, &[], None, None, None)
            .await
            .unwrap();
        assert_eq!(latest.len(), 1, "{edge}");
        assert_eq!(latest[0]["matched_run_id"], seed.run_b.to_string());
        let filtered = inspector_search_artifacts(
            &store,
            &[seed.run_b],
            Some("metrics"),
            &[],
            None,
            None,
            100,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            filtered.artifacts.len(),
            usize::from(!edge.starts_with("run_")),
            "{edge}"
        );
        assert!(inspector_search_artifacts(
            &store,
            &[seed.run_b],
            Some("unrelated-node"),
            &[],
            None,
            None,
            100,
            None,
            None
        )
        .await
        .unwrap()
        .artifacts
        .is_empty());
        for (artifact_id, expected) in [
            (seed.artifact_id, axum::http::StatusCode::OK),
            (unrelated, axum::http::StatusCode::NOT_FOUND),
        ] {
            let response = content_router.clone().oneshot(axum::http::Request::builder()
                .method("POST")
                .uri(format!("/api/attachments/{attachment_id}/inspector-sessions/artifacts/{artifact_id}/data"))
                .header("Authorization", format!("Bearer {access_token}"))
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(context.to_string())).unwrap()).await.unwrap();
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(
                status,
                expected,
                "content scope for {edge}: {}",
                String::from_utf8_lossy(&bytes)
            );
            if artifact_id == seed.artifact_id {
                let descriptor: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(descriptor["artifact_id"], seed.artifact_id.to_string());
                assert!(descriptor["access_url"]
                    .as_str()
                    .unwrap()
                    .starts_with("https://storage.example.test/"));
            }
        }
        sqlx::query!(
            "DELETE FROM run_input_lineage WHERE run_id = $1",
            seed.run_b
        )
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query!(
            "DELETE FROM runtime_call_input_lineage WHERE runtime_call_id = $1",
            call
        )
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query!(
            "UPDATE execution_attempts SET input_artifact_ids = '[]'::jsonb WHERE id = $1",
            consumer
        )
        .execute(store.pool())
        .await
        .unwrap();
        assert!(
            inspector_get_artifact_meta(&store, &[seed.run_b], seed.artifact_id)
                .await
                .unwrap()
                .is_none(),
            "removed {edge}"
        );
    }
}

#[tokio::test]
async fn bootstrap_rejects_runs_in_inaccessible_labs() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());

    // A stranger with no lab membership admits none of the runs.
    let stranger = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        stranger,
        format!("stranger-{stranger}@test.local"),
    )
    .await;

    let error =
        verify_inspector_session_runs(&store, &[seed.run_a, seed.run_b], stranger, seed.lab_id)
            .await
            .expect_err("inaccessible runs must reject the complete inspector session");
    assert!(matches!(
        error,
        athena_core_control_service::store::StoreError::Forbidden(_)
    ));

    let wrong_surface =
        verify_inspector_session_runs(&store, &[seed.run_a], seed.user_id, Uuid::new_v4())
            .await
            .expect_err("a viewable run from another surface lab must still be rejected");
    assert!(matches!(
        wrong_surface,
        athena_core_control_service::store::StoreError::Forbidden(_)
    ));
}

// ---------------------------------------------------------------------------
// Route-level proof: drive a real POST through the mounted bootstrap router,
// asserting the full assembly (auth -> resolve -> verify -> key ->
// payload) — the integration coverage that makes i4 (deleting the Python
// route) safe. Uses tower::ServiceExt::oneshot against the native router.
// ---------------------------------------------------------------------------

use athena_control_api::auth::AuthConfig;
use athena_control_api::inspector_proxy::bootstrap_routes;
use tower::ServiceExt;

async fn post_inspector_query(
    router: &axum::Router,
    attachment_id: Uuid,
    access_token: &str,
    body: serde_json::Value,
) -> (axum::http::StatusCode, serde_json::Value) {
    let response = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/attachments/{attachment_id}/inspector-sessions/query"
                ))
                .header("Authorization", format!("Bearer {access_token}"))
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .expect("query request"),
        )
        .await
        .expect("query response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("query response body");
    let payload = serde_json::from_slice(&bytes).unwrap_or_else(|_| {
        serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned())
    });
    (status, payload)
}

#[tokio::test]
async fn bootstrap_route_returns_the_session_payload() {
    let Some(pool) = connect().await else { return };
    // A stable secret for the test's token minting + verification.
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "inspector-route-test-secret",
    );
    let seed = seed(&pool).await;
    let attachment_id = seed_attachment(&pool, &seed).await;
    let store = PgCoreControlStore::new(pool.clone());

    let (access_token, _refresh) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        seed.user_id,
    )
    .await
    .expect("token");

    let router = bootstrap_routes(store.clone(), AuthConfig::default(), inspector_origin()).merge(
        athena_control_api::inspector_proxy::asset_routes(
            store,
            AuthConfig::default(),
            athena_control_api::data_plane::DataPlaneState::default(),
        ),
    );
    let body = serde_json::json!({
        "package_name": "my_inspector",
        "run_ids": [seed.run_a.to_string(), seed.run_b.to_string()],
    });
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(format!(
            "/api/attachments/{attachment_id}/inspector-sessions/bootstrap"
        ))
        .header("Authorization", format!("Bearer {access_token}"))
        .header("Content-Type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    // Opening and refreshing the grant needs only compact context, even when
    // execution plans, attempts, events, and artifacts cannot be read at all.
    let mut history = pool.begin().await.unwrap();
    sqlx::query!("LOCK TABLE events, artifacts, compiled_execution_plans, execution_attempts IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *history)
        .await
        .unwrap();
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        router.clone().oneshot(request),
    )
    .await;
    let renewal_request = axum::http::Request::builder()
        .method("POST")
        .uri(format!(
            "/api/attachments/{attachment_id}/inspector-sessions/bootstrap"
        ))
        .header("Authorization", format!("Bearer {access_token}"))
        .header("Content-Type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let renewal = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        router.clone().oneshot(renewal_request),
    )
    .await;
    history.rollback().await.unwrap();
    let response = response
        .expect("bootstrap must not wait for history")
        .expect("response");
    assert_eq!(
        renewal
            .expect("grant renewal must not wait for history")
            .unwrap()
            .status(),
        axum::http::StatusCode::OK
    );
    assert_eq!(response.status(), axum::http::StatusCode::OK);

    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let payload: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert!(payload["session_key"]
        .as_str()
        .unwrap()
        .starts_with("inspector:"));
    assert_eq!(payload["package_name"], "my_inspector");
    assert_eq!(
        payload["inspector_origin"],
        "https://inspectors.example.test"
    );
    assert!(payload["bundle_url"]
        .as_str()
        .expect("bundle URL")
        .starts_with(&format!(
            "https://inspectors.example.test/api/attachments/{attachment_id}/inspector/my_inspector/bundles/{}/{}/dist/index.html?grant=",
            seed.binding_id, "b".repeat(64)
        )));
    assert!(payload.get("data_summary").is_none());
    assert_eq!(
        payload["runs"],
        serde_json::json!([
            { "id": seed.run_a, "run_number": 1, "name": "run-0", "branch": null, "status": "created" },
            { "id": seed.run_b, "run_number": 2, "name": "run-1", "branch": null, "status": "created" },
        ])
    );
    assert!(payload.get("run_ids").is_none());
    assert_eq!(payload["asset_grant_renew_after_seconds"], 600);

    let bundle_url = url::Url::parse(payload["bundle_url"].as_str().unwrap()).unwrap();
    let grant = bundle_url
        .query_pairs()
        .find(|(key, _)| key == "grant")
        .map(|(_, value)| value.into_owned())
        .expect("signed asset grant");
    let renew = |name: &str, grant: &str| {
        axum::http::Request::builder()
            .method("POST")
            .uri(format!(
                "/api/attachments/{attachment_id}/inspector/{name}/__grant"
            ))
            .header("Content-Type", "application/json")
            .body(axum::body::Body::from(
                serde_json::json!({ "grant": grant }).to_string(),
            ))
            .unwrap()
    };
    let renewed = router
        .clone()
        .oneshot(renew("my_inspector", &grant))
        .await
        .expect("renewal response");
    assert_eq!(renewed.status(), axum::http::StatusCode::NO_CONTENT);
    let cookie = renewed
        .headers()
        .get(axum::http::header::SET_COOKIE)
        .expect("renewed cookie")
        .to_str()
        .unwrap();
    assert!(cookie.contains(&format!(
        "Path=/api/attachments/{attachment_id}/inspector/my_inspector"
    )));
    assert!(cookie.contains("HttpOnly; SameSite=Strict"));
    let wrong_package = router
        .clone()
        .oneshot(renew("other", &grant))
        .await
        .expect("wrong-package renewal response");
    assert_eq!(wrong_package.status(), axum::http::StatusCode::FORBIDDEN);
    let mut cookie_only_request = renew("my_inspector", "");
    cookie_only_request.headers_mut().insert(
        axum::http::header::COOKIE,
        format!("_athena_inspector_grant={grant}").parse().unwrap(),
    );
    let cookie_alone = router
        .clone()
        .oneshot(cookie_only_request)
        .await
        .expect("cookie-only renewal response");
    assert_eq!(cookie_alone.status(), axum::http::StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn query_route_dispatches_and_enforces_scope() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "inspector-route-test-secret",
    );
    let seed = seed(&pool).await;
    let attachment_id = seed_attachment(&pool, &seed).await;
    let store = PgCoreControlStore::new(pool.clone());
    let (access_token, _refresh) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        seed.user_id,
    )
    .await
    .expect("token");

    // First bootstrap to obtain the real session key over both runs.
    let router = bootstrap_routes(store.clone(), AuthConfig::default(), inspector_origin());
    let boot = router
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/attachments/{attachment_id}/inspector-sessions/bootstrap"
                ))
                .header("Authorization", format!("Bearer {access_token}"))
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::json!({
                        "package_name": "my_inspector",
                        "run_ids": [seed.run_a.to_string(), seed.run_b.to_string()],
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("bootstrap");
    assert_eq!(boot.status(), axum::http::StatusCode::OK);
    let boot_bytes = axum::body::to_bytes(boot.into_body(), usize::MAX)
        .await
        .expect("boot body");
    let boot_payload: serde_json::Value = serde_json::from_slice(&boot_bytes).expect("boot json");
    let session_key = boot_payload["session_key"].as_str().unwrap().to_string();

    // A query_events with the real key succeeds and returns the run's events.
    let router = bootstrap_routes(store.clone(), AuthConfig::default(), inspector_origin());
    let ok = router
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/attachments/{attachment_id}/inspector-sessions/query"
                ))
                .header("Authorization", format!("Bearer {access_token}"))
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::json!({
                        "session_key": session_key,
                        "context": {
                            "package_name": "my_inspector",
                            "run_ids": [seed.run_a.to_string(), seed.run_b.to_string()],
                        },
                        "query_name": "query_events",
                        "params": {},
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("query");
    assert_eq!(ok.status(), axum::http::StatusCode::OK);
    let ok_bytes = axum::body::to_bytes(ok.into_body(), usize::MAX)
        .await
        .expect("ok body");
    let ok_payload: serde_json::Value = serde_json::from_slice(&ok_bytes).expect("ok json");
    assert_eq!(ok_payload["events"].as_array().unwrap().len(), 4);

    let router = bootstrap_routes(store.clone(), AuthConfig::default(), inspector_origin());
    let query_body = |query_name: &str, params: serde_json::Value| {
        serde_json::json!({
            "session_key": session_key,
            "context": {
                "package_name": "my_inspector",
                "run_ids": [seed.run_a.to_string(), seed.run_b.to_string()],
            },
            "query_name": query_name,
            "params": params,
        })
    };

    // A shared browser snapshot still requires fresh authorization for every
    // consumer. The authorization-only route uses the same admission as reads.
    for (token, series_run, expected) in [
        (
            access_token.as_str(),
            seed.run_a,
            axum::http::StatusCode::NO_CONTENT,
        ),
        (
            access_token.as_str(),
            Uuid::new_v4(),
            axum::http::StatusCode::FORBIDDEN,
        ),
        (
            "invalid-token",
            seed.run_a,
            axum::http::StatusCode::UNAUTHORIZED,
        ),
    ] {
        let response = router.clone().oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!("/api/attachments/{attachment_id}/inspector-sessions/authorize-metric-read"))
                .header("Authorization", format!("Bearer {token}"))
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(query_body("read_metric_points", serde_json::json!({
                    "series": { "run_id": series_run, "node_id": "metrics", "name": "loss" },
                    "mode": { "kind": "sampled", "max_points": 100 },
                })).to_string())).unwrap()
        ).await.unwrap();
        assert_eq!(response.status(), expected);
        if expected == axum::http::StatusCode::NO_CONTENT {
            assert!(axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .is_empty());
        }
    }

    for selection in ["page", "latest_per_run"] {
        let (status, payload) = post_inspector_query(
            &router,
            attachment_id,
            &access_token,
            query_body(
                "search_artifacts",
                serde_json::json!({"selection": selection}),
            ),
        )
        .await;
        assert_eq!(status, axum::http::StatusCode::OK);
        assert_eq!(payload["artifacts"].as_array().unwrap().len(), 1);
        assert!(payload["next_cursor"].is_null());
        if selection == "latest_per_run" {
            assert_eq!(
                payload["artifacts"][0]["matched_run_id"],
                seed.run_a.to_string()
            );
        }
    }
    for params in [
        serde_json::json!({"selection": "latest_per_run", "limit": 1}),
        serde_json::json!({"node_id": "metrics", "target": {"node": "metrics"}}),
    ] {
        let (status, _) = post_inspector_query(
            &router,
            attachment_id,
            &access_token,
            query_body("search_artifacts", params),
        )
        .await;
        assert_eq!(status, axum::http::StatusCode::UNPROCESSABLE_ENTITY);
    }
    let (status, _) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body("latest_artifacts", serde_json::json!({})),
    )
    .await;
    assert!(
        !status.is_success(),
        "removed operation must not remain an alias"
    );
    for (target, expected) in [
        (serde_json::json!({"node": "metric.*"}), 2),
        (serde_json::json!({"node": "missing"}), 0),
        (
            serde_json::json!({"block": {"repo_url": "https://example.com/inspector.git", "block_key": "blocks/metrics.py:metrics"}}),
            2,
        ),
    ] {
        let (status, payload) = post_inspector_query(
            &router,
            attachment_id,
            &access_token,
            query_body("list_metric_series", serde_json::json!({"target": target})),
        )
        .await;
        assert_eq!(status, axum::http::StatusCode::OK);
        assert_eq!(payload["series"].as_array().unwrap().len(), expected);
    }

    let (malformed_status, _) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "list_metric_series",
            serde_json::json!({ "run_ids": [seed.run_a.to_string(), "not-a-uuid"] }),
        ),
    )
    .await;
    assert_eq!(
        malformed_status,
        axum::http::StatusCode::UNPROCESSABLE_ENTITY
    );

    let (outside_status, _) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "list_metric_series",
            serde_json::json!({ "run_ids": [Uuid::new_v4().to_string()] }),
        ),
    )
    .await;
    assert_eq!(outside_status, axum::http::StatusCode::FORBIDDEN);

    let (list_status, list_payload) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "list_metric_series",
            serde_json::json!({
                "run_ids": [seed.run_a.to_string(), seed.run_a.to_string()],
                "limit": 100
            }),
        ),
    )
    .await;
    assert_eq!(list_status, axum::http::StatusCode::OK);
    let listed_series = list_payload["series"].as_array().expect("metric series");
    assert_eq!(listed_series.len(), 2);
    assert_eq!(listed_series[0]["key"]["name"], "accuracy");
    assert_eq!(listed_series[0]["key"]["node_id"], "metrics");
    assert_eq!(listed_series[0]["point_count"], 1);
    assert_eq!(listed_series[0]["latest"]["value"], 1.0);
    assert_eq!(listed_series[1]["key"]["name"], "loss");
    assert_eq!(listed_series[1]["point_count"], 2);
    assert_eq!(listed_series[1]["first"]["value"], 0.0);
    assert_eq!(listed_series[1]["latest"]["value"], 2.0);
    assert!(list_payload["next_cursor"].is_null());

    let (empty_list_status, empty_list_payload) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "list_metric_series",
            serde_json::json!({ "run_ids": [seed.run_b.to_string()] }),
        ),
    )
    .await;
    assert_eq!(empty_list_status, axum::http::StatusCode::OK);
    assert!(empty_list_payload["series"]
        .as_array()
        .expect("empty metric series")
        .is_empty());

    let (sampled_status, sampled_payload) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "read_metric_points",
            serde_json::json!({
                "series": {
                    "run_id": seed.run_a.to_string(),
                    "node_id": "metrics",
                    "name": "loss"
                },
                "mode": {"kind": "sampled", "max_points": 2}
            }),
        ),
    )
    .await;
    assert_eq!(sampled_status, axum::http::StatusCode::OK);
    assert_eq!(sampled_payload["series"]["run_id"], seed.run_a.to_string());
    assert_eq!(sampled_payload["series"]["node_id"], "metrics");
    assert_eq!(sampled_payload["series"]["name"], "loss");
    assert_eq!(sampled_payload["source_point_count"], 2);
    assert_eq!(sampled_payload["sampled"], true);
    assert_eq!(sampled_payload["has_more"], false);
    assert_eq!(sampled_payload["points"][0]["value"], 0.0);
    assert_eq!(sampled_payload["points"][1]["value"], 2.0);
    assert!(sampled_payload["snapshot_upper_sequence"].is_string());

    let (raw_first_status, raw_first_payload) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "read_metric_points",
            serde_json::json!({
                "series": {
                    "run_id": seed.run_a.to_string(),
                    "node_id": "metrics",
                    "name": "loss"
                },
                "mode": {"kind": "raw", "limit": 1, "direction": "forward"}
            }),
        ),
    )
    .await;
    assert_eq!(raw_first_status, axum::http::StatusCode::OK);
    assert_eq!(raw_first_payload["points"].as_array().unwrap().len(), 1);
    assert_eq!(raw_first_payload["points"][0]["value"], 0.0);
    assert_eq!(raw_first_payload["source_point_count"], 2);
    assert_eq!(raw_first_payload["sampled"], false);
    assert_eq!(raw_first_payload["has_more"], true);
    let raw_cursor = raw_first_payload["next_cursor"]
        .as_str()
        .expect("raw cursor")
        .to_string();
    let (raw_second_status, raw_second_payload) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "read_metric_points",
            serde_json::json!({
                "series": {
                    "run_id": seed.run_a.to_string(),
                    "node_id": "metrics",
                    "name": "loss"
                },
                "mode": {"kind": "raw", "limit": 1, "direction": "forward", "cursor": raw_cursor}
            }),
        ),
    )
    .await;
    assert_eq!(raw_second_status, axum::http::StatusCode::OK);
    assert_eq!(raw_second_payload["points"].as_array().unwrap().len(), 1);
    assert_eq!(raw_second_payload["points"][0]["value"], 2.0);
    assert_eq!(raw_second_payload["has_more"], false);
    assert!(raw_second_payload["next_cursor"].is_null());
    assert_eq!(
        raw_second_payload["snapshot_upper_sequence"],
        raw_first_payload["snapshot_upper_sequence"]
    );

    for invalid_params in [
        serde_json::json!({
            "run_ids": [seed.run_a.to_string()],
            "metric_names": "loss",
        }),
        serde_json::json!({
            "run_ids": [seed.run_a.to_string()],
            "limit": "100",
        }),
        serde_json::json!({
            "run_ids": [seed.run_a.to_string()],
            "unexpected": true,
        }),
    ] {
        let (invalid_status, _) = post_inspector_query(
            &router,
            attachment_id,
            &access_token,
            query_body("list_metric_series", invalid_params),
        )
        .await;
        assert_eq!(invalid_status, axum::http::StatusCode::UNPROCESSABLE_ENTITY);
    }

    let (outside_series_status, _) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "read_metric_points",
            serde_json::json!({
                "series": {
                    "run_id": Uuid::new_v4().to_string(),
                    "node_id": null,
                    "name": "loss"
                },
                "mode": {"kind": "raw", "limit": 1}
            }),
        ),
    )
    .await;
    assert_eq!(outside_series_status, axum::http::StatusCode::FORBIDDEN);

    let (filtered_status, filtered_payload) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "query_events",
            serde_json::json!({
                "run_ids": [seed.run_a.to_string()],
                "event_types": ["metric"],
                "event_name": "loss",
                "node_id": "metrics",
                "limit": 100,
            }),
        ),
    )
    .await;
    assert_eq!(filtered_status, axum::http::StatusCode::OK);
    let filtered_events = filtered_payload["events"]
        .as_array()
        .expect("filtered events");
    assert_eq!(filtered_events.len(), 2);
    assert_eq!(filtered_events[0]["run_sequence"], "3");
    assert_eq!(filtered_events[1]["run_sequence"], "1");

    append_bulk_log_events(&pool, seed.run_a, 1_001).await;
    let (bounded_status, bounded_payload) = post_inspector_query(
        &router,
        attachment_id,
        &access_token,
        query_body(
            "query_events",
            serde_json::json!({
                "run_ids": [seed.run_a.to_string()],
                "limit": 50_000,
            }),
        ),
    )
    .await;
    assert_eq!(bounded_status, axum::http::StatusCode::OK);
    assert_eq!(
        bounded_payload["events"]
            .as_array()
            .expect("bounded events")
            .len(),
        1_000
    );

    // A mismatched session key is rejected (the key binds the context).
    let router = bootstrap_routes(store, AuthConfig::default(), inspector_origin());
    let denied = router
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/attachments/{attachment_id}/inspector-sessions/query"
                ))
                .header("Authorization", format!("Bearer {access_token}"))
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::json!({
                        "session_key": "inspector:forged000000000000000",
                        "context": {
                            "package_name": "my_inspector",
                            "run_ids": [seed.run_a.to_string(), seed.run_b.to_string()],
                        },
                        "query_name": "query_events",
                        "params": {},
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("denied");
    assert_eq!(denied.status(), axum::http::StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn attachment_bootstrap_is_visible_only_to_the_attachment_owner() {
    async fn bootstrap(
        router: &axum::Router,
        attachment_id: Uuid,
        token: &str,
    ) -> axum::http::StatusCode {
        router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/attachments/{attachment_id}/inspector-sessions/bootstrap"
                    ))
                    .header("Authorization", format!("Bearer {token}"))
                    .header("Content-Type", "application/json")
                    .body(axum::body::Body::from(
                        serde_json::json!({"package_name": "my_inspector", "run_ids": []})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .expect("bootstrap")
            .status()
    }

    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "inspector-route-test-secret",
    );
    let seed = seed(&pool).await;
    let collaborator = Uuid::new_v4();
    let outsider = Uuid::new_v4();
    for (user_id, label) in [(collaborator, "collaborator"), (outsider, "outsider")] {
        test_support::seed_user_with_personal_team(
            &pool,
            user_id,
            format!("attachment-{label}-{user_id}@test.local"),
        )
        .await;
    }
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'viewer')",
        Uuid::new_v4(),
        seed.lab_id,
        collaborator
    )
    .execute(&pool)
    .await
    .expect("collaborator lab membership");
    let first = seed_attachment(&pool, &seed).await;
    let second = seed_attachment(&pool, &seed).await;
    let (collaborator_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        collaborator,
    )
    .await
    .expect("collaborator token");
    let (owner_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        seed.user_id,
    )
    .await
    .expect("owner token");
    let (outsider_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        outsider,
    )
    .await
    .expect("outsider token");
    let router = bootstrap_routes(
        PgCoreControlStore::new(pool.clone()),
        AuthConfig::default(),
        inspector_origin(),
    );

    assert_eq!(
        bootstrap(&router, first, &owner_token).await,
        axum::http::StatusCode::OK
    );
    assert_eq!(
        bootstrap(&router, second, &owner_token).await,
        axum::http::StatusCode::OK
    );
    assert_eq!(
        bootstrap(&router, first, &collaborator_token).await,
        axum::http::StatusCode::NOT_FOUND
    );
    assert!(matches!(
        bootstrap(&router, first, &outsider_token).await,
        axum::http::StatusCode::FORBIDDEN | axum::http::StatusCode::NOT_FOUND
    ));
}

#[tokio::test]
async fn overlay_inspectors_are_visible_and_mutable_only_to_the_attachment_owner() {
    async fn request(
        router: &axum::Router,
        method: &str,
        uri: String,
        token: &str,
        body: Option<serde_json::Value>,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header("Authorization", format!("Bearer {token}"));
        let body = match body {
            Some(body) => {
                request = request.header("Content-Type", "application/json");
                axum::body::Body::from(body.to_string())
            }
            None => axum::body::Body::empty(),
        };
        let response = router
            .clone()
            .oneshot(request.body(body).expect("overlay inspector request"))
            .await
            .expect("overlay inspector response");
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("overlay inspector body");
        (
            status,
            serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
        )
    }

    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "inspector-route-test-secret",
    );
    let seed = seed(&pool).await;
    let attachment_id = seed_attachment(&pool, &seed).await;
    let peer_user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        peer_user_id,
        format!("overlay-peer-{peer_user_id}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        seed.lab_id,
        peer_user_id
    )
    .execute(&pool)
    .await
    .expect("overlay peer lab membership");
    let auth = AuthConfig::default();
    let (owner_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .expect("overlay owner token");
    let (peer_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, peer_user_id)
            .await
            .expect("overlay peer token");
    let router =
        athena_control_api::overlay_inspectors::routes(PgCoreControlStore::new(pool.clone()), auth);
    let uri = format!(
        "/api/labs/{}/attachments/{attachment_id}/inspectors",
        seed.lab_id
    );

    let (created_status, created) = request(
        &router,
        "POST",
        uri.clone(),
        &owner_token,
        Some(serde_json::json!({"package_name": "owner_inspector"})),
    )
    .await;
    assert_eq!(created_status, axum::http::StatusCode::CREATED, "{created}");
    assert_eq!(created["attachment_id"], attachment_id.to_string());

    let (duplicate_status, duplicate) = request(
        &router,
        "POST",
        uri.clone(),
        &owner_token,
        Some(serde_json::json!({"package_name": "owner_inspector"})),
    )
    .await;
    assert_eq!(
        duplicate_status,
        axum::http::StatusCode::CREATED,
        "{duplicate}"
    );
    assert_ne!(duplicate["id"], created["id"]);

    let (peer_list_status, _) = request(&router, "GET", uri.clone(), &peer_token, None).await;
    assert_eq!(peer_list_status, axum::http::StatusCode::NOT_FOUND);
    let (peer_create_status, _) = request(
        &router,
        "POST",
        uri.clone(),
        &peer_token,
        Some(serde_json::json!({"package_name": "foreign_inspector"})),
    )
    .await;
    assert_eq!(peer_create_status, axum::http::StatusCode::NOT_FOUND);

    let (owner_list_status, owner_list) = request(&router, "GET", uri, &owner_token, None).await;
    assert_eq!(owner_list_status, axum::http::StatusCode::OK);
    assert_eq!(owner_list["inspectors"].as_array().map(Vec::len), Some(2));
}
