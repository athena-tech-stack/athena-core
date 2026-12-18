//! PG-backed lifecycle fencing for durable session image builds. Skips when
//! `ATHENA_TEST_DATABASE_URL` is unset.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::{
    auth::AuthConfig,
    endpoint_transport::new_response_waiters,
    session_image_tools::{
        self, finalize_unfinished_image_build_failure, reconcile_stale_image_builds,
    },
};
use athena_core_control_service::store::session_attachment_mutations::{
    claim_visible_attachment_mutation, complete_attachment_mutation_claim,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use chrono::{Duration, Utc};
use serde_json::json;
use tower::ServiceExt;
use uuid::Uuid;

#[path = "../test_support/image_builds.rs"]
mod image_build_fixtures;
use image_build_fixtures::{authorization, connect, seed_attachment};

#[tokio::test]
async fn viewers_can_inspect_image_specs_but_cannot_start_attachment_image_builds() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "viewer-image-build-pg-secret",
    );
    let seed = seed_attachment(&pool).await;
    sqlx::query!(
        "UPDATE lab_members SET role = 'viewer' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("demote image attachment owner to viewer");
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .expect("viewer token");
    let router = session_image_tools::routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth,
        RuntimePlaneState::default(),
        new_response_waiters(),
        15,
    );
    let request = |path: &str| {
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/labs/{}/sessions/{}/image-tools/{path}",
                seed.lab_id, seed.session_id
            ))
            .header("Authorization", format!("Bearer {token}"))
            .header("Content-Type", "application/json")
            .body(Body::from("{}"))
            .expect("image tool request")
    };

    let specs = router
        .clone()
        .oneshot(request("specs"))
        .await
        .expect("viewer specs response");
    assert_eq!(specs.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let build = router
        .oneshot(request("build"))
        .await
        .expect("viewer build response");
    assert_eq!(build.status(), StatusCode::FORBIDDEN);

    let claims: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_attachment_mutation_claims \
         WHERE attachment_id = $1",
        seed.attachment_id
    )
    .fetch_one(&pool)
    .await
    .expect("count viewer image-build claims");
    assert_eq!(claims, 0);
}

#[tokio::test]
async fn image_tools_treat_another_users_attachment_as_missing() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "private-image-attachment-pg-secret",
    );
    let seed = seed_attachment(&pool).await;
    let peer_user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        peer_user_id,
        format!("image-peer-{peer_user_id}@test.local"),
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
    .expect("peer lab membership");
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, peer_user_id)
            .await
            .expect("peer token");
    let router = session_image_tools::routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth,
        RuntimePlaneState::default(),
        new_response_waiters(),
        15,
    );
    let source_id = format!("attachment:{}", seed.attachment_id);
    for (path, body) in [
        (
            "specs",
            json!({
                "source_id": source_id.clone(),
                "scanner": "python",
            }),
        ),
        (
            "build",
            json!({
                "source_id": source_id,
                "scanner": "python",
                "image_uri": "registry.test/image:private",
            }),
        ),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/labs/{}/sessions/{}/image-tools/{path}",
                        seed.lab_id, seed.session_id
                    ))
                    .header("Authorization", format!("Bearer {token}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&body).expect("encode image tool request"),
                    ))
                    .expect("image tool request"),
            )
            .await
            .expect("peer image-tool response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn stale_recovery_does_not_terminalize_a_live_claimed_build() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let claim = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        "image_build",
        Duration::minutes(20),
    )
    .await
    .expect("claim image build");
    let build_id = Uuid::new_v4();
    let started_at = Utc::now() - Duration::hours(2);
    sqlx::query!(
        "INSERT INTO image_builds \
             (id, lab_id, repo_url, commit_sha, image_spec_hash, fingerprint_mode, \
              image_fingerprint, platform, image_spec, image_uri, status, created_by, \
              mutation_claim_id, mutation_claim_token, created_at, started_at) \
         VALUES ($1, $2, 'example/repo', $3, $4, 'commit', $5, 'linux/amd64', \
                 '{}'::jsonb, 'registry/image:claimed', 'running', $6, $7, $8, $9, $9)",
        build_id,
        seed.lab_id,
        "a".repeat(40),
        "b".repeat(64),
        "c".repeat(64),
        seed.user_id,
        claim.id,
        claim.claim_token,
        started_at
    )
    .execute(&pool)
    .await
    .expect("running image build");

    let recovered = reconcile_stale_image_builds(&pool, Utc::now() - Duration::minutes(30))
        .await
        .expect("reconcile with live claim");
    assert_eq!(recovered, 0);
    let status: String =
        sqlx::query_scalar!("SELECT status FROM image_builds WHERE id = $1", build_id)
            .fetch_one(&pool)
            .await
            .expect("build status");
    assert_eq!(status, "running");

    complete_attachment_mutation_claim(&pool, claim, false)
        .await
        .expect("complete image claim");
    let recovered = reconcile_stale_image_builds(&pool, Utc::now() - Duration::minutes(30))
        .await
        .expect("reconcile after claim completion");
    assert_eq!(recovered, 1);
    let status: String =
        sqlx::query_scalar!("SELECT status FROM image_builds WHERE id = $1", build_id)
            .fetch_one(&pool)
            .await
            .expect("terminal build status");
    assert_eq!(status, "unknown");
}

#[tokio::test]
async fn post_insert_failure_terminalizes_the_build_with_its_claim() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let claim = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        "image_build",
        Duration::minutes(20),
    )
    .await
    .expect("claim image build");
    let build_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO image_builds \
             (id, lab_id, repo_url, commit_sha, image_spec_hash, fingerprint_mode, \
              image_fingerprint, platform, image_spec, image_uri, status, created_by, \
              mutation_claim_id, mutation_claim_token, created_at, started_at) \
         VALUES ($1, $2, 'example/repo', $3, $4, 'commit', $5, 'linux/amd64', \
                 '{}'::jsonb, 'registry/image:failed', 'running', $6, $7, $8, now(), now())",
        build_id,
        seed.lab_id,
        "d".repeat(40),
        "e".repeat(64),
        "f".repeat(64),
        seed.user_id,
        claim.id,
        claim.claim_token
    )
    .execute(&pool)
    .await
    .expect("running image build");

    finalize_unfinished_image_build_failure(
        &pool,
        Some(claim),
        build_id,
        "Image build stopped before completion",
    )
    .await
    .expect("terminalize failed build and claim");

    let durable: (String, Option<String>, String) = athena_core_control_service::query_as_checked!(
        "SELECT build.status, build.error_message, mutation_claim.status \
         FROM image_builds build \
         JOIN session_attachment_mutation_claims mutation_claim \
           ON mutation_claim.id = build.mutation_claim_id \
         WHERE build.id = $1",
        build_id
    )
    .fetch_one(&pool)
    .await
    .expect("failed build state");
    assert_eq!(durable.0, "failed");
    assert!(durable
        .1
        .as_deref()
        .is_some_and(|message| message.contains("stopped before completion")));
    assert_eq!(durable.2, "failed");
}

#[tokio::test]
async fn claimed_image_target_keeps_the_exact_binding_when_preference_flips() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let claim = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        "image_build",
        Duration::minutes(20),
    )
    .await
    .expect("claim image target");
    let original = athena_core_control_service::store::session_attachments::resolve_authoring_context_binding_surface(
        &pool,
        seed.attachment_id,
        seed.user_id,
        claim.authoring_context_id,
        seed.binding_id,
    )
    .await
    .expect("resolve exact original binding")
    .expect("original binding surface");
    assert_eq!(
        original.host_compute_endpoint_id,
        Some(seed.compute_endpoint_id)
    );

    let next_compute_endpoint_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
              name, status, telemetry_json, connected_at, last_heartbeat_at, \
              connection_owner_id, connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, $6, 'connected', '{}'::jsonb, \
                 now(), now(), $7, 2, now() + interval '10 minutes')", next_compute_endpoint_id, seed.compute_pool_id, seed.user_id, format!("image-machine-{next_compute_endpoint_id}"), Uuid::new_v4(), format!("image-endpoint-{next_compute_endpoint_id}"), Uuid::new_v4())
    .execute(&pool)
    .await
    .expect("next compute endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, $4, 'origin')",
        Uuid::new_v4(),
        next_compute_endpoint_id,
        seed.workspace_id,
        format!("/tmp/image-{next_compute_endpoint_id}")
    )
    .execute(&pool)
    .await
    .expect("next compute endpoint repository mount");
    let next_binding_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, binding_state, \
              materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5, now())", next_binding_id, seed.authoring_context_id, next_compute_endpoint_id, seed.workspace_id, format!("/tmp/image-{next_compute_endpoint_id}"))
    .execute(&pool)
    .await
    .expect("next materialization binding");
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_seen_at) \
         VALUES ($1, $2, 2, $3, false, now())",
        next_binding_id,
        seed.authoring_context_id,
        "a".repeat(40)
    )
    .execute(&pool)
    .await
    .expect("next binding observation");
    sqlx::query!(
        "UPDATE session_attachments \
         SET preferred_compute_endpoint_id = $3, version = version + 1, updated_at = now() \
         WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id,
        next_compute_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("flip preferred compute endpoint");

    let preferred = athena_core_control_service::store::session_attachments::resolve_authoring_context_runtime_surface(
        &pool,
        seed.attachment_id,
        seed.user_id,
        seed.authoring_context_id,
    )
    .await
    .expect("resolve new preference")
    .expect("preferred surface");
    assert_eq!(preferred.materialization_binding_id, Some(next_binding_id));
    let still_original = athena_core_control_service::store::session_attachments::resolve_authoring_context_binding_surface(
        &pool,
        seed.attachment_id,
        seed.user_id,
        seed.authoring_context_id,
        seed.binding_id,
    )
    .await
    .expect("re-resolve pinned binding")
    .expect("pinned binding surface");
    assert_eq!(
        still_original.materialization_binding_id,
        Some(seed.binding_id)
    );
    assert_eq!(
        still_original.host_compute_endpoint_id,
        Some(seed.compute_endpoint_id)
    );
    assert_eq!(still_original.worktree_path, original.worktree_path);
    complete_attachment_mutation_claim(&pool, claim, true)
        .await
        .expect("complete pinned image claim after compute endpoint preference change");
}

#[tokio::test]
async fn published_build_recovery_respects_its_command_deadline() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let build_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO image_builds \
         (id, lab_id, repo_url, commit_sha, image_spec_hash, fingerprint_mode, image_fingerprint, \
          platform, image_spec, image_uri, status, created_by, started_at) \
         VALUES ($1, $2, 'example/repo', $3, $4, 'commit', $5, 'linux/amd64', \
                 '{}'::jsonb, 'registry/image:published', 'running', $6, now() - interval '2 hours')",
        build_id, seed.lab_id, "a".repeat(40), "b".repeat(64), "c".repeat(64), seed.user_id,
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
         (id, compute_endpoint_id, expires_at, target_connection_generation, payload_proto, payload_digest) \
         VALUES ($1, $2, now() + interval '1 hour', 1, $3, $4)",
        build_id, seed.compute_endpoint_id, &[] as &[u8], &[0u8; 32] as &[u8],
    ).execute(&pool).await.unwrap();
    let cutoff = Utc::now() - Duration::minutes(30);
    assert_eq!(
        reconcile_stale_image_builds(&pool, cutoff).await.unwrap(),
        0
    );
    sqlx::query!(
        "UPDATE compute_endpoint_outbound_commands SET expires_at = now() - interval '1 second' WHERE id = $1",
        build_id,
    ).execute(&pool).await.unwrap();
    assert_eq!(
        reconcile_stale_image_builds(&pool, cutoff).await.unwrap(),
        1
    );
}

#[tokio::test]
async fn scanner_build_returns_before_completion_and_settles_after_request_state_is_dropped() {
    use athena_proto::{
        discovery::v1::{DockerfileImageSpec, ImageFingerprintMode},
        runtime::endpoint::v1::{
            command_result, endpoint_command, image_build_source, CommandResult, EndpointCommand,
            ImageBuildResult, ImageInspectionResult, MaterializationResult,
        },
    };
    use athena_runtime_plane::{ComputeEndpointConnectionGeneration, EndpointRegistration};
    use athena_runtime_plane_service::state::EndpointCommandPersistenceAck;
    use prost::Message;

    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "scanner-image-build-pg-secret",
    );
    let seed = seed_attachment(&pool).await;
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .unwrap();
    let runtime = RuntimePlaneState::default();
    runtime
        .endpoints
        .register(
            EndpointRegistration {
                compute_endpoint_id: seed.compute_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation: ComputeEndpointConnectionGeneration::new(1).unwrap(),
                workspace_ids: [seed.workspace_id].into_iter().collect(),
            },
            Utc::now(),
        )
        .unwrap();
    let waiters = new_response_waiters();
    let (ingress_tx, mut ingress_rx) = tokio::sync::mpsc::channel(1);
    *runtime.endpoint_command_ingress.lock().unwrap() = Some(ingress_tx);
    let responder_waiters = waiters.clone();
    let materialized_path = format!("/tmp/image-{}", seed.compute_endpoint_id);
    let responder = tokio::spawn(async move {
        for operation in ["inspect", "inspect"] {
            let ingress = ingress_rx.recv().await.unwrap();
            let command = EndpointCommand::decode(ingress.command_proto.as_slice()).unwrap();
            ingress
                .persisted
                .unwrap()
                .send(EndpointCommandPersistenceAck::Persisted)
                .unwrap();
            let outcome = match (operation, command.payload) {
                ("inspect", Some(endpoint_command::Payload::InspectImage(inspect))) => {
                    let Some(image_build_source::Source::Scanner(scanner)) =
                        inspect.source.unwrap().source
                    else {
                        panic!("expected live scanner source")
                    };
                    assert_eq!(scanner.language, "python");
                    let result = ImageInspectionResult {
                        repo_url: "example.test/image-claim".to_owned(),
                        commit_sha: None,
                        is_dirty: true,
                        image_spec: Some(DockerfileImageSpec {
                            dockerfile: Some("Dockerfile".to_owned()),
                            context: Some(".".to_owned()),
                            platform: Some("linux/amd64".to_owned()),
                            fingerprint_mode: Some(ImageFingerprintMode::ContextDigest as i32),
                            context_digest: Some("f".repeat(64)),
                            ..Default::default()
                        }),
                        materialization: Some(MaterializationResult {
                            materialization: scanner.materialization,
                            materialized_path: materialized_path.clone(),
                            head_sha: None,
                            is_dirty: true,
                        }),
                    };
                    command_result::Outcome::ImageInspection(result)
                }
                (_, payload) => panic!("unexpected image command: {payload:?}"),
            };
            responder_waiters
                .lock()
                .unwrap()
                .remove(&ingress.command_id)
                .unwrap()
                .send(CommandResult {
                    command_id: ingress.command_id.to_string(),
                    result_id: Uuid::new_v4().to_string(),
                    outcome: Some(outcome),
                    ..Default::default()
                })
                .unwrap();
        }
        assert!(ingress_rx.try_recv().is_err());
    });
    let router = session_image_tools::routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth,
        runtime,
        waiters,
        3,
    );
    let mut image_digest = None;
    for reused in [false, true] {
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            router.clone().oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/labs/{}/sessions/{}/image-tools/build",
                        seed.lab_id, seed.session_id
                    ))
                    .header("Authorization", format!("Bearer {token}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({
                            "source_id": format!("attachment:{}", seed.attachment_id),
                            "scanner": "python",
                            "image_uri": "registry.test/team/scanner:latest",
                            "timeout_seconds": 3600,
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            ),
        )
        .await
        .expect("image request returns without waiting for build completion")
        .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let mut body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        if !reused {
            assert_eq!(status, StatusCode::ACCEPTED, "{body}");
            assert_eq!(body["image_build"]["status"], "running");
            assert!(body["image_build"]["image_digest"].is_null());
            athena_core_control::validate_session_tool_output("athena_image_build", &body).unwrap();
            let id =
                Uuid::parse_str(body["image_build"]["image_build_id"].as_str().unwrap()).unwrap();
            let saved = sqlx::query!(
                "SELECT command.payload_proto, command.expires_at, claim.lease_expires_at \
                 FROM compute_endpoint_outbound_commands command \
                 JOIN image_builds build ON build.id=command.id \
                 JOIN session_attachment_mutation_claims claim ON claim.id=build.mutation_claim_id \
                 WHERE build.id=$1",
                id,
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(saved.lease_expires_at > saved.expires_at);
            let command = EndpointCommand::decode(saved.payload_proto.as_slice()).unwrap();
            let Some(endpoint_command::Payload::BuildImage(build)) = command.payload else {
                panic!("durably admitted build command")
            };
            assert!(build.timeout_seconds > 900);
            assert!(build.expected.as_ref().unwrap().is_dirty);
            // The request has completed. Outlive its initial three-second claim;
            // the persisted command lifetime now owns the lease, without a task.
            tokio::time::sleep(std::time::Duration::from_secs(4)).await;
            let result = CommandResult {
                command_id: id.to_string(),
                result_id: Uuid::new_v4().to_string(),
                outcome: Some(command_result::Outcome::ImageBuild(ImageBuildResult {
                    source: build.expected,
                    image_uri: build.image_uri,
                    image_digest: format!("sha256:{}", "d".repeat(64)),
                    log_summary: "built and pushed after the request returned".to_owned(),
                })),
                ..Default::default()
            };
            // Simulate the durable result delivered by the endpoint fabric.
            sqlx::query!(
                "UPDATE compute_endpoint_outbound_commands \
                 SET accepted_at=now(),result_id=$2,result_proto=$3,completed_at=now() WHERE id=$1",
                id,
                Uuid::parse_str(&result.result_id).unwrap(),
                result.encode_to_vec(),
            )
            .execute(&pool)
            .await
            .unwrap();
            // Settlement uses only durable state, with no original runtime/waiter.
            reconcile_stale_image_builds(&pool, Utc::now())
                .await
                .unwrap();
            let restarted = session_image_tools::routes(
                athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
                AuthConfig::default(),
                RuntimePlaneState::default(),
                new_response_waiters(),
                3,
            );
            let response = restarted
                .oneshot(
                    Request::builder()
                        .uri(format!(
                            "/api/labs/{}/sessions/{}/image-builds/{id}",
                            seed.lab_id, seed.session_id,
                        ))
                        .header("Authorization", format!("Bearer {token}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            body = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .unwrap(),
            )
            .unwrap();
            athena_core_control::validate_session_tool_output("athena_image_build", &body).unwrap();
        } else {
            assert_eq!(status, StatusCode::OK, "{body}");
        }
        assert_eq!(body["image_build"]["status"], "succeeded", "{body}");
        assert_eq!(body["image_build"]["is_dirty"], true);
        assert!(body["image_build"]["commit_sha"].is_null());
        let digest = body["image_build"]["image_digest"].clone();
        if reused {
            assert_eq!(Some(digest), image_digest);
            assert_eq!(
                body["image_build"]["log_summary"],
                "Reused registered image version"
            );
        } else {
            image_digest = Some(digest);
        }
    }
    // Bound completion after both requests, not the intentional lease-expiry wait between them.
    tokio::time::timeout(std::time::Duration::from_secs(5), responder)
        .await
        .unwrap()
        .unwrap();
}
