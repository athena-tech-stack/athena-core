use super::*;
use crate::tool_application::execution::{test_application, ResourceToolRequest, ToolScope};
use athena_core_control::{validate_and_classify_session_tool, ToolSurface};

#[tokio::test]
async fn image_build_cancellation_is_idempotent_and_releases_only_on_settlement() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let state = state(&pool);
    let (build, command, mut result) =
        pending(&state, &seed, "registry.test/image:cancel", true).await;
    save_command(&pool, seed.compute_endpoint_id, &command, None).await;
    let application = test_application(pool.clone(), 4).unwrap();
    let execute = |action| {
        let input = json!({"action": action, "image_build_id": build.id});
        let invocation_meta =
            validate_and_classify_session_tool("athena_image_build", &input).unwrap();
        application.execute_resource(ResourceToolRequest {
            command_id: Uuid::new_v4(),
            principal: crate::tool_application::ToolPrincipal::Human {
                grant: None,
                user_id: seed.user_id,
            },
            scope: ToolScope::Session {
                lab_id: seed.lab_id,
                session_id: seed.session_id,
            },
            transcript_id: None,
            surface: ToolSurface::SessionAgent,
            tool_name: "athena_image_build".to_owned(),
            tool_input: input,
            invocation_meta,
            attachment_route: None,
            attachment_snapshot: vec![],
            cancellation: CancellationToken::new(),
        })
    };
    let read = execute("get").await.unwrap();
    assert_eq!(read["image_build"]["status"], "running");
    assert!(read.get("cancellation_requested").is_none());
    let first = execute("cancel").await.unwrap();
    athena_core_control::validate_session_tool_output("athena_image_build", &first).unwrap();
    assert_eq!(first["cancellation_requested"], true);
    assert_eq!(first["image_build"]["status"], "running");
    assert_eq!(execute("cancel").await.unwrap(), first);
    // External calls use the same catalog and operations without an attachment route.
    for action in ["get", "cancel"] {
        let external = application
            .execute_external(
                seed.user_id,
                "athena_image_build".to_owned(),
                json!({"action": action, "image_build_id": build.id, "lab_id": seed.lab_id}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            external,
            if action == "get" {
                read.clone()
            } else {
                first.clone()
            }
        );
    }
    let claim_status = sqlx::query_scalar!(
        "SELECT status FROM session_attachment_mutation_claims WHERE id=$1",
        build.mutation_claim_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        claim_status, "active",
        "request admission must not release source ownership"
    );
    let failure = ApplicationError::known_from_status(
        StatusCode::CONFLICT,
        "image build cancelled after process cleanup",
    );
    result.outcome = Some(command_result::Outcome::Failure(
        crate::application_error::encode_protocol_failure(failure.failure),
    ));
    register_build(&pool, build.id, seed.compute_endpoint_id, &command, &result)
        .await
        .unwrap();
    let finished = execute("cancel").await.unwrap();
    assert_eq!(finished["image_build"]["status"], "failed");
    assert_eq!(finished["cancellation_requested"], false);
    let claim_status = sqlx::query_scalar!(
        "SELECT status FROM session_attachment_mutation_claims WHERE id=$1",
        build.mutation_claim_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(claim_status, "failed");
}

#[tokio::test]
async fn image_build_cancellation_preserves_a_completed_result() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let state = state(&pool);
    let (build, command, result) =
        pending(&state, &seed, "registry.test/image:won-race", false).await;
    save_command(&pool, seed.compute_endpoint_id, &command, None).await;
    let requested = crate::session_image_tools::cancellation::cancel_build(
        &state,
        seed.lab_id,
        seed.user_id,
        build.id,
    )
    .await
    .unwrap();
    assert_eq!(requested["cancellation_requested"], true);
    // Completion can win after cancellation admission; its authoritative result survives.
    register_build(&pool, build.id, seed.compute_endpoint_id, &command, &result)
        .await
        .unwrap();
    let response = crate::session_image_tools::cancellation::cancel_build(
        &state,
        seed.lab_id,
        seed.user_id,
        build.id,
    )
    .await
    .unwrap();
    assert_eq!(response["image_build"]["status"], "succeeded");
    assert_eq!(response["cancellation_requested"], false);
    assert_eq!(
        response["image_build"]["image_digest"],
        format!("sha256:{}", "1".repeat(64))
    );
}

#[tokio::test]
async fn image_build_cancellation_requires_build_lab_mutation_authority() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let other = seed_attachment(&pool).await;
    let state = state(&pool);
    let (build, command, _) = pending(&state, &seed, "registry.test/image:private", false).await;
    save_command(&pool, seed.compute_endpoint_id, &command, None).await;
    let wrong_lab = crate::session_image_tools::cancellation::cancel_build(
        &state,
        other.lab_id,
        other.user_id,
        build.id,
    )
    .await
    .unwrap_err();
    assert_eq!(wrong_lab.status(), StatusCode::NOT_FOUND);
    sqlx::query!(
        "UPDATE lab_members SET role = 'viewer' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let viewer = crate::session_image_tools::cancellation::cancel_build(
        &state,
        seed.lab_id,
        seed.user_id,
        build.id,
    )
    .await
    .unwrap_err();
    assert_eq!(viewer.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn image_build_cancellation_rejects_offline_and_expired_endpoint_leases() {
    let Some(pool) = connect().await else { return };
    for existing_request in [false, true] {
        for disconnected in [false, true] {
            let seed = seed_attachment(&pool).await;
            let state = state(&pool);
            let (build, command, _) =
                pending(&state, &seed, "registry.test/image:offline", true).await;
            save_command(&pool, seed.compute_endpoint_id, &command, None).await;
            let cancel = || {
                crate::session_image_tools::cancellation::cancel_build(
                    &state,
                    seed.lab_id,
                    seed.user_id,
                    build.id,
                )
            };
            if existing_request {
                cancel().await.unwrap();
            }
            sqlx::query!(
                "UPDATE compute_endpoints SET status=$2, connection_lease_expires_at=now()-interval '1 second' WHERE id=$1",
                seed.compute_endpoint_id,
                if disconnected { "disconnected" } else { "connected" },
            ).execute(&pool).await.unwrap();
            let failure = cancel().await.unwrap_err();
            assert_eq!(failure.status(), StatusCode::CONFLICT);
            assert_eq!(failure.failure.certainty, FailureCertainty::Known);
            assert!(failure
                .to_string()
                .contains("retry cancellation when connected"));
            let cancel_id = crate::endpoint_transport::endpoint_command_id(
                seed.compute_endpoint_id,
                &format!("image-build-cancel:{}", build.id),
            );
            let count = sqlx::query_scalar!(
                "SELECT count(*) FROM compute_endpoint_outbound_commands WHERE id=$1",
                cancel_id,
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(count, Some(i64::from(existing_request)));
            let claim = sqlx::query_scalar!(
                "SELECT status FROM session_attachment_mutation_claims WHERE id=$1",
                build.mutation_claim_id,
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(claim, "active");

            // The shared journal must reject offline cancellation too, even if
            // another caller bypasses the image tool's admission check.
            let direct = crate::endpoint_transport::build_endpoint_command(
                Uuid::new_v4(),
                ComputeEndpointConnectionGeneration::new(1).unwrap(),
                Duration::from_secs(60),
                endpoint_command::Payload::Cancel(
                    athena_proto::runtime::endpoint::v1::CancelCommand {
                        target_command_id: build.id.to_string(),
                        reason: "cancel".into(),
                    },
                ),
            );
            let ingress =
                crate::endpoint_command_journal::ingress(seed.compute_endpoint_id, &direct)
                    .unwrap();
            let mut tx = pool.begin().await.unwrap();
            assert!(matches!(
                crate::endpoint_command_journal::enqueue_tx(&mut tx, &ingress).await,
                Err(crate::endpoint_transport::command_bus::EndpointCommandPersistenceFailure::NotPersisted(_))
            ));
        }
    }
}

#[tokio::test]
async fn image_build_cancellation_renews_expired_unaccepted_attempts_after_reconnect() {
    let Some(pool) = connect().await else { return };
    for cleanup in [false, true] {
        let seed = seed_attachment(&pool).await;
        let state = state(&pool);
        let (build, command, _) = pending(&state, &seed, "registry.test/image:retry", true).await;
        // An accepted build can remain unknown beyond its transport deadline.
        save_command(&pool, seed.compute_endpoint_id, &command, None).await;
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands SET accepted_at=now(), expires_at=now()-interval '1 second' WHERE id=$1", build.id,
        ).execute(&pool).await.unwrap();
        sqlx::query!(
            "UPDATE image_builds SET status='unknown' WHERE id=$1",
            build.id
        )
        .execute(&pool)
        .await
        .unwrap();
        let cancel = || {
            crate::session_image_tools::cancellation::cancel_build(
                &state,
                seed.lab_id,
                seed.user_id,
                build.id,
            )
        };
        let first = cancel().await.unwrap();
        assert_eq!(first["image_build"]["status"], "unknown");
        let cancel_id = crate::endpoint_transport::endpoint_command_id(
            seed.compute_endpoint_id,
            &format!("image-build-cancel:{}", build.id),
        );
        let before = sqlx::query!(
            "SELECT payload_digest, payload_proto FROM compute_endpoint_outbound_commands WHERE id=$1", cancel_id,
        ).fetch_one(&pool).await.unwrap();
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands SET expires_at=now()-interval '1 second' WHERE id=$1", cancel_id,
        ).execute(&pool).await.unwrap();
        sqlx::query!(
            "UPDATE compute_endpoints SET status = 'disconnected', connection_owner_id = NULL, connection_lease_expires_at = NULL WHERE id = $1",
            seed.compute_endpoint_id,
        ).execute(&pool).await.unwrap();
        assert_eq!(cancel().await.unwrap_err().status(), StatusCode::CONFLICT);
        if cleanup {
            crate::endpoint_command_journal::cleanup_endpoint_fabric(&pool, Utc::now())
                .await
                .unwrap();
        }
        sqlx::query!(
            "UPDATE compute_endpoints SET status='connected', connection_generation=2, connection_owner_id=$2, connection_lease_expires_at=now()+interval '10 minutes' WHERE id=$1",
            seed.compute_endpoint_id, Uuid::new_v4(),
        ).execute(&pool).await.unwrap();
        // Concurrent user retries still produce one canonical cancellation.
        let (one, two) = tokio::join!(cancel(), cancel());
        assert_eq!(one.unwrap(), first);
        assert_eq!(two.unwrap(), first);
        let after = sqlx::query!(
            "SELECT target_connection_generation, expires_at, payload_digest, payload_proto, accepted_at, claimed_at FROM compute_endpoint_outbound_commands WHERE id=$1", cancel_id,
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(after.target_connection_generation, 2);
        assert!(after.expires_at > Utc::now());
        assert!(after.accepted_at.is_none());
        assert!(after.claimed_at.is_none());
        assert_eq!(after.payload_digest, before.payload_digest);
        let renewed = EndpointCommand::decode(after.payload_proto.as_slice()).unwrap();
        assert_eq!(renewed.command_id, cancel_id.to_string());
        assert_eq!(renewed.target_connection_generation, 2);
        assert!(renewed.deadline_unix_ms > Utc::now().timestamp_millis() as u64);
        assert_eq!(
            renewed.payload,
            EndpointCommand::decode(before.payload_proto.as_slice())
                .unwrap()
                .payload
        );
        // Once acknowledged, an expired envelope must not be replaced.
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands SET accepted_at=now(), expires_at=now()-interval '1 second' WHERE id=$1", cancel_id,
        ).execute(&pool).await.unwrap();
        assert_eq!(cancel().await.unwrap(), first);
        let accepted = sqlx::query!(
            "SELECT payload_proto, accepted_at, expires_at FROM compute_endpoint_outbound_commands WHERE id=$1", cancel_id,
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(accepted.payload_proto, after.payload_proto);
        assert!(accepted.accepted_at.is_some());
        assert!(accepted.expires_at < Utc::now());
    }
}
