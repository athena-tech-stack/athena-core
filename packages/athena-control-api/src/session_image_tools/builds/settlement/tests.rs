use super::*;
use athena_core_control_service::store::session_attachment_mutations::claim_visible_attachment_mutation;
use athena_proto::runtime::endpoint::v1::MaterializationResult;
use prost::Message;

#[path = "../../../../test_support/image_builds.rs"]
mod fixtures;
use fixtures::{authorization, connect, seed_attachment, AttachmentSeed};

fn state(pool: &sqlx::PgPool) -> ImageToolState {
    ImageToolState {
        store: PgCoreControlStore::new(pool.clone()),
        runtime: RuntimePlaneState::default(),
        waiters: crate::endpoint_transport::new_response_waiters(),
        claim_lease_ttl_seconds: 60,
    }
}

async fn prepared(
    state: &ImageToolState,
    seed: &AttachmentSeed,
    uri: &str,
    scanner: bool,
) -> (
    SelectedImageSpec,
    Option<AttachmentMutationClaim>,
    EndpointCommand,
    CommandResult,
) {
    let claim = if scanner {
        Some(
            claim_visible_attachment_mutation(
                state.store.pool(),
                authorization(),
                seed.lab_id,
                seed.session_id,
                seed.user_id,
                seed.attachment_id,
                "image_build",
                chrono::Duration::minutes(5),
            )
            .await
            .unwrap(),
        )
    } else {
        None
    };
    let selected = SelectedImageSpec {
        repo_url: "example.test/image-claim".to_owned(),
        commit_sha: if scanner { None } else { Some("a".repeat(40)) },
        is_dirty: scanner,
        spec: ImageSpec {
            kind: "dockerfile".into(),
            dockerfile: "Dockerfile".into(),
            context: ".".into(),
            platform: "linux/amd64".into(),
            fingerprint_mode: "context_digest".into(),
            target: None,
            build_args: Default::default(),
            context_digest: Some("f".repeat(64)),
        },
    };
    let fence = MaterializationFence {
        workspace_id: seed.workspace_id.to_string(),
        authoring_context_id: seed.authoring_context_id.to_string(),
        context_materialization_binding_id: seed.binding_id.to_string(),
        branch_name: "main".to_owned(),
    };
    let expected = ImageInspectionResult {
        repo_url: selected.repo_url.clone(),
        commit_sha: selected.commit_sha.clone(),
        is_dirty: selected.is_dirty,
        image_spec: Some(wire_spec(&selected.spec)),
        materialization: scanner.then(|| MaterializationResult {
            materialization: Some(fence.clone()),
            materialized_path: format!("/tmp/image-{}", seed.compute_endpoint_id),
            head_sha: None,
            is_dirty: true,
        }),
    };
    let source = if scanner {
        image_build_source::Source::Scanner(ScannerImageSource {
            language: "python".to_owned(),
            materialization: Some(fence),
        })
    } else {
        image_build_source::Source::Block(PublishedBlockImageSource {
            workspace_id: seed.workspace_id.to_string(),
            repo_url: selected.repo_url.clone(),
            commit_sha: selected.commit_sha.clone().unwrap(),
            block_key: "train".to_owned(),
            image_spec: expected.image_spec.clone(),
        })
    };
    let build_id = Uuid::new_v4();
    let command = crate::endpoint_transport::build_endpoint_command(
        build_id,
        ComputeEndpointConnectionGeneration::new(1).unwrap(),
        Duration::from_secs(60),
        endpoint_command::Payload::BuildImage(BuildImageCommand {
            source: Some(ImageBuildSource {
                source: Some(source),
            }),
            expected: Some(expected.clone()),
            image_uri: uri.to_owned(),
            timeout_seconds: 60,
        }),
    );
    let result = CommandResult {
        command_id: build_id.to_string(),
        result_id: Uuid::new_v4().to_string(),
        outcome: Some(command_result::Outcome::ImageBuild(ImageBuildResult {
            source: Some(expected),
            image_uri: uri.to_owned(),
            image_digest: format!("sha256:{}", "1".repeat(64)),
            log_summary: "exact Buildx output".to_owned(),
        })),
        ..Default::default()
    };
    (selected, claim, command, result)
}

async fn pending(
    state: &ImageToolState,
    seed: &AttachmentSeed,
    uri: &str,
    scanner: bool,
) -> (ImageBuildRow, EndpointCommand, CommandResult) {
    let (selected, claim, command, result) = prepared(state, seed, uri, scanner).await;
    let mut tx = state.store.pool().begin().await.unwrap();
    let build = insert_build_tx(
        &mut tx,
        Uuid::parse_str(&command.command_id).unwrap(),
        seed.lab_id,
        seed.user_id,
        &selected,
        uri,
        claim,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    (build, command, result)
}

fn output(result: &mut CommandResult) -> &mut ImageBuildResult {
    let Some(command_result::Outcome::ImageBuild(output)) = &mut result.outcome else {
        panic!("build result")
    };
    output
}

async fn save_command(
    pool: &sqlx::PgPool,
    endpoint: Uuid,
    command: &EndpointCommand,
    result: Option<&CommandResult>,
) {
    sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
         (id,compute_endpoint_id,target_connection_generation,payload_proto,payload_digest,expires_at,accepted_at,result_id,result_proto,completed_at) \
         VALUES ($1,$2,$3,$4,$5,now()-interval '1 hour',now(),$6,$7,CASE WHEN $6::uuid IS NOT NULL THEN now() END)",
        Uuid::parse_str(&command.command_id).unwrap(), endpoint, command.target_connection_generation as i64,
        command.encode_to_vec(), &command.payload_digest,
        result.map(|result| Uuid::parse_str(&result.result_id).unwrap()), result.map(Message::encode_to_vec),
    ).execute(pool).await.unwrap();
}

async fn mapping(state: &ImageToolState, build: &ImageBuildRow) -> Option<ImageVersionRow> {
    find_image_version(
        state,
        build.lab_id,
        &build.repo_url,
        &build.image_spec,
        build.commit_sha.as_deref().unwrap_or(""),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn completed_and_reused_builds_keep_exact_receipts_when_current_mapping_changes() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let state = state(&pool);
    let (a, command_a, result_a) = pending(&state, &seed, "registry.test/image:a", false).await;
    register_build(&pool, a.id, seed.compute_endpoint_id, &command_a, &result_a)
        .await
        .unwrap();
    let version_a = mapping(&state, &a).await.unwrap();
    let selected = SelectedImageSpec {
        repo_url: a.repo_url.clone(),
        commit_sha: a.commit_sha.clone(),
        is_dirty: false,
        spec: serde_json::from_value(a.image_spec.clone()).unwrap(),
    };
    let reused = record_build(
        &state,
        Uuid::new_v4(),
        seed.lab_id,
        seed.user_id,
        &selected,
        &version_a.image_uri,
        None,
        BuildAdmission::Reuse(&version_a),
    )
    .await
    .unwrap();
    let (b, command_b, mut result_b) = pending(&state, &seed, "registry.test/image:b", false).await;
    output(&mut result_b).image_digest = format!("sha256:{}", "2".repeat(64));
    register_build(&pool, b.id, seed.compute_endpoint_id, &command_b, &result_b)
        .await
        .unwrap();
    // Registration can replace a digest at the same URI. This deliberately
    // exercises settlement, without adding a forced rebuild to the cache path.
    let (c, command_c, mut result_c) = pending(&state, &seed, "registry.test/image:b", false).await;
    output(&mut result_c).image_digest = format!("sha256:{}", "3".repeat(64));
    register_build(&pool, c.id, seed.compute_endpoint_id, &command_c, &result_c)
        .await
        .unwrap();
    for (id, uri, digest) in [
        (a.id, "registry.test/image:a", '1'),
        (reused.id, "registry.test/image:a", '1'),
        (b.id, "registry.test/image:b", '2'),
        (c.id, "registry.test/image:b", '3'),
    ] {
        let read = get_image_build_for_user(&state, seed.lab_id, id)
            .await
            .unwrap();
        assert!(read.get("image_version").is_none());
        assert_eq!(read["image_build"]["image_uri"], uri);
        assert_eq!(
            read["image_build"]["image_digest"],
            format!("sha256:{}", digest.to_string().repeat(64))
        );
    }
    let current = mapping(&state, &a).await.unwrap();
    assert_eq!(
        current.id, version_a.id,
        "one replaceable mapping per fingerprint"
    );
    assert_eq!(current.image_uri, "registry.test/image:b");
    assert_eq!(current.image_digest, format!("sha256:{}", "3".repeat(64)));
    register_build(&pool, a.id, seed.compute_endpoint_id, &command_a, &result_a)
        .await
        .unwrap();
    let mut conflict = result_a.clone();
    output(&mut conflict).image_digest = format!("sha256:{}", "4".repeat(64));
    assert_eq!(
        register_build(&pool, a.id, seed.compute_endpoint_id, &command_a, &conflict)
            .await
            .unwrap_err()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        mapping(&state, &a).await.unwrap().image_digest,
        current.image_digest,
        "replay cannot roll back current lookup"
    );
}

#[tokio::test]
async fn saved_success_and_concurrent_settlement_settle_once_without_dispatch() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let state = state(&pool);
    let (build, command, result) =
        pending(&state, &seed, "registry.test/image:recovery", false).await;
    save_command(&pool, seed.compute_endpoint_id, &command, Some(&result)).await;
    let (recovery, settlement, replay) = tokio::join!(
        recover_builds(&pool, Utc::now()),
        register_build(&pool, build.id, seed.compute_endpoint_id, &command, &result),
        register_build(&pool, build.id, seed.compute_endpoint_id, &command, &result),
    );
    recovery.unwrap();
    assert_eq!(settlement.unwrap().status, "succeeded");
    assert_eq!(replay.unwrap().status, "succeeded");
    let original = load_image_build(&state, build.id).await.unwrap().unwrap();
    assert_eq!(
        mapping(&state, &build).await.unwrap().image_digest,
        original.image_digest.clone().unwrap()
    );
    recover_builds(&pool, Utc::now()).await.unwrap();
    assert_eq!(
        load_image_build(&state, build.id)
            .await
            .unwrap()
            .unwrap()
            .completed_at,
        original.completed_at
    );
    assert!(
        state
            .runtime
            .endpoint_command_ingress
            .lock()
            .unwrap()
            .is_none(),
        "recovery has no dispatcher"
    );
}

#[tokio::test]
async fn recovery_preserves_known_and_unknown_failures_and_accepts_a_late_exact_result() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let state = state(&pool);
    for (certainty, expected_status) in [
        (FailureCertainty::Known, "failed"),
        (FailureCertainty::Unknown, "unknown"),
    ] {
        let (build, command, mut result) =
            pending(&state, &seed, "registry.test/image:failure", false).await;
        let failure =
            ApplicationError::known_from_status(StatusCode::BAD_GATEWAY, "build or push failed")
                .with_certainty(certainty);
        result.outcome = Some(command_result::Outcome::Failure(
            crate::application_error::encode_protocol_failure(failure.failure),
        ));
        save_command(&pool, seed.compute_endpoint_id, &command, Some(&result)).await;
        recover_builds(&pool, Utc::now()).await.unwrap();
        let receipt = load_image_build(&state, build.id).await.unwrap().unwrap();
        assert_eq!(receipt.status, expected_status);
        assert_eq!(
            receipt.error_message.as_deref(),
            Some("build or push failed")
        );
        assert_eq!(
            receipt.completed_at.is_some(),
            certainty == FailureCertainty::Known
        );
        assert!(receipt.image_digest.is_none());
        assert!(mapping(&state, &build).await.is_none());
    }
    let (build, command, result) = pending(&state, &seed, "registry.test/image:late", false).await;
    save_command(&pool, seed.compute_endpoint_id, &command, None).await;
    recover_builds(&pool, Utc::now()).await.unwrap();
    assert_eq!(
        load_image_build(&state, build.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "unknown"
    );
    sqlx::query!("UPDATE compute_endpoint_outbound_commands SET accepted_at=now(),result_id=$2,result_proto=$3,completed_at=now() WHERE id=$1", build.id, Uuid::parse_str(&result.result_id).unwrap(), result.encode_to_vec()).execute(&pool).await.unwrap();
    recover_builds(&pool, Utc::now()).await.unwrap();
    assert_eq!(
        load_image_build(&state, build.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "succeeded"
    );
}

#[tokio::test]
async fn settlement_rejects_changed_source_destination_digest_and_command_identity() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let state = state(&pool);
    for mismatch in 0..6 {
        let (build, mut command, mut result) =
            pending(&state, &seed, "registry.test/image:invalid", false).await;
        match mismatch {
            0 => output(&mut result).source.as_mut().unwrap().commit_sha = Some("b".repeat(40)),
            1 => output(&mut result).image_uri = "registry.test/other:invalid".to_owned(),
            2 => output(&mut result).image_digest = "sha256:invalid".to_owned(),
            3 => result.command_id = Uuid::new_v4().to_string(),
            4 => command.payload_digest = vec![0; 32],
            5 => {
                let Some(endpoint_command::Payload::BuildImage(request)) = &mut command.payload
                else {
                    unreachable!()
                };
                request.expected.as_mut().unwrap().is_dirty = true;
                command.payload_digest =
                    athena_proto::endpoint_command_payload_digest(&command).to_vec();
            }
            _ => unreachable!(),
        }
        let receipt = register_build(&pool, build.id, seed.compute_endpoint_id, &command, &result)
            .await
            .unwrap();
        assert_ne!(receipt.status, "succeeded");
        assert!(receipt.image_digest.is_none());
        assert!(mapping(&state, &build).await.is_none());
    }
    let (build, command, result) =
        pending(&state, &seed, "registry.test/image:journal", false).await;
    save_command(&pool, seed.compute_endpoint_id, &command, Some(&result)).await;
    sqlx::query!(
        "UPDATE compute_endpoint_outbound_commands SET result_id=$2 WHERE id=$1",
        build.id,
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        recover_builds(&pool, Utc::now())
            .await
            .unwrap_err()
            .status(),
        StatusCode::CONFLICT
    );
    assert!(mapping(&state, &build).await.is_none());
    // Leave no corrupt candidate for the other tests' global reconciler.
    finalize_failure(&pool, None, build.id, "invalid saved identity")
        .await
        .unwrap();
}

#[tokio::test]
async fn dirty_scanner_settlement_honors_live_expired_replaced_and_changed_authority() {
    let Some(pool) = connect().await else { return };
    for scenario in [
        "live",
        "expired",
        "replaced",
        "removed",
        "generation",
        "binding",
    ] {
        let seed = seed_attachment(&pool).await;
        let state = state(&pool);
        let (build, command, result) =
            pending(&state, &seed, "registry.test/scanner:test", true).await;
        let mut replacement = None;
        match scenario {
            "removed" => {
                sqlx::query!(
                    "DELETE FROM session_attachment_mutation_claims WHERE id=$1",
                    build.mutation_claim_id
                )
                .execute(&pool)
                .await
                .unwrap();
            }
            "expired" | "replaced" => {
                sqlx::query!("UPDATE session_attachment_mutation_claims SET lease_expires_at=now()-interval '1 second' WHERE id=$1", build.mutation_claim_id).execute(&pool).await.unwrap();
                if scenario == "replaced" {
                    replacement = Some(
                        claim_visible_attachment_mutation(
                            &pool,
                            authorization(),
                            seed.lab_id,
                            seed.session_id,
                            seed.user_id,
                            seed.attachment_id,
                            "image_build",
                            chrono::Duration::minutes(5),
                        )
                        .await
                        .unwrap(),
                    );
                }
            }
            "generation" => {
                sqlx::query!(
                    "UPDATE compute_endpoints SET connection_generation=2 WHERE id=$1",
                    seed.compute_endpoint_id
                )
                .execute(&pool)
                .await
                .unwrap();
            }
            "binding" => {
                sqlx::query!("UPDATE context_materialization_bindings SET materialized_path='/new/worktree' WHERE id=$1", seed.binding_id).execute(&pool).await.unwrap();
            }
            _ => {}
        }
        save_command(&pool, seed.compute_endpoint_id, &command, Some(&result)).await;
        recover_builds(&pool, Utc::now()).await.unwrap();
        let receipt = load_image_build(&state, build.id).await.unwrap().unwrap();
        assert_eq!(
            receipt.image_digest.as_deref(),
            Some(format!("sha256:{}", "1".repeat(64)).as_str()),
            "verified external output survives registration failure"
        );
        assert!(receipt.is_dirty);
        assert!(receipt.commit_sha.is_none());
        if scenario == "live" {
            assert_eq!(receipt.status, "succeeded");
            assert!(mapping(&state, &build).await.unwrap().is_dirty);
            assert_eq!(
                sqlx::query_scalar!(
                    "SELECT status FROM session_attachment_mutation_claims WHERE id=$1",
                    build.mutation_claim_id
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
                "completed"
            );
        } else {
            assert_eq!(
                receipt.status, "failed",
                "{scenario}: {:?}",
                receipt.error_message
            );
            assert!(receipt
                .error_message
                .as_deref()
                .unwrap()
                .contains("registration authority expired or changed"));
            assert!(mapping(&state, &build).await.is_none());
        }
        if let Some(replacement) = replacement {
            assert_eq!(
                sqlx::query_scalar!(
                    "SELECT status FROM session_attachment_mutation_claims WHERE id=$1",
                    replacement.id
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
                "active",
                "settling the old build cannot consume new authority"
            );
        }
        assert_eq!(
            register_build(&pool, build.id, seed.compute_endpoint_id, &command, &result)
                .await
                .unwrap()
                .completed_at,
            receipt.completed_at
        );
    }
}

#[tokio::test]
async fn rollback_keeps_build_receipt_and_current_mapping_atomic() {
    let Some(pool) = connect().await else { return };
    let seed = seed_attachment(&pool).await;
    let state = state(&pool);
    let (build, _, mut result) =
        pending(&state, &seed, "registry.test/image:rollback", false).await;
    let mut tx = pool.begin().await.unwrap();
    let locked = lock_image_build(&mut tx, build.id).await.unwrap().unwrap();
    complete_build_tx(&mut tx, &locked, CompletedImage::Built(output(&mut result)))
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let read = load_image_build(&state, build.id).await.unwrap().unwrap();
    assert_eq!(read.status, "running");
    assert!(read.image_digest.is_none());
    assert!(mapping(&state, &build).await.is_none());
    finalize_failure(&pool, None, build.id, "test rolled back")
        .await
        .unwrap();
}

#[tokio::test]
async fn admission_persists_build_command_and_lease_and_survives_request_owner_loss() {
    let Some(pool) = connect().await else { return };
    for scanner in [false, true] {
        let seed = seed_attachment(&pool).await;
        let original = state(&pool);
        let uri = "registry.test/image:accepted";
        let (selected, claim, command, result) = prepared(&original, &seed, uri, scanner).await;
        let id = Uuid::parse_str(&command.command_id).unwrap();
        let accepted = record_build(
            &original,
            id,
            seed.lab_id,
            seed.user_id,
            &selected,
            uri,
            claim,
            BuildAdmission::Enqueue {
                endpoint_id: seed.compute_endpoint_id,
                command: &command,
            },
        )
        .await
        .unwrap();
        assert_eq!(accepted.status, "running");
        assert!(accepted.image_digest.is_none());
        let saved = sqlx::query!(
            "SELECT payload_proto, expires_at, result_proto FROM compute_endpoint_outbound_commands WHERE id=$1",
            id,
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(saved.payload_proto, command.encode_to_vec());
        assert!(saved.result_proto.is_none());
        if let Some(claim) = claim {
            let expires = sqlx::query_scalar!(
                "SELECT lease_expires_at FROM session_attachment_mutation_claims WHERE id=$1",
                claim.id,
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(expires > saved.expires_at);
        }
        assert!(mapping(&original, &accepted).await.is_none());
        original.runtime.shutdown.cancel();
        drop(original);
        // The endpoint stores its eventual result after the submitting process is gone.
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands SET accepted_at=now(),result_id=$2,result_proto=$3,completed_at=now() WHERE id=$1",
            id, Uuid::parse_str(&result.result_id).unwrap(), result.encode_to_vec(),
        ).execute(&pool).await.unwrap();
        recover_builds(&pool, Utc::now()).await.unwrap();
        let restarted = state(&pool);
        let receipt = get_image_build_for_user(&restarted, seed.lab_id, id)
            .await
            .unwrap();
        assert_eq!(receipt["image_build"]["status"], "succeeded");
        assert_eq!(
            receipt["image_build"]["image_ref"],
            format!("{uri}@sha256:{}", "1".repeat(64))
        );
        assert!(mapping(&restarted, &accepted).await.is_some());
        if let Some(claim) = claim {
            let status = sqlx::query_scalar!(
                "SELECT status FROM session_attachment_mutation_claims WHERE id=$1",
                claim.id,
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(status, "completed");
        }
    }
}

#[tokio::test]
async fn rejected_command_admission_rolls_back_build_and_source_lease_extension() {
    let Some(pool) = connect().await else { return };
    for scanner in [false, true] {
        let seed = seed_attachment(&pool).await;
        let state = state(&pool);
        let uri = "registry.test/image:rejected";
        let (selected, claim, mut command, _) = prepared(&state, &seed, uri, scanner).await;
        // Long enough that successful admission must extend the initial five-minute lease.
        command.deadline_unix_ms =
            (Utc::now() + chrono::Duration::hours(1)).timestamp_millis() as u64;
        let id = Uuid::parse_str(&command.command_id).unwrap();
        let expires = if let Some(claim) = claim {
            Some(
                sqlx::query_scalar!(
                    "SELECT lease_expires_at FROM session_attachment_mutation_claims WHERE id=$1",
                    claim.id
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
            )
        } else {
            None
        };
        // Authority still names the same generation, but new delivery is no longer allowed.
        sqlx::query!("UPDATE compute_endpoints SET connection_lease_expires_at=now()-interval '1 second' WHERE id=$1", seed.compute_endpoint_id)
            .execute(&pool).await.unwrap();
        let failure = record_build(
            &state,
            id,
            seed.lab_id,
            seed.user_id,
            &selected,
            uri,
            claim,
            BuildAdmission::Enqueue {
                endpoint_id: seed.compute_endpoint_id,
                command: &command,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(failure.failure.certainty, FailureCertainty::Known);
        assert!(load_image_build(&state, id).await.unwrap().is_none());
        let command_count = sqlx::query_scalar!(
            "SELECT count(*) FROM compute_endpoint_outbound_commands WHERE id=$1",
            id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(command_count, Some(0));
        if let Some(claim) = claim {
            let current = sqlx::query_scalar!(
                "SELECT lease_expires_at FROM session_attachment_mutation_claims WHERE id=$1",
                claim.id
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(Some(current), expires);
        }
    }
}

#[path = "cancellation_tests.rs"]
mod cancellation_tests;
