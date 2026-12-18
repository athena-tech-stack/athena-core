use super::*;
use athena_core_control_service::store::authoring_context_retirement::{
    lock_active_context_tx, retire_context_tx,
};

#[tokio::test]
async fn retirement_grpc_shares_admission_cleanup_and_replay_with_mcp() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let owner = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap()
        .0;
    let viewer = issue_browser_session(&pool, &auth, seed.peer_user_id)
        .await
        .unwrap()
        .0;
    let outsider = issue_browser_session(&pool, &auth, seed.outsider_user_id)
        .await
        .unwrap()
        .0;
    let application = SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        new_response_waiters(),
        auth.secret_key.clone(),
        4,
    );
    let router = grpc_services(application.clone(), auth, 60).into_axum_router();
    let application = crate::session_api::RepoApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        new_response_waiters(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut client = pb::repo_service_client::RepoServiceClient::connect(endpoint)
        .await
        .unwrap();
    let request = pb::RetireRepoBranchRequest {
        lab_id: Some(seed.lab_id.to_string()),
        canonical_ref: seed.canonical_refs[0].clone(),
        branch_name: "main".into(),
        idempotency_key: "retire-grpc".into(),
    };
    for token in [&viewer, &outsider] {
        assert_eq!(
            client
                .retire_repo_branch(human_request(request.clone(), token))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    let blocked = client
        .retire_repo_branch(human_request(request.clone(), &owner))
        .await
        .unwrap_err();
    assert_eq!(blocked.code(), Code::FailedPrecondition);
    assert!(blocked.message().contains("session attachments"));

    let selected = sqlx::query!(
        "SELECT context.id, context.workspace_id, context.repo_url FROM authoring_contexts context
         JOIN session_attachments attachment ON attachment.selected_authoring_context_id = context.id
         WHERE attachment.id = $1", seed.owner_attachment_ids[0],
    ).fetch_one(&pool).await.unwrap();
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0]
    )
    .execute(&pool)
    .await
    .unwrap();
    let claim_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachment_mutation_claims
         (id, authoring_context_id, claim_token, operation_kind, status, lease_expires_at)
         VALUES ($1, $2, $3, 'test_active_operation', 'active', now() + interval '1 hour')",
        claim_id,
        selected.id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .unwrap();
    let busy = client
        .retire_repo_branch(human_request(request.clone(), &owner))
        .await
        .unwrap_err();
    assert_eq!(busy.code(), Code::FailedPrecondition);
    assert!(busy.message().contains("active operation"));
    sqlx::query!(
        "DELETE FROM session_attachment_mutation_claims WHERE id = $1",
        claim_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, binding_state, materialized_path)
         VALUES ($1, $2, $3, $4, $5, 'active', '/checkout/retirement-test')",
        binding_id, selected.id, seed.action.compute_endpoint_id, selected.workspace_id, "managed_worktree",
    ).execute(&pool).await.unwrap();
    let retired = client
        .retire_repo_branch(human_request(request.clone(), &owner))
        .await
        .unwrap()
        .into_inner();
    assert!(Uuid::parse_str(&retired.operation_id).is_ok());
    assert_eq!(
        retired.cleanup,
        Some(pb::RepoBranchRetirementCleanup {
            pending: 1,
            completed: 0,
            retained_repository_roots: 0,
        })
    );
    assert!(sqlx::query_scalar!(
        "SELECT retirement_command_id FROM context_materialization_bindings WHERE id = $1",
        binding_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap()
    .is_some());
    let mut tx = pool.begin().await.unwrap();
    assert!(lock_active_context_tx(&mut tx, selected.id).await.is_err());
    tx.rollback().await.unwrap();

    let replacement =
        athena_core_control_service::store::authoring_context::upsert_canonical_authoring_context(
            &pool,
            selected.workspace_id,
            seed.lab_id,
            &seed.canonical_refs[0],
            selected.repo_url.as_deref(),
            "main",
            Some("origin"),
            None,
        )
        .await
        .unwrap();
    assert_ne!(replacement, selected.id);
    let replay = client
        .retire_repo_branch(human_request(request.clone(), &owner))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, retired);
    let tool = crate::tool_application::repos::execute(
        &application, seed.owner_user_id, "athena_repo",
        &serde_json::json!({"action":"retire_branch", "lab_id":seed.lab_id,
            "canonical_ref":seed.canonical_refs[0], "branch_name":"main", "idempotency_key":"retire-grpc"}),
    ).await.unwrap();
    assert_eq!(tool["operation_id"], retired.operation_id);
    assert_eq!(tool["retirement"], "accepted");
    assert_eq!(
        tool["cleanup"],
        serde_json::json!({
            "pending":1, "completed":0, "retained_repository_roots":0,
        })
    );
    assert_eq!(tool["data"][0]["binding_id"], binding_id.to_string());
    // A replay returns fresh cleanup counts for the original operation.
    sqlx::query!(
        "UPDATE context_materialization_bindings SET binding_state = 'released',
         released_at = now(), retirement_cleanup_completed_at = now() WHERE id = $1",
        binding_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let updated = client
        .retire_repo_branch(human_request(request.clone(), &owner))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(updated.operation_id, retired.operation_id);
    assert_eq!(
        updated.cleanup,
        Some(pb::RepoBranchRetirementCleanup {
            pending: 0,
            completed: 1,
            retained_repository_roots: 0,
        })
    );
    let mut tx = pool.begin().await.unwrap();
    lock_active_context_tx(&mut tx, replacement).await.unwrap();
    tx.rollback().await.unwrap();

    let mut changed = request.clone();
    changed.branch_name = "different".into();
    let conflict = client
        .retire_repo_branch(human_request(changed, &owner))
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), Code::AlreadyExists);
    assert_eq!(rpc_error_reason(&conflict), "idempotency_conflict");
    // Replay still authorizes the caller instead of exposing another principal's receipt.
    assert_eq!(
        client
            .retire_repo_branch(human_request(request.clone(), &outsider))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let mut missing_lab = request.clone();
    missing_lab.lab_id = None;
    assert_eq!(
        client
            .retire_repo_branch(human_request(missing_lab, &owner))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let mut invalid_lab = request;
    invalid_lab.lab_id = Some("not-a-uuid".into());
    assert_eq!(
        client
            .retire_repo_branch(human_request(invalid_lab, &owner))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    // Block SDK callers derive their lab from the current action capability.
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[1]
    )
    .execute(&pool)
    .await
    .unwrap();
    let action = pb::RetireRepoBranchRequest {
        lab_id: None,
        canonical_ref: seed.canonical_refs[1].clone(),
        branch_name: "main".into(),
        idempotency_key: "retire-action".into(),
    };
    let mut wrong_lab = action.clone();
    wrong_lab.lab_id = Some(Uuid::new_v4().to_string());
    assert_eq!(
        client
            .retire_repo_branch(action_request(wrong_lab, &seed.action))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    // Another user's attachment also blocks the action caller's retirement.
    assert_eq!(
        client
            .retire_repo_branch(action_request(action.clone(), &seed.action))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.peer_attachment_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let retired = client
        .retire_repo_branch(action_request(action.clone(), &seed.action))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        retired.cleanup,
        Some(pb::RepoBranchRetirementCleanup::default())
    );
    assert_eq!(
        client
            .retire_repo_branch(action_request(action, &seed.action))
            .await
            .unwrap()
            .into_inner(),
        retired
    );
    server.abort();
}

#[tokio::test]
async fn retirement_fences_usage_preserves_publications_and_allows_fresh_identity() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let selected = sqlx::query!(
        "SELECT context.id, context.workspace_id, context.repo_url FROM authoring_contexts context
         JOIN session_attachments attachment ON attachment.selected_authoring_context_id = context.id
         WHERE attachment.id = $1", seed.owner_attachment_ids[0],
    ).fetch_one(&pool).await.unwrap();
    let operation_id = Uuid::new_v4();
    let mut tx = pool.begin().await.unwrap();
    assert!(retire_context_tx(
        &mut tx,
        seed.lab_id,
        selected.workspace_id,
        "main",
        operation_id
    )
    .await
    .is_err());
    tx.rollback().await.unwrap();
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0]
    )
    .execute(&pool)
    .await
    .unwrap();
    let peer_attachment = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachments (id, session_id, user_id, workspace_id, position, selected_authoring_context_id)
         VALUES ($1, $2, $3, $4, 1, $5)",
        peer_attachment, seed.session_id, seed.peer_user_id, selected.workspace_id, selected.id,
    ).execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(retire_context_tx(
        &mut tx,
        seed.lab_id,
        selected.workspace_id,
        "main",
        operation_id
    )
    .await
    .is_err());
    tx.rollback().await.unwrap();
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        peer_attachment
    )
    .execute(&pool)
    .await
    .unwrap();
    let claim_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachment_mutation_claims
         (id, authoring_context_id, claim_token, operation_kind, status, lease_expires_at)
         VALUES ($1, $2, $3, 'test_active_operation', 'active', now() + interval '1 hour')",
        claim_id,
        selected.id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(retire_context_tx(
        &mut tx,
        seed.lab_id,
        selected.workspace_id,
        "main",
        operation_id
    )
    .await
    .is_err());
    tx.rollback().await.unwrap();
    sqlx::query!(
        "DELETE FROM session_attachment_mutation_claims WHERE id = $1",
        claim_id
    )
    .execute(&pool)
    .await
    .unwrap();

    // Concurrent attachment admission owns its context until its insert commits.
    let mut admission = pool.begin().await.unwrap();
    lock_active_context_tx(&mut admission, selected.id)
        .await
        .unwrap();
    let retire_pool = pool.clone();
    let mut retirement = tokio::spawn(async move {
        let mut tx = retire_pool.begin().await.unwrap();
        let result = retire_context_tx(
            &mut tx,
            seed.lab_id,
            selected.workspace_id,
            "main",
            operation_id,
        )
        .await;
        tx.rollback().await.unwrap();
        result
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut retirement)
            .await
            .is_err()
    );
    sqlx::query!(
        "INSERT INTO session_attachments (id, session_id, user_id, workspace_id, position, selected_authoring_context_id)
         VALUES ($1, $2, $3, $4, 0, $5)",
        seed.owner_attachment_ids[0], seed.session_id, seed.owner_user_id, selected.workspace_id, selected.id,
    ).execute(&mut *admission).await.unwrap();
    admission.commit().await.unwrap();
    assert!(retirement.await.unwrap().is_err());
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0]
    )
    .execute(&pool)
    .await
    .unwrap();

    let commit = "d".repeat(40);
    let snapshot_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO published_snapshots (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors)
         VALUES ($1, $2, $3, $4, '{}'::jsonb, '{}'::jsonb, '[]'::jsonb)",
        snapshot_id, seed.lab_id, seed.canonical_refs[0], commit,
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO published_branch_heads (id, lab_id, repo_id, branch_name, commit_sha)
         VALUES ($1, $2, $3, 'main', $4)",
        Uuid::new_v4(),
        seed.lab_id,
        seed.canonical_refs[0],
        commit,
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let receipt = retire_context_tx(
        &mut tx,
        seed.lab_id,
        selected.workspace_id,
        "main",
        operation_id,
    )
    .await
    .unwrap();
    assert_eq!(receipt.authoring_context_id, selected.id);
    tx.commit().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(lock_active_context_tx(&mut tx, selected.id).await.is_err());
    tx.rollback().await.unwrap();
    assert!(sqlx::query_scalar!("SELECT id FROM published_branch_heads WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'main'", seed.lab_id, seed.canonical_refs[0])
        .fetch_optional(&pool).await.unwrap().is_none());
    assert!(sqlx::query_scalar!(
        "SELECT id FROM published_snapshots WHERE id = $1",
        snapshot_id
    )
    .fetch_optional(&pool)
    .await
    .unwrap()
    .is_some());
    let replacement =
        athena_core_control_service::store::authoring_context::upsert_canonical_authoring_context(
            &pool,
            selected.workspace_id,
            seed.lab_id,
            &seed.canonical_refs[0],
            selected.repo_url.as_deref(),
            "main",
            Some("origin"),
            None,
        )
        .await
        .unwrap();
    assert_ne!(replacement, selected.id);
}

#[tokio::test]
async fn retirement_authorizes_before_replay_and_retries_pin_the_old_context() {
    use crate::run_api::RunCaller;
    use crate::session_api::repo_retirement::RetireRepoBranchCommand;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let application = crate::session_api::RepoApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        new_response_waiters(),
    );
    let command = || RetireRepoBranchCommand {
        requested_lab_id: Some(seed.lab_id),
        canonical_ref: seed.canonical_refs[0].clone(),
        branch_name: "main".into(),
        idempotency_key: "retire-main".into(),
    };
    for user_id in [seed.peer_user_id, seed.outsider_user_id] {
        assert!(application
            .retire_repo_branch(&RunCaller::Human { user_id }, command())
            .await
            .is_err());
    }
    let owner = RunCaller::Human {
        user_id: seed.owner_user_id,
    };
    assert!(application
        .retire_repo_branch(&owner, command())
        .await
        .is_err());
    let selected = sqlx::query!(
        "SELECT context.id, context.workspace_id, context.repo_url FROM authoring_contexts context
         JOIN session_attachments attachment ON attachment.selected_authoring_context_id = context.id
         WHERE attachment.id = $1", seed.owner_attachment_ids[0],
    ).fetch_one(&pool).await.unwrap();
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0]
    )
    .execute(&pool)
    .await
    .unwrap();
    let receipt = application
        .retire_repo_branch(&owner, command())
        .await
        .unwrap();
    let replacement =
        athena_core_control_service::store::authoring_context::upsert_canonical_authoring_context(
            &pool,
            selected.workspace_id,
            seed.lab_id,
            &seed.canonical_refs[0],
            selected.repo_url.as_deref(),
            "main",
            Some("origin"),
            None,
        )
        .await
        .unwrap();
    let replay = application
        .retire_repo_branch(&owner, command())
        .await
        .unwrap();
    let tool = crate::tool_application::repos::execute(
        &application, seed.owner_user_id, "athena_repo",
        &serde_json::json!({"action":"retire_branch", "lab_id":seed.lab_id,
            "canonical_ref":seed.canonical_refs[0], "branch_name":"main", "idempotency_key":"retire-main"}),
    ).await.unwrap();
    assert_eq!(
        tool["operation_id"],
        serde_json::json!(receipt.operation_id)
    );
    assert_eq!(tool["retirement"], "accepted");
    assert!(tool.get("remote_branch").is_none());
    assert_eq!(tool["view"], "retirement");
    assert_eq!(tool["data"], serde_json::json!([]));
    assert_eq!(tool["total"], 0);
    assert_eq!(tool["cleanup"]["pending"], 0);
    assert_eq!(replay.operation_id, receipt.operation_id);
    assert_eq!(replay.authoring_context_id, selected.id);
    assert_ne!(replay.authoring_context_id, replacement);
    let mut tx = pool.begin().await.unwrap();
    lock_active_context_tx(&mut tx, replacement).await.unwrap();
    tx.rollback().await.unwrap();
    let mut changed = command();
    changed.branch_name = "different".into();
    assert!(application
        .retire_repo_branch(&owner, changed)
        .await
        .is_err());
    assert!(application
        .retire_repo_branch(
            &RunCaller::Human {
                user_id: seed.outsider_user_id
            },
            command()
        )
        .await
        .is_err());
}

#[tokio::test]
async fn retirement_cleanup_waits_offline_and_settles_only_after_acknowledgement() {
    use athena_proto::runtime::endpoint::v1::{
        command_result, endpoint_command, CommandResult, EndpointCommand,
    };
    let Some(pool) = connect().await else { return };
    for kind in ["managed_worktree", "repository_root"] {
        let seed = seed(&pool).await;
        let application = crate::session_api::RepoApplication::new(
            PgCoreControlStore::new(pool.clone()),
            RuntimePlaneState::default(),
            new_response_waiters(),
        );
        let selected = sqlx::query!(
            "SELECT selected_authoring_context_id AS context_id, workspace_id FROM session_attachments WHERE id = $1",
            seed.owner_attachment_ids[0],
        ).fetch_one(&pool).await.unwrap();
        let binding_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO context_materialization_bindings (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, binding_state, materialized_path)
             VALUES ($1, $2, $3, $4, $5, 'active', '/checkout/retirement-test')",
            binding_id, selected.context_id, seed.action.compute_endpoint_id, selected.workspace_id, kind,
        ).execute(&pool).await.unwrap();
        sqlx::query!(
            "DELETE FROM session_attachments WHERE id = $1",
            seed.owner_attachment_ids[0]
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!(
            "UPDATE compute_endpoints SET status = 'disconnected' WHERE id = $1",
            seed.action.compute_endpoint_id
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        let receipt = retire_context_tx(
            &mut tx,
            seed.lab_id,
            selected.workspace_id,
            "main",
            Uuid::new_v4(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let command_id = sqlx::query_scalar!(
            "SELECT retirement_command_id FROM context_materialization_bindings WHERE id = $1",
            binding_id
        )
        .fetch_one(&pool)
        .await
        .unwrap()
        .unwrap();
        crate::branch_retirement::reconcile(&pool).await.unwrap();
        let (status, rows) = application
            .repo_retirement_status(&receipt, 0, 25)
            .await
            .unwrap();
        assert_eq!(status.cleanup.pending, 1);
        assert_eq!(
            rows[0]["endpoint_id"],
            serde_json::json!(seed.action.compute_endpoint_id)
        );
        assert_eq!(rows[0]["endpoint_status"], "disconnected");
        assert_eq!(rows[0]["state"], "waiting_for_endpoint");
        assert!(rows[0]["command_id"].is_null());
        assert!(sqlx::query_scalar!(
            "SELECT id FROM compute_endpoint_outbound_commands WHERE id = $1",
            command_id
        )
        .fetch_optional(&pool)
        .await
        .unwrap()
        .is_none());
        sqlx::query!(
            "UPDATE compute_endpoints SET status = 'connected', connection_owner_id = $2, connection_lease_expires_at = now() + interval '1 hour' WHERE id = $1",
            seed.action.compute_endpoint_id, Uuid::new_v4(),
        ).execute(&pool).await.unwrap();
        crate::branch_retirement::reconcile(&pool).await.unwrap();
        let (_, rows) = application
            .repo_retirement_status(&receipt, 0, 25)
            .await
            .unwrap();
        assert_eq!(rows[0]["state"], "queued");
        let bytes = sqlx::query_scalar!(
            "SELECT payload_proto FROM compute_endpoint_outbound_commands WHERE id = $1",
            command_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let command = EndpointCommand::decode(bytes.as_slice()).unwrap();
        let Some(endpoint_command::Payload::DeleteMaterialization(delete)) = command.payload else {
            panic!("expected cleanup command")
        };
        assert_eq!(
            delete.retirement_operation_id,
            receipt.operation_id.to_string()
        );
        assert_eq!(delete.repository_root, kind == "repository_root");
        assert_eq!(
            delete
                .materialization
                .unwrap()
                .context_materialization_binding_id,
            binding_id.to_string()
        );
        assert!(sqlx::query_scalar!("SELECT retirement_cleanup_completed_at FROM context_materialization_bindings WHERE id = $1", binding_id)
            .fetch_one(&pool).await.unwrap().is_none());
        // Delivery expiry alone cannot authorize a new command: acceptance
        // may have happened while its acknowledgement was lost.
        sqlx::query!("UPDATE compute_endpoint_outbound_commands SET expires_at = now() - interval '1 second' WHERE id = $1", command_id)
            .execute(&pool).await.unwrap();
        crate::branch_retirement::reconcile(&pool).await.unwrap();
        let renewed = sqlx::query!("SELECT expires_at > now() AS \"live!\", payload_proto FROM compute_endpoint_outbound_commands WHERE id = $1", command_id)
            .fetch_one(&pool).await.unwrap();
        assert!(renewed.live);
        assert_eq!(
            EndpointCommand::decode(renewed.payload_proto.as_slice())
                .unwrap()
                .command_id,
            command_id.to_string()
        );
        assert_eq!(
            sqlx::query_scalar!(
                "SELECT retirement_command_id FROM context_materialization_bindings WHERE id = $1",
                binding_id
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            Some(command_id)
        );
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands SET accepted_at = now() WHERE id = $1",
            command_id
        )
        .execute(&pool)
        .await
        .unwrap();
        let (_, rows) = application
            .repo_retirement_status(&receipt, 0, 25)
            .await
            .unwrap();
        assert_eq!(rows[0]["state"], "accepted");
        let failure_id = Uuid::new_v4();
        let failure = CommandResult {
            command_id: command_id.to_string(),
            result_id: failure_id.to_string(),
            outcome: Some(command_result::Outcome::Failure(
                athena_proto::common::v1::Failure {
                    message: "checkout path mismatch".into(),
                    code: "checkout_path_mismatch".into(),
                    kind: athena_proto::common::v1::FailureKind::FailedPrecondition as i32,
                    certainty: athena_proto::common::v1::FailureCertainty::Known as i32,
                    retryable: false,
                },
            )),
            ..Default::default()
        };
        sqlx::query!("UPDATE compute_endpoint_outbound_commands SET result_id = $2, result_proto = $3, completed_at = now() WHERE id = $1",
            command_id, failure_id, failure.encode_to_vec()).execute(&pool).await.unwrap();
        let (_, rows) = application
            .repo_retirement_status(&receipt, 0, 25)
            .await
            .unwrap();
        assert_eq!(rows[0]["state"], "failed");
        assert_eq!(rows[0]["last_error"], "checkout path mismatch");
        let result_id = Uuid::new_v4();
        let result = CommandResult {
            fence: None,
            command_id: command_id.to_string(),
            result_id: result_id.to_string(),
            outcome: Some(command_result::Outcome::Completed(Default::default())),
        };
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands SET accepted_at = now(), result_id = $2, result_proto = $3, completed_at = now() WHERE id = $1",
            command_id, result_id, result.encode_to_vec(),
        ).execute(&pool).await.unwrap();
        crate::branch_retirement::reconcile(&pool).await.unwrap();
        let settled = sqlx::query!("SELECT binding_state, retirement_cleanup_completed_at FROM context_materialization_bindings WHERE id = $1", binding_id)
            .fetch_one(&pool).await.unwrap();
        assert_eq!(settled.binding_state, "released");
        assert!(settled.retirement_cleanup_completed_at.is_some());
        let (status, rows) = application
            .repo_retirement_status(&receipt, 0, 25)
            .await
            .unwrap();
        assert_eq!(status.cleanup.pending, 0);
        assert_eq!(status.cleanup.completed, 1);
        assert_eq!(
            status.cleanup.retained_repository_roots,
            i64::from(kind == "repository_root")
        );
        assert_eq!(rows[0]["state"], "completed");
        crate::branch_retirement::reconcile(&pool).await.unwrap();
    }
}

#[tokio::test]
async fn retirement_checks_journal_without_a_live_claim_and_fences_new_commands() {
    use crate::{run_api::RunCaller, session_api::RetireRepoBranchCommand};
    use athena_proto::runtime::endpoint::v1::{
        endpoint_command, GitStatusCommand, MaterializationFence,
    };
    use athena_runtime_plane::ComputeEndpointConnectionGeneration;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let application = crate::session_api::RepoApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        new_response_waiters(),
    );
    let selected = sqlx::query!(
        "SELECT selected_authoring_context_id AS context_id, workspace_id FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0],
    ).fetch_one(&pool).await.unwrap();
    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'connected', connection_owner_id = $2, connection_lease_expires_at = now() + interval '1 hour' WHERE id = $1",
        seed.action.compute_endpoint_id, Uuid::new_v4(),
    ).execute(&pool).await.unwrap();
    let make_command = || {
        crate::endpoint_transport::command_bus::build_endpoint_command(
            Uuid::new_v4(),
            ComputeEndpointConnectionGeneration::new(1).unwrap(),
            Duration::from_secs(60),
            endpoint_command::Payload::GitStatus(GitStatusCommand {
                materialization: Some(MaterializationFence {
                    workspace_id: selected.workspace_id.to_string(),
                    authoring_context_id: selected.context_id.to_string(),
                    context_materialization_binding_id: Uuid::new_v4().to_string(),
                    branch_name: "main".into(),
                }),
            }),
        )
    };
    let command = make_command();
    let ingress =
        crate::endpoint_command_journal::ingress(seed.action.compute_endpoint_id, &command)
            .unwrap();
    let mut tx = pool.begin().await.unwrap();
    crate::endpoint_command_journal::enqueue_tx(&mut tx, &ingress)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0]
    )
    .execute(&pool)
    .await
    .unwrap();
    // Direct store callers must receive the same protection as API callers,
    // even with no attachment or live claim. Rejection must precede all writes.
    let mut tx = pool.begin().await.unwrap();
    let error = retire_context_tx(
        &mut tx,
        seed.lab_id,
        selected.workspace_id,
        "main",
        Uuid::new_v4(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        athena_core_control_service::store::StoreError::Conflict(ref message)
            if message == "Branch still has an unfinished endpoint operation"
    ));
    lock_active_context_tx(&mut tx, selected.context_id)
        .await
        .expect("rejected retirement must leave the context active");
    tx.commit().await.unwrap();

    let retire = || RetireRepoBranchCommand {
        requested_lab_id: Some(seed.lab_id),
        canonical_ref: seed.canonical_refs[0].clone(),
        branch_name: "main".into(),
        idempotency_key: "journal-check".into(),
    };
    let caller = RunCaller::Human {
        user_id: seed.owner_user_id,
    };
    assert!(application
        .retire_repo_branch(&caller, retire())
        .await
        .is_err());
    sqlx::query!(
        "DELETE FROM compute_endpoint_outbound_commands WHERE id = $1",
        ingress.command_id
    )
    .execute(&pool)
    .await
    .unwrap();
    application
        .retire_repo_branch(&caller, retire())
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let ingress =
        crate::endpoint_command_journal::ingress(seed.action.compute_endpoint_id, &make_command())
            .unwrap();
    assert!(matches!(
        crate::endpoint_command_journal::enqueue_tx(&mut tx, &ingress).await,
        Err(
            crate::endpoint_transport::command_bus::EndpointCommandPersistenceFailure::NotPersisted(
                _
            )
        )
    ));
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn retirement_survives_passive_reconnect_until_explicit_branch_recreation() {
    use athena_core_control_service::store::authoring_context::{
        apply_compute_endpoint_topology, ApplyComputeEndpointTopology,
        ComputeEndpointRepositoryMountInput,
    };
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let selected = sqlx::query!(
        "SELECT selected_authoring_context_id AS context_id, workspace_id FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0],
    ).fetch_one(&pool).await.unwrap();
    sqlx::query!(
        "UPDATE workspaces SET repo_url = $2 WHERE id = $1",
        selected.workspace_id,
        seed.canonical_refs[0]
    )
    .execute(&pool)
    .await
    .unwrap();
    let topology = || ApplyComputeEndpointTopology {
        lab_id: seed.lab_id,
        compute_endpoint_id: seed.action.compute_endpoint_id,
        enrolled_by_user_id: Some(seed.owner_user_id),
        workspace_limit_per_team: None,
        repositories: vec![ComputeEndpointRepositoryMountInput {
            repo_id: seed.canonical_refs[0].clone(),
            workspace_name: "alpha".into(),
            requested_name: None,
            local_path: Some("/retirement/root".into()),
            canonical_remote_name: Some("origin".into()),
            current_branch: Some("main".into()),
            last_commit_sha: Some("e".repeat(40)),
            is_dirty: true,
        }],
    };
    apply_compute_endpoint_topology(&pool, topology())
        .await
        .unwrap();
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0]
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    retire_context_tx(
        &mut tx,
        seed.lab_id,
        selected.workspace_id,
        "main",
        Uuid::new_v4(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    apply_compute_endpoint_topology(&pool, topology())
        .await
        .unwrap();
    assert_eq!(sqlx::query_scalar!("SELECT count(*) AS \"count!\" FROM authoring_contexts WHERE workspace_id = $1 AND branch_name = 'main' AND retired_at IS NULL", selected.workspace_id)
        .fetch_one(&pool).await.unwrap(), 0);
    assert_eq!(sqlx::query_scalar!("SELECT count(*) AS \"count!\" FROM context_materialization_bindings WHERE authoring_context_id = $1 AND retirement_command_id IS NOT NULL", selected.context_id)
        .fetch_one(&pool).await.unwrap(), 1);
    let replacement =
        athena_core_control_service::store::authoring_context::upsert_canonical_authoring_context(
            &pool,
            selected.workspace_id,
            seed.lab_id,
            &seed.canonical_refs[0],
            Some(&seed.canonical_refs[0]),
            "main",
            Some("origin"),
            None,
        )
        .await
        .unwrap();
    apply_compute_endpoint_topology(&pool, topology())
        .await
        .unwrap();
    assert_ne!(replacement, selected.context_id);
    assert_eq!(sqlx::query_scalar!("SELECT count(*) AS \"count!\" FROM authoring_contexts WHERE workspace_id = $1 AND branch_name = 'main' AND retired_at IS NULL", selected.workspace_id)
        .fetch_one(&pool).await.unwrap(), 1);
}

#[tokio::test]
async fn retirement_inspection_pages_exact_owners_without_repeating_mutation() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let application = crate::session_api::RepoApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        new_response_waiters(),
    );
    let selected = sqlx::query!(
        "SELECT selected_authoring_context_id AS context_id, workspace_id FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0],
    ).fetch_one(&pool).await.unwrap();
    // Distinct endpoint profiles on the same machine remain distinct owners.
    let mut expected = std::collections::BTreeMap::new();
    for _ in 0..128 {
        let endpoint = Uuid::new_v4();
        let binding = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO compute_endpoints
             (id, compute_pool_id, enrolled_by_user_id, kind, machine_id, endpoint_instance_id, launch_id, name, status, telemetry_json)
             SELECT $1, compute_pool_id, enrolled_by_user_id, kind, machine_id, $1, $1, name, 'disconnected', telemetry_json
             FROM compute_endpoints WHERE id = $2", endpoint, seed.action.compute_endpoint_id,
        ).execute(&pool).await.unwrap();
        let path = format!("/checkout/{binding}");
        sqlx::query!(
            "INSERT INTO context_materialization_bindings
             (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, binding_state, materialized_path)
             VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5)",
            binding, selected.context_id, endpoint, selected.workspace_id, path,
        ).execute(&pool).await.unwrap();
        expected.insert(binding.to_string(), endpoint.to_string());
    }
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1",
        seed.owner_attachment_ids[0]
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut input = serde_json::json!({"action":"retire_branch", "lab_id":seed.lab_id,
        "canonical_ref":seed.canonical_refs[0], "branch_name":"main", "idempotency_key":"paged-retirement", "limit":7});
    let mut seen = std::collections::BTreeMap::new();
    let mut operation = None;
    loop {
        let page = crate::tool_application::repos::execute(
            &application,
            seed.owner_user_id,
            "athena_repo",
            &input,
        )
        .await
        .unwrap();
        athena_core_control::validate_session_tool_output("athena_repo", &page).unwrap();
        assert!(crate::tool_inspection::fits(&page));
        assert_eq!(page["cleanup"]["pending"], 128);
        assert_eq!(page["total"], 128);
        if let Some(ref operation) = operation {
            assert_eq!(&page["operation_id"], operation);
        } else {
            operation = Some(page["operation_id"].clone());
        }
        let rows = page["data"].as_array().unwrap();
        assert!(rows.len() <= 7);
        for row in rows {
            assert_eq!(row["state"], "waiting_for_endpoint");
            assert_eq!(row["endpoint_status"], "disconnected");
            assert!(seen
                .insert(
                    row["binding_id"].as_str().unwrap().to_owned(),
                    row["endpoint_id"].as_str().unwrap().to_owned()
                )
                .is_none());
        }
        if page["next_offset"].is_null() {
            break;
        }
        input["offset"] = page["next_offset"].clone();
    }
    assert_eq!(seen, expected);
    input["offset"] = serde_json::json!(0);
    input["path"] = serde_json::json!("/127/endpoint_id");
    let item = crate::tool_application::repos::execute(
        &application,
        seed.owner_user_id,
        "athena_repo",
        &input,
    )
    .await
    .unwrap();
    assert_eq!(
        item["data"],
        serde_json::json!(expected.last_key_value().unwrap().1)
    );
    assert_eq!(item["operation_id"], operation.unwrap());
    input["read_mode"] = serde_json::json!("text");
    let text = crate::tool_application::repos::execute(
        &application,
        seed.owner_user_id,
        "athena_repo",
        &input,
    )
    .await
    .unwrap();
    assert_eq!(text["kind"], "json_text");
    input["path"] = serde_json::json!("");
    assert!(crate::tool_application::repos::execute(
        &application,
        seed.owner_user_id,
        "athena_repo",
        &input,
    )
    .await
    .is_err());
}
