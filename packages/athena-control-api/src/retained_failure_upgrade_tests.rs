//! Replay released snapshots after the hosted forward migrations, using the
//! disposable database seeded by scripts/test-migrations-isolated.sh.

use athena_core_control::{
    Failure, FailureCertainty, FailureKind, RunStatus, SessionAttachmentRoute,
};
use athena_core_control_service::store::{
    session_api_authority::SessionApiPrincipal, session_attachments::resolve_attachment_selection,
    session_process_sessions, PgCoreControlStore, ReviewDecision, RunApiSnapshotRow,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires the released-schema fixtures from scripts/test-migrations-isolated.sh"]
async fn upgraded_command_receipts_replay_through_current_owners() {
    use athena_core_control_service::store::{session_idempotency, session_ingress};

    let url = std::env::var("ATHENA_TEST_DATABASE_URL").expect("isolated upgrade database");
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect(&url)
        .await
        .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let run_id = sqlx::query_scalar!(
        "SELECT run_id AS \"run_id!\" FROM core_control_idempotency_keys WHERE request_id = 'receipt-upgrade-run-kill'"
    ).fetch_one(&pool).await.unwrap();
    let failed = Uuid::from_u128(0xa4100000_0000_4000_8000_000000000004);
    let expected = store.get_run_api_snapshot(failed).await.unwrap();
    let (outcome, snapshot) = store
        .fail_authorized_active_run(
            &SessionApiPrincipal::Human {
                user_id: Uuid::from_u128(1),
            },
            "snapshot-upgrade-fail",
            failed,
            Failure::known(FailureKind::Internal, "run_failed", "Failure fixture"),
        )
        .await
        .unwrap();
    assert!(outcome.idempotent_replay);
    assert_eq!(snapshot, expected);
    let user_id = Uuid::from_u128(1);
    let session_id = Uuid::from_u128(0x30000000_0000_0000_0000_000000000004);
    let transcript_id = Uuid::from_u128(0x30000000_0000_0000_0000_000000000005);
    let app = crate::session_api::SessionApplication::new(
        store.clone(),
        RuntimePlaneState::default(),
        crate::runtime::RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(5)),
        None,
        Default::default(),
        crate::endpoint_transport::new_response_waiters(),
        crate::auth::AuthConfig::default().secret_key,
        4,
    );
    let agent = app
        .create_agent(
            &crate::run_api::RunCaller::Human { user_id },
            crate::session_api::CreateAgentCommand {
                session_id,
                idempotency_key: "create-agent-upgrade".into(),
                model_selection: None,
                thinking: None,
                approval_mode: None,
                authority: None,
                memory_namespaces: None,
                title: None,
                controller_visible: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(agent.id, transcript_id);
    let cleared = athena_core_control_service::store::session_lifecycle::clear_session_transcript(
        &pool,
        store.authorization(),
        Uuid::from_u128(0xac100000_0000_4000_8000_000000000010),
        Uuid::from_u128(0x21),
        session_id,
        transcript_id,
        user_id,
    )
    .await
    .unwrap();
    assert!(cleared.idempotent_replay);
    assert_eq!(cleared.archived_entry_count, 7);
    assert_eq!(cleared.transcript.agent_status, "idle");
    assert!(cleared.transcript.active_tools.is_empty());
    let principal = SessionApiPrincipal::Human { user_id };
    let detached_pause = Uuid::from_u128(0xa4100000_0000_4000_8000_000000000001);
    let detached_hold = Uuid::from_u128(0xa4100000_0000_4000_8000_000000000003);
    let snapshot = store.get_run_api_snapshot(detached_pause).await.unwrap();
    let (outcome, replay) = store
        .pause_authorized_run(
            &principal,
            "snapshot-upgrade-authorized_pause_run",
            detached_pause,
            None,
        )
        .await
        .unwrap();
    assert!(outcome.idempotent_replay);
    assert_eq!(replay.pause_review_id, snapshot.pause_review_id);
    assert_eq!(
        store
            .resume_run(
                "resume-detached",
                detached_pause,
                ReviewDecision {
                    expected: snapshot.pause_review_id.unwrap().to_string(),
                    input: None,
                }
            )
            .await
            .unwrap()
            .status,
        RunStatus::Running
    );
    let snapshot = store.get_run_api_snapshot(detached_hold).await.unwrap();
    assert!(snapshot.held_review_ids.contains_key("b"));
    let replay = store
        .request_authorized_node_kill(
            &principal,
            "snapshot-upgrade-authorized_node_kill",
            detached_hold,
            vec!["target".into()],
        )
        .await
        .unwrap();
    assert_eq!(replay.held_review_ids, snapshot.held_review_ids);
    let released = store
        .release_held_nodes(
            "release-detached",
            detached_hold,
            vec!["b".into()],
            None,
            "ui".into(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(released.released_node_ids, ["b"]);
    let original_status = store.get_run_status(run_id).await.unwrap();
    let killed = store
        .request_run_kill("receipt-upgrade-run-kill", run_id)
        .await
        .unwrap();
    assert!(killed.idempotent_replay);
    assert_eq!(killed.status, RunStatus::Killing);
    assert_eq!(
        (
            killed.local_attempt_count,
            killed.unstarted_attempt_count,
            killed.backend_attempt_count
        ),
        (35, 36, u32::MAX)
    );
    assert!(killed.notification.is_none());

    let transitioned = store
        .transition_run_status(
            "receipt-upgrade-status",
            run_id,
            RunStatus::Running,
            RunStatus::Paused,
            None,
        )
        .await
        .unwrap();
    assert!(transitioned.idempotent_replay);
    assert_eq!(transitioned.status, RunStatus::Paused);
    assert_eq!(store.get_run_status(run_id).await.unwrap(), original_status);

    let deleted = store
        .delete_run(
            "receipt-upgrade-delete",
            Uuid::parse_str("51000000-0000-0000-0000-000000000002").unwrap(),
        )
        .await
        .unwrap();
    assert!(deleted.idempotent_replay);
    assert_eq!(
        (
            deleted.deleted_runs,
            deleted.deleted_events,
            deleted.deleted_artifacts,
            deleted.deleted_execution_attempts,
            deleted.deleted_gates
        ),
        (1, 35, 36, u32::MAX, 0)
    );
    assert!(deleted.notifications.is_empty());

    let mut tx = pool.begin().await.unwrap();
    let digest = "a".repeat(64);
    let identity = session_idempotency::LedgerIdentity {
        key: "receipt-upgrade-chat",
        command_kind: "send_agent_message",
        command_scope: "51000000-0000-0000-0000-000000000002",
        lab_id: Uuid::from_u128(0x21),
        principal_user_id: Uuid::from_u128(1),
        request_digest: &digest,
    };
    let agent: session_ingress::IngestUserMessageOutcome =
        session_idempotency::lock_and_replay_tx(&mut tx, &identity)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(agent.event_seq, 7);
    assert_eq!(agent.transcript_item_seq, 9);
    assert_eq!(
        agent.directive_id,
        Uuid::parse_str("51000000-0000-0000-0000-000000000007").unwrap()
    );
    assert_eq!(agent.starter_preview_set.as_deref(), Some("Saved message"));
    let wrong_principal = session_idempotency::LedgerIdentity {
        principal_user_id: Uuid::new_v4(),
        ..identity
    };
    assert!(
        session_idempotency::lock_and_replay_tx::<session_ingress::IngestUserMessageOutcome>(
            &mut tx,
            &wrong_principal
        )
        .await
        .is_err()
    );
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires the released-schema fixtures from scripts/test-migrations-isolated.sh"]
async fn upgraded_retained_failures_replay_through_current_owners() {
    let url = std::env::var("ATHENA_TEST_DATABASE_URL").expect("isolated upgrade database");
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect(&url)
        .await
        .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let user_id = Uuid::from_u128(1);
    let lab_id = Uuid::from_u128(0x21);
    let principal = SessionApiPrincipal::Human { user_id };
    let receipts = sqlx::query!(
        "SELECT request_id, command_kind, run_id, result \
         FROM core_control_idempotency_keys \
         WHERE request_id LIKE 'retained-failure-upgrade-%' \
           AND command_kind IN ('authorized_run_kill', 'authorized_release_held_nodes') \
         ORDER BY request_id"
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(receipts.len(), 7);
    for receipt in receipts {
        let stored: Value = receipt.result;
        let run_id = receipt.run_id.unwrap();
        // Neither key can claim a drained receipt that only identified its creator.
        for id in [0x21, 0x22] {
            let mut tx = pool.begin().await.unwrap();
            let (credential, _) =
                athena_core_control_service::store::rbac::authorize_credential_lab_action_tx(
                    &mut tx,
                    store.authorization(),
                    Uuid::from_u128(0xa4100000_0000_4000_8000_000000000000 + id),
                    lab_id,
                    athena_core_control::LabAction::ManageRuns,
                )
                .await
                .unwrap();
            tx.commit().await.unwrap();
            let key = SessionApiPrincipal::ApiCredential(Box::new(credential));
            let error = if receipt.command_kind == "authorized_run_kill" {
                store
                    .request_authorized_run_kill(&key, &receipt.request_id, run_id)
                    .await
                    .err()
            } else {
                store
                    .release_authorized_held_nodes(
                        &key,
                        &receipt.request_id,
                        run_id,
                        vec!["held".into()],
                        None,
                        "ui".into(),
                        athena_core_control_service::store::ReviewDecision {
                            expected: Default::default(),
                            input: None,
                        },
                    )
                    .await
                    .err()
            }
            .expect("the original credential is unknown");
            assert_eq!(error.to_string(), "idempotency_conflict");
        }
        let snapshot = if receipt.command_kind == "authorized_run_kill" {
            let outcome = store
                .request_authorized_run_kill(&principal, &receipt.request_id, run_id)
                .await
                .expect("replay historical KillRun");
            assert!(outcome.mutation.idempotent_replay);
            assert!(outcome.mutation.live_routes.is_empty());
            assert_eq!(outcome.mutation.local_attempt_count, 2);
            assert_eq!(outcome.mutation.unstarted_attempt_count, 3);
            assert_eq!(outcome.mutation.backend_attempt_count, 4);
            outcome.snapshot
        } else {
            let outcome = store
                .release_authorized_held_nodes(
                    &principal,
                    &receipt.request_id,
                    run_id,
                    vec!["held".into()],
                    None,
                    "ui".into(),
                    athena_core_control_service::store::ReviewDecision {
                        expected: Default::default(),
                        input: None,
                    },
                )
                .await
                .expect("replay historical held-node release");
            assert!(outcome.mutation.idempotent_replay);
            assert_eq!(outcome.mutation.released_node_ids, ["held"]);
            outcome.snapshot
        };
        let expected: RunApiSnapshotRow =
            serde_json::from_value(stored["snapshot"].clone()).unwrap();
        assert_eq!(snapshot, expected);
        assert_eq!(snapshot.resource_version, 17);
        match receipt.request_id.as_str() {
            "retained-failure-upgrade-2" => {
                assert_eq!(snapshot.status, RunStatus::Running);
                assert!(snapshot.failure.is_none());
                assert!(!snapshot.is_terminal);
            }
            "retained-failure-upgrade-3" => assert_eq!(
                snapshot.failure,
                Some(
                    Failure::outcome_unknown(
                        FailureKind::Unavailable,
                        "retained_failure",
                        "Canonical saved diagnostic"
                    )
                    .retryable(true)
                )
            ),
            _ => {
                let failure = snapshot.failure.unwrap();
                failure.validate().unwrap();
                assert_eq!(failure.kind, FailureKind::Internal);
                assert_eq!(failure.certainty, FailureCertainty::Known);
                assert!(!failure.retryable);
                assert_eq!(
                    failure.message,
                    if receipt.request_id == "retained-failure-upgrade-4" {
                        "Run failed"
                    } else {
                        "Saved diagnostic\n  original frame"
                    }
                );
            }
        }
    }

    let session_id = Uuid::parse_str("30000000-0000-0000-0000-000000000004").unwrap();
    let transcript_id = Uuid::parse_str("30000000-0000-0000-0000-000000000005").unwrap();
    let attachment_id = Uuid::parse_str("30000000-0000-0000-0000-000000000008").unwrap();
    let selection = resolve_attachment_selection(&pool, lab_id, session_id, user_id, attachment_id)
        .await
        .unwrap()
        .unwrap();
    let route = SessionAttachmentRoute {
        attachment_id,
        workspace_id: selection.workspace_id,
        selection_version: selection.selection_version,
        authoring_context_id: selection.selected_authoring_context_id,
        repo_id: "https://example.test/upgrade.git".into(),
        branch_name: selection.branch_name,
        published_head_sha: selection.published_head_sha,
        materialization_binding_id: selection.surface.materialization_binding_id,
        compute_endpoint_id: selection.surface.host_compute_endpoint_id,
        connection_generation: selection.surface.connection_generation,
        target_kind: Some(selection.surface.target_kind.into()),
        worktree_path: selection.surface.worktree_path,
    };
    let runtime = RuntimePlaneState::default();
    let waiters = crate::endpoint_transport::new_response_waiters();
    let before_commands =
        sqlx::query_scalar!("SELECT count(*) FROM compute_endpoint_outbound_commands")
            .fetch_one(&pool)
            .await
            .unwrap();
    for n in 1..=4 {
        let process_id = Uuid::parse_str(&format!("40000000-0000-0000-0000-{n:012}")).unwrap();
        let stored = session_process_sessions::load_for_actor(
            &pool,
            process_id,
            session_id,
            Some(transcript_id),
            user_id,
        )
        .await
        .unwrap()
        .unwrap();
        let expected = stored.terminal_projection().unwrap().unwrap();
        let started = crate::session_process_tools::start(
            &store,
            &runtime,
            &waiters,
            process_id,
            lab_id,
            session_id,
            Some(transcript_id),
            user_id,
            &json!({"cmd": "recorded command", "tty": true}),
            &route,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("replay process start without a connected runtime");
        let polled = crate::session_process_tools::interact(
            &store,
            &runtime,
            &waiters,
            Uuid::new_v4(),
            session_id,
            Some(transcript_id),
            user_id,
            &json!({"process_session_id": process_id, "action": "poll"}),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("replay process interaction without a connected runtime");
        assert_eq!(&started, expected);
        assert_eq!(&polled, expected);
        for tool in ["exec_command", "write_stdin"] {
            athena_core_control::validate_session_tool_output(tool, &polled).unwrap();
        }
        if n <= 3 {
            let failure: Failure = serde_json::from_value(polled["failure"].clone()).unwrap();
            failure.validate().unwrap();
            assert_eq!(failure.code, "process_session_start_failed");
            assert_eq!(
                failure.message,
                match n {
                    1 => "Could not start\n  retained detail",
                    2 => "Process session start failed",
                    _ => "Canonical process failure",
                }
            );
            assert_eq!(failure.retryable, n == 3);
        }
    }
    let after_commands =
        sqlx::query_scalar!("SELECT count(*) FROM compute_endpoint_outbound_commands")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        before_commands, after_commands,
        "terminal replay must not redispatch"
    );
    pool.close().await;
}
