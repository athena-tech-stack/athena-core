use super::*;
use athena_core_control_service::store::{
    session_lifecycle::{close_public_agent, resume_public_agent, PublicAgentLifecycleCommand},
    PgCoreControlStore,
};

#[tokio::test]
async fn replacement_controller_can_manage_peer_controller_agent_without_taking_ownership() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.viewer_user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let original = seed_action_run(&pool, &seed, 1, None, None).await;
    let original_attempt = seed_action_attempt(&pool, &original, "original", 1, "original").await;
    let (session_id, agent_id) = create_action_controlled_session_agent(
        &pool,
        &seed,
        &action(original_attempt.clone()),
        "recovery",
    )
    .await;
    let replacement = seed_action_run(&pool, &seed, 2, None, None).await;
    sqlx::query!(
        "UPDATE runs SET principal_user_id = $2 WHERE id = $1",
        replacement.run_id,
        seed.editor_user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let attempt = seed_action_attempt(&pool, &replacement, "replacement", 1, "replacement").await;
    let principal = action(attempt.clone());
    let authorized = authorize_agent_read(&pool, authorization(), &principal, agent_id)
        .await
        .unwrap();
    assert_eq!(authorized.owner_user_id, seed.viewer_user_id);
    assert_eq!(authorized.authority.principal_user_id, seed.editor_user_id);

    let command = PublicAgentLifecycleCommand {
        principal: principal.clone(),
        agent_id,
        idempotency_key: "replacement-close".to_string(),
        request_digest: "a".repeat(64),
    };
    let closed = close_public_agent(&pool, authorization(), command.clone())
        .await
        .unwrap();
    assert!(closed.changed);
    assert!(
        close_public_agent(&pool, authorization(), command.clone())
            .await
            .unwrap()
            .idempotent_replay
    );
    let reopened = resume_public_agent(
        &pool,
        authorization(),
        PublicAgentLifecycleCommand {
            idempotency_key: "replacement-resume".to_string(),
            ..command
        },
    )
    .await
    .unwrap();
    assert!(reopened.changed);
    let sent = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            principal: principal.clone(),
            session_id,
            transcript_id: agent_id,
            idempotency_key: "replacement-send".to_string(),
            request_digest: "b".repeat(64),
            content: "Continue from the saved checkpoint.".to_string(),
            attachments: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        sent.submission_origin,
        Some(MessageSubmissionOrigin::Action {
            principal_user_id: seed.editor_user_id,
            run_id: replacement.run_id,
            node_id: "replacement".to_string(),
            execution_attempt_id: attempt.identity.execution_attempt_id,
        })
    );
    let stored = sqlx::query!(
        "SELECT user_id, controller_run_id, controller_node_id FROM session_transcripts WHERE id = $1",
        agent_id,
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(stored.user_id, seed.viewer_user_id);
    assert_eq!(stored.controller_run_id, Some(original.run_id));
    assert_eq!(stored.controller_node_id.as_deref(), Some("original"));

    assert!(
        authorize_agent_read(&pool, authorization(), &principal, seed.viewer_agent_id)
            .await
            .is_err(),
        "another user's ordinary Agent remains private"
    );
    let outside = super::seed(&pool).await;
    assert!(
        authorize_session_read(&pool, authorization(), &principal, outside.session_id)
            .await
            .is_err()
    );
    assert!(
        authorize_agent_read(&pool, authorization(), &principal, outside.viewer_agent_id)
            .await
            .is_err()
    );

    sqlx::query!(
        "UPDATE lab_members SET role = 'viewer' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.editor_user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(
        authorize_agent_mutation_tx(&mut tx, authorization(), &principal, agent_id)
            .await
            .is_err(),
        "current membership is checked for every mutation"
    );
    tx.rollback().await.unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'failed', completed_at = now() WHERE id = $1",
        attempt.identity.execution_attempt_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        authorize_agent_read(&pool, authorization(), &principal, agent_id)
            .await
            .is_err(),
        "dead controller attempt cannot keep issuing commands"
    );
}

#[tokio::test]
async fn controller_can_kill_unrelated_lab_run_but_not_cross_lab_or_after_revocation() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.viewer_user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let source = seed_action_run(&pool, &seed, 1, None, None).await;
    let target = seed_action_run(&pool, &seed, 2, None, None).await;
    let attempt = seed_action_attempt(&pool, &source, "replacement", 1, "replacement").await;
    let principal = SessionApiPrincipal::Action {
        action_match: attempt.clone(),
    };
    let store = PgCoreControlStore::new(pool.clone());
    let killed = store
        .request_authorized_run_kill(&principal, "kill-unrelated", target.run_id)
        .await
        .unwrap();
    assert_eq!(killed.snapshot.run_id, target.run_id);
    let persisted = sqlx::query!(
        "SELECT principal_user_id, parent_run_id, parent_node_id FROM runs WHERE id = $1",
        target.run_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(persisted.principal_user_id, Some(seed.viewer_user_id));
    assert_eq!(persisted.parent_run_id, None);
    assert_eq!(persisted.parent_node_id, None);
    store
        .request_authorized_run_kill(&principal, "kill-unrelated", target.run_id)
        .await
        .unwrap();

    let outside = super::seed(&pool).await;
    let outside_run = seed_action_run(&pool, &outside, 1, None, None).await;
    assert!(matches!(
        store
            .request_authorized_run_kill(&principal, "kill-other-lab", outside_run.run_id)
            .await,
        Err(StoreError::Forbidden(_))
    ));
    sqlx::query!(
        "UPDATE lab_members SET role = 'viewer' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.viewer_user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(store
        .request_authorized_run_kill(&principal, "kill-after-demotion", target.run_id)
        .await
        .is_err());
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'failed', completed_at = now() WHERE id = $1",
        attempt.identity.execution_attempt_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(store
        .request_authorized_run_kill(&principal, "kill-from-stale-attempt", target.run_id)
        .await
        .is_err());
}

#[tokio::test]
async fn run_commands_and_role_changes_use_the_current_credential_grant() {
    use athena_core_control::{ApiCredentialKind, LabRole, LabRoleRef};
    use athena_core_control_service::store::rbac::LabRoleCaller;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let run = seed_action_run(&pool, &seed, 1, None, None).await;
    let store = PgCoreControlStore::new(pool.clone());
    sqlx::query!(
        "UPDATE lab_members SET role = 'admin' WHERE user_id = $1 AND lab_id = $2",
        seed.editor_user_id,
        seed.lab_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let key = store
        .create_lab_credential(
            seed.lab_id,
            seed.editor_user_id,
            ApiCredentialKind::LabApiKey,
            "controller",
            LabRoleRef::built_in(LabRole::Editor),
            None,
        )
        .await
        .unwrap();
    let id = key.credential.id;
    let principal = SessionApiPrincipal::ApiCredential(Box::new(
        athena_core_control_service::store::rbac::authenticate_api_credential(&pool, &key.token)
            .await
            .unwrap()
            .unwrap(),
    ));
    let (_, paused) = store
        .pause_authorized_run(&principal, "pause", run.run_id, Some("decision".into()))
        .await
        .unwrap();
    store
        .resume_authorized_run(
            &principal,
            "resume",
            run.run_id,
            athena_core_control_service::store::ReviewDecision {
                expected: paused.pause_review_id.unwrap().to_string(),
                input: None,
            },
        )
        .await
        .unwrap();
    let (_, replay) = store
        .pause_authorized_run(&principal, "pause", run.run_id, Some("decision".into()))
        .await
        .unwrap();
    assert_eq!(replay, paused);
    let audited = sqlx::query_scalar!(
        "SELECT details FROM audit_logs WHERE resource_type = 'run' AND resource_id = $1 AND action = 'run.pause'",
        run.run_id.to_string(),
    ).fetch_one(&pool).await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&audited).unwrap()["credential_id"],
        id.to_string()
    );
    let ledger = sqlx::query!(
        "SELECT principal_user_id, principal_credential_id FROM core_control_idempotency_keys WHERE run_id = $1 AND request_id = 'pause'",
        run.run_id,
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(ledger.principal_user_id, None);
    assert_eq!(ledger.principal_credential_id, Some(id));
    let (_, next_pause) = store
        .pause_authorized_run(&principal, "pause-2", run.run_id, None)
        .await
        .unwrap();
    assert_ne!(next_pause.pause_review_id, paused.pause_review_id);
    let original = || athena_core_control_service::store::ReviewDecision {
        expected: paused.pause_review_id.unwrap().to_string(),
        input: None,
    };
    store
        .resume_authorized_run(&principal, "resume", run.run_id, original())
        .await
        .unwrap();
    assert!(matches!(
        store
            .resume_authorized_run(&principal, "stale", run.run_id, original())
            .await,
        Err(StoreError::Conflict(_))
    ));
    store
        .resume_authorized_run(
            &principal,
            "resume-2",
            run.run_id,
            athena_core_control_service::store::ReviewDecision {
                expected: next_pause.pause_review_id.unwrap().to_string(),
                input: None,
            },
        )
        .await
        .unwrap();
    let other = super::seed(&pool).await;
    let other_run = seed_action_run(&pool, &other, 1, None, None).await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, $4)",
        Uuid::new_v4(),
        other.lab_id,
        seed.editor_user_id,
        "editor",
    )
    .execute(&pool)
    .await
    .unwrap();
    let owner = SessionApiPrincipal::Human {
        user_id: seed.editor_user_id,
    };
    let (_, owner_paused) = store
        .pause_authorized_run(&owner, "owner-pause", other_run.run_id, None)
        .await
        .unwrap();
    store
        .resume_authorized_run(
            &owner,
            "owner-resume",
            other_run.run_id,
            athena_core_control_service::store::ReviewDecision {
                expected: owner_paused.pause_review_id.unwrap().to_string(),
                input: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        store
            .pause_authorized_run(&principal, "foreign", other_run.run_id, None)
            .await,
        Err(StoreError::Forbidden(_))
    ));
    assert!(matches!(
        store
            .create_lab_role_for_caller(
                seed.lab_id,
                &LabRoleCaller::LabCredential { credential_id: id },
                "restricted",
                None,
                &[athena_core_control::LabAction::View.id().to_owned()]
            )
            .await,
        Err(StoreError::Forbidden(_))
    ));
    store
        .revoke_lab_credential(seed.lab_id, id, seed.editor_user_id)
        .await
        .unwrap();
    assert!(matches!(
        store
            .pause_authorized_run(&principal, "pause", run.run_id, Some("decision".into()))
            .await,
        Err(StoreError::Forbidden(_))
    ));
}

#[tokio::test]
async fn run_commands_scope_team_keys_and_role_writes_recheck_revocation() {
    use athena_core_control::{
        ApiCredentialKind, LabAction, LabRole, LabRoleRef, TeamRole, TeamRoleRef,
    };
    use athena_core_control_service::store::{lab_access::lab_team_id, rbac::LabRoleCaller};
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let team_id = lab_team_id(&pool, seed.lab_id).await.unwrap();
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        seed.editor_user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let key = store
        .create_team_credential(
            team_id,
            seed.editor_user_id,
            "runner",
            TeamRoleRef::built_in(TeamRole::Admin),
            None,
        )
        .await
        .unwrap();
    let principal = SessionApiPrincipal::ApiCredential(Box::new(
        athena_core_control_service::store::rbac::authenticate_api_credential(&pool, &key.token)
            .await
            .unwrap()
            .unwrap(),
    ));
    let local = seed_action_run(&pool, &seed, 1, None, None).await;
    store
        .pause_authorized_run(&principal, "local", local.run_id, None)
        .await
        .unwrap();
    let other = super::seed(&pool).await;
    let foreign = seed_action_run(&pool, &other, 1, None, None).await;
    assert!(matches!(
        store
            .pause_authorized_run(&principal, "foreign", foreign.run_id, None)
            .await,
        Err(StoreError::Forbidden(_))
    ));
    let admin = store
        .create_lab_credential(
            seed.lab_id,
            seed.editor_user_id,
            ApiCredentialKind::LabMcp,
            "roles",
            LabRoleRef::built_in(LabRole::Admin),
            None,
        )
        .await
        .unwrap();
    let caller = LabRoleCaller::LabCredential {
        credential_id: admin.credential.id,
    };
    let actions = [LabAction::View.id().to_owned()];
    store
        .create_lab_role_for_caller(seed.lab_id, &caller, "before", None, &actions)
        .await
        .unwrap();
    store
        .revoke_lab_credential(seed.lab_id, admin.credential.id, seed.editor_user_id)
        .await
        .unwrap();
    assert!(matches!(
        store
            .create_lab_role_for_caller(seed.lab_id, &caller, "after", None, &actions)
            .await,
        Err(StoreError::Forbidden(_))
    ));
}

#[tokio::test]
async fn note_receipts_follow_the_execution_attempt_across_replay() {
    use athena_core_control::{notes::SaveNote, references::ReferenceUrls};
    use athena_core_control_service::store::notes::NoteWriter;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.viewer_user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let run = seed_action_run(&pool, &seed, 1, None, None).await;
    let first = action(seed_action_attempt(&pool, &run, "first", 1, "first").await);
    let second = action(seed_action_attempt(&pool, &run, "second", 1, "second").await);
    let urls = ReferenceUrls::new("https://test.example").unwrap();
    let input = SaveNote {
        note_id: None,
        title: "Attempt".into(),
        body: "Example".into(),
        namespace: None,
    };
    let save = |caller| {
        store.save_note_as(
            &urls,
            seed.lab_id,
            input.clone(),
            NoteWriter::Sdk {
                caller,
                key: "save",
            },
        )
    };
    let note = save(&first).await.unwrap();
    assert_eq!(save(&first).await.unwrap().id, note.id);
    assert_ne!(save(&second).await.unwrap().id, note.id);
    for _ in 0..2 {
        let update = SaveNote {
            note_id: Some(note.id),
            body: "Updated".into(),
            ..input.clone()
        };
        let result = store
            .save_note_as(
                &urls,
                seed.lab_id,
                update,
                NoteWriter::Sdk {
                    caller: &first,
                    key: "edit",
                },
            )
            .await
            .unwrap();
        assert_eq!(result.revision, 2);
    }
    for _ in 0..2 {
        store
            .delete_note_as(
                seed.lab_id,
                note.id,
                NoteWriter::Sdk {
                    caller: &first,
                    key: "delete",
                },
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn run_mutation_rechecks_the_managed_agent_after_admission() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.viewer_user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let run = seed_action_run(&pool, &seed, 1, None, None).await;
    let principal = SessionApiPrincipal::ManagedAgent {
        agent_id: seed.viewer_agent_id,
        owner_user_id: seed.viewer_user_id,
        session_id: seed.session_id,
        lab_id: seed.lab_id,
    };
    let mut tx = pool.begin().await.unwrap();
    athena_core_control_service::store::session_api_authority::authorize_lab_tx(
        &mut tx,
        authorization(),
        &principal,
        seed.lab_id,
        athena_core_control::LabAction::ManageRuns,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    close_public_agent(
        &pool,
        authorization(),
        PublicAgentLifecycleCommand {
            principal: human(seed.viewer_user_id),
            agent_id: seed.viewer_agent_id,
            idempotency_key: "close-before-pause".into(),
            request_digest: "b".repeat(64),
        },
    )
    .await
    .unwrap();
    assert!(store
        .authorize_run_gate_action(
            run.run_id,
            &principal,
            athena_core_control::LabAction::ViewGates
        )
        .await
        .is_err());
    assert!(store
        .pause_authorized_run(&principal, "stale-agent", run.run_id, None)
        .await
        .is_err());
    store
        .pause_authorized_run(&human(seed.viewer_user_id), "owner", run.run_id, None)
        .await
        .unwrap();
}
