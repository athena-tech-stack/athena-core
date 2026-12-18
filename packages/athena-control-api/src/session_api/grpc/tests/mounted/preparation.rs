use super::*;

#[tokio::test]
async fn preparation_waiters_join_claim_and_observe_its_failure() {
    use crate::{
        run_api::RunCaller,
        session_api::{PrepareSessionCommand, SessionPreparationTarget},
    };
    use athena_core_control_service::store::{
        session_api_authority::SessionApiPrincipal,
        session_attachment_mutations::claim_public_attachment_selection_mutation,
        session_attachments::{
            attachment_preparation_failure_tx, fail_attachment_preparation_claim,
        },
    };
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let app = SessionApplication::new(
        store.clone(),
        RuntimePlaneState::default(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        new_response_waiters(),
        "prepare-tests".into(),
        20,
    );
    let caller = RunCaller::Human {
        user_id: seed.owner_user_id,
    };
    let session = app.get_session(&caller, seed.session_id).await.unwrap();
    let repo = &session.repos[0];
    let claim = claim_public_attachment_selection_mutation(
        &pool,
        store.authorization(),
        &SessionApiPrincipal::Human {
            user_id: seed.owner_user_id,
        },
        seed.session_id,
        repo.id,
        repo.selection_version as i32,
        "attachment_initialization",
        chrono::Duration::minutes(2),
    )
    .await
    .unwrap();
    let command = PrepareSessionCommand {
        session_id: seed.session_id,
        target: SessionPreparationTarget::Repo {
            attachment_id: repo.id,
            expected_selection_version: repo.selection_version as i32,
        },
    };
    let mut admission = pool.begin().await.unwrap();
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended('interactive-connections', 0))")
        .execute(&mut *admission)
        .await
        .unwrap();
    let mut waiters = Vec::new();
    for _ in 0..2 {
        let app = app.clone();
        let caller = caller.clone();
        waiters.push(tokio::spawn(async move {
            app.prepare_session(&caller, command).await
        }));
    }
    // Both callers must observe the active operation before it settles while
    // their interactive admission is blocked. A sleep cannot prove that join.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting = sqlx::query_scalar!(
                "SELECT COUNT(*)::bigint AS \"count!\" FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event = 'advisory' \
                   AND query = $1",
                "SELECT pg_advisory_xact_lock(hashtextextended('interactive-connections', 0))",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if waiting == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both preparation waiters reached admission");
    assert!(waiters.iter().all(|waiter| !waiter.is_finished()));
    let failure = crate::ApplicationError::known_conflict(
        "checkout_prepare_failed",
        "Git seed could not be fetched",
    )
    .failure;
    fail_attachment_preparation_claim(&pool, claim, &failure)
        .await
        .unwrap();
    admission.rollback().await.unwrap();
    for waiter in waiters {
        let error = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.failure, failure);
    }
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        attachment_preparation_failure_tx(
            &mut tx,
            repo.id,
            seed.owner_user_id,
            repo.selection_version as i32
        )
        .await
        .unwrap(),
        Some(failure.clone())
    );
    tx.rollback().await.unwrap();

    let successor = claim_public_attachment_selection_mutation(
        &pool,
        store.authorization(),
        &SessionApiPrincipal::Human {
            user_id: seed.owner_user_id,
        },
        seed.session_id,
        repo.id,
        repo.selection_version as i32,
        "attachment_initialization",
        chrono::Duration::minutes(2),
    )
    .await
    .unwrap();
    let successor_failure = crate::ApplicationError::known_conflict(
        "new_preparation_failure",
        "A later preparation failed differently",
    )
    .failure;
    fail_attachment_preparation_claim(&pool, successor, &successor_failure)
        .await
        .unwrap();
    assert!(fail_attachment_preparation_claim(&pool, claim, &failure)
        .await
        .is_err());
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        attachment_preparation_failure_tx(
            &mut tx,
            repo.id,
            seed.owner_user_id,
            repo.selection_version as i32,
        )
        .await
        .unwrap(),
        Some(successor_failure)
    );
    tx.rollback().await.unwrap();

    // A later explicit call can retry the failed selection. With no compute it
    // stays pending instead of returning the old failure or claiming readiness.
    assert!(tokio::time::timeout(
        Duration::from_millis(100),
        app.prepare_session(&caller, command)
    )
    .await
    .is_err());
}

#[tokio::test]
async fn preparation_reuses_live_checkouts_and_rejects_a_changed_selection() {
    use crate::{
        run_api::RunCaller,
        session_api::{PrepareSessionCommand, SessionPreparationTarget},
    };
    use athena_core_control_service::store::session_attachments;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let runtime = RuntimePlaneState::default();
    let app = SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        runtime.clone(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        new_response_waiters(),
        "prepare-ready-tests".into(),
        20,
    );
    let caller = RunCaller::Human {
        user_id: seed.owner_user_id,
    };
    let session = app.get_session(&caller, seed.session_id).await.unwrap();
    let mut selections = Vec::new();
    for repo in &session.repos {
        selections.push(
            session_attachments::resolve_attachment_selection(
                &pool,
                seed.lab_id,
                seed.session_id,
                seed.owner_user_id,
                repo.id,
            )
            .await
            .unwrap()
            .unwrap(),
        );
    }
    // A waiting call must keep its admitted authoring-context identity even
    // when the attachment's selection changes while compute is unavailable.
    let command = PrepareSessionCommand {
        session_id: seed.session_id,
        target: SessionPreparationTarget::All,
    };
    let waiter = {
        let app = app.clone();
        let caller = caller.clone();
        tokio::spawn(async move { app.prepare_session(&caller, command).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;

    let new_context_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO authoring_contexts (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         SELECT $1, lab_id, workspace_id, repo_id, repo_url, 'changed', 'changed' \
         FROM authoring_contexts WHERE id = $2",
        new_context_id, selections[0].selected_authoring_context_id,
    ).execute(&pool).await.unwrap();
    crate::test_support::select_attachment_authoring_context(
        &pool,
        session_attachments::SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.owner_user_id,
            attachment_id: selections[0].attachment_id,
            authoring_context_id: new_context_id,
            expected_version: selections[0].selection_version,
        },
    )
    .await
    .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.failure.code,
        athena_core_control_service::store::StoreConflictKind::AttachmentSelectionChanged.code()
    );
    // Restore the selection through its canonical owner before adding live
    // observations, then prove both public scopes reuse those observations.
    crate::test_support::select_attachment_authoring_context(
        &pool,
        session_attachments::SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.owner_user_id,
            attachment_id: selections[0].attachment_id,
            authoring_context_id: selections[0].selected_authoring_context_id,
            expected_version: selections[0].selection_version + 1,
        },
    )
    .await
    .unwrap();
    let endpoint_id = seed.action.compute_endpoint_id;
    sqlx::query!(
        "UPDATE compute_endpoints SET kind = 'daemon', connection_owner_id = $2, \
         connection_lease_expires_at = now() + interval '10 minutes' WHERE id = $1",
        endpoint_id,
        runtime.process_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    for selection in &selections {
        sqlx::query!(
            "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
             VALUES ($1, $2, $3, $4, 'origin')",
            Uuid::new_v4(),
            endpoint_id,
            selection.workspace_id,
            format!("/repos/{}", selection.workspace_id),
        )
        .execute(&pool)
        .await
        .unwrap();
        let binding_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, binding_kind, binding_state, materialized_path) \
             VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5)",
            binding_id, selection.selected_authoring_context_id, endpoint_id,
            selection.workspace_id, format!("/worktrees/{}", selection.attachment_id),
        ).execute(&pool).await.unwrap();
        sqlx::query!(
            "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, observed_head_sha, observed_is_dirty, last_seen_at) \
             VALUES ($1, $2, 1, $3, false, now())",
            binding_id, selection.selected_authoring_context_id, "a".repeat(40),
        ).execute(&pool).await.unwrap();
    }
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id: endpoint_id,
                lab_id: seed.lab_id,
                connection_generation:
                    athena_runtime_plane::ComputeEndpointConnectionGeneration::new(1).unwrap(),
                workspace_ids: selections
                    .iter()
                    .map(|selection| selection.workspace_id)
                    .collect(),
            },
            chrono::Utc::now(),
        )
        .unwrap();
    let ready = tokio::time::timeout(
        Duration::from_secs(1),
        app.prepare_session(&caller, command),
    )
    .await
    .expect("live checkouts return immediately")
    .unwrap();
    assert!(ready
        .repos
        .iter()
        .all(|repo| repo.authoring.head_sha.as_deref() == Some("a".repeat(40).as_str())));
    let single = app
        .prepare_session(
            &caller,
            PrepareSessionCommand {
                session_id: seed.session_id,
                target: SessionPreparationTarget::Repo {
                    attachment_id: ready.repos[0].id,
                    expected_selection_version: ready.repos[0].selection_version as i32,
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(single.repos[0], ready.repos[0]);

    // Losing every destination must not attempt portable relocation, even when
    // the preferred checkout's observed HEAD differs from the published branch.
    let repo = &single.repos[0];
    let selection = session_attachments::resolve_attachment_selection(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.owner_user_id,
        repo.id,
    )
    .await
    .unwrap()
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    session_attachments::set_attachment_preferred_compute_endpoint_tx(
        &mut tx,
        repo.id,
        seed.owner_user_id,
        selection.selected_authoring_context_id,
        selection.selection_version,
        endpoint_id,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let published = "b".repeat(40);
    sqlx::query!(
        "INSERT INTO published_snapshots (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
             VALUES ($1, $2, $3, $4, '{}'::jsonb, '{}'::jsonb, '[]'::jsonb)",
        Uuid::new_v4(), seed.lab_id, seed.canonical_refs[0], published
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO published_branch_heads (id, lab_id, repo_id, branch_name, commit_sha) VALUES ($1, $2, $3, 'main', $4)",
        Uuid::new_v4(), seed.lab_id, seed.canonical_refs[0], published
    ).execute(&pool).await.unwrap();
    let offline = crate::session_attachments::prepare_session_attachment_for_user(
        &PgCoreControlStore::new(pool.clone()),
        &RuntimePlaneState::default(),
        &new_response_waiters(),
        seed.lab_id,
        seed.session_id,
        seed.owner_user_id,
        repo.id,
    )
    .await
    .expect("no destination must not produce a portable placement failure");
    assert!(offline.0["preparation_failure"].is_null());
    let mut tx = pool.begin().await.unwrap();
    assert!(session_attachments::attachment_preparation_failure_tx(
        &mut tx,
        repo.id,
        seed.owner_user_id,
        selection.selection_version + 1,
    )
    .await
    .unwrap()
    .is_none());
    tx.rollback().await.unwrap();

    // Once the original endpoint is reachable again, its unpublished checkout
    // remains reusable without requiring equality with the published HEAD.
    let resumed = app.prepare_session(&caller, command).await.unwrap();
    assert_eq!(
        resumed.repos[0].authoring.head_sha.as_deref(),
        Some("a".repeat(40).as_str())
    );
}
