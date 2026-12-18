use super::*;

#[tokio::test]
async fn killing_control_heartbeats_preserve_cancellation_deadlines() {
    let Some(store) = connect_store().await else {
        return;
    };
    for leased in [true, false] {
        let seed = seed(store.pool()).await;
        let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
        let mut claim = dispatch_claim("cancel-heartbeat", &seed);
        if leased {
            claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(60));
        }
        store
            .claim_attempt_dispatch(&request_id("claim"), attempt_id, claim)
            .await
            .unwrap();
        for (from, to) in [
            (AttemptStatus::Dispatched, AttemptStatus::Running),
            (AttemptStatus::Running, AttemptStatus::Killing),
        ] {
            store
                .transition_attempt_status(
                    &request_id("transition"),
                    run_id,
                    "node-a",
                    1,
                    from,
                    to,
                    empty_status_update(),
                )
                .await
                .unwrap();
        }
        let heartbeat = ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: attempt_id,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: "dispatch-cancel-heartbeat".into(),
                capability: ActionAttemptCapability::new("token-cancel-heartbeat").unwrap(),
            },
            accepted_statuses: vec![
                AttemptStatus::Dispatched,
                AttemptStatus::Running,
                AttemptStatus::Killing,
            ],
        };
        let before = store.get_attempt(attempt_id).await.unwrap();
        assert_eq!(before.lease_expires_at.is_some(), leased);
        let deadline = before.lease_expires_at.or(before.last_observed_at).unwrap()
            + chrono::Duration::seconds(i64::from(
                before.runner_reconnect_grace_seconds.unwrap_or(0).max(0),
            ));
        for _ in 0..3 {
            assert_eq!(
                athena_core_control_service::store::action_fence::renew_action_liveness(
                    store.pool(),
                    &heartbeat,
                    600,
                )
                .await
                .unwrap(),
                Some(AttemptStatus::Killing),
            );
            let after = store.get_attempt(attempt_id).await.unwrap();
            assert_eq!(after.lease_expires_at, before.lease_expires_at);
            assert_eq!(after.last_observed_at, before.last_observed_at);
        }
        let outcome = store
            .sweep_attempt_deadlines(&request_id("cancel-deadline"), seed.lab_id, deadline, 30)
            .await
            .unwrap();
        assert_eq!(outcome.unconfirmed_cancellation_count, 1);
        assert!(store
            .get_attempt(attempt_id)
            .await
            .unwrap()
            .status
            .is_terminal());
        assert_eq!(
            athena_core_control_service::store::action_fence::renew_action_liveness(
                store.pool(),
                &heartbeat,
                600,
            )
            .await
            .unwrap(),
            None,
        );
    }
}

#[tokio::test]
async fn control_plane_observation_and_liveness_have_separate_owners() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, parent_attempt_id) = placed_attempt(&store, &seed).await;
    let mut claim = dispatch_claim("runtime-call", &seed);
    claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(60));
    store
        .claim_attempt_dispatch(&request_id("runtime-call-claim"), parent_attempt_id, claim)
        .await
        .expect("claim runtime-call parent");
    store
        .transition_attempt_status(
            &request_id("runtime-call-running"),
            run_id,
            "node-a",
            1,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            empty_status_update(),
        )
        .await
        .expect("start runtime-call parent");

    let action_match = ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id: parent_attempt_id,
            compute_endpoint_id: seed.compute_endpoint_id,
            compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

            dispatch_id: "dispatch-runtime-call".to_string(),
            capability: ActionAttemptCapability::new("token-runtime-call")
                .expect("runtime-call capability"),
        },
        accepted_statuses: vec![AttemptStatus::Running],
    };
    let resolved_request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/score.py:score"},
        "exact_code_ref": {"repo_url": "example.test/repo", "commit_sha": "abc123"},
        "inputs": {},
    });
    let create = RuntimeCallCreate {
        action_match: action_match.clone(),
        call_key: "score:0".to_string(),
        request_hash: athena_core_control::canonical_runtime_call_request_hash(&resolved_request),
        source: resolved_request["source"].clone(),
        exact_code_ref: resolved_request["exact_code_ref"].clone(),
        expected_output_names: Vec::new(),
        inputs: Vec::new(),
    };
    let created = store
        .create_runtime_call(create.clone())
        .await
        .expect("create runtime call");
    assert!(!created.idempotent_replay);
    assert_eq!(created.call.state, RuntimeCallState::Pending);
    assert_eq!(created.call.version, 1);

    let request = RuntimeCallActionRequest {
        action_match: action_match.clone(),
        call_key: "score:0".into(),
    };
    let before = store.get_attempt(parent_attempt_id).await.unwrap();
    let mut blocker = store.pool().begin().await.unwrap();
    sqlx::query!("SELECT id FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let observed = timeout(
        Duration::from_secs(2),
        store.get_runtime_call_for_action(request.clone()),
    )
    .await
    .expect("observation must not wait for the mutation lock")
    .unwrap()
    .unwrap();
    assert_eq!(observed.runtime_call_id, created.call.runtime_call_id);
    blocker.rollback().await.unwrap();
    let after = store.get_attempt(parent_attempt_id).await.unwrap();
    assert_eq!(before.lease_expires_at, after.lease_expires_at);
    assert_eq!(before.last_observed_at, after.last_observed_at);

    // Endpoint supervision must not renew a running worker even when requested.
    assert!(store
        .renew_attempt_leases(
            &request_id("wrong-liveness-owner"),
            AttemptLeaseRenewal {
                execution_attempt_ids: vec![parent_attempt_id],
                compute_endpoint_id: Some(seed.compute_endpoint_id),
                connection_generation: seed.connection_generation,
                connection_owner_id: None,
                accepted_statuses: vec![AttemptStatus::Running],
                lease_ttl_seconds: 600,
            }
        )
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .get_attempt(parent_attempt_id)
            .await
            .unwrap()
            .lease_expires_at,
        before.lease_expires_at
    );

    sqlx::query!("UPDATE runs SET status = 'paused' WHERE id = $1", run_id)
        .execute(store.pool())
        .await
        .unwrap();
    let heartbeat = action_match.clone();
    assert_eq!(
        athena_core_control_service::store::action_fence::renew_action_liveness(
            store.pool(),
            &heartbeat,
            600,
        )
        .await
        .unwrap(),
        Some(AttemptStatus::Running)
    );
    let renewed = store.get_attempt(parent_attempt_id).await.unwrap();
    assert!(renewed.lease_expires_at > before.lease_expires_at);
    assert!(store
        .get_runtime_call_for_action(request.clone())
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        store
            .get_attempt(parent_attempt_id)
            .await
            .unwrap()
            .lease_expires_at,
        renewed.lease_expires_at
    );

    let mut wrong = request.clone();
    wrong.action_match.identity.capability = ActionAttemptCapability::new("wrong-token").unwrap();
    assert!(matches!(
        store.get_runtime_call_for_action(wrong).await,
        Err(StoreError::Forbidden(_))
    ));
    sqlx::query!(
        "UPDATE compute_endpoints SET revoked_at = now() WHERE id = $1",
        seed.compute_endpoint_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(
        athena_core_control_service::store::action_fence::renew_action_liveness(
            store.pool(),
            &heartbeat,
            600,
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(matches!(
        store.get_runtime_call_for_action(request).await,
        Err(StoreError::Forbidden(_))
    ));
}
