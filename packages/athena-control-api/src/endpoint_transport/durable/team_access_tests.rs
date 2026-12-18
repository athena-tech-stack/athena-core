use super::*;
use athena_core_control::{AttemptStatus, BlockCompletion, RuntimeCallbackKind};
use athena_core_control_service::store::{
    compute_endpoints::{get_compute_endpoint, list_compute_endpoint_backends},
    AttemptCallbackCommit, AttemptCallbackIdentity, AttemptCallbackOwner, AttemptClaimRelease,
    AttemptDispatchClaim, AttemptDispatchOutcome, StoreError, SupervisorFence,
};

#[tokio::test]
async fn suspension_blocks_dispatch_but_preserves_renewal_completion_and_cleanup() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    for complete in [true, false] {
        let (mut sink, identity, attempt_id, dispatch_id, capability, run_id, backend_id, pool_id) =
            failure_fixture(&url).await;
        let endpoint = get_compute_endpoint(sink.store.pool(), identity.compute_endpoint_id)
            .await
            .unwrap();
        let backend = list_compute_endpoint_backends(sink.store.pool(), &[endpoint.id])
            .await
            .unwrap()
            .remove(0);
        let team = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", endpoint.lab_id)
            .fetch_one(sink.store.pool())
            .await
            .unwrap();
        let unrestricted = sink.store.clone();
        sink.store = sink.store.with_team_access(std::sync::Arc::new(
            crate::team_access_tests::SuspendedTeam(team),
        ));
        // Endpoint renewal covers startup; worker control owns running liveness.
        sqlx::query!(
            "UPDATE execution_attempts SET status = $2 WHERE id = $1",
            attempt_id,
            "dispatched"
        )
        .execute(sink.store.pool())
        .await
        .unwrap();
        let original_expiry = Utc::now() + chrono::Duration::seconds(5);
        sqlx::query!(
            "UPDATE execution_attempts SET lease_expires_at = $2 WHERE id = $1",
            attempt_id,
            original_expiry
        )
        .execute(sink.store.pool())
        .await
        .unwrap();
        let poll = crate::compute::claim_compute_endpoint_work(
            &sink.store,
            &sink.runtime,
            &crate::data_plane::DataPlaneState::default(),
            &endpoint,
            vec![(
                backend.clone(),
                athena_core_control::RunnerCapabilities::Process,
            )],
            vec![attempt_id],
            Some(1),
            60,
            10_000,
        )
        .await
        .unwrap();
        assert!(poll.actions.is_empty());
        let renewed = sink
            .store
            .get_attempt(attempt_id)
            .await
            .unwrap()
            .lease_expires_at
            .unwrap();
        assert!(renewed > original_expiry);
        sqlx::query!(
            "UPDATE execution_attempts SET status = $2 WHERE id = $1",
            attempt_id,
            "running"
        )
        .execute(sink.store.pool())
        .await
        .unwrap();
        if complete {
            let outcome = sink
                .store
                .commit_attempt_callback(
                    |output| output.value.validate("output"),
                    &format!("suspended-complete-{attempt_id}"),
                    AttemptCallbackCommit {
                        identity: AttemptCallbackIdentity {
                            dispatch_id,
                            capability,
                            owner: AttemptCallbackOwner::Action {
                                execution_attempt_id: attempt_id,
                                compute_endpoint_id: endpoint.id,
                                compute_endpoint_backend_id: backend_id,
                            },
                        },
                        kind: RuntimeCallbackKind::BlockComplete,
                        completion: Some(BlockCompletion::Outputs {
                            outputs: std::collections::BTreeMap::from([(
                                "result".into(),
                                athena_core_control::logical_value::LogicalValue::Null,
                            )]),
                        }),
                        failure: None,
                    },
                )
                .await
                .unwrap();
            assert_eq!(outcome.attempt.unwrap().status, AttemptStatus::Succeeded);
            continue;
        }
        sink.store
            .release_endpoint_attempt_claim(
                &format!("suspended-cleanup-{attempt_id}"),
                SupervisorFence {
                    compute_endpoint_id: endpoint.id,
                    connection_generation: 1,
                    connection_owner_id: sink.runtime.process_id,
                },
                attempt_id,
                AttemptClaimRelease {
                    identity: athena_core_control_service::store::ActionAttemptIdentity {
                        execution_attempt_id: attempt_id,
                        compute_endpoint_id: endpoint.id,
                        compute_endpoint_backend_id: backend_id,
                        dispatch_id,
                        capability: capability.clone(),
                    },
                    reason: "endpoint resource lost".into(),
                    retryable: true,
                    details: None,
                    observed_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        settle_recovery_policy(&sink.store, run_id).await;
        let poll = crate::compute::claim_compute_endpoint_work(
            &sink.store,
            &sink.runtime,
            &crate::data_plane::DataPlaneState::default(),
            &endpoint,
            vec![(backend, athena_core_control::RunnerCapabilities::Process)],
            vec![],
            Some(1),
            60,
            10_000,
        )
        .await
        .unwrap();
        assert!(poll.actions.is_empty());
        assert_eq!(
            sink.store.get_attempt(attempt_id).await.unwrap().status,
            AttemptStatus::PendingPlacement
        );
        let claim = AttemptDispatchClaim {
            max_concurrent_attempts_per_run: 10_000,
            dispatch_id: "after-recovery".into(),
            dispatch_token: capability.expose().into(),
            claimed_connection_generation: 1,
            connection_owner_id: Some(sink.runtime.process_id),
            workspace_id: None,
            compute_pool_id: pool_id,
            effective_cache_key: Some("cache-node-a".into()),
            execution_backend: athena_core_control::discovery_model::ExecutionBackend::Process,
            compute_endpoint_id: Some(endpoint.id),
            compute_endpoint_backend_id: backend_id,
            node_config: Some(json!({})),
            node_inputs: Some(json!({})),
            node_environment: Some(json!({})),
            code_bundle_ref: None,
            lease_expires_at: Some(Utc::now() + chrono::Duration::minutes(5)),
            dispatch_message: None,
            runner_capabilities: athena_core_control::RunnerCapabilities::Process,
        };
        let request_id = format!("recovery-{attempt_id}");
        assert!(matches!(
            sink.store
                .claim_attempt_dispatch(&request_id, attempt_id, claim.clone())
                .await,
            Err(StoreError::Forbidden(_))
        ));
        assert!(matches!(
            unrestricted
                .claim_attempt_dispatch(&request_id, attempt_id, claim)
                .await
                .unwrap(),
            AttemptDispatchOutcome::Claimed { .. }
        ));
    }
}
