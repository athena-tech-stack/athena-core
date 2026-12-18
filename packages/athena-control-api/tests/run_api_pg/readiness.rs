use super::*;

pub(super) async fn assert_readiness_observations(
    pool: &PgPool,
    store: &PgCoreControlStore,
    client: &mut block_pb::block_worker_service_client::BlockWorkerServiceClient<
        tonic::transport::Channel,
    >,
    fence: &block_pb::WorkerFence,
    lease: &ActionLease,
) {
    let attempt_id = lease.identity.execution_attempt_id;
    let original_lease = store
        .get_attempt(attempt_id)
        .await
        .unwrap()
        .lease_expires_at;
    // The surrounding process fixture has no lease deadline. Give this check
    // a live deadline so readiness reads must preserve an actual lease value.
    let initial_lease = chrono::Utc::now() + chrono::Duration::seconds(10);
    sqlx::query!(
        "UPDATE execution_attempts SET lease_expires_at = $2 WHERE id = $1",
        attempt_id,
        initial_lease
    )
    .execute(pool)
    .await
    .unwrap();
    let before = store.get_attempt(attempt_id).await.unwrap();
    let run_id = before.run_id;
    let original = sqlx::query!("SELECT status, held_nodes FROM runs WHERE id = $1", run_id)
        .fetch_one(pool)
        .await
        .unwrap();
    let request = block_pb::GetTaskReadinessRequest {
        fence: Some(fence.clone()),
        task_id: attempt_id.to_string(),
        pause_request_id: None,
    };
    for (status, held_nodes, waiting) in [
        ("paused", None, true),
        (
            "running",
            Some(json!({before.node_id.clone(): {"reason": "gate"}})),
            true,
        ),
        ("running", None, false),
    ] {
        sqlx::query!(
            "UPDATE runs SET status = $2, held_nodes = $3 WHERE id = $1",
            run_id,
            status,
            held_nodes
        )
        .execute(pool)
        .await
        .unwrap();
        let response = tokio::time::timeout(
            Duration::from_secs(2),
            client.get_task_readiness(block_worker_request(request.clone(), lease)),
        )
        .await
        .expect("paused and held checkpoints must respond without waiting for resume")
        .unwrap()
        .into_inner();
        assert_eq!(response.run_id, run_id.to_string());
        assert_eq!(response.node_id, before.node_id);
        match response.readiness.unwrap() {
            block_pb::get_task_readiness_response::Readiness::Waiting(wait) => {
                assert!(waiting);
                assert!((1..=5000).contains(&wait.poll_after_ms));
            }
            block_pb::get_task_readiness_response::Readiness::Runnable(()) => assert!(!waiting),
        }
    }
    let after = store.get_attempt(attempt_id).await.unwrap();
    assert_eq!(after.last_observed_at, before.last_observed_at);
    assert_eq!(after.lease_expires_at, before.lease_expires_at);
    let mut stale = request;
    stale.fence.as_mut().unwrap().worker_session_id = "stale-session".into();
    client
        .get_task_readiness(block_worker_request(stale, lease))
        .await
        .expect_err("stale worker session must not observe readiness");
    assert_eq!(
        store
            .get_attempt(attempt_id)
            .await
            .unwrap()
            .lease_expires_at,
        after.lease_expires_at
    );
    sqlx::query!(
        "UPDATE runs SET status = $2, held_nodes = $3 WHERE id = $1",
        run_id,
        original.status,
        original.held_nodes
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET lease_expires_at = $2 WHERE id = $1",
        attempt_id,
        original_lease
    )
    .execute(pool)
    .await
    .unwrap();
}
