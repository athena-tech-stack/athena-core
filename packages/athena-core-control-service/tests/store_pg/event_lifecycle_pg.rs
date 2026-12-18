use super::*;

fn log_event(run_id: Uuid, message: &str) -> EventAppend {
    EventAppend {
        run_id,
        execution_attempt_id: None,
        event_type: "log".to_string(),
        event_name: Some("lifecycle-boundary".to_string()),
        node_id: None,
        payload: serde_json::json!({
            "level": "info",
            "message": message,
            "source": "event-lifecycle-pg",
        }),
    }
}

async fn policy_sequences(pool: &PgPool, run_id: Uuid) -> (i64, i64, bool) {
    athena_core_control_service::query_as_checked!(
        "SELECT policy.applied_sequence, head.available_sequence, head.policy_pending \
         FROM run_policy_state policy \
         JOIN run_event_heads head ON head.run_id = policy.run_id \
         WHERE policy.run_id = $1",
        run_id,
    )
    .fetch_one(pool)
    .await
    .expect("read run policy state")
}

async fn drain_policy(store: &PgCoreControlStore, run_id: Uuid) {
    timeout(Duration::from_secs(10), async {
        loop {
            let (applied, available, _) = policy_sequences(store.pool(), run_id).await;
            if applied == available {
                break;
            }
            if store
                .evaluate_next_policy_batch(512)
                .await
                .expect("evaluate pending policy batch")
                .is_none()
            {
                sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .await
    .expect("policy evaluator caught up to run high-water mark");
}

async fn start_running_run(store: &PgCoreControlStore, seed: &Seed, tag: &str) -> Uuid {
    let run_id = create_run(store, seed, default_plan()).await.run_id;
    store
        .transition_run_status(
            &request_id(tag),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("start run");
    drain_policy(store, run_id).await;
    run_id
}

#[tokio::test]
async fn generic_event_append_rejects_terminal_run_without_writing() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;

    let active_request_id = request_id("active-event");
    let active = store
        .append_event(
            &active_request_id,
            log_event(run_id, "accepted while active"),
        )
        .await
        .expect("append generic event while run is active");
    assert!(!active.idempotent_replay);
    drain_policy(&store, run_id).await;
    store
        .transition_run_status(
            &request_id("terminal-boundary-start"),
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .expect("start run before successful completion");
    drain_policy(&store, run_id).await;
    let completed = store
        .complete_terminal_run(
            &request_id("terminal-boundary-complete"),
            run_id,
            true,
            None,
        )
        .await
        .expect("complete run successfully");
    assert_eq!(completed.status, RunStatus::Succeeded);
    drain_policy(&store, run_id).await;

    let head_before: (i64, bool) = athena_core_control_service::query_as_checked!(
        "SELECT available_sequence, policy_pending \
         FROM run_event_heads \
         WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read terminal event head");
    let event_count_before: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM events WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count terminal run events");

    let replay = store
        .append_event(
            &active_request_id,
            log_event(run_id, "accepted while active"),
        )
        .await
        .expect("an event committed while active remains replayable after terminalization");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.event.id, active.event.id);
    assert_eq!(replay.event.run_sequence, active.event.run_sequence);

    let rejected_request_id = request_id("terminal-event-rejected");
    let error = store
        .append_event(
            &rejected_request_id,
            log_event(run_id, "must not be persisted"),
        )
        .await
        .expect_err("terminal run rejects generic event append");
    assert!(matches!(
        error,
        StoreError::Conflict(message)
            if message == format!("cannot append events to terminal run {run_id}")
    ));

    let head_after: (i64, bool) = athena_core_control_service::query_as_checked!(
        "SELECT available_sequence, policy_pending \
         FROM run_event_heads \
         WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read event head after rejected append");
    let event_count_after: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM events WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count events after rejected append");
    let rejected_idempotency_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'append_event'",
        rejected_request_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count rejected append idempotency rows");
    assert_eq!(head_after, head_before);
    assert_eq!(event_count_after, event_count_before);
    assert_eq!(rejected_idempotency_count, 0);
}

#[tokio::test]
async fn attempt_scoped_event_rejects_a_caller_supplied_node_mismatch() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(&store, &seed, default_plan()).await;
    let run_id = created.run_id;
    let attempt_id = store
        .get_run_browser_inspection(created.run_id)
        .await
        .unwrap()
        .latest_attempts[0]
        .execution_attempt_id;
    let before = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM events WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count events before mismatch");

    let mut event = log_event(run_id, "must not append");
    event.execution_attempt_id = Some(attempt_id);
    event.node_id = Some("different-node".to_string());
    let error = store
        .append_event(&request_id("attempt-node-mismatch"), event)
        .await
        .expect_err("attempt-scoped node mismatch must fail closed");
    assert!(matches!(
        error,
        StoreError::Validation(message)
            if message.contains("node_id does not match execution attempt")
    ));
    let after = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM events WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count events after mismatch");
    assert_eq!(after, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn successful_completion_waits_for_inflight_append_then_observes_policy_barrier() {
    let Some(store) = connect_store().await else {
        return;
    };
    let observer = store.pool().clone();
    let seed = seed(&observer).await;
    let run_id = start_running_run(&store, &seed, "append-race-start").await;
    let (applied_before, available_before, pending_before) =
        policy_sequences(&observer, run_id).await;
    assert_eq!(applied_before, available_before);
    assert!(!pending_before);

    // Hold the producer head so the real append transaction pauses after it
    // has acquired its run KEY SHARE lock.
    let blocker_pool = connect_named_pool("athena-event-head-blocker").await;
    let mut blocker = blocker_pool.begin().await.expect("begin head blocker");
    sqlx::query_scalar!(
        "SELECT run_id FROM run_event_heads WHERE run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("lock event producer head");

    let append_application = format!("athena-event-append-{}", Uuid::new_v4().simple());
    let append_store = PgCoreControlStore::new(connect_named_pool(&append_application).await);
    let append_request_id = request_id("append-race-event");
    let append = tokio::spawn(async move {
        append_store
            .append_event(
                &append_request_id,
                log_event(run_id, "in-flight before completion"),
            )
            .await
    });
    wait_for_database_lock(&observer, &append_application).await;

    let completion_application = format!("athena-event-completion-{}", Uuid::new_v4().simple());
    let completion_store =
        PgCoreControlStore::new(connect_named_pool(&completion_application).await);
    let completion_request_id = request_id("append-race-completion");
    let completion = tokio::spawn(async move {
        completion_store
            .complete_terminal_run(&completion_request_id, run_id, true, None)
            .await
    });
    wait_for_database_lock(&observer, &completion_application).await;

    blocker.commit().await.expect("release event producer head");
    let appended = timeout(Duration::from_secs(5), append)
        .await
        .expect("event append completed without deadlock")
        .expect("event append task joined")
        .expect("in-flight event append succeeded");
    let completion_error = timeout(Duration::from_secs(5), completion)
        .await
        .expect("completion barrier returned without deadlock")
        .expect("completion task joined")
        .expect_err("completion cannot pass an unapplied event");
    assert_eq!(
        completion_error.conflict_kind(),
        Some(StoreConflictKind::RunPolicyEvaluationPending),
        "the expected policy barrier race has a stable coordination classification",
    );

    let status_after_race: String =
        sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", run_id)
            .fetch_one(&observer)
            .await
            .expect("read run after blocked completion");
    let (applied_after_append, available_after_append, pending_after_append) =
        policy_sequences(&observer, run_id).await;
    assert_eq!(status_after_race, "running");
    assert_eq!(applied_after_append, applied_before);
    assert_eq!(available_after_append, applied_before + 1);
    assert_eq!(appended.event.run_sequence, available_after_append);
    assert!(pending_after_append);

    drain_policy(&store, run_id).await;
    let completed = timeout(
        Duration::from_secs(5),
        store.complete_terminal_run(
            &request_id("append-race-completion-after-policy"),
            run_id,
            true,
            None,
        ),
    )
    .await
    .expect("completion after policy catch-up did not deadlock")
    .expect("completion after policy catch-up succeeded");
    assert_eq!(completed.status, RunStatus::Succeeded);
}
